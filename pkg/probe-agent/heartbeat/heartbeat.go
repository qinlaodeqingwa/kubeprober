// Copyright (c) 2021 Terminus, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package heartbeat

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"

	kubeproberv1 "github.com/erda-project/kubeprober/apis/v1"
	"github.com/erda-project/kubeprober/apistructs"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	heartBeatEndPointSuffix = "/heartbeat"
	clusterInfoCm           = "dice-cluster-info"
)

func Start(ctx context.Context, clusterName string, masterAddr string) {
	var clusterHeartBeatEndpoint string
	var clientset *kubernetes.Clientset
	var name string
	var err error

	klog.Errorf("Begin to get clusterInfo to send heartbeat...")
	// ① 先初始化客户端，只为了获取集群名
	if _, clientset, _, err = initClientSet(); err != nil {
		klog.Errorf("[probe tunnel] failed to init k8s clientset: %+v\n", err)
		return
	}
	// ② 集群名的获取优先级
	if clusterName == "" {
		// 从 ConfigMap 读
		if name, err = getClusterName(clientset); err != nil {
			klog.Error("[probe tunnel] clusterName is not set or configmaps dice-cluster-info not found")
			return
		}
	} else {
		// 直接用命令行参数
		name = clusterName
	}

	// ③ 构造心跳 URL，只保留 host 部分，丢弃 path
	u, err := url.Parse(masterAddr)
	// masterAddr = "http://probe-master.kubeprober.svc:8088/anything"
	// 最终 endpoint = "http://probe-master.kubeprober.svc:8088/heartbeat"
	// 注意：u.Host 只取 host:port，原来的 path 被丢弃了

	if err != nil {
		klog.Errorf("[tunnel-client] get probe-master addr error: %+v\n", err)
		return
	}
	switch u.Scheme {
	case "http":
		clusterHeartBeatEndpoint = "http://" + u.Host + heartBeatEndPointSuffix
	case "https":
		clusterHeartBeatEndpoint = "https://" + u.Host + heartBeatEndPointSuffix
	}
	klog.Errorf("Begin to send heartbeat...")
	klog.Errorf("Cluster name is: %+v\n", name)
	// ④ 异步 goroutine，每 120 秒发一次
	go func() {
		for {
			select {
			case <-time.After(120 * time.Second):
				if err := sendHeartBeat(clusterHeartBeatEndpoint, name); err != nil {
					klog.Errorf("[heartbeat] send heartbeat request error: %+v\n", err)
					break
				}
			case <-ctx.Done():
				return // 收到取消信号，优雅退出
			}
		}
	}()
}

// 双客户端初始化
// initClientSet 在 sendHeartBeat 里每次都会被重新调用，不是复用 Start() 里初始化的那个。这意味着每次心跳都会重新建立客户端连接，有一定的开销，但好处是证书轮换后自动生效，不会用到过期的凭据。
func initClientSet() (client.Client, *kubernetes.Clientset, *rest.Config, error) {
	// ① 优先 in-cluster（Pod 内运行），失败则 fallback 到本地 kubeconfig
	var err error
	var clientset *kubernetes.Clientset
	var config *rest.Config
	var k8sRestClient client.Client

	userHomeDir, err := os.UserHomeDir()
	if err != nil {
		userHomeDir = ""
	}
	kubeConfig := filepath.Join(userHomeDir, ".kube", "config")
	// ② 强制 JSON 序列化
	config, err = rest.InClusterConfig()
	if err != nil {
		config, err = clientcmd.BuildConfigFromFlags("", kubeConfig)
		if err != nil {
			klog.Errorf("[remote dialer agent] get kubernetes client config error: %+v\n", err)
			return nil, nil, nil, err
		}
	}

	config.AcceptContentTypes = "application/json"
	// ③ 原生客户端（访问 Node、ConfigMap 等内置资源）
	if clientset, err = kubernetes.NewForConfig(config); err != nil {
		return nil, nil, nil, err
	}

	// ④ CRD 客户端（访问 Probe、ProbeStatus 等自定义资源）
	scheme := runtime.NewScheme()

	// 注册 kubeprober 的 CRD
	kubeproberv1.AddToScheme(scheme)

	// 注册 K8s 原生资源
	clientgoscheme.AddToScheme(scheme)
	k8sRestClient, err = client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, nil, err
	}

	return k8sRestClient, clientset, config, nil
}

func sendHeartBeat(heartBeatAddr string, clusterName string) error {
	ctx := context.Background()
	var rsp *http.Response
	var err error
	var clientset *kubernetes.Clientset
	var config *rest.Config
	var version *version.Info
	var nodes *v1.NodeList
	var checkerStatus string
	var k8sRestClient client.Client
	var caData []byte
	var extraStatus map[string]string

	if k8sRestClient, clientset, config, err = initClientSet(); err != nil {
		return err
	}
	// k8s版本
	if version, err = clientset.ServerVersion(); err != nil {
		return err
	}
	// 节点列表
	if nodes, err = clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{}); err != nil {
		return err
	}
	// 探测状态
	if checkerStatus, err = getCheckerStatus(k8sRestClient); err != nil {
		return err
	}
	// CA证书
	// CA 文件读取失败是软失败——会打一条错误日志，但心跳依然会发出去，只是 CaData 字段为空。这是一种容错设计：即使证书配置有问题，master 侧至少能知道这个集群还活着。
	caData, err = ioutil.ReadFile(config.CAFile)
	if err != nil {
		klog.Errorf("could not find ca file %+v\n", err)
	}
	extraStatus = getExtraStatus(k8sRestClient, config)
	hbData := apistructs.HeartBeatReq{
		Name:           clusterName,
		Address:        config.Host,
		ProbeNamespace: os.Getenv("POD_NAMESPACE"),
		CaData:         base64.StdEncoding.EncodeToString(caData),
		CertData:       base64.StdEncoding.EncodeToString(config.CertData),
		KeyData:        base64.StdEncoding.EncodeToString(config.KeyData),
		Token:          base64.StdEncoding.EncodeToString([]byte(config.BearerToken)),
		Version:        version.String(),
		NodeCount:      len(nodes.Items),
		Checkers:       checkerStatus, // 格式："总数/错误数"，例如 "12/3"
		ExtraStatus:    extraStatus,
	} // POST 发送，检查响应状态码
	json_data, _ := json.Marshal(hbData)
	if rsp, err = http.Post(heartBeatAddr, "application/json", bytes.NewBuffer(json_data)); err != nil {
		return err
	}
	body, _ := ioutil.ReadAll(rsp.Body)
	if rsp.StatusCode != http.StatusOK {
		return errors.New(string(body))
	}
	rsp.Body.Close()
	return nil
}

func getCheckerStatus(k8sRestClient client.Client) (string, error) {
	var err error
	var probeNames []string
	var totalChecker int
	var ErrorChecker int
	// ① 读取 kubeprober namespace 下所有 ProbeStatus
	probeStatus := &kubeproberv1.ProbeStatusList{}
	probes := &kubeproberv1.ProbeList{}
	if err = k8sRestClient.List(context.Background(), probeStatus, client.InNamespace("kubeprober")); err != nil {
		return "", err
	}
	// ② 读取所有 Probe，筛选出"周期性探测"（RunInterval > 0）
	if err = k8sRestClient.List(context.Background(), probes, client.InNamespace("kubeprober")); err != nil {
		return "", err
	}

	// ③ 时间窗口过滤：只统计 4 小时内有运行记录的 Checker
	d, _ := time.ParseDuration("-4h")
	oneDayAgo := time.Now().Add(d)

	// probeNames = ["addon-probe", "k8s-probe", "network-probe"]
	// 一次性探测（RunInterval <= 0）不参与统计
	for _, i := range probes.Items {
		if i.Spec.Policy.RunInterval > 0 {
			probeNames = append(probeNames, i.Name)
		}
	}

	for _, i := range probeStatus.Items {
		// 只统计属于周期性 Probe 的 ProbeStatus
		if IsContain(probeNames, i.Name) {
			for _, j := range i.Spec.Checkers {
				// 跳过 4 小时内没有运行过的 Checker（可能是新加的或暂停的）
				if j.LastRun.Before(&metav1.Time{Time: oneDayAgo}) {
					continue
				}
				totalChecker++
				if j.Status == kubeproberv1.CheckerStatusError {
					ErrorChecker++
				}
			}
		}
	}
	// ④ 格式化为 "总数/错误数"
	checkerStatus := fmt.Sprintf("%s/%s", strconv.Itoa(totalChecker), strconv.Itoa(ErrorChecker))
	// 例如："12/3" 表示 12 个 Checker 中有 3 个失败
	return checkerStatus, nil
}
func getClusterName(clientset *kubernetes.Clientset) (string, error) {
	var cm *v1.ConfigMap
	var err error
	if cm, err = clientset.CoreV1().ConfigMaps(metav1.NamespaceDefault).Get(context.Background(), clusterInfoCm, metav1.GetOptions{}); err != nil {
		return "", err
	}
	return cm.Data["DICE_CLUSTER_NAME"], nil
}

// 这是一个简单的线性查找，时间复杂度𝑂(𝑛)O(n)。在 getCheckerStatus 里，外层循环是 ProbeStatus 列表，内层调用 IsContain 遍历 probeNames，整体是𝑂(𝑛×𝑚)O(n×m)。
func IsContain(items []string, item string) bool {
	for _, eachItem := range items {
		if eachItem == item {
			return true
		}
	}
	return false
}
