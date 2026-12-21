package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"

	discoveryv1 "k8s.io/api/discovery/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
)

type gatewayReplicaSummary struct {
	ready      int
	registered int
	routable   int
	missing    []string
	failed     []string
	firstErr   error
}

// parseGatewayServiceURL 判断 gatewayURL 是否指向 Kubernetes Service，并提取 Service 名、命名空间与端口。
// IP 地址或 localhost 返回 isService=false，用于单测或非集群环境回退单点调用。
func parseGatewayServiceURL(rawURL, defaultNamespace string) (scheme, serviceName, namespace string, port int32, isService bool) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" {
		return "", "", "", 0, false
	}
	scheme = u.Scheme
	if scheme == "" {
		scheme = "http"
	}
	host := u.Hostname()
	if host == "" || strings.EqualFold(host, "localhost") || net.ParseIP(host) != nil {
		return scheme, "", "", 0, false
	}

	port = 80
	if scheme == "https" {
		port = 443
	}
	if p := u.Port(); p != "" {
		if parsed, err := strconv.Atoi(p); err == nil && parsed > 0 && parsed <= 65535 {
			port = int32(parsed)
		}
	}

	parts := strings.Split(strings.TrimSuffix(host, "."), ".")
	switch {
	case len(parts) == 1:
		return scheme, parts[0], defaultNamespace, port, true
	case len(parts) == 2:
		return scheme, parts[0], parts[1], port, true
	case len(parts) >= 3 && parts[2] == "svc":
		return scheme, parts[0], parts[1], port, true
	default:
		return scheme, "", "", port, false
	}
}

// gatewayTargets 解析 Gateway Service 下所有就绪副本的 Pod URL。
// 当 EndpointSlice 不存在（例如单测或外部直连地址）时，回退到原始 GatewayURL。
// 当 EndpointSlice 存在但无任何就绪端点时，返回空切片（fromEndpoints=true），避免误判为就绪。
func (r *GPUAllocationReconciler) gatewayTargets(ctx context.Context, alloc *heterov1.GPUAllocation) ([]string, bool, error) {
	defer measureStage("gateway_discovery")()
	rawURL := strings.TrimRight(strings.TrimSpace(alloc.Spec.SurgeJob.GatewayURL), "/")
	scheme, svcName, ns, fallbackPort, isService := parseGatewayServiceURL(rawURL, alloc.Namespace)
	if !isService {
		return []string{rawURL}, false, nil
	}

	var slices discoveryv1.EndpointSliceList
	if err := r.List(ctx, &slices, client.InNamespace(ns), client.MatchingLabels{discoveryv1.LabelServiceName: svcName}); err != nil {
		return nil, false, fmt.Errorf("list gateway endpointslices for %s/%s: %w", ns, svcName, err)
	}
	if len(slices.Items) == 0 {
		return []string{rawURL}, false, nil
	}

	seen := make(map[string]struct{})
	for i := range slices.Items {
		sl := &slices.Items[i]
		targetPort := resolveSlicePort(sl.Ports, fallbackPort)
		for j := range sl.Endpoints {
			ep := &sl.Endpoints[j]
			if !endpointReady(ep.Conditions) {
				continue
			}
			for _, addr := range ep.Addresses {
				if addr == "" {
					continue
				}
				target := fmt.Sprintf("%s://%s", scheme, net.JoinHostPort(addr, strconv.Itoa(int(targetPort))))
				seen[target] = struct{}{}
			}
		}
	}

	targets := make([]string, 0, len(seen))
	for target := range seen {
		targets = append(targets, target)
	}
	sort.Strings(targets)
	return targets, true, nil
}

func resolveSlicePort(ports []discoveryv1.EndpointPort, fallback int32) int32 {
	if len(ports) == 0 {
		return fallback
	}
	for _, p := range ports {
		if p.Port != nil && *p.Port == fallback {
			return *p.Port
		}
	}
	for _, p := range ports {
		if p.Name != nil && *p.Name == "http" && p.Port != nil {
			return *p.Port
		}
	}
	for _, p := range ports {
		if p.Port != nil {
			return *p.Port
		}
	}
	return fallback
}

func endpointReady(cond discoveryv1.EndpointConditions) bool {
	if cond.Terminating != nil && *cond.Terminating {
		return false
	}
	// EndpointSlice 中 Ready 为 nil 时按 Kubernetes 语义视为就绪。
	return cond.Ready == nil || *cond.Ready
}

func (r *GPUAllocationReconciler) registerAcrossGateways(ctx context.Context, targets []string, reg heterov1.NodeRegistration) error {
	defer measureStage("gateway_register")()
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, target := range targets {
		wg.Add(1)
		go func(url string) {
			defer wg.Done()
			if err := r.Remote.RegisterNode(ctx, url, reg); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("%s: %w", url, err))
				mu.Unlock()
			}
		}(target)
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (r *GPUAllocationReconciler) inspectGateways(ctx context.Context, targets []string, reg heterov1.NodeRegistration) gatewayReplicaSummary {
	defer measureStage("gateway_check")()
	summary := gatewayReplicaSummary{ready: len(targets)}
	var (
		wg sync.WaitGroup
		mu sync.Mutex
	)
	for _, target := range targets {
		wg.Add(1)
		go func(url string) {
			defer wg.Done()
			registered, routable, err := r.Remote.GatewayState(ctx, url, reg)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				summary.failed = append(summary.failed, url)
				if summary.firstErr == nil {
					summary.firstErr = fmt.Errorf("%s: %w", url, err)
				}
				return
			}
			if registered {
				summary.registered++
				if routable {
					summary.routable++
				}
			} else {
				summary.missing = append(summary.missing, url)
			}
		}(target)
	}
	wg.Wait()
	sort.Strings(summary.missing)
	sort.Strings(summary.failed)
	return summary
}
