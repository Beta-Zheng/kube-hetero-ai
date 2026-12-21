package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/charm/kube-hetero-ai/gateway/internal/timing"
	"github.com/gin-gonic/gin"
	"log"
	"net/http"
	"time"
	"unicode/utf8"
)

// executeChat 接管成功的预扣，包括无可路由节点时的退款。
func (h *Handler) executeChat(c *gin.Context, tenantID, reqID string, chat *preparedChat) {
	parsed := chat.parsed
	// 请求未指定路由策略时使用网关配置。
	policy := c.GetHeader("X-Routing-Policy")
	if policy == "" {
		policy = h.cfg.DefaultRoutingPolicy
	}
	var prefixKey string
	if chat.prefixSrc != "" && len(parsed.Messages) > 0 {
		prefixKey = router.ComputePrefixKey(parsed.Model, parsed.Messages[0].Role, chat.prefixSrc)
	}
	routeStart := time.Now()
	decision, err := h.registry.SelectAndAcquire(h.scorer, router.RouteRequest{
		Model:        parsed.Model,
		PromptTokens: chat.estPrompt,
		SLA:          c.GetHeader("X-SLA"),
		Policy:       policy,
		PrefixKey:    prefixKey,
		PrefixTokens: utf8.RuneCountInString(chat.prefixSrc) / 2,
	})
	timing.Route.Since(routeStart)
	if err != nil {
		if h.cfg.RoutingTrace {
			log.Printf("route request=%s no eligible backend excluded=%v", reqID, decision.Excluded)
		}
		// 无可用后端时也必须结算，把预扣额度退还租户。
		h.settleAndLog(tenantID, reqID, parsed.Model, "none", "none", upstreamResult{status: http.StatusServiceUnavailable}, 0)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		return
	}

	start := time.Now()
	var attempts []attemptTrace
	resp, chosen, status := h.openUpstream(c.Request.Context(), decision.Candidates, parsed.Model, chat.rawBody, parsed.Stream, &attempts)
	ep := chosen.Endpoint
	result := upstreamResult{status: status, disconnected: status == statusClientClosedRequest}
	if resp != nil {
		setRoutingHeaders(c, chosen, decision, h.cfg.RoutingTrace)
		bodyStart := time.Now()
		result, err = forwardResponse(c, resp, ep.NodeID, parsed.Model, chat.estPrompt, parsed.Stream, start)
		resp.Body.Close()
		timing.ResponseBody.Since(bodyStart)
		if err != nil {
			if c.Request.Context().Err() != nil {
				result.status = statusClientClosedRequest
			} else if errors.Is(err, errResponseTooLarge) {
				// 超出本地读取限制不能说明节点不可用。未交付响应时退还预扣并记录核对信息。
				result.status = http.StatusBadGateway
				log.Printf("usage reconciliation required tenant=%q request=%q node=%q: %v", tenantID, reqID, ep.NodeID, err)
			} else {
				result.status = h.upstreamFailure(c.Request.Context(), chosen, err)
			}
			result.disconnected = result.status == statusClientClosedRequest
		}
		h.registry.Release(chosen, result.status == http.StatusOK)
	}
	if len(attempts) > 1 {
		outcome := "failed"
		if result.status == http.StatusOK {
			outcome = "success"
		}
		failovers.WithLabelValues(outcome).Inc()
	}
	if h.cfg.RoutingTrace {
		trace, traceErr := json.Marshal(gin.H{"request_id": reqID, "policy": decision.Policy, "selected_node": ep.NodeID, "excluded": decision.Excluded, "attempts": attempts, "candidates": decision.Scores, "status": result.status, "ttft_ms": result.ttft})
		if traceErr != nil {
			log.Printf("encode decision request=%s: %v", reqID, traceErr)
		} else {
			log.Printf("route %s", trace)
		}
	}
	if chat.tokenized {
		switch result.source {
		case "stream_token_ids":
			result.source = "tokenized_prompt_stream_ids"
		case "estimated_stream":
			result.source = "tokenized_prompt_estimated_stream"
		case "estimated_prompt":
			result.source = "tokenized_prompt"
		}
	}
	if result.status == http.StatusOK {
		h.scorer.RecordPrefixAffinity(prefixKey, ep.NodeID, chosen.EndpointGeneration)
	}
	h.settleAndLog(tenantID, reqID, parsed.Model, ep.NodeID, ep.GPUModel, result, elapsedMs(start))
	if !result.disconnected && !c.Writer.Written() {
		c.JSON(result.status, gin.H{"error": http.StatusText(result.status)})
	}
}

// setRoutingHeaders 把本次选路的节点、GPU、得分与策略写入响应头，便于客户端观测。
func setRoutingHeaders(c *gin.Context, chosen router.BackendState, dec router.RouteDecision, trace bool) {
	c.Header("X-Selected-Node", chosen.Endpoint.NodeID)
	c.Header("X-Selected-GPU", chosen.Endpoint.GPUModel)
	for _, score := range dec.Scores {
		if score.Node == chosen.Endpoint.NodeID {
			c.Header("X-Route-Score", fmt.Sprintf("%.2f", score.Total))
			break
		}
	}
	// 仅在独立实验环境开启，避免向普通租户暴露其他节点的负载。
	if trace {
		raw, err := json.Marshal(dec.Scores)
		if err != nil {
			log.Printf("encode routing trace: %v", err)
		} else if len(raw) <= 6144 {
			c.Header("X-Route-Candidates", string(raw))
		}
	}
	c.Header("X-Routing-Policy", dec.Policy)
}
