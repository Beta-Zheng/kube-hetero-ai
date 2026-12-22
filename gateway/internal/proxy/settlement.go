package proxy

import (
	"context"
	"errors"
	"github.com/charm/kube-hetero-ai/gateway/internal/meter"
	"github.com/charm/kube-hetero-ai/gateway/internal/timing"
	"io"
	"log"
	"net"
	"strconv"
	"time"
)

// 传输失败最多重试一次。两次尝试共享 3 秒超时，不继承客户端的取消信号。
func (h *Handler) settleQuota(tenantID, reqID string, actual int64, rec *meter.UsageRecord) (*int64, string, bool) {
	defer timing.Settle.Since(time.Now())
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for attempt := 1; attempt <= 2; attempt++ {
		result, err := h.meter.SettleWithUsage(ctx, tenantID, reqID, actual, rec)
		if err == nil {
			if result.Settled {
				settlementCounter.WithLabelValues("SETTLED").Inc()
				return &result.Charged, "SETTLED", result.Recorded
			}
			settlementCounter.WithLabelValues(result.Reason).Inc()
			if result.Reason == "ALREADY_SETTLED" {
				return &result.Charged, "SETTLED", result.Recorded
			}

			log.Printf("quota reconciliation required tenant=%q request=%q actual=%d reason=%s", tenantID, reqID, actual, result.Reason)
			return nil, result.Reason, false
		}
		settlementCounter.WithLabelValues("ERROR").Inc()
		var transport net.Error
		retry := attempt == 1 && ctx.Err() == nil && (errors.As(err, &transport) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF))
		log.Printf("quota settle tenant=%q request=%q actual=%d attempt=%d retry=%t error=%v", tenantID, reqID, actual, attempt, retry, err)
		if !retry {
			break
		}
	}
	return nil, "UNKNOWN", false
}

// 结算脚本已写入账单事件时，无需再次入队。
func (h *Handler) settleAndLog(
	tenantID, reqID, model, nodeID, gpuModel string,
	result upstreamResult, totalLatMs float64,
) {
	promptTok, compTok := result.prompt, result.completion
	disconnected, statusCode := result.disconnected, result.status
	source := result.source
	if source == "" {
		source = "unknown"
	}
	totalTok := promptTok + compTok
	rec := meter.UsageRecord{
		RequestID:        reqID,
		TenantID:         tenantID,
		Model:            model,
		TargetNode:       nodeID,
		GPUModel:         gpuModel,
		PromptTokens:     promptTok,
		CompletionTokens: compTok,
		TotalTokens:      totalTok,
		CostUSD:          h.ledger.ComputeCostUSD(gpuModel, promptTok, compTok),
		TTFTMs:           result.ttft,
		UsageSource:      source,
		TotalLatencyMs:   totalLatMs,
		Disconnected:     disconnected,
		StatusCode:       statusCode,
	}
	if result.reported != nil {
		rec.UpstreamPromptTokens = result.reported.Prompt
		rec.UpstreamCompletionTokens = result.reported.Completion
	}
	charged, state, recorded := h.settleQuota(tenantID, reqID, int64(totalTok), &rec)
	if !recorded {
		rec.ChargedTokens, rec.SettlementState = charged, state
		if err := h.ledger.Enqueue(rec); err != nil {
			log.Printf("ledger reconciliation required tenant=%q request=%q actual=%d state=%s error=%v", tenantID, reqID, totalTok, state, err)
		}
	}
	reqCounter.WithLabelValues(model, nodeID, gpuModel, strconv.Itoa(statusCode), strconv.FormatBool(disconnected)).Inc()
	if promptTok > 0 {
		tokensCounter.WithLabelValues(tenantID, nodeID, gpuModel, "prompt").Add(float64(promptTok))
	}
	if compTok > 0 {
		tokensCounter.WithLabelValues(tenantID, nodeID, gpuModel, "completion").Add(float64(compTok))
	}
}
