package proxy

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const ttftRingSize = 256

type Metrics struct {
	startedAt           time.Time
	ActiveStreams       atomic.Int64
	ActiveRequests      atomic.Int64
	TotalRequests       atomic.Int64
	SuccessStream       atomic.Int64
	SuccessJSON         atomic.Int64
	ClientDisconnects   atomic.Int64
	ClientErrors        atomic.Int64
	UpstreamErrors      atomic.Int64
	PoolExhausted       atomic.Int64
	ConcurrencyRejected atomic.Int64

	ttftMu    sync.Mutex
	ttftRing  [ttftRingSize]float64
	ttftCount int
	ttftIdx   int
}

func NewMetrics() *Metrics {
	return &Metrics{startedAt: time.Now()}
}

func (m *Metrics) RecordTTFT(d time.Duration) {
	ms := float64(d.Microseconds()) / 1000.0
	m.ttftMu.Lock()
	m.ttftRing[m.ttftIdx] = ms
	m.ttftIdx = (m.ttftIdx + 1) % ttftRingSize
	if m.ttftCount < ttftRingSize {
		m.ttftCount++
	}
	m.ttftMu.Unlock()
}

type MetricsSnapshot struct {
	UptimeSeconds       int64   `json:"uptime_sec"`
	ActiveRequests      int64   `json:"active_requests"`
	ActiveStreams       int64   `json:"active_streams"`
	TotalRequests       int64   `json:"total_requests"`
	SuccessStream       int64   `json:"success_stream"`
	SuccessJSON         int64   `json:"success_json"`
	ClientDisconnects   int64   `json:"client_disconnects"`
	ClientErrors        int64   `json:"client_errors"`
	UpstreamErrors      int64   `json:"upstream_errors"`
	PoolExhausted       int64   `json:"pool_exhausted"`
	ConcurrencyRejected int64   `json:"concurrency_rejected"`
	TTFTP50Ms           float64 `json:"ttft_p50_ms"`
	TTFTP95Ms           float64 `json:"ttft_p95_ms"`
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	m.ttftMu.Lock()
	n := m.ttftCount
	samples := make([]float64, n)
	copy(samples, m.ttftRing[:n])
	m.ttftMu.Unlock()

	var p50, p95 float64
	if n > 0 {
		sort.Float64s(samples)
		p50 = round2(percentile(samples, 0.50))
		p95 = round2(percentile(samples, 0.95))
	}

	return MetricsSnapshot{
		UptimeSeconds:       int64(time.Since(m.startedAt).Seconds()),
		ActiveRequests:      m.ActiveRequests.Load(),
		ActiveStreams:       m.ActiveStreams.Load(),
		TotalRequests:       m.TotalRequests.Load(),
		SuccessStream:       m.SuccessStream.Load(),
		SuccessJSON:         m.SuccessJSON.Load(),
		ClientDisconnects:   m.ClientDisconnects.Load(),
		ClientErrors:        m.ClientErrors.Load(),
		UpstreamErrors:      m.UpstreamErrors.Load(),
		PoolExhausted:       m.PoolExhausted.Load(),
		ConcurrencyRejected: m.ConcurrencyRejected.Load(),
		TTFTP50Ms:           p50,
		TTFTP95Ms:           p95,
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
