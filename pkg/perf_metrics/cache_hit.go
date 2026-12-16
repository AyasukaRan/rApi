package perfmetrics

import (
	"context"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
)

type requestCacheHitSample struct {
	model, channel string
	input, read    int64
}

// The relay copies only bounded scalar observations. Neither collector work nor
// shutdown can make it wait, and the queue never owns a response or trace body.
func (p *prometheusMetrics) enqueueCacheHit(sample requestCacheHitSample) {
	accepted := false
	if p.cacheHitGate.TryRLock() {
		if p.cacheHitAccepting {
			select {
			case p.cacheHitQueue <- sample:
				accepted = true
			default:
			}
		}
		p.cacheHitGate.RUnlock()
	}
	if !accepted {
		p.cacheHitDrops.Inc()
		p.cacheHitLastDrop.Set(float64(time.Now().UnixMilli()) / 1000)
	}
}

// This consumer is independent of SQL flushes and the dashboard observation
// worker. A slow database cannot delay or multiply cache-hit observations.
func (p *prometheusMetrics) startCacheHitCollector(parent context.Context) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	p.cacheHitGate.Lock()
	p.cacheHitAccepting = true
	p.cacheHitStart.Set(float64(time.Now().UnixMilli()) / 1000)
	p.cacheHitGate.Unlock()
	go func() {
		defer close(done)
		defer func() {
			p.cacheHitGate.Lock()
			p.cacheHitAccepting = false
			p.cacheHitStart.Set(0)
			p.cacheHitGate.Unlock()
			if recover() != nil {
				common.SysError(common.LogText("request cache-hit collector stopped unexpectedly"))
			}
		}()
		for {
			select {
			case sample := <-p.cacheHitQueue:
				p.cacheHit.WithLabelValues(sample.model, sample.channel).Observe(float64(sample.read) / float64(sample.input))
			case <-ctx.Done():
				p.cacheHitGate.Lock()
				p.cacheHitAccepting = false
				p.cacheHitGate.Unlock()
				for {
					select {
					case sample := <-p.cacheHitQueue:
						p.cacheHit.WithLabelValues(sample.model, sample.channel).Observe(float64(sample.read) / float64(sample.input))
					default:
						return
					}
				}
			}
		}
	}()
	return sync.OnceFunc(func() { cancel(); <-done })
}
