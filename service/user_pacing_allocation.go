package service

import (
	"context"
	"math"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/go-redis/redis/v8"
)

// The signed snapshot poll carries only aggregate demand and the caller's
// share. Redis here is a short-lived mailbox between separate receivers and
// the primary sampler, never the authority for a balance or a request.
const (
	pacingDemandKey = "qos:pacing:demand:"
	pacingShareKey  = "qos:pacing:share:"
	maxPacingUsers  = 1024 // stay below the existing 64 KiB snapshot request limit
)

type PacingAllocation struct {
	At     int64           `json:"at"`
	Nodes  int             `json:"nodes"`
	Shares map[int]float64 `json:"shares"`
}

func (a *PacingAllocation) share(now int64, user, nodes int) float64 {
	if a != nil && a.Nodes == nodes && a.At <= now+2 && a.At >= now-8 && len(a.Shares) <= maxPacingUsers {
		if v := a.Shares[user]; v > 0 && v <= 1 {
			return v
		}
	}
	// A slow peer, disabled Redis or incomplete roster never gives every
	// gateway a full copy of the budget.
	return 1 / float64(max(1, nodes))
}

func currentPacingDemand() map[int]uint32 {
	holds := minuteBillingHolds.Load()
	if holds == nil {
		return nil
	}
	var demand map[int]uint32
	for id, h := range *holds {
		b := h.bucket
		if b == nil {
			continue
		}
		if len(demand) == maxPacingUsers {
			return nil
		}
		if demand == nil {
			demand = make(map[int]uint32)
		}
		b.mu.Lock()
		load := b.pressure
		b.mu.Unlock()
		demand[id] = uint32(math.Round(load * 1000))
	}
	return demand
}

// Missing reports keep their equal shares. A small floor lets an idle
// gateway resume immediately; excess capacity follows recent demand.
func splitPacingDemand(now int64, reports []map[int]uint32) []PacingAllocation {
	result := make([]PacingAllocation, len(reports))
	for i := range result {
		result[i] = PacingAllocation{At: now, Nodes: len(reports), Shares: make(map[int]float64)}
	}
	for id := range reports[0] {
		var total float64
		var active int
		for _, report := range reports {
			if v, ok := report[id]; ok {
				total += float64(v)
				active++
			}
		}
		if total == 0 {
			continue
		}
		for i, report := range reports {
			if v, ok := report[id]; ok {
				result[i].Shares[id] = (0.03 + 0.97*float64(active)*float64(v)/total) / float64(len(reports))
			}
		}
	}
	return result
}

func (s *minuteBillingSampler) allocate(ctx context.Context) {
	local := currentPacingDemand()
	if len(local) == 0 || !common.RedisEnabled || common.RDB == nil {
		s.allocation.Store(nil)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	keys := make([]string, len(s.peers))
	for i, node := range s.peers {
		keys[i] = pacingDemandKey + node
	}
	incoming, err := common.RDB.MGet(ctx, keys...).Result()
	if err != nil {
		return
	}
	reports := make([]map[int]uint32, len(keys)+1)
	reports[0] = local
	for i, value := range incoming {
		if raw, ok := value.(string); ok && len(raw) < 64<<10 {
			var d map[int]uint32
			if common.UnmarshalJsonStr(raw, &d) == nil && validPacingDemand(d) {
				reports[i+1] = d
			}
		}
	}
	result := splitPacingDemand(time.Now().Unix(), reports)
	_, err = common.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, node := range s.peers {
			body, err := common.Marshal(result[i+1])
			if err != nil {
				return err
			}
			p.Set(ctx, pacingShareKey+node, body, 8*time.Second)
		}
		return nil
	})
	if err == nil {
		s.allocation.Store(&result[0])
	}
}

func validPacingDemand(d map[int]uint32) bool {
	if len(d) == 0 || len(d) > maxPacingUsers {
		return false
	}
	for id, value := range d {
		if id <= 0 || value > 4000 {
			return false
		}
	}
	return true
}

// Called for a signed snapshot read only, never for delivery or an ACK.
// The node identity is taken from the verified envelope, not the report.
func ExchangePacingDemand(ctx context.Context, node string, demand map[int]uint32) *PacingAllocation {
	if !validPacingDemand(demand) || !ValidSatelliteNodeID(node) || !common.RedisEnabled || common.RDB == nil {
		return nil
	}
	body, err := common.Marshal(demand)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	var read *redis.StringCmd
	_, err = common.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, pacingDemandKey+node, body, 6*time.Second)
		read = p.Get(ctx, pacingShareKey+node)
		return nil
	})
	if err != nil {
		return nil
	}
	var result PacingAllocation
	if raw := read.Val(); len(raw) > 64<<10 || common.UnmarshalJsonStr(raw, &result) != nil || len(result.Shares) > maxPacingUsers {
		return nil
	}
	return &result
}
