package model

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

type accountingKey struct {
	entity     string
	id         int
	generation int64
}

// Keep a wallet, its tokens and its subscriptions in one transaction.
// A channel is shared, so it has an independent aggregate and no owner lock.
type balanceBatch struct {
	userID  int
	anchors []SatelliteAccountingAnchor
	ackOnly []SatelliteAccountingDelta
	install bool
}

type balancePlan struct {
	install []SatelliteAccountingAnchor
	batches []*balanceBatch
	repair  bool
}

// A restored primary can have older receipts. Never lower a local watermark.
// Send the full journal until the primary's signed snapshot catches up.
var replayAccounting atomic.Bool

func planSatelliteBalances(ctx context.Context, snapshot *SatelliteConfigSnapshot, changed bool) (balancePlan, error) {
	var plan balancePlan
	if len(snapshot.Accounting) == 0 {
		return plan, nil
	}
	node := common.SatelliteNodeID()
	if !validSatelliteNodeID(node) {
		return plan, ErrSatelliteAccounting
	}
	db := DB.WithContext(ctx)
	var states []SatelliteAccountingState
	if err := db.Where("node_id = ?", node).Find(&states).Error; err != nil {
		return plan, err
	}
	rows := make(map[accountingKey]*SatelliteAccountingState, len(states))
	for i := range states {
		s := &states[i]
		rows[accountingKey{s.Entity, s.EntityID, s.Generation}] = s
	}
	// Resolve ownership in bulk, before taking any write lock. On identity
	// installation, use the incoming owner, not the previous token owner.
	owners := make(map[accountingKey]int)
	if changed {
		for _, table := range snapshot.Tables {
			var entity string
			switch table.Name {
			case db.NamingStrategy.TableName("Token"):
				entity = "token"
			case db.NamingStrategy.TableName("UserSubscription"):
				entity = "subscription"
			default:
				continue
			}
			for _, row := range table.Rows {
				var id, uid int
				if common.Unmarshal(row["id"], &id) != nil || common.Unmarshal(row["user_id"], &uid) != nil || id <= 0 {
					return plan, ErrSatelliteAccounting
				}
				owners[accountingKey{entity, id, 0}] = uid
			}
		}
	} else {
		for _, src := range []struct {
			entity string
			model  any
		}{{"token", &Token{}}, {"subscription", &UserSubscription{}}} {
			var ids []struct {
				ID     int
				UserID int
			}
			if err := db.Unscoped().Model(src.model).Select("id", "user_id").Find(&ids).Error; err != nil {
				return plan, err
			}
			for _, pair := range ids {
				owners[accountingKey{src.entity, pair.ID, 0}] = pair.UserID
			}
		}
	}
	byAccount := make(map[int]*balanceBatch)
	seen := make(map[accountingKey]bool, len(snapshot.Accounting))
	for _, a := range snapshot.Accounting {
		key := accountingKey{a.Entity, a.EntityID, a.Generation}
		ack := a.Acknowledged
		if seen[key] || key != (accountingKey{ack.Entity, ack.EntityID, ack.Generation}) || validateSatelliteDelta(ack) != nil {
			return plan, ErrSatelliteAccounting
		}
		seen[key] = true
		s := rows[key]
		if s == nil {
			s = &SatelliteAccountingState{Entity: a.Entity, EntityID: a.EntityID, Generation: a.Generation}
		}
		if s.AcknowledgedRevision < 0 || s.AcknowledgedRevision > s.Revision || ack.Revision > s.Revision ||
			(ack.Revision == s.Revision && ack != s.delta()) || (!s.BaselineInitialized && s.Revision != 0) {
			return plan, ErrSatelliteAccounting
		}
		if ack.Revision < s.AcknowledgedRevision {
			plan.repair = true
			continue
		}
		q, qe := satelliteAccountingAdd(a.Quota, -ack.QuotaDelta)
		u, ue := satelliteAccountingAdd(a.UsedQuota, -ack.UsedQuotaDelta)
		r, re := satelliteAccountingAdd(a.RequestCount, -ack.RequestCountDelta)
		if qe != nil || ue != nil || re != nil {
			return plan, ErrSatelliteAccounting
		}
		same := s.BaselineInitialized && q == s.ExternalQuota && u == s.ExternalUsedQuota && r == s.ExternalRequestCount
		if same && ack.Revision == s.AcknowledgedRevision {
			continue
		}
		owner := a.EntityID
		switch a.Entity {
		case "channel":
			owner = -a.EntityID
		case "token", "subscription":
			var ok bool
			owner, ok = owners[accountingKey{a.Entity, a.EntityID, 0}]
			if !ok || owner <= 0 {
				return plan, ErrSatelliteAccounting
			}
		}
		g := byAccount[owner]
		if g == nil {
			g = &balanceBatch{userID: max(owner, 0)}
			byAccount[owner] = g
			plan.batches = append(plan.batches, g)
		}
		if same {
			g.ackOnly = append(g.ackOnly, ack)
			continue
		}
		g.anchors = append(g.anchors, a)
		// New identities and a new subscription generation cannot be
		// exposed between the metadata commit and their opening balance.
		if changed && !s.BaselineInitialized {
			g.install = true
		}
	}
	for _, g := range plan.batches {
		if g.install {
			plan.install = append(plan.install, g.anchors...)
			g.anchors = nil
		}
	}
	plan.batches = slices.DeleteFunc(plan.batches, func(g *balanceBatch) bool { return len(g.anchors)+len(g.ackOnly) == 0 })
	return plan, nil
}

func applyBalanceBatch(tx *gorm.DB, batch *balanceBatch) error {
	if err := ReconcileSatelliteAccountingAnchors(tx, batch.anchors); err != nil {
		return err
	}
	// Only this node's receipt moved. No wallet/token write or invalidation
	// is needed. A new local mutation can safely advance revision meanwhile.
	for _, ack := range batch.ackOnly {
		q := tx.Model(&SatelliteAccountingState{}).
			Where("node_id = ? AND entity = ? AND entity_id = ? AND generation = ?", common.SatelliteNodeID(), ack.Entity, ack.EntityID, ack.Generation).
			Where("revision >= ? AND acknowledged_revision < ? AND baseline_initialized = ?", ack.Revision, ack.Revision, true).
			Update("acknowledged_revision", ack.Revision)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return ErrSatelliteAccounting
		}
	}
	return nil
}

func (plan balancePlan) reconcile(ctx context.Context) error {
	replayAccounting.Store(plan.repair)
	err := applyLedgerSnapshots(ctx, plan.batches, func(g *balanceBatch) int { return g.userID }, applyBalanceBatch)
	if plan.repair {
		err = errors.Join(err, errLedgerSyncDeferred)
	}
	return err
}

func (plan balancePlan) invalidateBalances() error {
	var tokenIDs []int
	for _, g := range plan.batches {
		for _, a := range g.anchors {
			switch a.Entity {
			case "user":
				if err := invalidateUserCache(a.EntityID); err != nil {
					return err
				}
			case "token":
				tokenIDs = append(tokenIDs, a.EntityID)
			}
		}
	}
	for ids := range slices.Chunk(tokenIDs, 400) {
		var tokens []Token
		if err := DB.Unscoped().Select(commonKeyCol).Where("id IN ?", ids).Find(&tokens).Error; err != nil {
			return err
		}
		for _, token := range tokens {
			if err := invalidateTokenCacheForMutation(token.Key); err != nil {
				return err
			}
		}
	}
	return nil
}
