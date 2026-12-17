package service

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

type ChannelKeyFlowResult struct {
	Data     []*model.FlowQuotaData    `json:"data"`
	Coverage []model.DashboardCoverage `json:"coverage"`
}

func (amount channelKeyFlowAmount) add(other channelKeyFlowAmount) channelKeyFlowAmount {
	amount.Count += other.Count
	amount.Tokens += other.Tokens
	amount.Quota += other.Quota
	return amount
}

// This opt-in view uses retained consumption logs, not marginal Key totals or
// the older quota_data history. It never scans logs in the management request.
func QueryChannelKeyFlow(ctx context.Context, query model.DashboardQuery, role int) (*ChannelKeyFlowResult, error) {
	if err := model.ValidateDashboardQuery(&query); err != nil {
		return nil, err
	}
	if role < common.RoleAdminUser || len(query.Queries) != 1 {
		return nil, model.ErrDashboardInvalid
	}
	filters := query.Queries[0].Filters
	if role < common.RoleRootUser && len(filters.Nodes) > 0 {
		return nil, model.ErrDashboardInvalid
	}
	result := &ChannelKeyFlowResult{Data: []*model.FlowQuotaData{}, Coverage: []model.DashboardCoverage{}}
	coverage := model.DashboardCoverage{RefID: "flow", Metric: "requests", Source: "channel_history", Status: "unavailable", Unit: "short", EffectiveIntervalMS: query.To - query.From}
	read, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	userIDs, historicalUsers, err := model.ResolveDashboardUserFilters(read, filters.Users)
	if err != nil {
		cancel()
		return nil, err
	}
	catalog, err := model.ListChannelKeyDashboardChannels(read, filters.Channels)
	cancel()
	if err != nil {
		coverage.Reason = "channel_key_aggregation_failed"
		result.Coverage = append(result.Coverage, coverage)
		return result, nil
	}
	channels := make(map[int]string, len(catalog))
	ids := slices.Clone(filters.Channels)
	for _, channel := range catalog {
		channels[channel.ID] = channel.Name
		if len(filters.Channels) == 0 {
			ids = append(ids, channel.ID)
		}
	}
	slices.Sort(ids)
	from, to := (query.From+999)/1000, (query.To+999)/1000
	hours := (to-1)/3600 - from/3600 + 1
	if len(ids) > 100 || int64(len(ids))*hours > 1024 {
		coverage.Reason = "channel_key_scope_limit"
		result.Coverage = append(result.Coverage, coverage)
		return result, nil
	}
	if len(ids) == 0 || from >= to {
		coverage.Status, coverage.Reason = "partial", "no_records"
		result.Coverage = append(result.Coverage, coverage)
		return result, nil
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		part := coverage
		part.ChannelID, part.Channel = id, channels[id]
		if part.Channel == "" {
			part.Channel = fmt.Sprintf("#%d", id)
		}
		if _, found := channels[id]; !found {
			part.Reason = "channel_key_aggregation_failed"
			result.Coverage = append(result.Coverage, part)
			continue
		}
		if len(result.Data) >= 20000 {
			part.Reason = "channel_key_scope_limit"
			result.Coverage = append(result.Coverage, part)
			continue
		}
		data, reason := channelKeyDashboardHours(id, from, to)
		if reason != "" {
			part.Reason = reason
			result.Coverage = append(result.Coverage, part)
			continue
		}
		amounts := map[channelKeyFlowRoute]channelKeyFlowAmount{}
		labels := map[string]string{}
		invalid, limited := false, false
		for hour, state := range data {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			invalid = invalid || state.flowInvalid
			if state.flowLimited {
				limited = true
				break
			}
			for identity, label := range state.labels {
				labels[identity] = label
			}
			source := state.flow
			if hour < from || hour+3600 > to {
				source = map[channelKeyFlowRoute]channelKeyFlowAmount{}
				for second, value := range state.flowSeconds {
					if second.at >= from && second.at < to {
						source[second.route] = source[second.route].add(value)
					}
				}
			}
			for route, value := range source {
				if (len(filters.Users) > 0 && !userIDs[route.UserID] && !historicalUsers[route.Username]) ||
					(len(filters.Models) > 0 && !slices.Contains(filters.Models, route.Model)) ||
					(len(filters.Groups) > 0 && !slices.Contains(filters.Groups, route.Group)) ||
					(len(filters.Nodes) > 0 && !slices.Contains(filters.Nodes, route.Node)) {
					continue
				}
				if role < common.RoleRootUser {
					route.Node, route.TokenID = "", 0
				}
				amounts[route] = amounts[route].add(value)
				if len(result.Data)+len(amounts) > 20000 {
					limited = true
					break
				}
			}
			if limited {
				break
			}
		}
		if invalid {
			part.Reason = "channel_key_usage_unknown"
		} else if limited {
			part.Reason = "channel_key_scope_limit"
		} else {
			part.Status, part.Reason = "partial", "channel_key_recorded_usage"
			part.ObservedFrom, part.ObservedUntil = query.From, query.To
			for route, amount := range amounts {
				name := labels[route.Identity]
				if name == "" {
					name = "Unknown key"
				}
				if route.Identity == "unknown" {
					part.Reason = "channel_key_identity_unknown"
				}
				result.Data = append(result.Data, &model.FlowQuotaData{UserID: route.UserID, Username: route.Username, NodeName: route.Node, TokenID: route.TokenID, UseGroup: route.Group, ModelName: route.Model, ChannelID: id, ChannelName: part.Channel, ChannelKeyIdentity: route.Identity, ChannelKeyName: name, Count: int(amount.Count), TokenUsed: int(amount.Tokens), Quota: int(amount.Quota)})
			}
		}
		result.Coverage = append(result.Coverage, part)
	}
	if err := model.FillFlowTokenNames(ctx, result.Data); err != nil {
		return nil, err
	}
	slices.SortFunc(result.Data, func(a, b *model.FlowQuotaData) int {
		return cmp.Or(cmp.Compare(b.Quota, a.Quota), cmp.Compare(a.ChannelID, b.ChannelID), cmp.Compare(a.UserID, b.UserID), cmp.Compare(a.Username, b.Username), cmp.Compare(a.NodeName, b.NodeName), cmp.Compare(a.TokenID, b.TokenID), cmp.Compare(a.UseGroup, b.UseGroup), cmp.Compare(a.ModelName, b.ModelName), cmp.Compare(a.ChannelKeyIdentity, b.ChannelKeyIdentity))
	})
	return result, nil
}
