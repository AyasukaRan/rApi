package model

import (
	"cmp"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
)

// Map the dashboard's verified credential groups to balance-source identities.
// The latter survive reordering, but not a change of credential or provider.
func (channel *Channel) balanceAccounts() (map[string]string, error) {
	if channel.balanceAggregationMode() != "account" {
		return nil, nil
	}
	groups := channel.DashboardSharedAccounts(common.GetTimestamp() / 3600 * 3600)
	if groups == nil {
		return nil, nil
	}
	history, err := channel.BalanceHistoryIdentityByKey()
	if err != nil {
		return nil, err
	}
	accounts := make(map[string]string, len(groups))
	for id, group := range groups {
		if key := history[id]; key != "" {
			accounts[key] = group
		}
	}
	return accounts, nil
}

// Keep previously established membership through a pending/expired weight
// window. Only carry credentials from the same verified configuration.
func observedBalanceAccounts(keys []ChannelKeyBalance) map[string]string {
	var accounts map[string]string
	for _, key := range keys {
		if key.AccountIndex == nil || key.HistoryIdentity == "" {
			continue
		}
		if accounts == nil {
			accounts = make(map[string]string)
		}
		accounts[key.HistoryIdentity] = "prior:" + strconv.Itoa(*key.AccountIndex)
	}
	return accounts
}

// A shared balance is read once per credential. Use the last successful read
// in this round, even when the provider debits the account between responses.
// A failed member cannot mask the successful ones or contribute a stale value.
func selectBalanceRepresentatives(keys []ChannelKeyBalance, accounts map[string]string) {
	members := make(map[string][]int)
	for i, key := range keys {
		group := accounts[key.HistoryIdentity]
		if key.AccountIndex != nil {
			// Stored membership is local to this particular sample.
			group = "sample:" + strconv.Itoa(*key.AccountIndex)
		}
		keys[i].AccountIndex = nil
		if group == "" {
			continue
		}
		members[group] = append(members[group], i)
	}
group:
	for _, positions := range members {
		if len(positions) < 2 {
			continue
		}
		representative := keys[positions[0]]
		var currency string
		for _, pos := range positions {
			key := keys[pos]
			if key.Error != "" || key.Balance == nil {
				continue
			}
			if key.RawCurrency != "" {
				if currency != "" && !strings.EqualFold(currency, key.RawCurrency) {
					continue group
				}
				currency = key.RawCurrency
			}
			if representative.Error != "" || representative.Balance == nil ||
				cmp.Or(cmp.Compare(key.ObservedAt, representative.ObservedAt),
					cmp.Compare(key.ObservedNanos, representative.ObservedNanos),
					cmp.Compare(representative.Index, key.Index)) > 0 {
				representative = key
			}
		}
		index := representative.Index
		for _, pos := range positions {
			keys[pos].AccountIndex = &index
		}
	}
}

// ProjectBalanceHistory recalculates legacy totals in memory. Call after
// PopulateChannelBalanceHistoryIdentities and before dropping raw timestamps.
func (channel *Channel) ProjectBalanceHistory(samples []ChannelBalanceSample) error {
	if channel.balanceAggregationMode() != "account" || len(samples) == 0 {
		return nil
	}
	accounts, err := channel.balanceAccounts()
	if err != nil {
		return err
	}
	if accounts == nil {
		for i := len(samples) - 1; i >= 0; i-- {
			previous := observedBalanceAccounts(samples[i].KeyBalances)
			if previous != nil && channel.MatchesBalanceConfiguration(samples[i].ConfigurationHash) {
				accounts = previous
				break
			}
		}
	}
	var complete *ChannelBalanceSample
	for i := range samples {
		sample := &samples[i]
		if len(sample.KeyBalances) == 0 {
			continue
		}
		amount, err := channel.aggregateBalances(sample.KeyBalances, accounts)
		if err != nil {
			return err
		}
		sample.KnownBalance = amount
		if sample.Success && !sample.Partial {
			sample.Balance = &amount
			complete = sample
		} else if complete != nil && complete.ConfigurationHash == sample.ConfigurationHash &&
			complete.CheckedAt == sample.BalanceUpdatedTime {
			sample.Balance = complete.Balance
		}
	}
	return nil
}
