// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package kafka

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

// staticBalancer is cooperative-sticky under a name of its own.
//
// When a static group leader restarts, Kafka returns its old assignment and no
// rebalance is needed. For the built-in balancers, franz-go still computes a
// new plan and forces a rebalance if it differs, in case the leader's topics
// changed. A restarted member does not report what it owned, so the plan often
// differs although nothing changed, and the rebalance cancels batches on every
// other member. franz-go skips that check for balancers it does not know.
//
// The name includes the topics to keep real changes working: a member that
// restarts with other topics offers another protocol, so Kafka rebalances.
type staticBalancer struct {
	kgo.GroupBalancer
	name string
}

func (b staticBalancer) ProtocolName() string { return b.name }

// staticBalancers returns the protocols a static member offers. The plain
// cooperative-sticky fallback lets it share a group with dynamic members, and
// with static members on other topics, during a rollout.
func staticBalancers(topics []string) []kgo.GroupBalancer {
	sorted := append([]string(nil), topics...)
	sort.Strings(sorted)
	sum := sha256.Sum256([]byte(strings.Join(sorted, ",")))
	sticky := kgo.CooperativeStickyBalancer()
	return []kgo.GroupBalancer{
		staticBalancer{GroupBalancer: sticky, name: "wks-" + sticky.ProtocolName() + "-" + hex.EncodeToString(sum[:8])},
		sticky,
	}
}
