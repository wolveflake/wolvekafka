// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package kafka

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStaticBalancerNameFollowsTopics(t *testing.T) {
	name := func(topics ...string) string { return staticBalancers(topics)[0].ProtocolName() }
	require.Equal(t, name("a", "b"), name("b", "a"), "topic order does not matter")
	require.NotEqual(t, name("a"), name("a", "b"), "changed topics must select another protocol")

	balancers := staticBalancers([]string{"a"})
	require.Len(t, balancers, 2)
	require.True(t, balancers[0].IsCooperative())
	require.Equal(t, "cooperative-sticky", balancers[1].ProtocolName(), "dynamic members offer only this one")
}
