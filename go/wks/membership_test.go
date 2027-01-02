// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package wks

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"wolvekafka/go/configs"
	"wolvekafka/go/kafka"
	configs_pb "wolvekafka/proto/configs"
)

func TestMembershipOptionsValidation(t *testing.T) {
	for _, ok := range []MembershipOptions{{}, {InstanceID: "wks-0"}, {InstanceID: "wks-0.ns_a", SessionTimeout: 6 * time.Second}} {
		require.NoError(t, ok.validate())
	}
	for _, bad := range []MembershipOptions{
		{InstanceID: "$(POD_NAME)"},
		{InstanceID: "has space"},
		{InstanceID: strings.Repeat("a", 241)},
		{SessionTimeout: time.Second},
		{SessionTimeout: -time.Second},
	} {
		require.Error(t, bad.validate(), "%+v", bad)
	}
}

func TestWorkersJoinWithDistinctInstanceIDs(t *testing.T) {
	cfg, err := configs.NewConfigFromProto(&configs_pb.Config{
		Cluster: &configs_pb.Cluster{BootstrapServers: []string{"localhost:9092"}},
		Consumers: []*configs_pb.Consumer{{
			GroupId: "g", Topics: []string{"in"}, Lambdas: []*configs_pb.Lambda{{Url: "http://handler/"}},
			ConsumerType: &configs_pb.Consumer_Parallel{Parallel: &configs_pb.ParallelConsumer{Parallelism: 3}},
		}},
	})
	require.NoError(t, err)
	joined := make(chan kafka.ConsumerParams, 3)
	svc, err := NewWolveKafkaService(context.Background(), WolveKafkaParams{
		Config:     cfg,
		Membership: MembershipOptions{InstanceID: "wks-0", SessionTimeout: time.Minute},
		newConsumerFunc: func(ctx context.Context, params kafka.ConsumerParams) (*kafka.Consumer, error) {
			joined <- params
			params.Client = &drainStub{}
			return kafka.NewConsumer(ctx, params)
		},
	})
	require.NoError(t, err)
	defer svc.Close()
	var ids []string
	for i := 0; i < 3; i++ {
		select {
		case params := <-joined:
			ids = append(ids, params.InstanceID)
			require.Equal(t, time.Minute, params.SessionTimeout)
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not start")
		}
	}
	sort.Strings(ids)
	require.Equal(t, []string{"wks-0-0", "wks-0-1", "wks-0-2"}, ids)
}
