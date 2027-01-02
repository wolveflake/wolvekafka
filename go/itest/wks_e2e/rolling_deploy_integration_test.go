// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package wks_e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"wolvekafka/go/configs"
	kafka_fixture "wolvekafka/go/itest/fixture"
	"wolvekafka/go/wks"
	configs_pb "wolvekafka/proto/configs"
)

// Replacing every pod, one at a time under steady traffic, must deliver each
// record exactly once: the stopping pod drains, and with static membership the
// other pod's in-flight batches are never cancelled by a rebalance.
func TestRollingDeployWithStaticMembershipReplaysNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	fixture := kafka_fixture.NewDockerFixture(t)
	fixture.Start(ctx)
	client, err := kgo.NewClient(kgo.SeedBrokers(fixture.BootstrapHost()), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	defer client.Close()
	admin := kadm.NewClient(client)
	const partitions = 4
	group := fmt.Sprintf("rolling-%d", time.Now().UnixNano())
	topic := group + "-in"
	created, err := admin.CreateTopics(ctx, partitions, 1, nil, topic)
	require.NoError(t, err)
	require.NoError(t, created.Error())

	var mu sync.Mutex
	deliveries := map[string]int{}
	handler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		req, err := wks.ParseLambdaRequestJson(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		for _, msg := range req.GetMessages() {
			deliveries[fmt.Sprintf("%d@%d", msg.GetPartition(), msg.GetOffset())]++
		}
		mu.Unlock()
		// Slower than records arrive, so every partition always has a batch in
		// flight and any rebalance is certain to cancel one.
		time.Sleep(50 * time.Millisecond)
		statuses := strings.TrimSuffix(strings.Repeat(`{"status":2},`, len(req.GetMessages())), ",")
		_, _ = io.WriteString(w, `{"messages":[`+statuses+`]}`)
	}))
	defer handler.Close()

	cfg, err := configs.NewConfigFromProto(&configs_pb.Config{
		Cluster: &configs_pb.Cluster{BootstrapServers: []string{fixture.BootstrapHost()}},
		Consumers: []*configs_pb.Consumer{{GroupId: group, Topics: []string{topic}, Lambdas: []*configs_pb.Lambda{{Url: handler.URL}},
			ConsumerType: &configs_pb.Consumer_Parallel{Parallel: &configs_pb.ParallelConsumer{Parallelism: 2}}}},
	})
	require.NoError(t, err)
	startPod := func(name string) *wks.WolveKafkaService {
		pod, err := wks.NewWolveKafkaService(ctx, wks.WolveKafkaParams{
			Config:     cfg,
			Membership: wks.MembershipOptions{InstanceID: name, SessionTimeout: 30 * time.Second},
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = pod.Close() })
		require.Eventually(t, func() bool { ready, _ := pod.Readiness(); return ready }, 30*time.Second, 50*time.Millisecond, "%s did not become ready", name)
		return pod
	}
	pods := []*wks.WolveKafkaService{startPod("wks-0"), startPod("wks-1")}
	// Start traffic only once the initial rebalances are over.
	require.Eventually(t, func() bool {
		groups, err := admin.DescribeGroups(ctx, group)
		return err == nil && groups[group].State == "Stable" && len(groups[group].Members) == 4
	}, 30*time.Second, 100*time.Millisecond)
	time.Sleep(time.Second)

	stop, produced := make(chan struct{}), make(chan int, 1)
	go func() {
		count := 0
		defer func() { produced <- count }()
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			if client.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: int32(count % partitions), Value: []byte("x")}).FirstErr() != nil {
				return
			}
			count++
		}
	}()
	time.Sleep(time.Second)
	for i := range pods {
		require.NoError(t, pods[i].Shutdown(10*time.Second))
		pods[i] = startPod(fmt.Sprintf("wks-%d", i))
		time.Sleep(time.Second)
	}
	close(stop)
	total := <-produced
	require.Greater(t, total, 50)

	require.Eventually(t, func() bool {
		offsets, err := admin.FetchOffsets(ctx, group)
		if err != nil {
			return false
		}
		var committed int64
		offsets.Each(func(o kadm.OffsetResponse) { committed += o.At })
		return committed == int64(total)
	}, 30*time.Second, 100*time.Millisecond, "every record is committed")
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, deliveries, total)
	for record, count := range deliveries {
		require.Equal(t, 1, count, "record %s was replayed", record)
	}
}

// Skipping the rebalance must not hide a real change: a static pod that joins a
// group of dynamic pods takes over from them, and one that restarts with another
// topic receives that topic.
func TestStaticMemberTakesOverAndPicksUpNewTopic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	fixture := kafka_fixture.NewDockerFixture(t)
	fixture.Start(ctx)
	client, err := kgo.NewClient(kgo.SeedBrokers(fixture.BootstrapHost()))
	require.NoError(t, err)
	defer client.Close()
	group := fmt.Sprintf("static-topics-%d", time.Now().UnixNano())
	first, second := group+"-a", group+"-b"
	createTestTopics(t, ctx, fixture.BootstrapHost(), first, second)

	received := make(chan string, 64)
	handler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req, err := wks.ParseLambdaRequestJson(body)
		if err != nil || len(req.GetMessages()) != 1 {
			http.Error(w, "bad batch", http.StatusBadRequest)
			return
		}
		received <- req.Messages[0].GetTopic() + "=" + string(req.Messages[0].GetValue())
		_, _ = io.WriteString(w, `{"messages":[{"status":2}]}`)
	}))
	defer handler.Close()
	start := func(instanceID string, topics ...string) *wks.WolveKafkaService {
		cfg, err := configs.NewConfigFromProto(&configs_pb.Config{
			Cluster: &configs_pb.Cluster{BootstrapServers: []string{fixture.BootstrapHost()}},
			Consumers: []*configs_pb.Consumer{{GroupId: group, Topics: topics, Lambdas: []*configs_pb.Lambda{{Url: handler.URL}},
				ConsumerType: &configs_pb.Consumer_Parallel{Parallel: &configs_pb.ParallelConsumer{Parallelism: 2}}}},
		})
		require.NoError(t, err)
		pod, err := wks.NewWolveKafkaService(ctx, wks.WolveKafkaParams{Config: cfg, Membership: wks.MembershipOptions{InstanceID: instanceID, SessionTimeout: 30 * time.Second}})
		require.NoError(t, err)
		t.Cleanup(func() { _ = pod.Close() })
		require.Eventually(t, func() bool { ready, _ := pod.Readiness(); return ready }, 30*time.Second, 50*time.Millisecond)
		return pod
	}
	expect := func(topic, value string) {
		t.Helper()
		require.NoError(t, client.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(value)}).FirstErr())
		// Well below the session timeout, so expiry cannot be what moved it.
		deadline := time.After(20 * time.Second)
		for {
			select {
			case got := <-received:
				if got == topic+"="+value {
					return
				}
			case <-deadline:
				t.Fatalf("%s=%s was not delivered", topic, value)
			}
		}
	}

	dynamic := start("", first)
	expect(first, "dynamic")
	static := start("wks-0", first)
	require.NoError(t, dynamic.Shutdown(10*time.Second))
	expect(first, "static")
	require.NoError(t, static.Shutdown(10*time.Second))
	start("wks-0", first, second)
	expect(second, "new topic")
	expect(first, "old topic")
}
