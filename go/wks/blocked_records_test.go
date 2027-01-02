// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package wks

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	configs_pb "wolvekafka/proto/configs"
	model_pb "wolvekafka/proto/handler/v1"
)

func testBlockedTracker() (*blockedTracker, *observer.ObservedLogs, *time.Time) {
	core, logs := observer.New(zapcore.InfoLevel)
	clock := time.Unix(1000, 0)
	tracker := newBlockedTracker("orders-handler", 0, zap.New(core).Sugar(), time.Minute)
	tracker.now = func() time.Time { return clock }
	return tracker, logs, &clock
}

func record(partition int32, offset int64) *model_pb.KafkaMessage {
	return &model_pb.KafkaMessage{Topic: "orders", Partition: partition, Offset: offset, Key: []byte("customer-7"), Value: []byte("bad")}
}

func TestBlockedTrackerFollowsOldestUnresolvedRecord(t *testing.T) {
	tracker, _, clock := testBlockedTracker()
	first, second := record(0, 5), record(0, 6)
	tracker.begin(&model_pb.LambdaRequest{Messages: []*model_pb.KafkaMessage{first, second}})
	require.Empty(t, tracker.snapshot(), "a batch in progress is not blocked until an attempt fails")

	tracker.failed(first, "boom")
	*clock = clock.Add(10 * time.Second)
	tracker.failed(first, "boom")
	tracker.failed(second, "boom")
	require.Equal(t, []blockedPartition{{topic: "orders", offset: 5, seconds: 10, attempts: 2, unresolved: 2}}, tracker.snapshot())

	tracker.resolved(first)
	require.Equal(t, []blockedPartition{{topic: "orders", offset: 6, seconds: 0, attempts: 1, unresolved: 1}}, tracker.snapshot())
	tracker.resolved(second)
	require.Empty(t, tracker.snapshot())
}

func TestBlockedTrackerKeepsAgeAcrossReplay(t *testing.T) {
	tracker, _, clock := testBlockedTracker()
	poison := record(0, 5)
	tracker.failed(poison, "boom")
	tracker.failed(record(1, 9), "boom")
	tracker.release()
	require.Empty(t, tracker.snapshot(), "an aborted batch is not reported; the partition may have moved")

	*clock = clock.Add(30 * time.Second)
	tracker.begin(&model_pb.LambdaRequest{Messages: []*model_pb.KafkaMessage{poison, record(1, 10)}})
	require.Equal(t, []blockedPartition{{topic: "orders", offset: 5, seconds: 30, attempts: 1, unresolved: 1}}, tracker.snapshot(),
		"the replayed record keeps its age; partition 1 moved past its old record")
}

func TestBlockedRecordLogIsThresholdedAndRateLimited(t *testing.T) {
	tracker, logs, clock := testBlockedTracker()
	tracker.failed(record(3, 42), "handler returned STATUS_RETRY")
	tracker.logBlocked(false)
	require.Zero(t, logs.Len())

	*clock = clock.Add(time.Minute)
	tracker.logBlocked(false)
	tracker.logBlocked(false)
	require.Equal(t, 1, logs.Len())
	fields := logs.All()[0].ContextMap()
	require.EqualValues(t, 3, fields["partition"])
	require.EqualValues(t, 42, fields["offset"])
	require.Equal(t, "handler returned STATUS_RETRY", fields["last_error"])
	require.Len(t, fields["key_sha256"], 16)
	for _, v := range fields {
		require.NotEqual(t, "customer-7", v, "the key is never logged in clear")
	}

	*clock = clock.Add(blockedLogRepeat)
	tracker.logBlocked(false)
	require.Equal(t, 2, logs.Len())
}

func TestExecuteBatchReportsPoisonRecordUntilResolved(t *testing.T) {
	tracker, _, _ := testBlockedTracker()
	cfg := &configs_pb.Consumer{RetryPolicy: &configs_pb.RetryPolicy{
		RetryPolicy: &configs_pb.RetryPolicy_ExponentialBackoff{ExponentialBackoff: &configs_pb.ExponentialBackoff{InitialBackoffMs: 1, MaxBackoffMs: 1}},
	}}
	policy := NewRetryPolicy(RetryPolicyParams{ConsumerCfg: cfg, Blocked: tracker})
	calls := 0
	_, err := policy.ExecuteBatch(context.Background(), &model_pb.LambdaRequest{Messages: []*model_pb.KafkaMessage{record(0, 1), record(0, 2)}},
		func(_ context.Context, req *model_pb.LambdaRequest) (*model_pb.LambdaResponse, error) {
			calls++
			switch calls {
			case 1:
				return &model_pb.LambdaResponse{Messages: []*model_pb.ResponseMessage{
					{Status: model_pb.ResponseStatus_STATUS_SUCCESS}, {Status: model_pb.ResponseStatus_STATUS_RETRY}}}, nil
			case 2:
				return nil, &throttledError{transport: transportHTTP, status: 429, retryAfter: time.Millisecond}
			}
			blocked := tracker.snapshot()
			require.Len(t, blocked, 1)
			require.EqualValues(t, 2, blocked[0].offset)
			require.Equal(t, 1, blocked[0].attempts, "throttling is not a failed attempt")
			return &model_pb.LambdaResponse{Messages: []*model_pb.ResponseMessage{{Status: model_pb.ResponseStatus_STATUS_SUCCESS}}}, nil
		})
	require.NoError(t, err)
	require.Equal(t, 3, calls)
	require.Empty(t, tracker.snapshot())
}

// FAILED without a drop or DLQ action holds the batch with no further handler
// calls, so the gauges are the only ongoing signal.
func TestFailedRecordWithoutActionIsReportedWhileHeld(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	metrics, err := newBlockedMetrics(provider.Meter("test"))
	require.NoError(t, err)
	tracker, logs, _ := testBlockedTracker()
	unregister := metrics.register(tracker)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	policy := NewRetryPolicy(RetryPolicyParams{ConsumerCfg: &configs_pb.Consumer{}, Blocked: tracker})
	go func() {
		_, err := policy.ExecuteBatch(ctx, &model_pb.LambdaRequest{Messages: []*model_pb.KafkaMessage{record(2, 7)}},
			func(context.Context, *model_pb.LambdaRequest) (*model_pb.LambdaResponse, error) {
				return &model_pb.LambdaResponse{Messages: []*model_pb.ResponseMessage{{Status: model_pb.ResponseStatus_STATUS_FAILED}}}, nil
			})
		done <- err
	}()
	require.Eventually(t, func() bool { return logs.Len() == 1 }, 5*time.Second, time.Millisecond, "logged at once: WKS will not retry it")

	series := "consumer=orders-handler,topic=orders,partition=2"
	got := collectGauges(t, reader)
	require.Contains(t, got["wks.kafka.partition.blocked_seconds"], series)
	require.EqualValues(t, 1, got["wks.kafka.partition.blocked_attempts"][series])
	require.EqualValues(t, 1, got["wks.kafka.partition.blocked_records"][series])

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Empty(t, collectGauges(t, reader)["wks.kafka.partition.blocked_seconds"])
	unregister()
}
