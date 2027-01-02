// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package wks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	model_pb "wolvekafka/proto/handler/v1"
)

const (
	// defaultBlockedLogAfter is how long a record may stay unresolved before
	// WKS names it in the log.
	defaultBlockedLogAfter = time.Minute
	// blockedLogRepeat limits how often the same record is logged again.
	blockedLogRepeat = 10 * time.Minute
)

type partitionID struct {
	topic     string
	partition int32
}

func partitionOf(msg *model_pb.KafkaMessage) partitionID {
	return partitionID{topic: msg.GetTopic(), partition: msg.GetPartition()}
}

// unresolvedRecord is a record the handler has failed at least once.
type unresolvedRecord struct {
	since    time.Time // first failed attempt
	attempts int
	lastErr  string
	keyHash  string
	size     int
	loggedAt time.Time
}

type partitionRecords struct {
	// held is true while the worker is working on a batch with these records.
	// Records stay known after a rebalance aborts the batch, so their age
	// continues if this worker gets them again, but are not reported.
	held    bool
	records map[int64]*unresolvedRecord
}

// oldest returns the lowest unresolved offset: the one that stops the
// partition's committed offset from moving.
func (p *partitionRecords) oldest() (int64, *unresolvedRecord) {
	var offset int64
	var oldest *unresolvedRecord
	for o, rec := range p.records {
		if oldest == nil || o < offset {
			offset, oldest = o, rec
		}
	}
	return offset, oldest
}

// blockedPartition describes the record currently holding up a partition.
type blockedPartition struct {
	topic      string
	partition  int32
	offset     int64
	seconds    float64
	attempts   int
	unresolved int
}

// blockedTracker follows the records one worker cannot get past. The worker
// updates it between handler attempts; metrics collection reads it from
// another goroutine. A nil tracker does nothing.
type blockedTracker struct {
	consumer string
	jobID    int
	log      *zap.SugaredLogger
	logAfter time.Duration
	now      func() time.Time

	mu         sync.Mutex
	partitions map[partitionID]*partitionRecords
}

func newBlockedTracker(consumer string, jobID int, log *zap.SugaredLogger, logAfter time.Duration) *blockedTracker {
	if logAfter <= 0 {
		logAfter = defaultBlockedLogAfter
	}
	return &blockedTracker{
		consumer: consumer, jobID: jobID, log: log, logAfter: logAfter,
		now: time.Now, partitions: map[partitionID]*partitionRecords{},
	}
}

// begin starts a batch. It forgets records of the batch's partitions that are
// not in the batch: they were committed or moved past by another owner.
func (t *blockedTracker) begin(req *model_pb.LambdaRequest) {
	if t == nil {
		return
	}
	offsets := map[partitionID]map[int64]bool{}
	for _, msg := range req.GetMessages() {
		id := partitionOf(msg)
		if offsets[id] == nil {
			offsets[id] = map[int64]bool{}
		}
		offsets[id][msg.GetOffset()] = true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, inBatch := range offsets {
		p := t.partitions[id]
		if p == nil {
			continue
		}
		for offset := range p.records {
			if !inBatch[offset] {
				delete(p.records, offset)
			}
		}
		if len(p.records) == 0 {
			delete(t.partitions, id)
			continue
		}
		p.held = true
	}
}

// failed records one failed attempt for a message.
func (t *blockedTracker) failed(msg *model_pb.KafkaMessage, reason string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	id := partitionOf(msg)
	p := t.partitions[id]
	if p == nil {
		p = &partitionRecords{records: map[int64]*unresolvedRecord{}}
		t.partitions[id] = p
	}
	p.held = true
	rec := p.records[msg.GetOffset()]
	if rec == nil {
		sum := sha256.Sum256(msg.GetKey())
		rec = &unresolvedRecord{
			since:   t.now(),
			keyHash: hex.EncodeToString(sum[:8]),
			size:    len(msg.GetKey()) + len(msg.GetValue()),
		}
		p.records[msg.GetOffset()] = rec
	}
	rec.attempts++
	rec.lastErr = reason
}

// resolved forgets a message that succeeded, was dropped, or was dead-lettered.
func (t *blockedTracker) resolved(msg *model_pb.KafkaMessage) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	id := partitionOf(msg)
	if p := t.partitions[id]; p != nil {
		delete(p.records, msg.GetOffset())
		if len(p.records) == 0 {
			delete(t.partitions, id)
		}
	}
}

// release stops reporting after the worker gives up its batch for replay.
func (t *blockedTracker) release() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range t.partitions {
		p.held = false
	}
}

// logBlocked names the record holding up each partition once it has been
// unresolved for logAfter, then again every blockedLogRepeat. With now set it
// does not wait, for records WKS will not retry.
func (t *blockedTracker) logBlocked(now bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	at := t.now()
	for id, p := range t.partitions {
		if !p.held {
			continue
		}
		offset, rec := p.oldest()
		age := at.Sub(rec.since)
		if (!now && age < t.logAfter) || (!rec.loggedAt.IsZero() && at.Sub(rec.loggedAt) < blockedLogRepeat) {
			continue
		}
		rec.loggedAt = at
		t.log.Errorw("partition blocked by an unresolved record",
			"consumer", t.consumer, "job_id", t.jobID,
			"topic", id.topic, "partition", id.partition, "offset", offset,
			"blocked_for", age.Round(time.Millisecond).String(), "attempts", rec.attempts,
			"unresolved_records", len(p.records),
			"key_sha256", rec.keyHash, "record_bytes", rec.size, "last_error", rec.lastErr)
	}
}

func (t *blockedTracker) snapshot() []blockedPartition {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	at := t.now()
	var out []blockedPartition
	for id, p := range t.partitions {
		if !p.held {
			continue
		}
		offset, rec := p.oldest()
		out = append(out, blockedPartition{
			topic: id.topic, partition: id.partition, offset: offset,
			seconds: at.Sub(rec.since).Seconds(), attempts: rec.attempts, unresolved: len(p.records),
		})
	}
	return out
}

// blockedMetrics exposes blocked partitions as gauges read at collection time.
// A partition has series only while it is blocked.
type blockedMetrics struct {
	mu       sync.Mutex
	trackers map[*blockedTracker]struct{}
}

func newBlockedMetrics(meter metric.Meter) (*blockedMetrics, error) {
	b := &blockedMetrics{trackers: map[*blockedTracker]struct{}{}}
	seconds, err := meter.Float64ObservableGauge("wks.kafka.partition.blocked_seconds",
		metric.WithDescription("Time since the handler first failed the oldest unresolved record of a partition."),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	attempts, err := meter.Int64ObservableGauge("wks.kafka.partition.blocked_attempts",
		metric.WithDescription("Failed attempts on the oldest unresolved record of a partition."),
		metric.WithUnit("{attempt}"))
	if err != nil {
		return nil, err
	}
	records, err := meter.Int64ObservableGauge("wks.kafka.partition.blocked_records",
		metric.WithDescription("Unresolved records in the batch holding a partition."),
		metric.WithUnit("{record}"))
	if err != nil {
		return nil, err
	}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		b.mu.Lock()
		trackers := make([]*blockedTracker, 0, len(b.trackers))
		for t := range b.trackers {
			trackers = append(trackers, t)
		}
		b.mu.Unlock()
		for _, t := range trackers {
			for _, p := range t.snapshot() {
				attrs := metric.WithAttributes(
					attribute.String("consumer", t.consumer),
					attribute.String("topic", p.topic),
					attribute.Int("partition", int(p.partition)))
				o.ObserveFloat64(seconds, p.seconds, attrs)
				o.ObserveInt64(attempts, int64(p.attempts), attrs)
				o.ObserveInt64(records, int64(p.unresolved), attrs)
			}
		}
		return nil
	}, seconds, attempts, records)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// register reports a worker's blocked partitions until the returned function
// is called.
func (b *blockedMetrics) register(t *blockedTracker) func() {
	if b == nil || t == nil {
		return func() {}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.trackers[t] = struct{}{}
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.trackers, t)
	}
}
