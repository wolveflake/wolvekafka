// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package wks

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"wolvekafka/go/common/logger"
	"wolvekafka/go/configs"
	"wolvekafka/go/kafka"

	"github.com/dropbox/godropbox/executor"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	configs_pb "wolvekafka/proto/configs"
)

const (
	defaultNumWorkers = 10
)

type WolveKafkaService struct {
	ctx       context.Context
	ctxCancel context.CancelFunc

	// service parameters.
	params *WolveKafkaParams

	// lag metric settings, with defaults applied.
	lagOpts LagMetricsOptions

	// logger.
	log *zap.SugaredLogger

	metrics *instrumentation

	updateMu  sync.Mutex // serialize updates without blocking Close during teardown.
	mu        sync.Mutex
	consumers atomic.Value // map[string]*consumerRef

	sendEventFunc   sendEventFunc
	newConsumerFunc func(ctx context.Context, params kafka.ConsumerParams) (*kafka.Consumer, error)
}

// WolveKafkaParams holds parameters for WKS service.
type WolveKafkaParams struct {
	Config *configs.Config

	// LagMetrics controls consumer lag reporting. The zero value reports lag
	// per partition, refreshed every 15 seconds.
	LagMetrics LagMetricsOptions

	// BlockedLogAfter is how long a record may keep failing before WKS logs
	// its topic, partition, and offset. Defaults to one minute.
	BlockedLogAfter time.Duration

	// Membership controls static group membership and the session timeout.
	Membership MembershipOptions

	// event sending function (mostly for testing purposes).
	sendEventFunc sendEventFunc
	// function to create new consumer (mostly for testing purposes).
	newConsumerFunc func(ctx context.Context, params kafka.ConsumerParams) (*kafka.Consumer, error)
}

type consumerRef struct {
	jobs        []*ProcessingJob
	executor    *executor.WorkPoolExecutor
	consumerCfg *configs_pb.Consumer
	clusterCfg  *configs_pb.Cluster
	wait        *sync.WaitGroup
}

// NewWolveKafkaService creates a new WKS service instance.
func NewWolveKafkaService(ctx context.Context, params WolveKafkaParams) (*WolveKafkaService, error) {
	lagOpts, err := params.LagMetrics.withDefaults()
	if err != nil {
		return nil, err
	}
	if err := params.Membership.validate(); err != nil {
		return nil, err
	}
	srvCtx, cancelFunc := context.WithCancel(ctx)
	metrics := getInstrumentation()
	if metrics != nil {
		metrics.lag.setGranularity(lagOpts.Granularity)
	}

	// set default functions if not provided.
	newConsumerFunc := kafka.NewConsumer
	if params.newConsumerFunc != nil {
		logger.S().Infof("using new consumer callback function provided in params...")
		newConsumerFunc = params.newConsumerFunc
	}
	sendEventFunc := defaultSendEventFunc
	if params.sendEventFunc != nil {
		logger.S().Infof("using send event callback function provided in params...")
		sendEventFunc = params.sendEventFunc
	}
	s := &WolveKafkaService{
		ctx:             srvCtx,
		ctxCancel:       cancelFunc,
		log:             logger.S(),
		params:          &params,
		lagOpts:         lagOpts,
		metrics:         metrics,
		newConsumerFunc: newConsumerFunc,
		sendEventFunc:   sendEventFunc,
	}
	s.consumers.Store(make(map[string]*consumerRef))

	// initial configuration.
	if err := s.updateConfig(params.Config); err != nil {
		cancelFunc()
		return nil, err
	}

	return s, nil
}

// updateConfig updates the service configuration.
func (w *WolveKafkaService) updateConfig(config *configs.Config) error {
	w.updateMu.Lock()
	defer w.updateMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if config == nil {
		return fmt.Errorf("configuration is required")
	}
	if err := w.ctx.Err(); err != nil {
		return err
	}
	if _, err := kafka.ConnectionOptions(config.Cluster()); err != nil {
		return err
	}
	clusterCfg := proto.Clone(config.Cluster()).(*configs_pb.Cluster)

	if w.metrics != nil {
		w.metrics.recordConfigApplied(w.ctx, len(config.Consumers()))
	}

	currentConsumers := make(map[string]*consumerRef)
	for name, ref := range w.consumers.Load().(map[string]*consumerRef) {
		currentConsumers[name] = ref
	}
	newConsumers := make(map[string]*consumerRef)
	desired := make(map[string]*configs_pb.Consumer)
	for _, cfg := range config.Consumers() {
		desired[cfg.GetGroupId()] = cfg
	}
	var stopping []*consumerRef
	for name, ref := range currentConsumers {
		if !proto.Equal(ref.consumerCfg, desired[name]) || !proto.Equal(ref.clusterCfg, clusterCfg) {
			stopping = append(stopping, ref)
		}
	}
	w.mu.Unlock()
	err := stopConsumers(stopping, 5*time.Second)
	w.mu.Lock()
	if err != nil {
		return err
	}
	if err := w.ctx.Err(); err != nil {
		return err
	}

	for _, consumerCfg := range config.Consumers() {
		consumerCfg = proto.Clone(consumerCfg).(*configs_pb.Consumer)
		consumerName := consumerCfg.GetGroupId()
		if existingConsumer, exists := currentConsumers[consumerName]; exists {
			if proto.Equal(existingConsumer.consumerCfg, consumerCfg) && proto.Equal(existingConsumer.clusterCfg, clusterCfg) {
				// Config unchanged — keep existing consumer.
				newConsumers[consumerName] = existingConsumer
				delete(currentConsumers, consumerName)
				continue
			}
			// Config changed — stop old consumer so it gets recreated below.
			w.log.Infof("config changed for consumer %s, recreating", consumerName)
			existingConsumer.executor.Configure(executor.WorkPoolExecutorParams{NumWorkers: 0})
			delete(currentConsumers, consumerName)
		}

		// create new consumer.
		w.log.Infof("creating new consumer: %s", consumerName)
		numWorkers := defaultNumWorkers
		if p := consumerCfg.GetParallel(); p != nil && p.GetParallelism() > 0 {
			numWorkers = int(p.GetParallelism())
		}
		workPoolParams := executor.WorkPoolExecutorParams{
			NumWorkers: numWorkers,
		}
		workPool := executor.NewWorkPoolExecutor()
		err := workPool.Configure(workPoolParams)
		if err != nil {
			w.log.Errorf("failed to configure work pool for consumer %s: %s", consumerName, err)
		} else {
			jobs := make([]*ProcessingJob, workPoolParams.NumWorkers)
			wait := &sync.WaitGroup{}
			// generate consumer job and submit to work pool
			w.log.Infof("starting workers: %s, size: %v", consumerName, workPoolParams.NumWorkers)
			for idx := 0; idx < workPoolParams.NumWorkers; idx++ {
				jobCtx, jobCtxCancel := context.WithCancel(w.ctx)
				job := &ProcessingJob{
					ctx:       jobCtx,
					ctxCancel: jobCtxCancel,
					// consumer name.
					consumerName: consumerCfg.GetGroupId(),
					// mostly for logging.
					jobId: idx,
					// callback function to send events.
					sendEventFunc: w.sendEventFunc,
					// logger instance.
					log:         w.log,
					consumerCfg: consumerCfg,
					clusterCfg:  clusterCfg,

					// output policy.
					outputPolicy: NewOutputPolicy(OutputPolicyParams{
						ConsumerCfg: consumerCfg,
					}),

					drainCh:            make(chan struct{}),
					newConsumerFunc:    w.newConsumerFunc,
					metrics:            w.metrics,
					lagRefreshInterval: w.lagOpts.refreshInterval(),
					blockedLogAfter:    w.params.BlockedLogAfter,
					membership:         w.params.Membership,
				}
				workPool.ProcessWithWaitGroup(job, wait)
				jobs[idx] = job
			}
			if w.metrics != nil {
				w.metrics.recordConsumerLifecycle(w.ctx, consumerName, 1)
			}
			newConsumers[consumerName] = &consumerRef{
				jobs:        jobs,
				executor:    workPool,
				consumerCfg: consumerCfg,
				clusterCfg:  clusterCfg,
				wait:        wait,
			}
		}
	}

	// Shutdown removed consumers.
	for consumerName, exec := range currentConsumers {
		w.log.Infof("stopping consumer: %s, jobs count: %v", consumerName, len(exec.jobs))
		if w.metrics != nil {
			w.metrics.recordConsumerLifecycle(w.ctx, consumerName, -1)
		}
		exec.executor.Configure(executor.WorkPoolExecutorParams{
			NumWorkers: 0,
		})
	}

	w.consumers.Store(newConsumers)
	return nil
}

// Cancel every group before waiting, with one shared teardown budget.
func stopConsumers(refs []*consumerRef, timeout time.Duration) error {
	if len(refs) == 0 {
		return nil
	}
	for _, ref := range refs {
		for _, job := range ref.jobs {
			job.ctxCancel()
		}
	}
	done := make(chan struct{})
	go func() {
		for _, ref := range refs {
			if ref.wait != nil {
				ref.wait.Wait()
			}
		}
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-timer.C:
		return fmt.Errorf("consumer shutdown exceeded %v; refusing to start overlapping workers", timeout)
	}
}

// Shutdown drains, then closes the service. Every worker finishes and commits
// the batch it is processing and takes no new one; workers that are idle stop
// at once. Batches still unresolved after drainTimeout are abandoned
// uncommitted, as Close does, and replayed by the partitions' next owner.
func (w *WolveKafkaService) Shutdown(drainTimeout time.Duration) error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	consumers, _ := w.consumers.Load().(map[string]*consumerRef)
	w.mu.Unlock()
	for _, ref := range consumers {
		for _, job := range ref.jobs {
			job.beginDrain()
		}
	}
	done := make(chan struct{})
	go func() {
		for _, ref := range consumers {
			if ref.wait != nil {
				ref.wait.Wait()
			}
		}
		close(done)
	}()
	start := time.Now()
	timer := time.NewTimer(drainTimeout)
	select {
	case <-done:
		w.log.Infof("drained all consumers in %v", time.Since(start).Round(time.Millisecond))
	case <-timer.C:
		w.log.Warnf("drain did not finish within %v; abandoning in-flight batches for replay", drainTimeout)
	}
	timer.Stop()
	return w.Close()
}

// Close stops all managed consumers and releases resources.
func (w *WolveKafkaService) Close() error {
	if w == nil {
		return nil
	}
	if w.ctxCancel != nil {
		w.ctxCancel()
	}
	w.mu.Lock()
	consumers := w.consumers.Load().(map[string]*consumerRef)
	w.mu.Unlock()
	var refs []*consumerRef
	for _, ref := range consumers {
		if ref == nil {
			continue
		}
		refs = append(refs, ref)
		if ref.executor != nil {
			_ = ref.executor.Configure(executor.WorkPoolExecutorParams{NumWorkers: 0})
		}
	}
	return stopConsumers(refs, 5*time.Second)
}
