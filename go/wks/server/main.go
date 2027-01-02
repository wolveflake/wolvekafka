// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"wolvekafka/go/common/logger"
	server "wolvekafka/go/common/server"
	"wolvekafka/go/wks"
)

var (
	serviceID   = flag.String("service_id", "wolvekafka", "Unique service identifier used for registration and logs.")
	configPath  = flag.String("config_path", "/etc/wks/config/config.json", "Path to the JSON configuration consumed by the WKS service.")
	showVersion = flag.Bool("version", false, "Print the WKS version and source revision, then exit.")
	lagMetrics  = flag.String("lag_metrics", wks.LagByPartition, "Consumer lag reporting: \"partition\" (one series per partition), \"topic\" (summed per topic), or \"off\".")
	lagRefresh  = flag.Duration("lag_refresh_interval", 15*time.Second, "How often each worker reads the newest partition offsets from Kafka for lag metrics.")
	blockedLog  = flag.Duration("blocked_log_after", time.Minute, "How long a record may keep failing before WKS logs its topic, partition, and offset.")
	drainTime   = flag.Duration("shutdown_drain_timeout", 20*time.Second, "On SIGTERM, how long to let in-flight batches finish and commit before abandoning them for replay. Keep it below the pod's termination grace period.")
	instanceID  = flag.String("group_instance_id", "", "Turns on static group membership. Must be unique to this process and the same after a restart, such as a StatefulSet pod name.")
	sessionTime = flag.Duration("session_timeout", 45*time.Second, "How long Kafka waits for a silent worker before giving its partitions to others. With --group_instance_id, set it above the time a restart takes.")
	version     = "dev"
	commit      = "unknown"
)

func main() {
	flag.Parse()
	if *showVersion {
		fmt.Printf("wks %s (%s)\n", version, commit)
		return
	}

	cfg, err := wks.LoadConfigFromFile(*configPath)
	if err != nil {
		logger.S().Fatalf("failed to load config: %v", err)
	}

	ctx := context.Background()
	// Initialize the composite server (which configures OpenTelemetry) before
	// starting the WKS service so the instrumentation binds to the real meter.
	srv := server.SetUpServer(ctx, server.PROTO_GRPC, *serviceID)

	wksService, err := wks.NewWolveKafkaService(ctx, wks.WolveKafkaParams{
		Config: cfg,
		LagMetrics: wks.LagMetricsOptions{
			Granularity:     *lagMetrics,
			RefreshInterval: *lagRefresh,
		},
		BlockedLogAfter: *blockedLog,
		Membership:      wks.MembershipOptions{InstanceID: *instanceID, SessionTimeout: *sessionTime},
	})
	if err != nil {
		srv.Stop()
		logger.S().Fatalf("failed to start WKS service: %v", err)
	}

	// /health stays a liveness check; /ready also requires every consumer to
	// have connected to Kafka and joined its group.
	srv.HTTPRouter.HandleFunc("/ready", wksService.ReadyHandler())
	go wksService.WatchConfig(ctx, *configPath, 10*time.Second)
	if err := srv.Serve(); err != nil {
		logger.S().Fatalf("server stopped: %v", err)
	}
	// Serve returns on SIGTERM/SIGINT. Let in-flight batches finish and
	// commit, then flush telemetry so the last batches are still reported.
	if err := wksService.Shutdown(*drainTime); err != nil {
		logger.S().Warnf("failed to stop WKS service: %v", err)
	}
	srv.Stop()
}
