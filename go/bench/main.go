// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

// Command bench measures a real WKS process against a real Kafka broker. The
// producer and the handler run here, so the CPU and memory it reports belong
// to WKS alone. Run it through scripts/bench/run.sh.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"

	model_pb "wolvekafka/proto/handler/v1"
)

const partitions = 10

var (
	wksBinary = flag.String("wks", "", "Path to the WKS server binary.")
	bootstrap = flag.String("bootstrap", "127.0.0.1:19092", "Kafka bootstrap address.")
	repeat    = flag.Int("repeat", 1, "Runs per scenario; the median is reported.")
	filter    = flag.String("scenario", "", "Only run scenarios whose name contains this text.")
	valueSize = flag.Int("value_bytes", 256, "Record value size.")
	httpPort  = flag.Int("wks_http_port", 18080, "Port for the WKS health and metrics server.")
	grpcPort  = flag.Int("wks_grpc_port", 18090, "Port for the WKS gRPC server.")
)

type scenario struct {
	name      string
	transport string
	batch     int           // records per call; 1 uses parallel mode
	workers   int           // batch mode always runs 10
	handler   time.Duration // simulated work per call
	records   int
	rate      int // records per second; 0 loads the topic first and drains it
}

var scenarios = []scenario{
	{name: "drain, batches of 100", transport: "http", batch: 100, workers: 10, records: 300000},
	{name: "drain, batches of 100", transport: "grpc", batch: 100, workers: 10, records: 300000},
	{name: "drain, one record per call", transport: "http", batch: 1, workers: 10, records: 20000},
	{name: "drain, one record per call", transport: "grpc", batch: 1, workers: 10, records: 20000},
	{name: "drain, one record per call, 20 ms handler", transport: "http", batch: 1, workers: 10, handler: 20 * time.Millisecond, records: 2000},
	{name: "steady 200/s, one record per call", transport: "http", batch: 1, workers: 10, records: 2000, rate: 200},
	{name: "steady 200/s, one record per call", transport: "grpc", batch: 1, workers: 10, records: 2000, rate: 200},
}

type result struct {
	perSecond     float64
	p50, p95, p99 time.Duration // produce to handler; steady scenarios only
	cpuPer1000    time.Duration
	maxRSSMiB     float64
}

// sink is the handler's view of a run. It counts distinct records, so replays
// cannot make a run look finished early.
type sink struct {
	mu          sync.Mutex
	want        int
	seen        map[[2]int64]struct{}
	latencies   []time.Duration
	first, last time.Time
	done        chan struct{}
}

func (s *sink) receive(partition int32, offset int64, value []byte, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := [2]int64{int64(partition), offset}
	if _, dup := s.seen[key]; dup {
		return
	}
	if len(s.seen) == 0 {
		s.first = now
	}
	s.seen[key] = struct{}{}
	s.last = now
	if len(value) >= 8 {
		s.latencies = append(s.latencies, now.Sub(time.Unix(0, int64(binary.BigEndian.Uint64(value)))))
	}
	if len(s.seen) == s.want {
		close(s.done)
	}
}

func (s *sink) serveHTTP(work time.Duration) http.HandlerFunc {
	type message struct {
		Partition int32  `json:"partition"`
		Offset    int64  `json:"offset,string"`
		Value     []byte `json:"value"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		var req struct {
			Messages []message `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, m := range req.Messages {
			s.receive(m.Partition, m.Offset, m.Value, now)
		}
		time.Sleep(work)
		_, _ = io.WriteString(w, `{"messages":[`+strings.TrimSuffix(strings.Repeat(`{"status":2},`, len(req.Messages)), ",")+`]}`)
	}
}

func (s *sink) grpcService(work time.Duration) *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "wolvekafka.handler.v1.HandlerService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Handle",
			Handler: func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				now := time.Now()
				req := &model_pb.LambdaRequest{}
				if err := decode(req); err != nil {
					return nil, err
				}
				resp := &model_pb.LambdaResponse{}
				for _, m := range req.GetMessages() {
					s.receive(m.GetPartition(), m.GetOffset(), m.GetValue(), now)
					resp.Messages = append(resp.Messages, &model_pb.ResponseMessage{Status: model_pb.ResponseStatus_STATUS_SUCCESS})
				}
				time.Sleep(work)
				return resp, nil
			},
		}},
	}
}

func main() {
	log.SetFlags(0)
	flag.Parse()
	if *wksBinary == "" || *repeat < 1 || *valueSize < 8 {
		log.Fatal("--wks is required, --repeat must be at least 1, and --value_bytes at least 8")
	}
	dir, err := os.MkdirTemp("", "wks-bench-")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("WKS logs and configuration: %s", dir)
	fmt.Printf("%s/%s, %d CPUs, %d-byte values, %d partitions, median of %d\n\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), *valueSize, partitions, *repeat)
	fmt.Println("| Scenario | Handler | Records/s | p50 | p95 | p99 | WKS CPU per 1,000 records | WKS peak memory |")
	fmt.Println("| --- | --- | --- | --- | --- | --- | --- | --- |")
	for i, sc := range scenarios {
		if !strings.Contains(sc.name+" "+sc.transport, *filter) {
			continue
		}
		var runs []result
		for n := 0; n < *repeat; n++ {
			r, err := run(sc, filepath.Join(dir, fmt.Sprintf("%d-%d", i, n)))
			if err != nil {
				log.Fatalf("%s over %s: %v (logs in %s)", sc.name, sc.transport, err, dir)
			}
			runs = append(runs, r)
		}
		r := median(runs)
		p50, p95, p99 := "–", "–", "–"
		if sc.rate > 0 {
			p50, p95, p99 = ms(r.p50), ms(r.p95), ms(r.p99)
		}
		fmt.Printf("| %s | %s | %.0f | %s | %s | %s | %s | %.0f MiB |\n", sc.name, sc.transport, r.perSecond, p50, p95, p99, ms(r.cpuPer1000), r.maxRSSMiB)
	}
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1f ms", float64(d.Microseconds())/1000) }

func median(runs []result) result {
	pick := func(field func(result) float64) float64 {
		values := make([]float64, len(runs))
		for i, r := range runs {
			values[i] = field(r)
		}
		sort.Float64s(values)
		return values[len(values)/2]
	}
	return result{
		perSecond:  pick(func(r result) float64 { return r.perSecond }),
		p50:        time.Duration(pick(func(r result) float64 { return float64(r.p50) })),
		p95:        time.Duration(pick(func(r result) float64 { return float64(r.p95) })),
		p99:        time.Duration(pick(func(r result) float64 { return float64(r.p99) })),
		cpuPer1000: time.Duration(pick(func(r result) float64 { return float64(r.cpuPer1000) })),
		maxRSSMiB:  pick(func(r result) float64 { return r.maxRSSMiB }),
	}
}

func run(sc scenario, dir string) (result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return result{}, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(*bootstrap), kgo.RecordPartitioner(kgo.RoundRobinPartitioner()), kgo.ProducerLinger(0))
	if err != nil {
		return result{}, err
	}
	defer client.Close()
	topic := fmt.Sprintf("bench-%d", time.Now().UnixNano())
	admin := kadm.NewClient(client)
	created, err := admin.CreateTopics(ctx, partitions, 1, nil, topic)
	if err == nil {
		err = created.Error()
	}
	if err != nil {
		return result{}, err
	}
	defer func() { _, _ = admin.DeleteTopics(context.Background(), topic) }()

	s := &sink{want: sc.records, seen: make(map[[2]int64]struct{}, sc.records), done: make(chan struct{})}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return result{}, err
	}
	target := sc.transport + "://" + lis.Addr().String()
	if sc.transport == "grpc" {
		srv := grpc.NewServer(grpc.MaxRecvMsgSize(64 << 20))
		srv.RegisterService(s.grpcService(sc.handler), nil)
		go func() { _ = srv.Serve(lis) }()
		defer srv.Stop()
	} else {
		target += "/"
		srv := &http.Server{Handler: s.serveHTTP(sc.handler)}
		go func() { _ = srv.Serve(lis) }()
		defer srv.Close()
	}

	if sc.rate == 0 {
		if err := produce(ctx, client, topic, sc.records, 0); err != nil {
			return result{}, err
		}
	}
	wks, err := startWKS(ctx, sc, dir, topic, target)
	if err != nil {
		return result{}, err
	}
	defer func() { _ = wks.Process.Kill() }()
	if sc.rate > 0 {
		if err := waitReady(ctx); err != nil {
			return result{}, err
		}
		if err := produce(ctx, client, topic, sc.records, sc.rate); err != nil {
			return result{}, err
		}
	}
	select {
	case <-s.done:
	case <-ctx.Done():
		return result{}, fmt.Errorf("handler received %d of %d records before the timeout", len(s.seen), sc.records)
	}
	// SIGTERM drains, so the CPU total includes the final commits.
	_ = wks.Process.Signal(syscall.SIGTERM)
	if err := wks.Wait(); err != nil {
		return result{}, fmt.Errorf("WKS exited with an error: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	sort.Slice(s.latencies, func(i, j int) bool { return s.latencies[i] < s.latencies[j] })
	at := func(q float64) time.Duration { return s.latencies[int(q*float64(len(s.latencies)-1))] }
	state := wks.ProcessState
	rss := float64(state.SysUsage().(*syscall.Rusage).Maxrss)
	if runtime.GOOS != "darwin" { // Linux reports KiB, macOS bytes.
		rss *= 1024
	}
	return result{
		perSecond: float64(sc.records) / s.last.Sub(s.first).Seconds(),
		p50:       at(0.50), p95: at(0.95), p99: at(0.99),
		cpuPer1000: (state.UserTime() + state.SystemTime()) * 1000 / time.Duration(sc.records),
		maxRSSMiB:  rss / (1 << 20),
	}, nil
}

func produce(ctx context.Context, client *kgo.Client, topic string, records, rate int) error {
	var mu sync.Mutex
	var failed error
	start := time.Now()
	for i := 0; i < records; i++ {
		if rate > 0 {
			time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / time.Duration(rate))))
		}
		value := make([]byte, *valueSize)
		binary.BigEndian.PutUint64(value, uint64(time.Now().UnixNano()))
		client.Produce(ctx, &kgo.Record{Topic: topic, Value: value}, func(_ *kgo.Record, err error) {
			if err != nil {
				mu.Lock()
				failed = errors.Join(failed, err)
				mu.Unlock()
			}
		})
	}
	if err := client.Flush(ctx); err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	return failed
}

func startWKS(ctx context.Context, sc scenario, dir, topic, target string) (*exec.Cmd, error) {
	consumer := map[string]any{"group_id": topic, "topics": []string{topic}, "lambdas": []map[string]any{{"url": target}}}
	if sc.batch > 1 {
		consumer["batch"] = map[string]any{"max_messages": sc.batch}
	} else {
		consumer["parallel"] = map[string]any{"parallelism": sc.workers}
	}
	config, err := json.Marshal(map[string]any{
		"cluster":   map[string]any{"bootstrap_servers": []string{*bootstrap}},
		"consumers": []any{consumer},
	})
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, config, 0o600); err != nil {
		return nil, err
	}
	logs, err := os.Create(filepath.Join(dir, "wks.log"))
	if err != nil {
		return nil, err
	}
	defer logs.Close()
	cmd := exec.CommandContext(ctx, *wksBinary, "--config_path="+path,
		fmt.Sprintf("--http_port=%d", *httpPort), fmt.Sprintf("--grpc_port=%d", *grpcPort))
	cmd.Env = append(os.Environ(), "OTEL_TRACES_EXPORTER=none")
	cmd.Stdout, cmd.Stderr = logs, logs
	return cmd, cmd.Start()
}

func waitReady(ctx context.Context) error {
	for {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/ready", *httpPort))
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				// Let the group settle after the last worker joined.
				time.Sleep(2 * time.Second)
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("WKS did not become ready: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
