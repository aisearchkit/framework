// Command transportstress runs an isolated, repeatable HTTP transport resource
// and latency workload. Run it once per backend and connection population; the
// scripts/transport-stress.sh wrapper does this automatically.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/valyala/fasthttp"
)

type config struct {
	backend               string
	connections           []int
	hold                  time.Duration
	churn                 int
	requests              int
	concurrency           int
	uploadSize            int
	uploadRounds          int
	tls                   bool
	heapProfile           string
	traceProfile          string
	serverOnly            bool
	uploadOnly            bool
	latencyOnly           bool
	listenAddr            string
	clientURL             string
	cpuProfile            string
	mixedDuration         time.Duration
	mixedReaders          int
	mixedUploaders        int
	slowClients           int
	mixedPipelinedReaders int
	pipelineDepth         int
	schedulerLoad         int
}

type snapshot struct {
	Backend        string  `json:"backend"`
	Connections    int     `json:"connections"`
	Goroutines     int     `json:"goroutines"`
	HeapAlloc      uint64  `json:"heap_alloc_bytes"`
	HeapSys        uint64  `json:"heap_sys_bytes"`
	RSS            uint64  `json:"rss_bytes"`
	OpenFDs        int     `json:"open_fds"`
	IdleMiBPerConn float64 `json:"heap_mib_per_connection_including_client"`
	HeapDelta      int64   `json:"heap_delta_bytes"`
	RSSDelta       int64   `json:"rss_delta_bytes"`
	GoroutineDelta int     `json:"goroutine_delta"`
	OpenFDDelta    int     `json:"open_fd_delta"`
}

type remoteProcessMetrics struct {
	HeapAlloc  uint64 `json:"heap_alloc_bytes"`
	HeapSys    uint64 `json:"heap_sys_bytes"`
	RSS        uint64 `json:"rss_bytes"`
	Goroutines int    `json:"goroutines"`
	OpenFDs    int    `json:"open_fds"`
}

type latencyResult struct {
	Requests                int     `json:"requests"`
	Attempted               int     `json:"attempted"`
	WarmupRequests          int     `json:"warmup_requests"`
	Duration                float64 `json:"duration_seconds"`
	RPS                     float64 `json:"requests_per_second"`
	P50US                   int64   `json:"p50_us"`
	P95US                   int64   `json:"p95_us"`
	P99US                   int64   `json:"p99_us"`
	Errors                  int64   `json:"errors"`
	ErrorSample             string  `json:"error_sample,omitempty"`
	ServerStartP50US        int64   `json:"server_start_p50_us,omitempty"`
	ServerStartP95US        int64   `json:"server_start_p95_us,omitempty"`
	ServerStartP99US        int64   `json:"server_start_p99_us,omitempty"`
	ServerResidualP50US     int64   `json:"server_residual_p50_us,omitempty"`
	ServerResidualP95US     int64   `json:"server_residual_p95_us,omitempty"`
	ServerResidualP99US     int64   `json:"server_residual_p99_us,omitempty"`
	ClientWriteP50US        int64   `json:"client_write_p50_us,omitempty"`
	ClientWriteP95US        int64   `json:"client_write_p95_us,omitempty"`
	ClientWriteP99US        int64   `json:"client_write_p99_us,omitempty"`
	WriteToFirstByteP50US   int64   `json:"write_to_first_byte_p50_us,omitempty"`
	WriteToFirstByteP95US   int64   `json:"write_to_first_byte_p95_us,omitempty"`
	WriteToFirstByteP99US   int64   `json:"write_to_first_byte_p99_us,omitempty"`
	WriteToHandlerP50US     int64   `json:"write_to_handler_p50_us,omitempty"`
	WriteToHandlerP95US     int64   `json:"write_to_handler_p95_us,omitempty"`
	WriteToHandlerP99US     int64   `json:"write_to_handler_p99_us,omitempty"`
	HandlerToFirstByteP50US int64   `json:"handler_to_first_byte_p50_us,omitempty"`
	HandlerToFirstByteP95US int64   `json:"handler_to_first_byte_p95_us,omitempty"`
	HandlerToFirstByteP99US int64   `json:"handler_to_first_byte_p99_us,omitempty"`
	FirstByteP50US          int64   `json:"first_byte_p50_us,omitempty"`
	FirstByteP95US          int64   `json:"first_byte_p95_us,omitempty"`
	FirstByteP99US          int64   `json:"first_byte_p99_us,omitempty"`
	AfterFirstByteP50US     int64   `json:"after_first_byte_p50_us,omitempty"`
	AfterFirstByteP95US     int64   `json:"after_first_byte_p95_us,omitempty"`
	AfterFirstByteP99US     int64   `json:"after_first_byte_p99_us,omitempty"`
	KernelRXToUserP50US     int64   `json:"kernel_rx_to_user_p50_us,omitempty"`
	KernelRXToUserP95US     int64   `json:"kernel_rx_to_user_p95_us,omitempty"`
	KernelRXToUserP99US     int64   `json:"kernel_rx_to_user_p99_us,omitempty"`
}

type report struct {
	Backend              string        `json:"backend"`
	GoVersion            string        `json:"go_version"`
	GOOS                 string        `json:"goos"`
	GOARCH               string        `json:"goarch"`
	NumCPU               int           `json:"num_cpu"`
	GOMAXPROCS           int           `json:"gomaxprocs"`
	CPUModel             string        `json:"cpu_model"`
	UploadSizeBytes      int           `json:"upload_size_bytes"`
	BufferedUploadRounds int           `json:"buffered_upload_rounds"`
	EpollWorkers         int           `json:"epoll_workers,omitempty"`
	EpollWorkerIO        bool          `json:"epoll_worker_io"`
	EpollWorkerPoller    bool          `json:"epoll_worker_poller"`
	TLS                  bool          `json:"tls"`
	Idle                 []snapshot    `json:"idle_snapshots"`
	HoldSeconds          float64       `json:"hold_seconds"`
	ChurnCycles          int           `json:"churn_cycles"`
	ChurnDuration        float64       `json:"churn_duration_seconds"`
	Latency              latencyResult `json:"latency"`
	TLSLatency           latencyResult `json:"tls_latency"`
	Streaming            latencyResult `json:"concurrent_streaming_upload"`
	BufferedUpload       latencyResult `json:"buffered_upload"`
	TLSStreaming         latencyResult `json:"tls_concurrent_streaming_upload"`
	MixedRead            latencyResult `json:"mixed_read"`
	MixedUpload          latencyResult `json:"mixed_upload"`
	MixedPipeline        latencyResult `json:"mixed_pipeline"`
	SlowClients          int           `json:"slow_clients"`
	MixedDurationSeconds float64       `json:"mixed_duration_seconds"`
	Notes                []string      `json:"notes"`
}

func main() {
	var cfg config
	var sizes string
	flag.StringVar(&cfg.backend, "backend", "standard", "standard or reactor")
	flag.StringVar(&sizes, "connections", "512,1024,4096", "comma-separated idle connection counts")
	flag.DurationVar(&cfg.hold, "hold", 30*time.Second, "how long to keep all idle connections open")
	flag.IntVar(&cfg.churn, "churn", 5000, "sequential connection create/request/close cycles")
	flag.IntVar(&cfg.requests, "requests", 10000, "latency workload request count")
	flag.IntVar(&cfg.concurrency, "concurrency", 64, "concurrent request/upload clients")
	flag.IntVar(&cfg.uploadSize, "upload-size", 1<<20, "streaming upload bytes per request")
	flag.IntVar(&cfg.uploadRounds, "upload-rounds", 100, "buffered upload requests per concurrent client connection")
	flag.BoolVar(&cfg.tls, "tls", true, "also run the request workload over TLS")
	flag.StringVar(&cfg.heapProfile, "heap-profile", "", "write a heap profile after the idle-connection snapshot")
	flag.StringVar(&cfg.traceProfile, "trace-profile", "", "write a Go execution trace with Reactor request phase regions")
	flag.BoolVar(&cfg.serverOnly, "server-only", false, "run only the HTTP server until SIGINT/SIGTERM")
	flag.BoolVar(&cfg.uploadOnly, "upload-only", false, "run only buffered uploads after establishing the idle connection population")
	flag.BoolVar(&cfg.latencyOnly, "latency-only", false, "run only the small-request latency phase after establishing and holding idle connections")
	flag.StringVar(&cfg.listenAddr, "listen", "127.0.0.1:0", "server-only listen address")
	flag.StringVar(&cfg.clientURL, "client-url", "", "run the workload against an already-running external server")
	flag.DurationVar(&cfg.mixedDuration, "mixed-duration", 0, "run concurrent mixed read/upload/slow-client workload for this duration")
	flag.IntVar(&cfg.mixedReaders, "mixed-readers", 64, "concurrent small-response workers in mixed mode")
	flag.IntVar(&cfg.mixedUploaders, "mixed-uploaders", 16, "concurrent upload workers in mixed mode")
	flag.IntVar(&cfg.slowClients, "slow-clients", 256, "slow partial-header TCP clients held during mixed mode")
	flag.IntVar(&cfg.mixedPipelinedReaders, "mixed-pipelined-readers", 16, "HTTP/1.1 pipelined reader connections in mixed mode")
	flag.IntVar(&cfg.pipelineDepth, "pipeline-depth", 32, "requests sent per HTTP/1.1 pipeline batch")
	flag.IntVar(&cfg.schedulerLoad, "scheduler-load", 0, "CPU-bound client goroutines to run during the latency phase (diagnostic only)")
	flag.StringVar(&cfg.cpuProfile, "cpu-profile", "", "CPU profile path: server-only configures it; upload-only client starts/stops the server profile around measured uploads")
	flag.Parse()
	for _, raw := range strings.Split(sizes, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n < 1 {
			fatalf("invalid connection count %q", raw)
		}
		cfg.connections = append(cfg.connections, n)
	}
	if cfg.backend != "standard" && cfg.backend != "reactor" {
		fatalf("backend must be standard or reactor")
	}
	if cfg.serverOnly && cfg.clientURL != "" {
		fatalf("-server-only and -client-url cannot be used together")
	}
	if cfg.serverOnly {
		if err := serveOnly(cfg); err != nil {
			fatalf("server: %v", err)
		}
		return
	}
	var traceFile *os.File
	if cfg.traceProfile != "" {
		var err error
		traceFile, err = os.Create(cfg.traceProfile)
		if err != nil {
			fatalf("create trace profile: %v", err)
		}
		if err := trace.Start(traceFile); err != nil {
			fatalf("start runtime trace: %v", err)
		}
		defer func() { trace.Stop(); _ = traceFile.Close() }()
	}
	if cfg.clientURL != "" {
		r, err := runExternal(cfg, cfg.clientURL)
		if err != nil {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			_ = enc.Encode(r)
			fatalf("external workload: %v", err)
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(r); err != nil {
			fatalf("encode report: %v", err)
		}
		return
	}
	if cfg.concurrency < 1 || cfg.requests < 1 || cfg.churn < 0 || cfg.uploadSize < 1 || cfg.uploadRounds < 1 {
		fatalf("invalid workload parameters")
	}
	if cfg.mixedDuration < 0 || cfg.mixedReaders < 1 || cfg.mixedUploaders < 1 || cfg.slowClients < 0 || cfg.mixedPipelinedReaders < 0 || cfg.pipelineDepth < 1 {
		fatalf("invalid mixed workload parameters")
	}

	r, err := run(cfg)
	if err != nil {
		// Preserve partial measurements even when a workload fails. The CI
		// aggregator can then distinguish a failed sample from a missing run.
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
		fatalf("%v", err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		fatalf("encode report: %v", err)
	}
}

var transportProfileMu sync.Mutex
var transportProfilePath string
var transportProfileFile *os.File
var transportProfileActive bool

func startTransportCPUProfile() error {
	transportProfileMu.Lock()
	defer transportProfileMu.Unlock()
	if transportProfilePath == "" {
		return fmt.Errorf("CPU profile path is not configured")
	}
	if transportProfileActive {
		return nil
	}
	f, err := os.Create(transportProfilePath)
	if err != nil {
		return err
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		_ = f.Close()
		return err
	}
	transportProfileFile, transportProfileActive = f, true
	return nil
}
func stopTransportCPUProfile() error {
	transportProfileMu.Lock()
	defer transportProfileMu.Unlock()
	if !transportProfileActive {
		return nil
	}
	pprof.StopCPUProfile()
	err := transportProfileFile.Close()
	transportProfileFile, transportProfileActive = nil, false
	return err
}

type standardReadStats struct {
	calls      atomic.Uint64
	bytes      atomic.Uint64
	readNs     atomic.Uint64
	writes     atomic.Uint64
	writeBytes atomic.Uint64
	writeNs    atomic.Uint64
	buckets    [7]atomic.Uint64
}

type countingListener struct {
	net.Listener
	stats *standardReadStats
}
type countingConn struct {
	net.Conn
	stats *standardReadStats
}

func (l countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return countingConn{Conn: c, stats: l.stats}, nil
}
func (c countingConn) Read(p []byte) (int, error) {
	started := time.Now()
	n, err := c.Conn.Read(p)
	c.stats.readNs.Add(uint64(time.Since(started)))
	c.stats.calls.Add(1)
	c.stats.bytes.Add(uint64(n))
	b := 6
	switch {
	case n == 0:
		b = 0
	case n <= 1<<10:
		b = 1
	case n <= 4<<10:
		b = 2
	case n <= 8<<10:
		b = 3
	case n <= 16<<10:
		b = 4
	case n <= 32<<10:
		b = 5
	default:
		b = 6
	}
	c.stats.buckets[b].Add(1)
	return n, err
}
func (c countingConn) Write(p []byte) (int, error) {
	started := time.Now()
	n, err := c.Conn.Write(p)
	c.stats.writeNs.Add(uint64(time.Since(started)))
	c.stats.writes.Add(1)
	c.stats.writeBytes.Add(uint64(n))
	return n, err
}
func (s *standardReadStats) report() {
	fmt.Fprintf(os.Stderr, "standard-netconn-read calls=%d bytes=%d elapsed_ns=%d size_zero=%d size_le_1k=%d size_le_4k=%d size_le_8k=%d size_le_16k=%d size_le_32k=%d size_gt_32k=%d\n", s.calls.Load(), s.bytes.Load(), s.readNs.Load(), s.buckets[0].Load(), s.buckets[1].Load(), s.buckets[2].Load(), s.buckets[3].Load(), s.buckets[4].Load(), s.buckets[5].Load(), s.buckets[6].Load())
	fmt.Fprintf(os.Stderr, "standard-netconn-write calls=%d bytes=%d elapsed_ns=%d\n", s.writes.Load(), s.writeBytes.Load(), s.writeNs.Load())
}

func serveOnly(cfg config) error {
	var traceFile *os.File
	if cfg.traceProfile != "" {
		var err error
		traceFile, err = os.Create(cfg.traceProfile)
		if err != nil {
			return fmt.Errorf("create trace profile: %w", err)
		}
		if err := trace.Start(traceFile); err != nil {
			_ = traceFile.Close()
			return fmt.Errorf("start runtime trace: %w", err)
		}
	}
	if traceFile != nil {
		defer func() { trace.Stop(); _ = traceFile.Close() }()
	}
	if cfg.cpuProfile != "" {
		transportProfileMu.Lock()
		transportProfilePath = cfg.cpuProfile
		transportProfileMu.Unlock()
		defer func() { _ = stopTransportCPUProfile() }()
	}
	addr, stop, err := startServerOn(cfg.backend, cfg.listenAddr, false, false)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "READY %s\n", addr)
	sigCtx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	<-sigCtx.Done()
	stop()
	return nil
}

func reportedServerGOMAXPROCS() int {
	if value, err := strconv.Atoi(os.Getenv("FRAMEWORK_EPOLL_SERVER_GOMAXPROCS")); err == nil && value > 0 {
		return value
	}
	return runtime.GOMAXPROCS(0)
}

func runExternal(cfg config, rawURL string) (report, error) {
	var out report
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" || u.Scheme != "http" {
		return out, fmt.Errorf("client-url must be an http URL with a host")
	}
	addr := u.Host
	if u.Path != "" && u.Path != "/" {
		return out, fmt.Errorf("client-url path must be empty or /")
	}
	out.Backend, out.TLS = cfg.backend, false
	out.GoVersion, out.GOOS, out.GOARCH = runtime.Version(), runtime.GOOS, runtime.GOARCH
	out.NumCPU, out.GOMAXPROCS, out.CPUModel = runtime.NumCPU(), runtime.GOMAXPROCS(0), readCPUModel()
	out.UploadSizeBytes = cfg.uploadSize
	out.BufferedUploadRounds = cfg.uploadRounds
	out.HoldSeconds = cfg.hold.Seconds()
	if cfg.backend == "reactor" {
		out.EpollWorkers = runtime.GOMAXPROCS(0)
		if configured := os.Getenv("FRAMEWORK_EPOLL_WORKERS"); configured != "" {
			if parsed, parseErr := strconv.Atoi(configured); parseErr == nil && parsed > 0 {
				out.EpollWorkers = parsed
			}
		} else if out.EpollWorkers > 4 {
			out.EpollWorkers = 4
		}
		out.EpollWorkerIO = os.Getenv("FRAMEWORK_EPOLL_WORKER_IO") == "1"
		out.EpollWorkerPoller = os.Getenv("FRAMEWORK_EPOLL_WORKER_POLLER") == "1"
		if configured := os.Getenv("FRAMEWORK_EPOLL_WORKERS"); configured != "" {
			if value, parseErr := strconv.Atoi(configured); parseErr == nil && value > 0 && value <= 4096 {
				out.EpollWorkers = value
			}
		}
	}
	out.Notes = []string{
		"Client and server run in separate OS processes. Server heap/RSS/goroutine/fd snapshots are queried from the server metrics endpoint while the client holds idle connections.",
		"Latency and buffered-upload phases use reusable HTTP/1.1 connections and are measured by the independent client process.",
		"Streaming upload and TLS are excluded from this native Reactor comparison; those modes intentionally use Standard fallback.",
	}
	if cfg.schedulerLoad > 0 {
		out.Notes = append(out.Notes, fmt.Sprintf("Client-side scheduler diagnostic ran %d CPU-bound goroutines at GOMAXPROCS=%d; this is an intentional contention probe, not a production setting.", cfg.schedulerLoad, runtime.GOMAXPROCS(0)))
	}
	phase := func(name string, args ...any) {
		fmt.Fprintf(os.Stderr, "transportstress backend=%s phase=%s", cfg.backend, name)
		if len(args) > 0 {
			fmt.Fprintf(os.Stderr, " details=%v", args)
		}
		fmt.Fprintln(os.Stderr)
	}
	phase("idle-connections-start", cfg.connections)
	var heldConns []net.Conn
	defer func() { closeAll(heldConns) }()
	for _, n := range cfg.connections {
		closeAll(heldConns)
		heldConns = nil
		base, err := fetchRemoteMetrics(addr)
		if err != nil {
			return out, fmt.Errorf("read server baseline metrics: %w", err)
		}
		conns := make([]net.Conn, 0, n)
		readers := make([]*bufio.Reader, 0, n)
		for i := 0; i < n; i++ {
			c, dialErr := net.DialTimeout("tcp", addr, 30*time.Second)
			if dialErr != nil {
				closeAll(conns)
				return out, fmt.Errorf("dial idle connection %d/%d: %w", i+1, n, dialErr)
			}
			_ = c.SetDeadline(time.Now().Add(60 * time.Second))
			rd := bufio.NewReader(c)
			if reqErr := request204(c, rd); reqErr != nil {
				_ = c.Close()
				closeAll(conns)
				return out, fmt.Errorf("warm idle connection %d/%d: %w", i+1, n, reqErr)
			}
			conns, readers = append(conns, c), append(readers, rd)
		}
		phase("idle-connections-established", n)
		time.Sleep(250 * time.Millisecond)
		remote, err := fetchRemoteMetrics(addr)
		if err != nil {
			closeAll(conns)
			return out, fmt.Errorf("read server idle metrics: %w", err)
		}
		snap := snapshot{Backend: cfg.backend, Connections: n, HeapAlloc: remote.HeapAlloc, HeapSys: remote.HeapSys, RSS: remote.RSS, Goroutines: remote.Goroutines, OpenFDs: remote.OpenFDs}
		snap.HeapDelta = int64(remote.HeapAlloc) - int64(base.HeapAlloc)
		snap.RSSDelta = int64(remote.RSS) - int64(base.RSS)
		snap.GoroutineDelta = remote.Goroutines - base.Goroutines
		snap.OpenFDDelta = remote.OpenFDs - base.OpenFDs
		if snap.HeapDelta > 0 {
			snap.IdleMiBPerConn = float64(snap.HeapDelta) / float64(n) / (1 << 20)
		}
		out.Idle = append(out.Idle, snap)
		if cfg.hold > 0 {
			time.Sleep(cfg.hold)
		}
		for i := range conns {
			if reqErr := request204(conns[i], readers[i]); reqErr != nil {
				closeAll(conns)
				return out, fmt.Errorf("reuse idle connection %d: %w", i, reqErr)
			}
		}
		// Keep the measured idle sockets open during churn, request and upload
		// phases so the active workload is evaluated at the requested total
		// connection count, not only in a separate idle-memory phase.
		heldConns = conns
	}
	phase("idle-connections-complete")
	if cfg.latencyOnly {
		stopSchedulerLoad := startSchedulerLoad(cfg.schedulerLoad)
		defer stopSchedulerLoad()
		if cfg.schedulerLoad > 0 {
			phase("scheduler-load-start", cfg.schedulerLoad, runtime.GOMAXPROCS(0))
		}
		if trace.IsEnabled() {
			trace.Log(context.Background(), "transportstress.phase", "latency-start")
		}
		if cfg.cpuProfile != "" {
			if err := controlRemoteCPUProfile(addr, "start"); err != nil {
				return out, fmt.Errorf("start server CPU profile: %w", err)
			}
		}
		if trace.IsEnabled() {
			if err := markRemoteTrace(addr, "latency-start"); err != nil {
				return out, err
			}
		}
		phase("latency-start", cfg.requests, cfg.concurrency)
		out.Latency = runLatency(addr, false, cfg.requests, cfg.concurrency)
		if cfg.cpuProfile != "" {
			if err := controlRemoteCPUProfile(addr, "stop"); err != nil {
				return out, fmt.Errorf("stop server CPU profile: %w", err)
			}
		}
		if trace.IsEnabled() {
			if err := markRemoteTrace(addr, "latency-complete"); err != nil {
				return out, err
			}
		}
		phase("latency-complete", out.Latency.RPS, out.Latency.Errors)
		if trace.IsEnabled() {
			trace.Log(context.Background(), "transportstress.phase", "latency-complete")
		}
		closeAll(heldConns)
		heldConns = nil
		return out, nil
	}
	if cfg.uploadOnly {
		phase("isolated-buffered-upload-start", cfg.uploadSize, cfg.concurrency, cfg.uploadRounds)
		if cfg.cpuProfile != "" {
			if err := controlRemoteCPUProfile(addr, "start"); err != nil {
				return out, fmt.Errorf("start server CPU profile: %w", err)
			}
		}
		out.BufferedUpload = runBufferedUploadAt(cfg, addr)
		if cfg.cpuProfile != "" {
			if err := controlRemoteCPUProfile(addr, "stop"); err != nil {
				return out, fmt.Errorf("stop server CPU profile: %w", err)
			}
		}
		phase("isolated-buffered-upload-complete", out.BufferedUpload.RPS, out.BufferedUpload.Errors)
		if out.BufferedUpload.Errors != 0 {
			return out, fmt.Errorf("isolated buffered upload errors: %d (%s)", out.BufferedUpload.Errors, out.BufferedUpload.ErrorSample)
		}
		closeAll(heldConns)
		heldConns = nil
		out.Notes = append(out.Notes, "Upload-only mode keeps the configured idle connection population open and runs no churn or small-request latency phase.")
		phase("complete")
		return out, nil
	}
	if cfg.mixedDuration > 0 {
		phase("mixed-workload-start", cfg.mixedDuration, cfg.mixedReaders, cfg.mixedUploaders, cfg.slowClients)
		out.MixedRead, out.MixedUpload, out.MixedPipeline, err = runMixedWorkload(addr, cfg)
		out.SlowClients, out.MixedDurationSeconds = cfg.slowClients, cfg.mixedDuration.Seconds()
		out.Notes = append(out.Notes, "Mixed mode runs small-response, buffered-upload and pipelined HTTP/1.1 traffic concurrently while incomplete-header TCP clients remain connected.", "Mixed pipeline latency is measured from the batch write until each response is read; requests in a pipeline batch are sent together.")
		if err != nil {
			return out, err
		}
		phase("mixed-workload-complete", out.MixedRead.RPS, out.MixedUpload.RPS)
		closeAll(heldConns)
		heldConns = nil
		phase("complete")
		return out, nil
	}
	phase("connection-churn-start", cfg.churn)
	start := time.Now()
	for i := 0; i < cfg.churn; i++ {
		c, dialErr := net.DialTimeout("tcp", addr, 10*time.Second)
		if dialErr != nil {
			return out, fmt.Errorf("churn dial %d: %w", i, dialErr)
		}
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		if reqErr := request204(c, bufio.NewReader(c)); reqErr != nil {
			_ = c.Close()
			return out, fmt.Errorf("churn request %d: %w", i, reqErr)
		}
		if closeErr := c.Close(); closeErr != nil {
			return out, fmt.Errorf("churn close %d: %w", i, closeErr)
		}
	}
	out.ChurnCycles, out.ChurnDuration = cfg.churn, time.Since(start).Seconds()
	phase("connection-churn-complete", out.ChurnDuration)
	phase("latency-start", cfg.requests, cfg.concurrency)
	if cfg.cpuProfile != "" {
		if err := controlRemoteCPUProfile(addr, "start"); err != nil {
			return out, fmt.Errorf("start server CPU profile: %w", err)
		}
	}
	out.Latency = runLatency(addr, false, cfg.requests, cfg.concurrency)
	if cfg.cpuProfile != "" {
		if err := controlRemoteCPUProfile(addr, "stop"); err != nil {
			return out, fmt.Errorf("stop server CPU profile: %w", err)
		}
	}
	phase("latency-complete", out.Latency.RPS, out.Latency.Errors)
	phase("buffered-upload-start", cfg.uploadSize, cfg.concurrency)
	out.BufferedUpload = runBufferedUploadAt(cfg, addr)
	phase("buffered-upload-complete", out.BufferedUpload.RPS, out.BufferedUpload.Errors)
	if out.Latency.Errors != 0 || out.BufferedUpload.Errors != 0 {
		return out, fmt.Errorf("external workload errors: latency=%d (%s), buffered upload=%d (%s)", out.Latency.Errors, out.Latency.ErrorSample, out.BufferedUpload.Errors, out.BufferedUpload.ErrorSample)
	}
	closeAll(heldConns)
	heldConns = nil
	phase("complete")
	return out, nil
}

func runMixedWorkload(addr string, cfg config) (latencyResult, latencyResult, latencyResult, error) {
	deadline := time.Now().Add(cfg.mixedDuration)
	readTr := &http.Transport{MaxIdleConns: cfg.mixedReaders, MaxIdleConnsPerHost: cfg.mixedReaders, MaxConnsPerHost: cfg.mixedReaders}
	uploadTr := &http.Transport{MaxIdleConns: cfg.mixedUploaders, MaxIdleConnsPerHost: cfg.mixedUploaders, MaxConnsPerHost: cfg.mixedUploaders}
	readClient := &http.Client{Transport: readTr, Timeout: 5 * time.Second}
	uploadClient := &http.Client{Transport: uploadTr, Timeout: 10 * time.Second}
	defer readTr.CloseIdleConnections()
	defer uploadTr.CloseIdleConnections()
	if err := warmHTTPConnections(readClient, "http://"+addr+"/", cfg.mixedReaders); err != nil {
		return latencyResult{}, latencyResult{}, latencyResult{}, fmt.Errorf("mixed read warmup: %w", err)
	}
	if err := warmHTTPConnections(uploadClient, "http://"+addr+"/", cfg.mixedUploaders); err != nil {
		return latencyResult{}, latencyResult{}, latencyResult{}, fmt.Errorf("mixed upload warmup: %w", err)
	}
	slow := make([]net.Conn, 0, cfg.slowClients)
	for i := 0; i < cfg.slowClients; i++ {
		c, err := net.DialTimeout("tcp", addr, 3*time.Second)
		if err != nil {
			closeAll(slow)
			return latencyResult{}, latencyResult{}, latencyResult{}, fmt.Errorf("slow client %d: %w", i, err)
		}
		_ = c.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if _, err = io.WriteString(c, "GET / HTTP/1.1\r\nHost: localhost\r\nX-Slow: "); err != nil {
			_ = c.Close()
			closeAll(slow)
			return latencyResult{}, latencyResult{}, latencyResult{}, err
		}
		slow = append(slow, c)
	}
	defer closeAll(slow)
	var pipelineLat []int64
	var pipelineMu sync.Mutex
	var pipelineN, pipelineErrs atomic.Int64
	var pipelineWG sync.WaitGroup
	for i := 0; i < cfg.mixedPipelinedReaders; i++ {
		pipelineWG.Add(1)
		go func() {
			defer pipelineWG.Done()
			conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
			if err != nil {
				pipelineErrs.Add(1)
				return
			}
			defer conn.Close()
			reader := bufio.NewReader(conn)
			request := strings.Repeat("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n", cfg.pipelineDepth)
			for time.Now().Before(deadline) {
				start := time.Now()
				if _, err := io.WriteString(conn, request); err != nil {
					pipelineErrs.Add(1)
					return
				}
				for j := 0; j < cfg.pipelineDepth; j++ {
					if err := readHTTP204(reader); err != nil {
						pipelineErrs.Add(1)
						return
					}
					pipelineN.Add(1)
					pipelineMu.Lock()
					pipelineLat = append(pipelineLat, time.Since(start).Microseconds())
					pipelineMu.Unlock()
				}
			}
		}()
	}
	var readLat, uploadLat []int64
	var readN, uploadN, readErrs, uploadErrs atomic.Int64
	var mu sync.Mutex
	firstErr := ""
	setErr := func(err error) {
		mu.Lock()
		if firstErr == "" {
			firstErr = err.Error()
		}
		mu.Unlock()
	}
	var wg sync.WaitGroup
	for i := 0; i < cfg.mixedReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				start := time.Now()
				resp, err := readClient.Get("http://" + addr + "/")
				if err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != 204 {
						err = fmt.Errorf("read status %d", resp.StatusCode)
					}
				}
				d := time.Since(start).Microseconds()
				mu.Lock()
				readLat = append(readLat, d)
				mu.Unlock()
				if err != nil {
					readErrs.Add(1)
					setErr(err)
					continue
				}
				readN.Add(1)
			}
		}()
	}
	body := bytes.Repeat([]byte("u"), cfg.uploadSize)
	for i := 0; i < cfg.mixedUploaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				start := time.Now()
				req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/", bytes.NewReader(body))
				resp, err := uploadClient.Do(req)
				if err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != 204 {
						err = fmt.Errorf("upload status %d", resp.StatusCode)
					}
				}
				d := time.Since(start).Microseconds()
				mu.Lock()
				uploadLat = append(uploadLat, d)
				mu.Unlock()
				if err != nil {
					uploadErrs.Add(1)
					setErr(err)
					continue
				}
				uploadN.Add(1)
			}
		}()
	}
	wg.Wait()
	pipelineWG.Wait()
	elapsed := cfg.mixedDuration.Seconds()
	sort.Slice(readLat, func(i, j int) bool { return readLat[i] < readLat[j] })
	sort.Slice(uploadLat, func(i, j int) bool { return uploadLat[i] < uploadLat[j] })
	sort.Slice(pipelineLat, func(i, j int) bool { return pipelineLat[i] < pipelineLat[j] })
	read := latencyResult{Requests: int(readN.Load()), Attempted: len(readLat), Duration: elapsed, RPS: float64(readN.Load()) / elapsed, P50US: percentile(readLat, .50), P95US: percentile(readLat, .95), P99US: percentile(readLat, .99), Errors: readErrs.Load()}
	upload := latencyResult{Requests: int(uploadN.Load()), Attempted: len(uploadLat), Duration: elapsed, RPS: float64(uploadN.Load()) / elapsed, P50US: percentile(uploadLat, .50), P95US: percentile(uploadLat, .95), P99US: percentile(uploadLat, .99), Errors: uploadErrs.Load()}
	pipeline := latencyResult{Requests: int(pipelineN.Load()), Attempted: len(pipelineLat), Duration: elapsed, RPS: float64(pipelineN.Load()) / elapsed, P50US: percentile(pipelineLat, .50), P95US: percentile(pipelineLat, .95), P99US: percentile(pipelineLat, .99), Errors: pipelineErrs.Load()}
	if read.Errors+upload.Errors+pipeline.Errors > 0 {
		return read, upload, pipeline, fmt.Errorf("mixed workload errors: read=%d upload=%d pipeline=%d first=%s", read.Errors, upload.Errors, pipeline.Errors, firstErr)
	}
	return read, upload, pipeline, nil
}

func readHTTP204(r *bufio.Reader) error {
	status, err := r.ReadString('\n')
	if err != nil {
		return err
	}
	if !strings.Contains(status, " 204 ") {
		return fmt.Errorf("unexpected status %q", status)
	}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\r\n" {
			return nil
		}
	}
}

func controlRemoteCPUProfile(addr, action string) error {
	request, err := http.NewRequest(http.MethodPost, "http://"+addr+"/__transportstress/profile/"+action, nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("server profile control returned %s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

func markRemoteTrace(addr, name string) error {
	request, err := http.NewRequest(http.MethodPost, "http://"+addr+"/__transportstress/trace/mark?name="+url.QueryEscape(name), nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("trace marker returned %s", response.Status)
	}
	return nil
}

func fetchRemoteMetrics(addr string) (remoteProcessMetrics, error) {
	client := http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + addr + "/__transportstress/metrics")
	if err != nil {
		return remoteProcessMetrics{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return remoteProcessMetrics{}, fmt.Errorf("metrics status %d", resp.StatusCode)
	}
	var m remoteProcessMetrics
	err = json.NewDecoder(resp.Body).Decode(&m)
	return m, err
}

func run(cfg config) (report, error) {
	var out report
	phase := func(name string, args ...any) {
		fmt.Fprintf(os.Stderr, "transportstress backend=%s phase=%s", cfg.backend, name)
		if len(args) > 0 {
			fmt.Fprintf(os.Stderr, " details=%v", args)
		}
		fmt.Fprintln(os.Stderr)
	}
	out.Backend, out.TLS = cfg.backend, cfg.tls
	out.GoVersion, out.GOOS, out.GOARCH = runtime.Version(), runtime.GOOS, runtime.GOARCH
	out.NumCPU, out.GOMAXPROCS, out.CPUModel = runtime.NumCPU(), runtime.GOMAXPROCS(0), readCPUModel()
	out.UploadSizeBytes = cfg.uploadSize
	out.BufferedUploadRounds = cfg.uploadRounds
	out.HoldSeconds = cfg.hold.Seconds()
	if cfg.backend == "reactor" {
		// Keep report metadata aligned with Reactor's capped default worker pool.
		out.EpollWorkers = runtime.GOMAXPROCS(0)
		if out.EpollWorkers > 4 {
			out.EpollWorkers = 4
		}
		out.EpollWorkerIO = os.Getenv("FRAMEWORK_EPOLL_WORKER_IO") == "1"
		out.EpollWorkerPoller = os.Getenv("FRAMEWORK_EPOLL_WORKER_POLLER") == "1"
		if configured := os.Getenv("FRAMEWORK_EPOLL_WORKERS"); configured != "" {
			if value, parseErr := strconv.Atoi(configured); parseErr == nil && value > 0 && value <= 4096 {
				out.EpollWorkers = value
			}
		}
	}
	out.Notes = []string{
		"The stress harness runs its client and server in the same OS process; throughput and latency are end-to-end co-located measurements, not server-only capacity. Backend runs use separate fresh processes and the same client code.",
		"RSS, heap and goroutine measurements are process-wide and include this process's client workload; backend runs must be separate OS processes.",
		"Latency and upload phases warm one reusable HTTP/1.1 connection per client worker before the timed sample; connection setup/churn is measured separately.",
		"Idle heap metric is the post-GC heap delta from the process baseline divided by held connection count; it includes client-side socket bookkeeping.",
		"TLS listeners and StreamRequestBody workloads use Standard fallback when Reactor is selected; those results are correctness checks, not native Reactor performance comparisons.",
		"epoll_worker_io records whether worker-owned socket I/O is enabled; epoll_worker_poller records whether each worker owns an independent epoll instance.",
		"-trace-profile captures runtime scheduling plus named Reactor phase regions; Standard traces expose fasthttp internals without Reactor-specific regions.",
	}
	phase("idle-connections-start", cfg.connections)
	addr, shutdown, err := startServer(cfg.backend, false, false)
	if err != nil {
		return out, err
	}
	for _, n := range cfg.connections {
		base := takeSnapshot(cfg.backend, 0)
		conns := make([]net.Conn, 0, n)
		readers := make([]*bufio.Reader, 0, n)
		for i := 0; i < n; i++ {
			c, err := net.DialTimeout("tcp", addr, 30*time.Second)
			if err != nil {
				closeAll(conns)
				shutdown()
				return out, fmt.Errorf("dial idle connection %d/%d: %w", i+1, n, err)
			}
			_ = c.SetDeadline(time.Now().Add(60 * time.Second))
			rd := bufio.NewReader(c)
			if err := request204(c, rd); err != nil {
				_ = c.Close()
				closeAll(conns)
				shutdown()
				return out, fmt.Errorf("warm idle connection %d/%d: %w", i+1, n, err)
			}
			conns, readers = append(conns, c), append(readers, rd)
		}
		phase("idle-connections-established", n)
		// Allow connection workers and allocator activity to settle before sampling.
		time.Sleep(250 * time.Millisecond)
		if cfg.heapProfile != "" && n == cfg.connections[len(cfg.connections)-1] {
			runtime.GC()
			if err := writeHeapProfile(cfg.heapProfile); err != nil {
				closeAll(conns)
				shutdown()
				return out, fmt.Errorf("write heap profile: %w", err)
			}
		}
		current := takeSnapshot(cfg.backend, n)
		current.HeapDelta = int64(current.HeapAlloc) - int64(base.HeapAlloc)
		current.RSSDelta = int64(current.RSS) - int64(base.RSS)
		current.GoroutineDelta = current.Goroutines - base.Goroutines
		current.OpenFDDelta = current.OpenFDs - base.OpenFDs
		if current.HeapDelta > 0 {
			current.IdleMiBPerConn = float64(current.HeapDelta) / float64(n) / (1 << 20)
		}
		out.Idle = append(out.Idle, current)
		if cfg.hold > 0 {
			time.Sleep(cfg.hold)
		}
		// Reuse a deterministic sample across all sockets after the idle hold.
		for i := range conns {
			if err := request204(conns[i], readers[i]); err != nil {
				closeAll(conns)
				shutdown()
				return out, fmt.Errorf("reuse idle connection %d: %w", i, err)
			}
		}
		closeAll(conns)
	}
	shutdown()
	phase("idle-connections-complete")
	out.HoldSeconds = cfg.hold.Seconds()
	phase("connection-churn-start", cfg.churn)
	churnAddr, churnStop, err := startServer(cfg.backend, false, false)
	if err != nil {
		return out, err
	}
	defer churnStop()
	start := time.Now()
	for i := 0; i < cfg.churn; i++ {
		c, err := net.DialTimeout("tcp", churnAddr, 10*time.Second)
		if err != nil {
			return out, fmt.Errorf("churn dial %d: %w", i, err)
		}
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		if err := request204(c, bufio.NewReader(c)); err != nil {
			_ = c.Close()
			return out, fmt.Errorf("churn request %d: %w", i, err)
		}
		if err := c.Close(); err != nil {
			return out, fmt.Errorf("churn close %d: %w", i, err)
		}
	}
	out.ChurnCycles, out.ChurnDuration = cfg.churn, time.Since(start).Seconds()
	phase("connection-churn-complete", out.ChurnDuration)

	phase("latency-start", cfg.requests, cfg.concurrency)
	plainAddr, plainStop, err := startServer(cfg.backend, false, false)
	if err != nil {
		return out, err
	}
	out.Latency = runLatency(plainAddr, false, cfg.requests, cfg.concurrency)
	plainStop()
	phase("latency-complete", out.Latency.RPS, out.Latency.Errors)
	phase("streaming-upload-start", cfg.uploadSize, cfg.concurrency)
	out.Streaming = runStreaming(cfg, false)
	phase("streaming-upload-complete", out.Streaming.RPS, out.Streaming.Errors)
	phase("buffered-upload-start", cfg.uploadSize, cfg.concurrency)
	out.BufferedUpload = runBufferedUpload(cfg)
	phase("buffered-upload-complete", out.BufferedUpload.RPS, out.BufferedUpload.Errors)
	if out.Latency.Errors != 0 || out.Streaming.Errors != 0 || out.BufferedUpload.Errors != 0 {
		return out, fmt.Errorf("plain workload errors: requests=%d (%s) streaming_uploads=%d (%s) buffered_uploads=%d (%s)", out.Latency.Errors, out.Latency.ErrorSample, out.Streaming.Errors, out.Streaming.ErrorSample, out.BufferedUpload.Errors, out.BufferedUpload.ErrorSample)
	}
	if cfg.tls {
		phase("tls-start")
		tlsAddr, tlsStop, err := startServer(cfg.backend, true, false)
		if err != nil {
			return out, err
		}
		// TLS is measured independently; Reactor intentionally takes the
		// Standard fallback path for TLS listeners.
		out.TLSLatency = runLatency(tlsAddr, true, cfg.requests, cfg.concurrency)
		tlsStop()
		out.TLSStreaming = runStreaming(cfg, true)
		if out.TLSLatency.Errors != 0 || out.TLSStreaming.Errors != 0 {
			return out, fmt.Errorf("TLS workload errors: requests=%d uploads=%d", out.TLSLatency.Errors, out.TLSStreaming.Errors)
		}
	}
	phase("complete")
	return out, nil
}

func startServer(backend string, useTLS, streamBody bool) (string, func(), error) {
	return startServerOn(backend, "127.0.0.1:0", useTLS, streamBody)
}

func startServerOn(backend, listenAddr string, useTLS, streamBody bool) (string, func(), error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", nil, err
	}
	var standardStats *standardReadStats
	if backend == "standard" && os.Getenv("FRAMEWORK_TRANSPORT_READ_STATS") == "1" {
		standardStats = &standardReadStats{}
		ln = countingListener{Listener: ln, stats: standardStats}
	}
	if useTLS {
		cert, err := selfSignedCertificate()
		if err != nil {
			_ = ln.Close()
			return "", nil, err
		}
		ln = tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	}
	server := &fasthttp.Server{StreamRequestBody: streamBody, Handler: func(ctx *fasthttp.RequestCtx) {
		measureRequestStages := os.Getenv("FRAMEWORK_TRANSPORTSTRESS_REQUEST_TIMESTAMPS") == "1"
		if measureRequestStages {
			if started, err := strconv.ParseInt(string(ctx.Request.Header.Peek("X-Transportstress-Start-Ns")), 10, 64); err == nil {
				ctx.Response.Header.Set("X-Transportstress-Server-Start-Delay-Ns", strconv.FormatInt(time.Now().UnixNano()-started, 10))
			}
		}
		if trace.IsEnabled() {
			trace.Log(context.Background(), "transportstress.handler", "request")
		}
		switch string(ctx.Path()) {
		case "/__transportstress/trace/mark":
			name := string(ctx.QueryArgs().Peek("name"))
			if name != "" && trace.IsEnabled() {
				trace.Logf(context.Background(), "transportstress.phase", "%s", name)
			}
			ctx.SetStatusCode(fasthttp.StatusNoContent)
		case "/__transportstress/profile/start":
			if err := startTransportCPUProfile(); err != nil {
				ctx.SetStatusCode(fasthttp.StatusInternalServerError)
				ctx.SetBodyString(err.Error())
				return
			}
			ctx.SetStatusCode(fasthttp.StatusNoContent)
		case "/__transportstress/profile/stop":
			if err := stopTransportCPUProfile(); err != nil {
				ctx.SetStatusCode(fasthttp.StatusInternalServerError)
				ctx.SetBodyString(err.Error())
				return
			}
			ctx.SetStatusCode(fasthttp.StatusNoContent)
		case "/__transportstress/metrics":
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			metrics := remoteProcessMetrics{HeapAlloc: m.HeapAlloc, HeapSys: m.HeapSys, RSS: readRSS(), Goroutines: runtime.NumGoroutine(), OpenFDs: countFDs()}
			body, _ := json.Marshal(metrics)
			ctx.Response.Header.SetContentType("application/json")
			ctx.Response.SetBodyRaw(body)
		case "/stream":
			if !ctx.Request.IsBodyStream() {
				ctx.SetStatusCode(fasthttp.StatusBadRequest)
				return
			}
			_, _ = io.Copy(io.Discard, ctx.RequestBodyStream())
			ctx.SetStatusCode(fasthttp.StatusNoContent)
		default:
			ctx.SetStatusCode(fasthttp.StatusNoContent)
		}
	}}
	selected := makeTransport(backend)
	serveErr := make(chan error, 1)
	go func() { serveErr <- selected.Serve(server, ln) }()
	stop := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = selected.Shutdown(ctx, server)
		select {
		case <-serveErr:
		case <-ctx.Done():
		}
		if standardStats != nil {
			standardStats.report()
		}
	}
	return ln.Addr().String(), stop, nil
}

func makeTransport(name string) transport.Transport {
	if name == "reactor" {
		return transport.NewReactor()
	}
	return transport.Standard{}
}

func request204(c net.Conn, r *bufio.Reader) error {
	if _, err := io.WriteString(c, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n"); err != nil {
		return err
	}
	status, err := r.ReadString('\n')
	if err != nil {
		return err
	}
	if !strings.Contains(status, " 204 ") {
		return fmt.Errorf("unexpected status %q", status)
	}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\r\n" {
			return nil
		}
	}
}

func takeSnapshot(backend string, connections int) snapshot {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return snapshot{Backend: backend, Connections: connections, Goroutines: runtime.NumGoroutine(), HeapAlloc: m.HeapAlloc, HeapSys: m.HeapSys, RSS: readRSS(), OpenFDs: countFDs()}
}

func readRSS() uint64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(b))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return pages * uint64(os.Getpagesize())
}

func readCPUModel() string {
	b, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "model name") {
			if _, value, ok := strings.Cut(line, ":"); ok {
				return strings.TrimSpace(value)
			}
		}
	}
	return "unknown"
}

func countFDs() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(entries)
}

func closeAll(conns []net.Conn) {
	for _, c := range conns {
		_ = c.Close()
	}
}

var schedulerLoadSink atomic.Uint64

// startSchedulerLoad creates CPU-bound goroutines for controlled client-side
// scheduler contention experiments. A zero count is a no-op. The returned
// function stops and joins every load goroutine.
func startSchedulerLoad(count int) func() {
	if count <= 0 {
		return func() {}
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			x := seed | 1
			for !stop.Load() {
				x = x*2862933555777941757 + 3037000493
			}
			schedulerLoadSink.Add(x)
		}(uint64(i + 1))
	}
	return func() {
		stop.Store(true)
		wg.Wait()
	}
}

// warmHTTPConnections establishes and primes one reusable HTTP/1.1 connection
// per worker before timed measurements. Connection setup and first-request
// effects are therefore excluded consistently from steady-state latency and
// upload measurements; connection churn is measured separately above.
func warmHTTPConnections(client *http.Client, url string, concurrency int) error {
	var wg sync.WaitGroup
	errs := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Get(url)
			if err != nil {
				errs <- err
				return
			}
			_, readErr := io.Copy(io.Discard, resp.Body)
			closeErr := resp.Body.Close()
			if readErr != nil {
				errs <- readErr
			} else if closeErr != nil {
				errs <- closeErr
			} else if resp.StatusCode != http.StatusNoContent {
				errs <- fmt.Errorf("warmup status %d", resp.StatusCode)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func runLatency(addr string, useTLS bool, requests, concurrency int) latencyResult {
	tr := &http.Transport{MaxIdleConns: concurrency * 2, MaxIdleConnsPerHost: concurrency * 2, MaxConnsPerHost: concurrency * 2, TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, ForceAttemptHTTP2: false}
	measureKernelRX := os.Getenv("FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP") == "1" && !useTLS
	if measureKernelRX {
		dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
		tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			timestamped, err := newTimestampConn(conn)
			if err != nil {
				_ = conn.Close()
				return nil, err
			}
			return timestamped, nil
		}
	}
	client := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	defer tr.CloseIdleConnections()
	scheme := "http"
	if useTLS {
		scheme = "https"
	}
	url := scheme + "://" + addr + "/"
	if err := warmHTTPConnections(client, url, concurrency); err != nil {
		return latencyResult{Errors: 1, ErrorSample: "warmup: " + err.Error()}
	}
	fmt.Fprintln(os.Stderr, "transportstress phase=latency-warmup-complete workers=", concurrency)

	latencies := make([]int64, requests)
	serverStartDelays := make([]int64, requests)
	serverResiduals := make([]int64, requests)
	clientWrite := make([]int64, requests)
	writeToFirstByte := make([]int64, requests)
	writeToHandler := make([]int64, requests)
	handlerToFirstByte := make([]int64, requests)
	firstByte := make([]int64, requests)
	afterFirstByte := make([]int64, requests)
	kernelRXToUser := make([]int64, requests)
	measureServerStart := os.Getenv("FRAMEWORK_TRANSPORTSTRESS_REQUEST_TIMESTAMPS") == "1"
	var next, attempted, succeeded atomic.Int64
	var stop atomic.Bool
	var errs atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr string
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if trace.IsEnabled() {
				trace.Log(context.Background(), "transportstress.client-worker", "start")
			}
			for {
				if stop.Load() {
					return
				}
				idx := int(next.Add(1)) - 1
				if idx >= requests {
					return
				}
				attempted.Add(1)
				beg := time.Now()
				var resp *http.Response
				var err error
				var timestampedConn atomic.Pointer[timestampConn]
				if measureServerStart {
					req, requestErr := http.NewRequest(http.MethodGet, url, nil)
					if requestErr != nil {
						err = requestErr
					} else {
						req.Header.Set("X-Transportstress-Start-Ns", strconv.FormatInt(beg.UnixNano(), 10))
						clientTrace := &httptrace.ClientTrace{
							GotConn: func(info httptrace.GotConnInfo) {
								if conn, ok := info.Conn.(*timestampConn); ok {
									timestampedConn.Store(conn)
								}
							},
							WroteRequest: func(info httptrace.WroteRequestInfo) {
								if info.Err == nil {
									clientWrite[idx] = time.Since(beg).Microseconds()
								}
							},
							GotFirstResponseByte: func() {
								firstByte[idx] = time.Since(beg).Microseconds()
								if conn := timestampedConn.Load(); conn != nil {
									kernelRXToUser[idx] = conn.kernelToUserNS.Load() / int64(time.Microsecond)
								}
							},
						}
						req = req.WithContext(httptrace.WithClientTrace(req.Context(), clientTrace))
						resp, err = client.Do(req)
					}
				} else {
					resp, err = client.Get(url)
				}
				if err == nil {
					if measureServerStart {
						if value, parseErr := strconv.ParseInt(resp.Header.Get("X-Transportstress-Server-Start-Delay-Ns"), 10, 64); parseErr == nil && value >= 0 {
							serverStartDelays[idx] = value / int64(time.Microsecond)
						}
					}
					_, err = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusNoContent {
						err = fmt.Errorf("status %d", resp.StatusCode)
					}
				}
				latencies[idx] = time.Since(beg).Microseconds()
				if measureServerStart {
					if serverStartDelays[idx] > 0 {
						serverResiduals[idx] = latencies[idx] - serverStartDelays[idx]
					}
					if firstByte[idx] > 0 {
						writeToFirstByte[idx] = firstByte[idx] - clientWrite[idx]
						writeToHandler[idx] = serverStartDelays[idx] - clientWrite[idx]
						handlerToFirstByte[idx] = firstByte[idx] - serverStartDelays[idx]
						afterFirstByte[idx] = latencies[idx] - firstByte[idx]
					}
				}
				if err != nil {
					errs.Add(1)
					stop.Store(true)
					firstErrMu.Lock()
					if firstErr == "" {
						firstErr = err.Error()
					}
					firstErrMu.Unlock()
				} else {
					succeeded.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	sampleCount := int(attempted.Load())
	sort.Slice(latencies[:sampleCount], func(i, j int) bool { return latencies[i] < latencies[j] })
	successCount := int(succeeded.Load())
	result := latencyResult{Requests: successCount, Attempted: sampleCount, WarmupRequests: concurrency, Duration: elapsed.Seconds(), RPS: float64(successCount) / elapsed.Seconds(), P50US: percentile(latencies[:sampleCount], .50), P95US: percentile(latencies[:sampleCount], .95), P99US: percentile(latencies[:sampleCount], .99), Errors: errs.Load(), ErrorSample: firstErr}
	if measureServerStart {
		valid := serverStartDelays[:successCount]
		sort.Slice(valid, func(i, j int) bool { return valid[i] < valid[j] })
		result.ServerStartP50US = percentile(valid, .50)
		result.ServerStartP95US = percentile(valid, .95)
		result.ServerStartP99US = percentile(valid, .99)
		residual := serverResiduals[:successCount]
		residual = append([]int64(nil), residual...)
		sort.Slice(residual, func(i, j int) bool { return residual[i] < residual[j] })
		result.ServerResidualP50US = percentile(residual, .50)
		result.ServerResidualP95US = percentile(residual, .95)
		result.ServerResidualP99US = percentile(residual, .99)
		percentiles := func(values []int64) (int64, int64, int64) {
			v := append([]int64(nil), values[:successCount]...)
			sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
			return percentile(v, .50), percentile(v, .95), percentile(v, .99)
		}
		result.ClientWriteP50US, result.ClientWriteP95US, result.ClientWriteP99US = percentiles(clientWrite)
		result.WriteToFirstByteP50US, result.WriteToFirstByteP95US, result.WriteToFirstByteP99US = percentiles(writeToFirstByte)
		result.WriteToHandlerP50US, result.WriteToHandlerP95US, result.WriteToHandlerP99US = percentiles(writeToHandler)
		result.HandlerToFirstByteP50US, result.HandlerToFirstByteP95US, result.HandlerToFirstByteP99US = percentiles(handlerToFirstByte)
		result.FirstByteP50US, result.FirstByteP95US, result.FirstByteP99US = percentiles(firstByte)
		result.AfterFirstByteP50US, result.AfterFirstByteP95US, result.AfterFirstByteP99US = percentiles(afterFirstByte)
		if measureKernelRX {
			result.KernelRXToUserP50US, result.KernelRXToUserP95US, result.KernelRXToUserP99US = percentiles(kernelRXToUser)
		}
	}
	return result
}

func runBufferedUpload(cfg config) latencyResult {
	addr, stop, err := startServer(cfg.backend, false, false)
	if err != nil {
		return latencyResult{Errors: 1}
	}
	defer stop()
	return runBufferedUploadAt(cfg, addr)
}

func runBufferedUploadAt(cfg config, addr string) latencyResult {
	body := bytes.Repeat([]byte("b"), cfg.uploadSize)
	clients := make([]*http.Client, cfg.concurrency)
	transports := make([]*http.Transport, cfg.concurrency)
	closeTransports := func() {
		for _, transport := range transports {
			if transport != nil {
				transport.CloseIdleConnections()
			}
		}
	}
	for i := 0; i < cfg.concurrency; i++ {
		transport := &http.Transport{MaxIdleConns: 1, MaxIdleConnsPerHost: 1, MaxConnsPerHost: 1}
		transports[i] = transport
		clients[i] = &http.Client{Transport: transport, Timeout: 30 * time.Second}
		resp, err := clients[i].Get("http://" + addr + "/")
		if err != nil {
			closeTransports()
			return latencyResult{Attempted: cfg.concurrency, WarmupRequests: i, Errors: 1, ErrorSample: "warmup: " + err.Error()}
		}
		_, readErr := io.Copy(io.Discard, resp.Body)
		closeErr := resp.Body.Close()
		if readErr != nil || closeErr != nil || resp.StatusCode != http.StatusNoContent {
			closeTransports()
			if readErr != nil {
				err = readErr
			} else if closeErr != nil {
				err = closeErr
			} else {
				err = fmt.Errorf("warmup status %d", resp.StatusCode)
			}
			return latencyResult{Attempted: cfg.concurrency, WarmupRequests: i + 1, Errors: 1, ErrorSample: "warmup: " + err.Error()}
		}
	}
	defer closeTransports()

	totalRequests := cfg.concurrency * cfg.uploadRounds
	latencies := make([]int64, totalRequests)
	var count, attempted, errs atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr string
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < cfg.concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for round := 0; round < cfg.uploadRounds; round++ {
				idx := i*cfg.uploadRounds + round
				begin := time.Now()
				attempted.Add(1)
				req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/", bytes.NewReader(body))
				resp, err := clients[i].Do(req)
				if err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusNoContent {
						err = fmt.Errorf("status %d", resp.StatusCode)
					}
				}
				latencies[idx] = time.Since(begin).Microseconds()
				if err != nil {
					errs.Add(1)
					firstErrMu.Lock()
					if firstErr == "" {
						firstErr = err.Error()
					}
					firstErrMu.Unlock()
				} else {
					count.Add(1)
				}
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	return latencyResult{Requests: int(count.Load()), Attempted: int(attempted.Load()), WarmupRequests: cfg.concurrency, Duration: elapsed.Seconds(), RPS: float64(count.Load()) / elapsed.Seconds(), P50US: percentile(latencies, .50), P95US: percentile(latencies, .95), P99US: percentile(latencies, .99), Errors: errs.Load(), ErrorSample: firstErr}
}

func runStreaming(cfg config, useTLS bool) latencyResult {
	addr, stop, err := startServer(cfg.backend, useTLS, true)
	if err != nil {
		return latencyResult{Errors: 1}
	}
	defer stop()
	tr := &http.Transport{MaxIdleConns: cfg.concurrency * 2, MaxIdleConnsPerHost: cfg.concurrency * 2, MaxConnsPerHost: cfg.concurrency * 2, TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	client := &http.Client{Transport: tr, Timeout: 30 * time.Second}
	defer tr.CloseIdleConnections()
	if err := warmHTTPConnections(client, scheme(useTLS)+"://"+addr+"/", cfg.concurrency); err != nil {
		return latencyResult{Errors: 1, ErrorSample: "warmup: " + err.Error()}
	}
	body := bytes.Repeat([]byte("s"), cfg.uploadSize)
	start := time.Now()
	var count atomic.Int64
	var errs atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr string
	var wg sync.WaitGroup
	latencies := make([]int64, cfg.concurrency)
	for i := 0; i < cfg.concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			beg := time.Now()
			pipeReader, pipeWriter := io.Pipe()
			req, _ := http.NewRequest(http.MethodPost, scheme(useTLS)+"://"+addr+"/stream", pipeReader)
			req.ContentLength = -1 // Force HTTP/1.1 chunked streaming rather than a buffered body.
			writeDone := make(chan error, 1)
			go func() {
				_, writeErr := io.Copy(pipeWriter, bytes.NewReader(body))
				_ = pipeWriter.CloseWithError(writeErr)
				writeDone <- writeErr
			}()
			resp, err := client.Do(req)
			if writeErr := <-writeDone; err == nil && writeErr != nil {
				err = writeErr
			}
			if err == nil {
				_, err = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusNoContent {
					err = fmt.Errorf("status %d", resp.StatusCode)
				}
			}
			latencies[i] = time.Since(beg).Microseconds()
			if err != nil {
				errs.Add(1)
				firstErrMu.Lock()
				if firstErr == "" {
					firstErr = err.Error()
				}
				firstErrMu.Unlock()
			} else {
				count.Add(1)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	return latencyResult{Requests: int(count.Load()), Attempted: cfg.concurrency, WarmupRequests: cfg.concurrency, Duration: elapsed.Seconds(), RPS: float64(count.Load()) / elapsed.Seconds(), P50US: percentile(latencies, .50), P95US: percentile(latencies, .95), P99US: percentile(latencies, .99), Errors: errs.Load(), ErrorSample: firstErr}
}

func scheme(tlsOn bool) string {
	if tlsOn {
		return "https"
	}
	return "http"
}
func percentile(v []int64, p float64) int64 {
	if len(v) == 0 {
		return 0
	}
	idx := int(float64(len(v)-1) * p)
	return v[idx]
}

func selfSignedCertificate() (tls.Certificate, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour), DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	return tls.X509KeyPair(certPEM, keyPEM)
}

func fatalf(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...); os.Exit(1) }

func writeHeapProfile(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := pprof.WriteHeapProfile(f); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
