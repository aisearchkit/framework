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
	"os"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/valyala/fasthttp"
)

type config struct {
	backend      string
	connections  []int
	hold         time.Duration
	churn        int
	requests     int
	concurrency  int
	uploadSize   int
	tls          bool
	heapProfile  string
	traceProfile string
	cpuProfile   string
	latencyOnly  bool
	uploadOnly   bool
	uploadRounds int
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

type latencyResult struct {
	Requests       int     `json:"requests"`
	Attempted      int     `json:"attempted"`
	WarmupRequests int     `json:"warmup_requests"`
	Duration       float64 `json:"duration_seconds"`
	RPS            float64 `json:"requests_per_second"`
	P50US          int64   `json:"p50_us"`
	P95US          int64   `json:"p95_us"`
	P99US          int64   `json:"p99_us"`
	Errors         int64   `json:"errors"`
	ErrorSample    string  `json:"error_sample,omitempty"`
}

func epollWorkerModesFromEnv() (workerIO, workerPoller bool) {
	workerPoller = os.Getenv("FRAMEWORK_EPOLL_WORKER_POLLER") == "1"
	workerIO = workerPoller || os.Getenv("FRAMEWORK_EPOLL_WORKER_IO") == "1"
	return workerIO, workerPoller
}

type report struct {
	Backend           string        `json:"backend"`
	GoVersion         string        `json:"go_version"`
	GOOS              string        `json:"goos"`
	GOARCH            string        `json:"goarch"`
	NumCPU            int           `json:"num_cpu"`
	GOMAXPROCS        int           `json:"gomaxprocs"`
	CPUModel          string        `json:"cpu_model"`
	UploadSizeBytes   int           `json:"upload_size_bytes"`
	EpollWorkers      int           `json:"epoll_workers,omitempty"`
	EpollWorkerIO     bool          `json:"epoll_worker_io"`
	EpollWorkerPoller bool          `json:"epoll_worker_poller"`
	TLS               bool          `json:"tls"`
	Idle              []snapshot    `json:"idle_snapshots"`
	HoldSeconds       float64       `json:"hold_seconds"`
	ChurnCycles       int           `json:"churn_cycles"`
	ChurnDuration     float64       `json:"churn_duration_seconds"`
	Latency           latencyResult `json:"latency"`
	TLSLatency        latencyResult `json:"tls_latency"`
	Streaming         latencyResult `json:"concurrent_streaming_upload"`
	BufferedUpload    latencyResult `json:"buffered_upload"`
	TLSStreaming      latencyResult `json:"tls_concurrent_streaming_upload"`
	Notes             []string      `json:"notes"`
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
	flag.BoolVar(&cfg.tls, "tls", true, "also run the request workload over TLS")
	flag.StringVar(&cfg.heapProfile, "heap-profile", "", "write a heap profile after the idle-connection snapshot")
	flag.StringVar(&cfg.traceProfile, "trace-profile", "", "write a Go execution trace with Reactor request phase regions")
	flag.StringVar(&cfg.cpuProfile, "cpu-profile", "", "write a CPU profile of the foreground request/upload workload")
	flag.BoolVar(&cfg.latencyOnly, "latency-only", false, "run only the small-request latency workload")
	flag.BoolVar(&cfg.uploadOnly, "upload-only", false, "run only the buffered upload workload")
	flag.IntVar(&cfg.uploadRounds, "upload-rounds", 1, "buffered upload rounds per concurrent worker")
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
	if cfg.concurrency < 1 || cfg.requests < 1 || cfg.churn < 0 || cfg.uploadSize < 1 || cfg.uploadRounds < 1 {
		fatalf("invalid workload parameters")
	}
	if cfg.uploadRounds > int(^uint(0)>>1)/cfg.concurrency {
		fatalf("upload concurrency multiplied by rounds overflows int")
	}
	if cfg.latencyOnly && cfg.uploadOnly {
		fatalf("-latency-only and -upload-only cannot be used together")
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
	}
	r, err := run(cfg)
	if traceFile != nil {
		trace.Stop()
		if closeErr := traceFile.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}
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
	if cfg.backend == "reactor" {
		// Keep report metadata aligned with Reactor's capped default worker pool.
		out.EpollWorkers = runtime.GOMAXPROCS(0) * 3
		if out.EpollWorkers < 1 {
			out.EpollWorkers = 1
		}
		if out.EpollWorkers > 64 {
			out.EpollWorkers = 64
		}
		out.EpollWorkerIO, out.EpollWorkerPoller = epollWorkerModesFromEnv()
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
		"The final idle connection population remains open on the same server listener during the foreground latency or buffered-upload measurement.",
		"TLS listeners and StreamRequestBody workloads use Standard fallback when Reactor is selected; those results are correctness checks, not native Reactor performance comparisons.",
		"epoll_worker_io records whether worker-owned socket I/O is enabled; epoll_worker_poller records whether each worker owns an independent epoll instance.",
		"-trace-profile captures runtime scheduling plus named Reactor phase regions; Standard traces expose fasthttp internals without Reactor-specific regions.",
	}
	phase("idle-connections-start", cfg.connections)
	addr, shutdown, err := startServer(cfg.backend, false, false)
	if err != nil {
		return out, err
	}
	var idleConns []net.Conn
	idleServerStopped := false
	defer func() {
		closeAll(idleConns)
		if !idleServerStopped {
			shutdown()
		}
	}()
	for _, n := range cfg.connections {
		// The scenario runner invokes one connection count per process. When
		// multiple counts are supplied directly, retain the final population
		// for the workload while keeping each snapshot isolated.
		closeAll(idleConns)
		idleConns = nil
		base := takeSnapshot(cfg.backend, 0)
		conns := make([]net.Conn, 0, n)
		readers := make([]*bufio.Reader, 0, n)
		for i := 0; i < n; i++ {
			c, err := net.DialTimeout("tcp", addr, 30*time.Second)
			if err != nil {
				return out, fmt.Errorf("dial idle connection %d/%d: %w", i+1, n, err)
			}
			_ = c.SetDeadline(time.Now().Add(10 * time.Minute))
			rd := bufio.NewReader(c)
			if err := request204(c, rd); err != nil {
				_ = c.Close()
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
				return out, fmt.Errorf("reuse idle connection %d: %w", i, err)
			}
			// Keep the socket idle and ensure its warmup deadline cannot expire
			// while the foreground workload is running.
			_ = conns[i].SetDeadline(time.Time{})
		}
		idleConns = conns
	}
	phase("idle-connections-retained-during-workload", len(idleConns))
	out.HoldSeconds = cfg.hold.Seconds()

	if cfg.churn > 0 {
		phase("connection-churn-start", cfg.churn)
		churnAddr, churnStop, err := startServer(cfg.backend, false, false)
		if err != nil {
			return out, err
		}
		start := time.Now()
		for i := 0; i < cfg.churn; i++ {
			c, err := net.DialTimeout("tcp", churnAddr, 10*time.Second)
			if err != nil {
				churnStop()
				return out, fmt.Errorf("churn dial %d: %w", i, err)
			}
			_ = c.SetDeadline(time.Now().Add(10 * time.Second))
			if err := request204(c, bufio.NewReader(c)); err != nil {
				_ = c.Close()
				churnStop()
				return out, fmt.Errorf("churn request %d: %w", i, err)
			}
			if err := c.Close(); err != nil {
				churnStop()
				return out, fmt.Errorf("churn close %d: %w", i, err)
			}
		}
		out.ChurnCycles, out.ChurnDuration = cfg.churn, time.Since(start).Seconds()
		churnStop()
		phase("connection-churn-complete", out.ChurnDuration)
	}

	if cfg.cpuProfile != "" {
		f, profileErr := os.Create(cfg.cpuProfile)
		if profileErr != nil {
			return out, fmt.Errorf("create CPU profile: %w", profileErr)
		}
		if profileErr = pprof.StartCPUProfile(f); profileErr != nil {
			_ = f.Close()
			return out, fmt.Errorf("start CPU profile: %w", profileErr)
		}
		defer func() {
			pprof.StopCPUProfile()
			_ = f.Close()
		}()
	}
	if !cfg.uploadOnly {
		phase("latency-start", cfg.requests, cfg.concurrency)
		out.Latency = runLatency(addr, false, cfg.requests, cfg.concurrency)
		phase("latency-complete", out.Latency.RPS, out.Latency.Errors)
	}
	if !cfg.latencyOnly {
		if !cfg.uploadOnly {
			phase("streaming-upload-start", cfg.uploadSize, cfg.concurrency)
			out.Streaming = runStreaming(cfg, false)
			phase("streaming-upload-complete", out.Streaming.RPS, out.Streaming.Errors)
		}
		phase("buffered-upload-start", cfg.uploadSize, cfg.concurrency, cfg.uploadRounds)
		out.BufferedUpload = runBufferedUpload(cfg, addr)
		phase("buffered-upload-complete", out.BufferedUpload.RPS, out.BufferedUpload.Errors)
	}
	if out.Latency.Errors != 0 || out.Streaming.Errors != 0 || out.BufferedUpload.Errors != 0 {
		return out, fmt.Errorf("plain workload errors: requests=%d (%s) streaming_uploads=%d (%s) buffered_uploads=%d (%s)", out.Latency.Errors, out.Latency.ErrorSample, out.Streaming.Errors, out.Streaming.ErrorSample, out.BufferedUpload.Errors, out.BufferedUpload.ErrorSample)
	}
	closeAll(idleConns)
	idleConns = nil
	shutdown()
	idleServerStopped = true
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
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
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
		switch string(ctx.Path()) {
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
				resp, err := client.Get(url)
				if err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusNoContent {
						err = fmt.Errorf("status %d", resp.StatusCode)
					}
				}
				latencies[idx] = time.Since(beg).Microseconds()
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
	return latencyResult{Requests: successCount, Attempted: sampleCount, WarmupRequests: concurrency, Duration: elapsed.Seconds(), RPS: float64(successCount) / elapsed.Seconds(), P50US: percentile(latencies[:sampleCount], .50), P95US: percentile(latencies[:sampleCount], .95), P99US: percentile(latencies[:sampleCount], .99), Errors: errs.Load(), ErrorSample: firstErr}
}

func runBufferedUpload(cfg config, addr string) latencyResult {
	tr := &http.Transport{MaxIdleConns: cfg.concurrency * 2, MaxIdleConnsPerHost: cfg.concurrency * 2, MaxConnsPerHost: cfg.concurrency * 2}
	client := &http.Client{Transport: tr, Timeout: 30 * time.Second}
	defer tr.CloseIdleConnections()
	if err := warmHTTPConnections(client, "http://"+addr+"/", cfg.concurrency); err != nil {
		return latencyResult{Errors: 1, ErrorSample: "warmup: " + err.Error()}
	}
	body := bytes.Repeat([]byte("b"), cfg.uploadSize)
	total := cfg.concurrency * cfg.uploadRounds
	latencies := make([]int64, total)
	var count, errs atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr string
	start := time.Now()
	var wg sync.WaitGroup
	for worker := 0; worker < cfg.concurrency; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for round := 0; round < cfg.uploadRounds; round++ {
				idx := worker*cfg.uploadRounds + round
				begin := time.Now()
				req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/", bytes.NewReader(body))
				resp, err := client.Do(req)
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
		}(worker)
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	return latencyResult{Requests: int(count.Load()), Attempted: total, WarmupRequests: cfg.concurrency, Duration: elapsed.Seconds(), RPS: float64(count.Load()) / elapsed.Seconds(), P50US: percentile(latencies, .50), P95US: percentile(latencies, .95), P99US: percentile(latencies, .99), Errors: errs.Load(), ErrorSample: firstErr}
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
