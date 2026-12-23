// Command transportprofile runs a server and client in separate OS processes
// so CPU, heap, block and mutex profiles can be attributed to the server only.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aisearchkit/framework/httpx"
	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/valyala/fasthttp"
)

type clientResult struct {
	Requests int64   `json:"requests"`
	Errors   int64   `json:"errors"`
	Duration float64 `json:"duration_seconds"`
	RPS      float64 `json:"requests_per_second"`
}

func main() {
	if len(os.Args) < 2 {
		fatal("usage: transportprofile server|client [flags]")
	}
	switch os.Args[1] {
	case "server":
		if err := runServer(os.Args[2:]); err != nil {
			fatal("server: %v", err)
		}
	case "client":
		if err := runClient(os.Args[2:]); err != nil {
			fatal("client: %v", err)
		}
	default:
		fatal("unknown mode %q", os.Args[1])
	}
}

func runServer(args []string) error {
	flags := flag.NewFlagSet("server", flag.ContinueOnError)
	backend := flags.String("backend", "standard", "standard or reactor")
	address := flags.String("addr", "127.0.0.1:18080", "listen address")
	prefix := flags.String("profile-prefix", "transport", "profile output prefix")
	tracePath := flags.String("trace", "", "write a Go execution trace to this path")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *backend != "standard" && *backend != "reactor" {
		return fmt.Errorf("unknown backend %q", *backend)
	}

	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	app := httpx.New()
	app.GET("/health", func(ctx *httpx.Context) error { return ctx.NoContent(204) })
	server := &fasthttp.Server{Handler: app.Handler()}
	var selected transport.Transport = transport.Standard{}
	if *backend == "reactor" {
		selected = transport.NewReactor()
	}

	cpuFile, err := os.Create(*prefix + ".cpu.pprof")
	if err != nil {
		_ = listener.Close()
		return err
	}
	runtime.MemProfileRate = 1
	runtime.SetBlockProfileRate(1)
	runtime.SetMutexProfileFraction(1)
	if err := pprof.StartCPUProfile(cpuFile); err != nil {
		_ = cpuFile.Close()
		_ = listener.Close()
		return err
	}
	var traceFile *os.File
	if *tracePath != "" {
		traceFile, err = os.Create(*tracePath)
		if err != nil {
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
			_ = listener.Close()
			return err
		}
		if err := trace.Start(traceFile); err != nil {
			_ = traceFile.Close()
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
			_ = listener.Close()
			return err
		}
	}

	serveDone := make(chan error, 1)
	go func() { serveDone <- selected.Serve(server, listener) }()
	fmt.Printf("READY %s\n", listener.Addr())

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	signal.Stop(signals)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	shutdownErr := selected.Shutdown(shutdownCtx, server)
	cancel()
	if shutdownErr != nil {
		_ = listener.Close()
	}
	serveErr := <-serveDone
	if traceFile != nil {
		trace.Stop()
		if err := traceFile.Close(); err != nil && shutdownErr == nil {
			shutdownErr = err
		}
	}
	pprof.StopCPUProfile()
	if err := cpuFile.Close(); err != nil && shutdownErr == nil {
		shutdownErr = err
	}

	runtime.GC()
	if err := writeProfile(*prefix+".mem.pprof", pprof.Lookup("heap")); err != nil && shutdownErr == nil {
		shutdownErr = err
	}
	if err := writeProfile(*prefix+".block.pprof", pprof.Lookup("block")); err != nil && shutdownErr == nil {
		shutdownErr = err
	}
	if err := writeProfile(*prefix+".mutex.pprof", pprof.Lookup("mutex")); err != nil && shutdownErr == nil {
		shutdownErr = err
	}
	if shutdownErr != nil {
		return shutdownErr
	}
	if serveErr != nil && !errors.Is(serveErr, net.ErrClosed) {
		return serveErr
	}
	return nil
}

func writeProfile(path string, profile *pprof.Profile) error {
	if profile == nil {
		return nil
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	writeErr := profile.WriteTo(file, 0)
	closeErr := file.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func runClient(args []string) error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	url := flags.String("url", "http://127.0.0.1:18080/health", "request URL")
	duration := flags.Duration("duration", 20*time.Second, "load duration")
	parallelism := flags.Int("parallelism", 32, "concurrent client workers")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *parallelism < 1 || *duration <= 0 {
		return fmt.Errorf("parallelism and duration must be positive")
	}

	client := &fasthttp.Client{MaxConnsPerHost: *parallelism * 2, MaxIdleConnDuration: time.Minute}
	var requests, failures atomic.Int64
	start := time.Now()
	deadline := start.Add(*duration)
	var workers sync.WaitGroup
	workers.Add(*parallelism)
	for i := 0; i < *parallelism; i++ {
		go func() {
			defer workers.Done()
			req := fasthttp.AcquireRequest()
			resp := fasthttp.AcquireResponse()
			defer fasthttp.ReleaseRequest(req)
			defer fasthttp.ReleaseResponse(resp)
			req.SetRequestURI(*url)
			for time.Now().Before(deadline) {
				resp.Reset()
				if err := client.DoTimeout(req, resp, 5*time.Second); err != nil {
					failures.Add(1)
					continue
				}
				if resp.StatusCode() != fasthttp.StatusNoContent {
					failures.Add(1)
				} else {
					requests.Add(1)
				}
			}
		}()
	}
	workers.Wait()
	elapsed := time.Since(start)
	client.CloseIdleConnections()
	result := clientResult{Requests: requests.Load(), Errors: failures.Load(), Duration: elapsed.Seconds()}
	if result.Duration > 0 {
		result.RPS = float64(result.Requests) / result.Duration
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
