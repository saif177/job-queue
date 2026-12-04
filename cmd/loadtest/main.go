// Command loadtest drives an in-process job queue over its HTTP API and
// reports submit latency and end-to-end throughput.
//
//	go run ./cmd/loadtest -jobs 5000 -clients 16 -workers 8 [-db jobs.db]
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	queue "github.com/saif177/job-queue"
)

// Result summarises one load-test run.
type Result struct {
	Jobs       int
	Elapsed    time.Duration // submit start until the last job finished
	SubmitTime time.Duration // submit start until the last submit returned
	P50, P99   time.Duration // POST /jobs latency
	Max        time.Duration
	Failed     int
}

// Run submits jobs over HTTP from `clients` goroutines, processes them with a
// pool of `workers`, and waits for all to complete. If db is empty the queue is
// in-memory only; otherwise it is backed by SQLite at that path.
func Run(jobs, clients, workers int, db string) (Result, error) {
	var q *queue.Queue
	if db == "" {
		q = queue.New()
	} else {
		store, err := queue.OpenSQLite(db)
		if err != nil {
			return Result{}, err
		}
		if q, err = queue.Open(store); err != nil {
			return Result{}, err
		}
	}
	defer q.Close()
	var done atomic.Int64
	q.Register("noop", func([]byte) error { done.Add(1); return nil })

	prev := log.Writer()
	log.SetOutput(io.Discard) // pool logs every job
	defer log.SetOutput(prev)
	pool := queue.NewWorkerPool(q, workers, time.Millisecond)
	pool.Start()
	defer pool.Stop()

	srv := httptest.NewServer(q.HTTPHandler())
	defer srv.Close()

	var (
		mu    sync.Mutex
		lats  = make([]time.Duration, 0, jobs)
		fails atomic.Int64
		next  atomic.Int64
		wg    sync.WaitGroup
	)
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: clients}}
	start := time.Now()
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= int64(jobs) {
				t0 := time.Now()
				resp, err := client.Post(srv.URL+"/jobs", "application/json",
					bytes.NewReader([]byte(`{"type":"noop","data":"x"}`)))
				d := time.Since(t0)
				if err != nil || resp.StatusCode != http.StatusCreated {
					fails.Add(1)
				}
				if resp != nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				mu.Lock()
				lats = append(lats, d)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	submit := time.Since(start)
	deadline := time.Now().Add(2 * time.Minute)
	for done.Load() < int64(jobs)-fails.Load() {
		if time.Now().After(deadline) {
			return Result{}, fmt.Errorf("timed out: %d/%d jobs done", done.Load(), jobs)
		}
		time.Sleep(time.Millisecond)
	}
	elapsed := time.Since(start)

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pct := func(p float64) time.Duration { return lats[int(float64(len(lats)-1)*p)] }
	return Result{Jobs: jobs, Elapsed: elapsed, SubmitTime: submit,
		P50: pct(0.50), P99: pct(0.99), Max: lats[len(lats)-1], Failed: int(fails.Load())}, nil
}

func main() {
	jobs := flag.Int("jobs", 5000, "number of jobs to submit")
	clients := flag.Int("clients", 16, "concurrent HTTP clients")
	workers := flag.Int("workers", 8, "worker pool size")
	db := flag.String("db", "", "SQLite path (empty = in-memory)")
	flag.Parse()
	if *jobs < 1 || *clients < 1 || *workers < 1 {
		fmt.Fprintln(os.Stderr, "-jobs, -clients and -workers must be at least 1")
		os.Exit(2)
	}
	r, err := Run(*jobs, *clients, *workers, *db)
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(1)
	}
	fmt.Printf("jobs=%d clients=%d workers=%d db=%q\n", r.Jobs, *clients, *workers, *db)
	fmt.Printf("submit:     %v (%.0f req/s)\n", r.SubmitTime.Round(time.Millisecond), float64(r.Jobs)/r.SubmitTime.Seconds())
	fmt.Printf("end-to-end: %v (%.0f jobs/s)\n", r.Elapsed.Round(time.Millisecond), float64(r.Jobs)/r.Elapsed.Seconds())
	fmt.Printf("POST /jobs latency: p50=%v p99=%v max=%v\n", r.P50, r.P99, r.Max)
	if r.Failed > 0 {
		fmt.Printf("failed submits: %d\n", r.Failed)
		os.Exit(1)
	}
}
