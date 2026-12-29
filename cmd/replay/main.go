// Command replay generates a standalone, offline timeline from one complete
// run of the queue's JSON worker logs. With no input it runs a sample batch.
package main

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"time"

	"job-queue-go/queue"
)

//go:embed viewer.html
var viewer []byte

// Only relative timings, numeric IDs and normalized outcomes reach the browser.
type attempt struct {
	Job    string  `json:"job"`
	Worker int     `json:"worker"`
	Number int     `json:"number"`
	Start  float64 `json:"start"`
	End    float64 `json:"end"`
	Status string  `json:"status"`
}
type logEvent struct {
	Time   time.Time `json:"time"`
	Msg    string    `json:"msg"`
	ID     string    `json:"job_id"`
	Worker *int      `json:"worker_id"`
	Number int       `json:"attempt"`
}

var invalid = errors.New("expected one complete run of JSON worker logs")

func readTrace(r io.Reader) ([]attempt, error) {
	type key struct {
		id string
		n  int
	}
	type pair struct {
		begin, end time.Time
		worker     int
		status     string
	}
	pairs := make(map[key]pair)
	var origin time.Time
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, 4<<20)
	for scanner.Scan() {
		// Interactive output may contain prompts before a log entry.
		line := scanner.Bytes()
		line = bytes.TrimSpace(line)
		for len(line) > 0 && line[0] == '>' {
			line = bytes.TrimSpace(line[1:])
		}
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var e logEvent
		if err := json.Unmarshal(line, &e); err != nil {
			return nil, invalid
		}
		var status string
		switch e.Msg {
		case "processing job":
		case "job completed":
			status = "completed"
		case "job failed; retry scheduled", "job panicked; retry scheduled":
			status = "retry"
		case "job failed permanently", "job failed permanently after panic", "job failed and could not be requeued", "job failed after panic and could not be requeued":
			status = "failed"
		case "missing handler for job type", "job completed but state update failed":
			return nil, invalid
		default:
			continue
		}
		id, err := strconv.ParseUint(e.ID, 10, 64)
		if err != nil || id == 0 || strconv.FormatUint(id, 10) != e.ID || e.Worker == nil || *e.Worker < 0 || e.Number < 1 || e.Time.IsZero() {
			return nil, invalid
		}
		k := key{e.ID, e.Number}
		p, exists := pairs[k]
		if exists && p.worker != *e.Worker {
			return nil, invalid
		}
		p.worker = *e.Worker
		if status == "" {
			if !p.begin.IsZero() {
				return nil, invalid
			}
			p.begin = e.Time
			if origin.IsZero() || p.begin.Before(origin) {
				origin = p.begin
			}
		} else {
			if !p.end.IsZero() {
				return nil, invalid
			}
			p.end = e.Time
			p.status = status
		}
		pairs[k] = p
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(pairs) == 0 {
		return nil, invalid
	}
	var rows []attempt
	for k, p := range pairs {
		if p.begin.IsZero() || p.end.Before(p.begin) {
			return nil, invalid
		}
		if k.n > 1 {
			prev := pairs[key{k.id, k.n - 1}]
			if prev.status != "retry" || prev.end.After(p.begin) {
				return nil, invalid
			}
		}
		if p.status == "retry" && pairs[key{k.id, k.n + 1}].begin.IsZero() {
			return nil, invalid
		}
		rows = append(rows, attempt{k.id, p.worker, k.n, float64(p.begin.Sub(origin)) / 1e6, float64(p.end.Sub(origin)) / 1e6, p.status})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Start != rows[j].Start {
			return rows[i].Start < rows[j].Start
		}
		if rows[i].Job != rows[j].Job {
			return rows[i].Job < rows[j].Job
		}
		return rows[i].Number < rows[j].Number
	})
	// A worker processes its jobs serially. Reject mixed runs and clock
	// regressions that would draw two attempts on top of one another.
	until := make(map[int]float64)
	for _, a := range rows {
		if a.Start < until[a.Worker] {
			return nil, invalid
		}
		until[a.Worker] = a.End
	}
	return rows, nil
}

func render(w io.Writer, rows []attempt) error {
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	_, err = w.Write(bytes.Replace(viewer, []byte("/*TRACE*/ []"), data, 1))
	return err
}

func record(ctx context.Context) (io.Reader, error) {
	var buf bytes.Buffer
	q := queue.NewQueue(queue.Config{MaxAttempts: 3})
	batch := []struct{ ms, failures int }{
		{127, 0}, {92, 1}, {213, 0}, {146, 0}, {81, 3}, {182, 0},
		{86, 0}, {112, 1}, {144, 0}, {77, 0}, {154, 0}, {103, 0},
	}
	for range batch {
		if _, err := q.Submit(ctx, "sample", nil); err != nil {
			return nil, err
		}
	}
	work := func(ctx context.Context, j queue.Job) error {
		id, _ := strconv.Atoi(j.ID)
		item := batch[id-1]
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(item.ms) * time.Millisecond):
		}
		if j.Attempts <= item.failures {
			return errors.New("sample failure")
		}
		return nil
	}
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	pool := queue.NewWorkerPool(q, map[string]queue.Handler{"sample": work}, queue.WorkerConfig{NumWorkers: 3, BaseBackoff: 185 * time.Millisecond, Logger: logger})
	pool.Start(ctx)
	defer pool.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			stats := q.Stats()
			if stats.Completed+stats.Failed == len(batch) {
				return &buf, nil
			}
		}
	}
}

func run(input string, out io.Writer) error {
	var trace io.Reader
	if input != "" {
		f, err := os.Open(input)
		if err != nil {
			return err
		}
		defer f.Close()
		trace = f
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var err error
		trace, err = record(ctx)
		if err != nil {
			return err
		}
	}
	rows, err := readTrace(trace)
	if err != nil {
		return err
	}
	return render(out, rows)
}

func main() {
	input := flag.String("input", "", "JSON worker log from one complete run (default runs a sample)")
	flag.Parse()
	if err := run(*input, os.Stdout); err != nil {
		code := "REPLAY_IO"
		if errors.Is(err, invalid) {
			code = "INCOMPLETE_OR_INVALID_TRACE"
		}
		fmt.Fprintf(os.Stderr, `{"version":"1.0.0","operation":"replay","code":%q}`+"\n", code)
		os.Exit(1)
	}
}
