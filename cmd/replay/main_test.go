package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
)

func event(ms, worker, job, attempt int, msg string) string {
	return fmt.Sprintf(`{"time":"2026-01-10T10:00:00.%03dZ","msg":%q,"job_id":"%d","worker_id":%d,"attempt":%d,"error":"must-not-leak","job_type":"</script>must-not-leak"}`+"\n", ms, msg, job, worker, attempt)
}

func TestAttempts(t *testing.T) {
	raw := "> " + event(10, 1, 2, 1, "processing job") + event(15, 0, 1, 1, "processing job") + event(36, 1, 2, 1, "job panicked; retry scheduled") + event(100, 0, 1, 1, "job completed") + event(160, 0, 2, 2, "processing job") + event(250, 0, 2, 2, "job failed permanently")
	a, err := readTrace(strings.NewReader(raw))
	if err != nil || len(a) != 3 || a[0].Start != 0 || a[1].Start != 5 || a[0].End != 26 || a[0].Status != "retry" || a[2].Status != "failed" || a[2].Worker != 0 || a[2].End != 240 {
		t.Fatalf("%v / %v", a, err)
	}
	var buf bytes.Buffer
	if err := render(&buf, a); err != nil || strings.Contains(buf.String(), "TRACE") || !strings.Contains(buf.String(), `"job":"2"`) || strings.Contains(buf.String(), "must-not-leak") || !strings.Contains(buf.String(), "Queue Replay") {
		t.Fatal("expected a standalone report without raw log text")
	}
}
func TestRejectMisleadingTimelines(t *testing.T) {
	start := event(1, 0, 1, 1, "processing job")
	end := event(2, 0, 1, 1, "job completed")
	for _, raw := range []string{"", "bad", start, end, start + start + end, start + end + start + end, start + event(0, 0, 1, 1, "job completed"), start + event(2, 1, 1, 1, "job completed"), start + event(2, 0, 1, 1, "job failed; retry scheduled"), start + end + event(3, 0, 1, 2, "processing job") + event(5, 0, 1, 2, "job completed")} {
		if _, err := readTrace(strings.NewReader(raw)); err == nil {
			t.Error("invalid run accepted")
		}
	}
}
func TestDemo(t *testing.T) {
	trace, err := record(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	a, err := readTrace(trace)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, v := range a {
		counts[v.Status]++
	}
	if counts["completed"] != 11 || counts["failed"] != 1 || counts["retry"] < 3 {
		t.Fatal(counts)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := record(ctx); err == nil {
		t.Fatal("did not stop")
	}
}

func TestWorkerExecutesOneJobAtATime(t *testing.T) {
	run := event(1, 0, 1, 1, "processing job") + event(2, 0, 2, 1, "processing job") + event(8, 0, 2, 1, "job completed") + event(10, 0, 1, 1, "job completed")
	if _, err := readTrace(strings.NewReader(run)); err == nil {
		t.Fatal("overlapping jobs on one worker accepted")
	}
}

func TestWhatIfAvailable(t *testing.T) {
	var b bytes.Buffer
	if err := render(&b, []attempt{{"1", 1, 1, 0, 10, "completed"}}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "simulateBatch(") {
		t.Fatal("missing worker simulation")
	}
}
