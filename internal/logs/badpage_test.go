package logs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/jratienza65/intermodal/internal/railway"
	"github.com/jratienza65/intermodal/internal/telemetry"
)

// sizedSource is a pagedSource whose responses fail like an oversized or
// broken Railway body: a page with more than maxLines lines is too large,
// and a page holding a line whose message is in poison cannot be decoded.
type sizedSource struct {
	pagedSource
	maxLines int
	poison   map[string]bool
	calls    []int // AfterLimit of each query
}

func (s *sizedSource) EnvironmentLogsPage(ctx context.Context, p railway.LogPageParams) ([]railway.LogEntry, error) {
	page, _ := s.pagedSource.EnvironmentLogsPage(ctx, p)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, p.AfterLimit)
	if s.maxLines > 0 && len(page) > s.maxLines {
		return nil, &railway.BodyError{Op: "page", Status: 200, ContentLength: -1, Read: 8<<20 + 1, TooLarge: true}
	}
	for _, e := range page {
		if s.poison[e.Message] {
			return nil, &railway.BodyError{Op: "page", Status: 200, ContentLength: -1, Read: 10, Err: errors.New("unexpected end of JSON input")}
		}
	}
	return page, nil
}

func gapCount(reason string) (n, seconds float64) {
	l := []string{"deploy", testProjName, testEnvName, "", reason}
	return testutil.ToFloat64(telemetry.LogGaps.WithLabelValues(l...)),
		testutil.ToFloat64(telemetry.LogGapSeconds.WithLabelValues(l...))
}

func TestPollShrinksOversizedPages(t *testing.T) {
	src := &sizedSource{maxLines: 300}
	base := testNow.Add(-10 * time.Minute)
	for i := range 2000 {
		src.add(lineAt(base.Add(time.Duration(i)*100*time.Millisecond), "line-"+strconv.Itoa(i)))
	}
	s := &fakeSink{name: "a"}
	h := newPollHarness(t, src, pollConfig(), sinks(s))
	gaps0, _ := gapCount(gapUnreadable)

	cur := Cursor{TS: base.Add(-time.Second)}
	n, err := h.m.pollOnce(h.ctx, h.deploy(cur.TS), &cur)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2000 {
		t.Fatalf("delivered %d, want 2000", n)
	}
	for msg, c := range messages(s) {
		if c != 1 {
			t.Fatalf("%s delivered %d times", msg, c)
		}
	}
	if gaps, _ := gapCount(gapUnreadable); gaps != gaps0 {
		t.Fatalf("%v unreadable-page gaps, want none: a smaller page reads fine", gaps-gaps0)
	}
	if src.calls[0] != pollPageSize || src.calls[1] != pollPageSize/2 {
		t.Fatalf("limits %v, want %d then %d", src.calls[:2], pollPageSize, pollPageSize/2)
	}
}

func TestPollSkipsAnUnreadableLineAfterRetries(t *testing.T) {
	src := &sizedSource{poison: map[string]bool{"bad": true}}
	base := testNow.Add(-10 * time.Minute)
	for i := range 20 {
		src.add(lineAt(base.Add(time.Duration(i)*2*time.Second), "line-"+strconv.Itoa(i)))
	}
	bad := base.Add(10*2*time.Second + 500*time.Millisecond) // just after line-10
	src.add(lineAt(bad, "bad"))
	sortByTimestamp(src.deploy)

	s := &fakeSink{name: "a"}
	h := newPollHarness(t, src, pollConfig(), sinks(s))
	var logs bytes.Buffer
	h.m.log = slog.New(slog.NewJSONHandler(&logs, nil))
	gaps0, secs0 := gapCount(gapUnreadable)

	cur := Cursor{TS: base.Add(-time.Second)}
	p := h.deploy(cur.TS)
	for try := 1; try < badPageTries; try++ {
		if _, err := h.m.pollOnce(h.ctx, p, &cur); err == nil {
			t.Fatalf("round %d succeeded, want it to fail and retry", try)
		}
		if want := base.Add(10 * 2 * time.Second); !cur.TS.Equal(want) {
			t.Fatalf("round %d: cursor %v, want it held at line-10 %v", try, cur.TS, want)
		}
	}
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatalf("round %d: %v, want the bad line skipped", badPageTries, err)
	}

	got := messages(s)
	for i := range 20 {
		if msg := "line-" + strconv.Itoa(i); got[msg] != 1 {
			t.Fatalf("%s delivered %d times", msg, got[msg])
		}
	}
	if got["bad"] != 0 {
		t.Fatal("the unreadable line was delivered")
	}
	gaps, secs := gapCount(gapUnreadable)
	if gaps-gaps0 != 1 || secs-secs0 != badPageSkip.Seconds() {
		t.Fatalf("gap %v (%vs), want 1 of %vs", gaps-gaps0, secs-secs0, badPageSkip.Seconds())
	}

	var gap map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) == nil && strings.HasPrefix(rec["msg"].(string), "logs: gap") {
			gap = rec
		}
	}
	from := base.Add(10 * 2 * time.Second)
	if gap == nil || gap["reason"] != gapUnreadable || gap["source"] != "deploy|"+testEnvID ||
		gap["from"] != from.Format(time.RFC3339Nano) || gap["to"] != from.Add(badPageSkip).Format(time.RFC3339Nano) {
		t.Fatalf("gap log line %v", gap)
	}
}

func TestPollGrowsAShrunkPageFullOfOneInstant(t *testing.T) {
	src := &pagedSource{}
	at := testNow.Add(-5 * time.Minute)
	for i := range 6 {
		src.add(lineAt(at, "same-"+strconv.Itoa(i)))
	}
	src.add(lineAt(at.Add(time.Second), "after"))
	s := &fakeSink{name: "a"}
	h := newPollHarness(t, src, pollConfig(), sinks(s))
	ts0, _ := gapCount(gapTimestamp)

	cur := Cursor{TS: at.Add(-time.Second)}
	p := h.deploy(cur.TS)
	p.limit = 2 // shrunk earlier, at another cursor
	p.failAt, p.failLimit = at.Add(-time.Minute), 4
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatal(err)
	}
	if got := messages(s); len(got) != 7 {
		t.Fatalf("delivered %v, want all 7 lines", got)
	}
	if n, _ := gapCount(gapTimestamp); n != ts0 {
		t.Fatal("skipped an instant instead of growing the page")
	}
}

func TestPollSkipsAnInstantWhenALargerPageFailed(t *testing.T) {
	src := &pagedSource{}
	at := testNow.Add(-5 * time.Minute)
	for i := range 6 {
		src.add(lineAt(at, "same-"+strconv.Itoa(i)))
	}
	h := newPollHarness(t, src, pollConfig(), sinks(&fakeSink{name: "a"}))
	ts0, _ := gapCount(gapTimestamp)

	cur := Cursor{TS: at}
	p := h.deploy(cur.TS)
	p.limit = 2
	p.failAt, p.failLimit = at, 4 // a 4-line page at this instant was unreadable
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatal(err)
	}
	if n, _ := gapCount(gapTimestamp); n != ts0+1 {
		t.Fatalf("timestamp gaps %v, want 1", n-ts0)
	}
}
