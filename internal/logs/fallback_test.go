package logs

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/jratienza65/intermodal/internal/config"
	"github.com/jratienza65/intermodal/internal/railway"
	"github.com/jratienza65/intermodal/internal/target"
	"github.com/jratienza65/intermodal/internal/telemetry"
)

var errTooBroad = &railway.GraphQLError{Messages: []string{"This log query scans too much data. Narrow the time range or add a filter (service, deployment, or text) and try again."}}

// broadSource refuses environmentLogs as too broad (while broad is set, and
// for @deployment filters too unless deploymentOK) and serves deploymentLogs
// from lines, by deployment. Like Railway, deploymentLogs over the limit
// returns the newest limit+1 lines, so a caller that trusted a full result
// would lose the oldest.
type broadSource struct {
	fakeSource

	mu           sync.Mutex
	broad        bool
	deploymentOK bool
	lines        []railway.LogEntry // sorted
	envCalls     int
	envFilters   []string
	depCalls     []string
}

func (s *broadSource) EnvironmentLogsPage(_ context.Context, p railway.LogPageParams) ([]railway.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.envCalls++
	s.envFilters = append(s.envFilters, p.Filter)
	dep, byDeployment := strings.CutPrefix(strings.Fields(p.Filter + " x")[0], "@deployment:")
	if s.broad && !(byDeployment && s.deploymentOK) {
		return nil, errTooBroad
	}
	var out []railway.LogEntry
	for _, e := range s.lines {
		if byDeployment && e.Tags.DeploymentID != dep {
			continue
		}
		if ts, _ := time.Parse(time.RFC3339Nano, e.Timestamp); !ts.Before(p.Anchor) {
			out = append(out, e)
			if len(out) > p.AfterLimit {
				break
			}
		}
	}
	return out, nil
}

func (s *broadSource) DeploymentLogsRange(_ context.Context, p railway.DeploymentLogsParams) ([]railway.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.depCalls = append(s.depCalls, p.DeploymentID)
	var out []railway.LogEntry
	for _, e := range s.lines {
		ts, _ := time.Parse(time.RFC3339Nano, e.Timestamp)
		if e.Tags.DeploymentID == p.DeploymentID && !ts.Before(p.Start.Truncate(time.Millisecond)) && ts.Before(p.End) {
			out = append(out, e)
		}
	}
	if len(out) > p.Limit+1 {
		out = out[len(out)-p.Limit-1:]
	}
	return out, nil
}

func depLineAt(ts time.Time, dep, msg string) railway.LogEntry {
	e := lineAt(ts, msg)
	e.Tags.DeploymentID = dep
	return e
}

func fallbackHarness(t *testing.T, src logSource, s *fakeSink) (*pollHarness, *poller, target.Target) {
	t.Helper()
	cfg := pollConfig()
	cfg.LogDeployScope = config.LogDeployScopeService
	h := newPollHarness(t, src, cfg, sinks(s))
	tg := oneTarget()
	tg.Services[0].DeploymentID = "dep-1"
	h.m.targets = map[string]target.Target{testEnvID: tg}
	p := h.m.deployPoller(testEnvID, tg, &tg.Services[0], testNow)
	return h, p, tg
}

func TestFallsBackToDeploymentLogsWhenTooBroad(t *testing.T) {
	src := &broadSource{broad: true}
	base := testNow.Add(-30 * time.Minute)
	for i := range 12000 { // 12000 lines in 20 minutes: 10/s, windows fill up
		src.lines = append(src.lines, depLineAt(base.Add(time.Duration(i)*100*time.Millisecond), "dep-1", "line-"+strconv.Itoa(i)))
	}
	s := &fakeSink{name: "a"}
	h, p, _ := fallbackHarness(t, src, s)
	labels := []string{"deploy", testProjName, testEnvName, testSvcName, modeDeploymentLogs.String()}
	q0 := testutil.ToFloat64(telemetry.LogFallbackQueries.WithLabelValues(labels...))

	cur := Cursor{TS: base.Add(-time.Second)}
	n, err := h.m.pollOnce(h.ctx, p, &cur)
	if err != nil {
		t.Fatal(err)
	}
	if n != 12000 {
		t.Fatalf("delivered %d, want 12000", n)
	}
	for msg, c := range messages(s) {
		if c != 1 {
			t.Fatalf("%s delivered %d times", msg, c)
		}
	}
	if want := testNow.Add(-20 * time.Second); !cur.TS.Equal(want) {
		t.Fatalf("cursor %v, want the horizon %v", cur.TS, want)
	}
	if got := testutil.ToFloat64(telemetry.LogFallbackActive.WithLabelValues(labels...)); got != 1 {
		t.Fatalf("fallback_active = %v, want 1", got)
	}
	if got := testutil.ToFloat64(telemetry.LogFallbackQueries.WithLabelValues(labels...)) - q0; got != float64(len(src.depCalls)) || got == 0 {
		t.Fatalf("fallback queries counted %v, made %d", got, len(src.depCalls))
	}
	for _, d := range src.depCalls {
		if d != "dep-1" {
			t.Fatalf("queried deployment %q", d)
		}
	}

	// Within fallbackRetry the environment query is not tried again.
	env := src.envCalls
	src.lines = append(src.lines, depLineAt(testNow.Add(-10*time.Second), "dep-1", "later"))
	h.now = testNow.Add(10 * time.Minute)
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatal(err)
	}
	if src.envCalls != env || messages(s)["later"] != 1 {
		t.Fatalf("env calls %d->%d, later delivered %d", env, src.envCalls, messages(s)["later"])
	}

	// After fallbackRetry, and once Railway accepts it, the environment
	// query is back.
	src.broad = false
	h.now = testNow.Add(fallbackRetry + 11*time.Minute)
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatal(err)
	}
	deps := len(src.depCalls)
	h.now = h.now.Add(time.Minute)
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatal(err)
	}
	if src.envCalls == env || len(src.depCalls) != deps {
		t.Fatalf("env calls %d (was %d), deployment calls %d (was %d): want the environment query again", src.envCalls, env, len(src.depCalls), deps)
	}
	if n := testutil.CollectAndCount(telemetry.LogFallbackActive); n != 0 {
		t.Fatalf("%d fallback_active series after returning, want none", n)
	}
}

func TestFallbackFollowsARedeploy(t *testing.T) {
	src := &broadSource{broad: true}
	at := testNow.Add(-5 * time.Minute)
	src.lines = []railway.LogEntry{
		depLineAt(at, "dep-1", "old"),
		depLineAt(at.Add(2*time.Minute), "dep-2", "new"),
	}
	s := &fakeSink{name: "a"}
	h, p, tg := fallbackHarness(t, src, s)
	cur := Cursor{TS: at.Add(-time.Second)}
	h.now = at.Add(time.Minute)
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatal(err)
	}
	tg.Services = []target.Service{{ID: testSvcID, Name: testSvcName, DeploymentID: "dep-2"}}
	h.m.mu.Lock()
	h.m.targets = map[string]target.Target{testEnvID: tg}
	h.m.mu.Unlock()
	h.now = testNow
	if _, err := h.m.pollOnce(h.ctx, p, &cur); err != nil {
		t.Fatal(err)
	}
	if got := messages(s); got["old"] != 1 || got["new"] != 1 {
		t.Fatalf("delivered %v", got)
	}
}

func TestEnvironmentScopeHasNoFallback(t *testing.T) {
	src := &broadSource{broad: true}
	h := newPollHarness(t, src, pollConfig(), sinks(&fakeSink{name: "a"}))
	cur := Cursor{TS: testNow.Add(-time.Minute)}
	if _, err := h.m.pollOnce(h.ctx, h.deploy(cur.TS), &cur); !errors.Is(err, error(errTooBroad)) {
		t.Fatalf("err = %v, want Railway's refusal", err)
	}
	if len(src.depCalls) != 0 {
		t.Fatal("environment scope used deploymentLogs")
	}
}

func TestFallsBackToTheDeploymentFilterFirst(t *testing.T) {
	src := &broadSource{broad: true, deploymentOK: true}
	base := testNow.Add(-10 * time.Minute)
	for i := range 2500 {
		src.lines = append(src.lines, depLineAt(base.Add(time.Duration(i)*200*time.Millisecond), "dep-1", "line-"+strconv.Itoa(i)))
	}
	s := &fakeSink{name: "a"}
	h, p, _ := fallbackHarness(t, src, s)
	h.m.deployFilter = "-@level:debug"

	cur := Cursor{TS: base.Add(-time.Second)}
	n, err := h.m.pollOnce(h.ctx, p, &cur)
	if err != nil || n != 2500 {
		t.Fatalf("delivered %d, %v; want 2500", n, err)
	}
	if len(src.depCalls) != 0 {
		t.Fatalf("used deploymentLogs %d times; the @deployment query was accepted", len(src.depCalls))
	}
	if p.mode != modeDeployment {
		t.Fatalf("mode %v, want %v", p.mode, modeDeployment)
	}
	if got := src.envFilters[len(src.envFilters)-1]; got != "@deployment:dep-1 -@level:debug" {
		t.Fatalf("filter %q", got)
	}
	labels := []string{"deploy", testProjName, testEnvName, testSvcName, modeDeployment.String()}
	if got := testutil.ToFloat64(telemetry.LogFallbackActive.WithLabelValues(labels...)); got != 1 {
		t.Fatalf("fallback_active{mode=deployment_filter} = %v, want 1", got)
	}
}
