package logs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jratienza65/intermodal/internal/model"
	"github.com/jratienza65/intermodal/internal/railway"
	"github.com/jratienza65/intermodal/internal/target"
	"github.com/jratienza65/intermodal/internal/telemetry"
)

// Railway's log subscriptions deliver only a fraction of the lines it stores,
// so by default intermodal polls the log history queries instead. Each poller
// owns one source (an environment's deploy logs, or a deployment's HTTP logs)
// and a Cursor. A poll round pages forward from the cursor up to now-settle,
// waits until every sink has accepted the lines, and only then moves and saves
// the cursor. A restart resumes from the saved cursor, so an outage is caught
// up rather than lost. "Accepted" is the sink's own reply: for OTLP that is the
// first collector, and a later hop can still drop the lines.

const (
	// pollPageSize is the afterLimit of each history query.
	pollPageSize = 1000
	// maxKindSkew is how far an environment's HTTP pollers may run ahead of
	// its deploy poller. Behind an OTLP collector a service's deploy and HTTP
	// lines often share one Loki stream, and Loki rejects lines more than 1h
	// behind a stream's newest entry. Without the gate, fast HTTP pollers
	// finish a catch-up first and the deploy lines behind them are rejected.
	maxKindSkew = 45 * time.Minute
	// maxKindLag is how far an HTTP poller may fall behind its environment's
	// deploy poller, the same Loki window seen from the other side. A poller
	// further behind (say, after httpLogs kept failing) would only send lines
	// Loki rejects, silently, so it skips ahead and counts the gap instead.
	// Deploy never waits on HTTP: one broken HTTP poller must not stall the
	// environment's deploy logs.
	maxKindLag = 50 * time.Minute
	// budgetLowWater is the fraction of Railway's hourly request budget under
	// which pollers slow down, in proportion to how little is left.
	budgetLowWater = 0.2
	// maxThrottle caps that slowdown, as a multiple of the normal wait.
	maxThrottle = 20
	// catchUpPageWait is the wait between pages of one round while throttled.
	catchUpPageWait = time.Second
	// badPageTries is how many rounds a page that is unreadable even at one
	// line is retried before it is skipped. Rounds back off, so this is a few
	// minutes: long enough to ride out a passing fault, short enough that one
	// bad line cannot stall a source for hours.
	badPageTries = 5
	// badPageSkip is how far past an unreadable one-line page the cursor
	// moves. The bad line is at or after the cursor, its exact time unknown.
	badPageSkip = time.Second

	// When Railway refuses a per-service environmentLogs query as scanning
	// too much data, the poller first narrows the same query to the
	// service's active deployment (@deployment:<id>). If Railway refuses
	// that too, it reads the deployment with deploymentLogs, a time window
	// at a time: a full, oversized or refused result halves the window.
	// After fallbackRetry it tries the @service query again.
	fallbackRetry     = 30 * time.Minute
	fallbackLimit     = 5000
	fallbackWindow    = 5 * time.Minute
	fallbackMaxWindow = time.Hour
	fallbackMinWindow = time.Second
)

// Gap reasons: why a poller skipped part of its source. Each skip is counted
// in intermodal_log_gap_seconds_total and logged as a "logs: gap" line with
// its exact edges, so it can be backfilled.
const (
	gapCatchUp    = "catch_up"        // cursor older than INTERMODAL_LOG_MAX_CATCHUP
	gapKindLag    = "kind_lag"        // HTTP too far behind its deploy logs for Loki
	gapUnreadable = "unreadable_page" // a one-line page still could not be read
	gapTimestamp  = "timestamp"       // more than a page of lines at one instant
	gapDense      = "dense_window"    // more than fallbackLimit lines in fallbackMinWindow
)

// fallbackMode is how a per-service deploy poller reads its service.
type fallbackMode int

const (
	modeService        fallbackMode = iota // environmentLogs, @service:<id>
	modeDeployment                         // environmentLogs, @deployment:<active id>
	modeDeploymentLogs                     // deploymentLogs windows on the active deployment
)

func (f fallbackMode) String() string {
	switch f {
	case modeDeployment:
		return "deployment_filter"
	case modeDeploymentLogs:
		return "deployment_logs"
	}
	return "service_filter"
}

var errDelivery = errors.New("a sink dropped part of the page")

// pollEntry is one fetched line, converted and hashed.
type pollEntry struct {
	ts   time.Time
	hash string
	rec  model.LogRecord
}

// poller is one polled log source.
type poller struct {
	key   string // cursor key
	kind  model.LogKind
	start time.Time // where to begin when no cursor is stored
	// Lag gauge labels.
	project, environment, service string
	fetch                         func(ctx context.Context, anchor time.Time, limit int) ([]pollEntry, error)
	// gate, when set, caps the horizon: lines past it wait for a later round.
	gate func() (time.Time, bool)
	// floor, when set, is the oldest position worth reading; a cursor behind
	// it skips ahead.
	floor func() (time.Time, bool)

	// pos is the live cursor timestamp (unix nanoseconds), read by gates and
	// by the lag metric.
	pos atomic.Int64
	lag *telemetry.CursorTracker

	// retire is closed when the source has left discovery (a replaced
	// deployment). The poller then drains up to retireAt + settle and exits.
	retire   chan struct{}
	retireAt time.Time

	// limit is the current page size, 0 meaning pollPageSize. It halves
	// when a page comes back unreadable (too large, cut short, invalid JSON)
	// and doubles back after each good page. Only the poller's goroutine
	// touches it, and badAt/badTries.
	limit int
	// badAt and badTries count rounds in which the page at badAt was
	// unreadable even at one line.
	badAt    time.Time
	badTries int
	// failAt and failLimit are the cursor and page size of the last
	// unreadable page, so a page full of one timestamp knows whether a
	// larger page is worth trying.
	failAt    time.Time
	failLimit int

	// fallback, set on per-service deploy pollers, reads [start, end] of the
	// service's active deployment with deploymentLogs. mode is how the
	// service is read now, fallbackUntil when to go back to modeService,
	// and window the current deploymentLogs window width.
	fallback      func(ctx context.Context, start, end time.Time, limit int) ([]pollEntry, error)
	mode          fallbackMode
	fallbackUntil time.Time
	window        time.Duration
}

func (p *poller) pageLimit() int {
	if p.limit <= 0 || p.limit > pollPageSize {
		return pollPageSize
	}
	return p.limit
}

// setCursor publishes the poller's position.
func (p *poller) setCursor(ts time.Time) {
	p.pos.Store(ts.UnixNano())
	if p.lag != nil {
		p.lag.Set(ts)
	}
}

func (p *poller) position() time.Time { return time.Unix(0, p.pos.Load()) }

// deployPoller polls deploy logs: one environment's (svc nil, one query
// covers every service), or one service's, through a @service:<id> filter
// on the same environment query. A per-service poller that Railway refuses
// falls back to its active deployment; see fallbackMode.
func (m *Manager) deployPoller(env string, tg target.Target, svc *target.Service, start time.Time) *poller {
	key, service := "deploy|"+env, ""
	if svc != nil {
		key += "|" + svc.ID
		service = svc.Name
	}
	p := &poller{
		key: key, kind: model.KindDeploy, start: start,
		project: tg.ProjectName, environment: tg.EnvironmentName, service: service,
		retire: make(chan struct{}),
	}
	p.fetch = func(ctx context.Context, anchor time.Time, limit int) ([]pollEntry, error) {
		filter := m.deployFilter
		if svc != nil {
			filter = serviceFilter(svc.ID, m.deployFilter)
			if p.mode == modeDeployment {
				dep := m.activeDeployment(env, svc.ID)
				if dep == "" {
					return nil, fmt.Errorf("logs: no active deployment for service %s", svc.ID)
				}
				filter = scopedFilter("@deployment:"+dep, m.deployFilter)
				telemetry.LogFallbackQueries.WithLabelValues(string(p.kind), p.project, p.environment, p.service, p.mode.String()).Inc()
			}
		}
		page, err := m.src.EnvironmentLogsPage(ctx, railway.LogPageParams{
			ID: env, Filter: filter, Anchor: anchor, AfterLimit: limit,
		})
		if err != nil {
			return nil, err
		}
		out := make([]pollEntry, 0, len(page))
		for _, e := range page {
			rec, ok := m.convert(e)
			if !ok {
				m.log.Debug("logs: skipping deploy line without a timestamp", "environment_id", env)
				continue
			}
			out = append(out, pollEntry{ts: rec.Timestamp, hash: entryHash(e), rec: rec})
		}
		return out, nil
	}
	if svc != nil {
		p.fallback = m.deploymentFallback(env, tg.ProjectID, svc.ID)
	}
	return p
}

// deploymentFallback reads one service's deploy logs through deploymentLogs
// on its current deployment, looked up at each call so a redeploy is
// followed. Lines a replaced deployment logs after the handover are not
// read in this mode.
func (m *Manager) deploymentFallback(env, projectID, serviceID string) func(context.Context, time.Time, time.Time, int) ([]pollEntry, error) {
	return func(ctx context.Context, start, end time.Time, limit int) ([]pollEntry, error) {
		dep := m.activeDeployment(env, serviceID)
		if dep == "" {
			return nil, fmt.Errorf("logs: no active deployment for service %s", serviceID)
		}
		page, err := m.src.DeploymentLogsRange(ctx, railway.DeploymentLogsParams{
			DeploymentID: dep, Filter: m.deployFilter, Start: start, End: end, Limit: limit,
		})
		if err != nil {
			return nil, err
		}
		out := make([]pollEntry, 0, len(page))
		for _, e := range page {
			// deploymentLogs is scoped to one deployment; fill in any tag it
			// leaves out so the record is attributed like the environment
			// query's.
			if e.Tags.ProjectID == "" {
				e.Tags.ProjectID = projectID
			}
			if e.Tags.EnvironmentID == "" {
				e.Tags.EnvironmentID = env
			}
			if e.Tags.ServiceID == "" {
				e.Tags.ServiceID = serviceID
			}
			if e.Tags.DeploymentID == "" {
				e.Tags.DeploymentID = dep
			}
			rec, ok := m.convert(e)
			if !ok {
				continue
			}
			out = append(out, pollEntry{ts: rec.Timestamp, hash: entryHash(e), rec: rec})
		}
		return out, nil
	}
}

// activeDeployment is the service's current deployment from the last
// discovery, or "".
func (m *Manager) activeDeployment(env, serviceID string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, s := range m.targets[env].Services {
		if s.ID == serviceID {
			return s.DeploymentID
		}
	}
	return ""
}

// httpPoller polls one deployment's HTTP logs.
func (m *Manager) httpPoller(ht svcContext, start time.Time) *poller {
	return &poller{
		key: "http|" + ht.deploymentID, kind: model.KindHTTP, start: start,
		project: ht.projectName, environment: ht.envName, service: ht.serviceName,
		gate: func() (time.Time, bool) {
			d, ok := m.deployPollerOf(m.deploySourceKey(ht.envID, ht.serviceID))
			if !ok {
				return time.Time{}, false
			}
			return d.position().Add(maxKindSkew), true
		},
		floor: func() (time.Time, bool) {
			d, ok := m.deployPollerOf(m.deploySourceKey(ht.envID, ht.serviceID))
			if !ok {
				return time.Time{}, false
			}
			return d.position().Add(-maxKindLag), true
		},
		fetch: func(ctx context.Context, anchor time.Time, limit int) ([]pollEntry, error) {
			page, err := m.src.HTTPLogsPage(ctx, railway.LogPageParams{
				ID: ht.deploymentID, Filter: m.httpFilter, Anchor: anchor, AfterLimit: limit,
			})
			if err != nil {
				return nil, err
			}
			out := make([]pollEntry, 0, len(page))
			for _, e := range page {
				rec, ok := m.convertHTTP(e, ht)
				if !ok {
					m.log.Debug("logs: skipping http line without a timestamp", "deployment_id", ht.deploymentID)
					continue
				}
				out = append(out, pollEntry{ts: rec.Timestamp, hash: entryHash(e), rec: rec})
			}
			return out, nil
		},
		retire: make(chan struct{}),
	}
}

// serviceFilter narrows a deploy-log query to one service, keeping the user's
// INTERMODAL_LOG_FILTER. A filter with OR is grouped so the service term
// applies to every alternative, not only the first.
func serviceFilter(serviceID, userFilter string) string {
	return scopedFilter("@service:"+serviceID, userFilter)
}

// scopedFilter prefixes the user's filter with a scope term such as
// @service:<id> or @deployment:<id>.
func scopedFilter(f, userFilter string) string {
	userFilter = strings.TrimSpace(userFilter)
	switch {
	case userFilter == "":
		return f
	case strings.Contains(" "+strings.ToUpper(userFilter)+" ", " OR "):
		return f + " (" + userFilter + ")"
	default:
		return f + " " + userFilter
	}
}

func (m *Manager) deployPollerOf(key string) (*poller, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.deployPollers[key]
	return d, ok
}

// entryHash identifies a raw Railway line, to recognise it when a page
// boundary returns it again.
func entryHash(e any) string {
	b, _ := json.Marshal(e)
	h := fnv.New64a()
	h.Write(b)
	return strconv.FormatUint(h.Sum64(), 16)
}

// runPoller polls one source until ctx ends, or until a retired source has
// been drained.
func (m *Manager) runPoller(ctx context.Context, p *poller) {
	cur, ok := m.cursors.Load(p.key)
	if ok {
		m.log.Info("logs: resuming from stored cursor", "source", p.key, "cursor", cur.TS)
	} else {
		cur = Cursor{TS: p.start}
	}
	p.lag = telemetry.LogCursorLag.Track(string(p.kind), p.project, p.environment, p.service, cur.TS)
	defer p.lag.Stop()
	if p.fallback != nil {
		defer p.setMode(modeService)
	}
	p.setCursor(cur.TS)

	interval := m.pollMin
	for {
		n, err := m.pollOnce(ctx, p, &cur)
		if ctx.Err() != nil {
			return
		}
		switch {
		case err != nil:
			telemetry.LogPollErrors.WithLabelValues(string(p.kind)).Inc()
			args := []any{"source", p.key, "cursor", cur.TS, "limit", p.pageLimit(), "err", err}
			if p.fallback == nil && p.kind == model.KindDeploy && railway.IsQueryTooBroad(err) {
				args = append(args, "hint", "set INTERMODAL_LOG_DEPLOY_SCOPE=service: per-service pollers fall back to deploymentLogs")
			}
			m.log.Warn("logs: poll failed; retrying from cursor", args...)
			interval = min(interval*2, m.pollMax)
		case n > 0:
			interval = m.pollMin
		default:
			interval = min(interval*2, m.pollMax)
		}
		if f := budgetThrottle(); f > 1 {
			interval = time.Duration(float64(max(interval, m.pollMax)) * f)
		}

		select {
		case <-p.retire:
			if err == nil && !cur.TS.Before(p.retireAt) {
				m.log.Info("logs: drained retired source", "source", p.key)
				if err := m.cursors.Delete(p.key); err != nil {
					m.log.Warn("logs: delete cursor failed", "source", p.key, "err", err)
				}
				return
			}
			// Lines up to retireAt reach Railway within the settle window, so
			// drain at the fast interval.
			interval = m.pollMin
		default:
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// pollOnce delivers everything from the cursor up to now-settle and returns
// how many lines it delivered. On error the cursor stays at the last page the
// sinks fully wrote.
func (m *Manager) pollOnce(ctx context.Context, p *poller, cur *Cursor) (int, error) {
	now := m.now()
	horizon := now.Add(-m.settle)
	if floor := now.Add(-m.maxCatchUp); cur.TS.Before(floor) {
		telemetry.LogCatchUpSkipped.WithLabelValues(string(p.kind)).Add(floor.Sub(cur.TS).Seconds())
		m.recordGap(p, gapCatchUp, cur.TS, floor)
		*cur = Cursor{TS: floor}
		p.setCursor(cur.TS)
	}
	if p.floor != nil {
		if floor, ok := p.floor(); ok && cur.TS.Before(floor) {
			telemetry.LogCatchUpSkipped.WithLabelValues(string(p.kind)).Add(floor.Sub(cur.TS).Seconds())
			m.recordGap(p, gapKindLag, cur.TS, floor)
			*cur = Cursor{TS: floor}
			p.setCursor(cur.TS)
		}
	}
	if p.gate != nil {
		if g, ok := p.gate(); ok && g.Before(horizon) {
			horizon = g
		}
	}
	if !horizon.After(cur.TS) {
		return 0, nil
	}
	if p.fallback != nil && p.mode != modeService {
		if !now.Before(p.fallbackUntil) {
			p.setMode(modeService)
			m.log.Info("logs: trying the per-service log query again", "source", p.key)
		} else if p.mode == modeDeploymentLogs {
			return m.pollWindows(ctx, p, cur, horizon)
		}
	}

	delivered := 0
	for first := true; ; first = false {
		if f := budgetThrottle(); f > 1 && !first {
			select {
			case <-ctx.Done():
				return delivered, ctx.Err()
			case <-time.After(time.Duration(float64(catchUpPageWait) * f)):
			}
		}
		limit := p.pageLimit()
		page, err := p.fetch(ctx, cur.TS, limit)
		if p.fallback != nil && p.mode != modeDeploymentLogs && railway.IsQueryTooBroad(err) {
			// Railway will not run this query at any page size (nor for an
			// empty minute: the refusal is about the service, not the
			// window). Narrow to the active deployment; failing that, read
			// it with deploymentLogs.
			next := modeDeployment
			if p.mode == modeDeployment {
				next = modeDeploymentLogs
			}
			p.setMode(next)
			p.fallbackUntil = now.Add(fallbackRetry)
			m.log.Warn("logs: Railway refuses this log query as too broad; narrowing it",
				"source", p.key, "cursor", cur.TS, "mode", next.String(), "retry_service_query_at", p.fallbackUntil, "err", err)
			if next == modeDeploymentLogs {
				n, err := m.pollWindows(ctx, p, cur, horizon)
				return delivered + n, err
			}
			continue
		}
		var bad *railway.BodyError
		if errors.As(err, &bad) {
			skip, err := m.unreadablePage(p, cur, horizon, limit, err)
			if !skip {
				if err != nil {
					return delivered, err
				}
				continue // retry at the smaller page size
			}
			if err := m.cursors.Save(p.key, *cur); err != nil {
				m.log.Warn("logs: save cursor failed", "source", p.key, "err", err)
			}
			if !cur.TS.Before(horizon) {
				break
			}
			continue
		}
		if err != nil {
			return delivered, err
		}
		p.limit = min(limit*2, pollPageSize)
		p.badTries = 0
		sort.SliceStable(page, func(i, j int) bool { return page[i].ts.Before(page[j].ts) })

		next := cur.clone()
		seen := maps.Clone(cur.Seen)
		marks := m.marks()
		beyond := false
		for _, e := range page {
			if e.ts.Before(cur.TS) {
				continue
			}
			if e.ts.After(horizon) {
				beyond = true
				break
			}
			if e.ts.Equal(cur.TS) && seen[e.hash] > 0 {
				seen[e.hash]--
				continue
			}
			if err := m.dispatchWait(ctx, e.rec); err != nil {
				return delivered, err
			}
			delivered++
			next.advance(e.ts, e.hash)
		}
		if err := m.waitWritten(ctx, marks); err != nil {
			return delivered, err
		}

		full := len(page) >= limit
		stuck := full && !beyond && !next.TS.After(cur.TS)
		*cur = next
		p.setCursor(cur.TS)
		if beyond || !full {
			break
		}
		switch {
		case !stuck:
		case limit < pollPageSize && !(p.failAt.Equal(cur.TS) && limit*2 >= p.failLimit):
			// The page was shrunk after an unreadable one and is now full of
			// one timestamp. Ask again at the doubled limit (set above)
			// rather than skip the instant; Seen drops what this page
			// already delivered.
		default:
			// A full page of lines sharing one timestamp: anchorDate cannot
			// page past it. Step over the timestamp; lines beyond this page
			// at that exact instant are lost.
			telemetry.LogTimestampSkips.WithLabelValues(string(p.kind)).Inc()
			m.recordGap(p, gapTimestamp, cur.TS, cur.TS.Add(time.Nanosecond), "limit", limit)
			*cur = Cursor{TS: cur.TS.Add(time.Nanosecond)}
			p.setCursor(cur.TS)
		}
		if err := m.cursors.Save(p.key, *cur); err != nil {
			m.log.Warn("logs: save cursor failed", "source", p.key, "err", err)
		}
	}

	// Everything up to the horizon is delivered, so the cursor can move there
	// even if the source was quiet. That keeps lag honest for idle services.
	if cur.TS.Before(horizon) {
		*cur = Cursor{TS: horizon}
		p.setCursor(cur.TS)
	}
	if err := m.cursors.Save(p.key, *cur); err != nil {
		m.log.Warn("logs: save cursor failed", "source", p.key, "err", err)
	}
	return delivered, nil
}

// pollWindows delivers [cursor, horizon] of a per-service deploy source
// through its deployment fallback, one time window at a time. A window whose
// result is full, oversized, or refused as too broad is halved and asked
// again; after a good window the width doubles back, up to
// fallbackMaxWindow. Which lines Railway returns for an over-full window is
// unspecified, so only a result under the limit counts as complete.
func (m *Manager) pollWindows(ctx context.Context, p *poller, cur *Cursor, horizon time.Time) (int, error) {
	if p.window <= 0 {
		p.window = fallbackWindow
	}
	delivered := 0
	for first := true; cur.TS.Before(horizon); first = false {
		if f := budgetThrottle(); f > 1 && !first {
			select {
			case <-ctx.Done():
				return delivered, ctx.Err()
			case <-time.After(time.Duration(float64(catchUpPageWait) * f)):
			}
		}
		end := cur.TS.Add(p.window)
		if end.After(horizon) {
			end = horizon
		}
		// Railway's startDate is inclusive at millisecond precision; start a
		// millisecond early so a rounding there can never drop a line. Lines
		// before the cursor are dropped below and lines at it deduped by
		// Seen. endDate is exclusive: lines at end come in the next window.
		telemetry.LogFallbackQueries.WithLabelValues(string(p.kind), p.project, p.environment, p.service, p.mode.String()).Inc()
		page, err := p.fallback(ctx, cur.TS.Add(-time.Millisecond), end, fallbackLimit)
		var bad *railway.BodyError
		tooMuch := err == nil && len(page) >= fallbackLimit
		if (tooMuch || errors.As(err, &bad) || railway.IsQueryTooBroad(err)) && end.Sub(cur.TS) > fallbackMinWindow {
			p.window = max(end.Sub(cur.TS)/2, fallbackMinWindow)
			continue
		}
		if err != nil && (bad != nil || railway.IsQueryTooBroad(err)) {
			// Unreadable or refused even at the narrowest window. Fail the
			// round so the poller backs off; after badPageTries rounds on
			// this cursor, skip the window.
			if !p.badAt.Equal(cur.TS) {
				p.badAt, p.badTries = cur.TS, 0
			}
			p.badTries++
			if p.badTries < badPageTries {
				return delivered, fmt.Errorf("deployment-log window unreadable (try %d of %d before skipping it): %w", p.badTries, badPageTries, err)
			}
			p.badTries = 0
			m.recordGap(p, gapUnreadable, cur.TS, end, "err", err)
			*cur = Cursor{TS: end}
			p.setCursor(cur.TS)
			if err := m.cursors.Save(p.key, *cur); err != nil {
				m.log.Warn("logs: save cursor failed", "source", p.key, "err", err)
			}
			continue
		}
		if err != nil {
			return delivered, err
		}
		p.badTries = 0
		sort.SliceStable(page, func(i, j int) bool { return page[i].ts.Before(page[j].ts) })

		next := cur.clone()
		seen := maps.Clone(cur.Seen)
		marks := m.marks()
		for _, e := range page {
			if e.ts.Before(cur.TS) || e.ts.After(end) {
				continue
			}
			if e.ts.Equal(cur.TS) && seen[e.hash] > 0 {
				seen[e.hash]--
				continue
			}
			if err := m.dispatchWait(ctx, e.rec); err != nil {
				return delivered, err
			}
			delivered++
			next.advance(e.ts, e.hash)
		}
		if err := m.waitWritten(ctx, marks); err != nil {
			return delivered, err
		}
		if tooMuch {
			// Still full at the narrowest window: what Railway left out of
			// it is lost.
			m.recordGap(p, gapDense, cur.TS, end, "limit", fallbackLimit)
		}
		*cur = next
		// The window is complete, so the cursor can move to its end. Lines
		// exactly at end were delivered and are in Seen; keep those.
		if cur.TS.Before(end) {
			*cur = Cursor{TS: end}
		}
		p.setCursor(cur.TS)
		if err := m.cursors.Save(p.key, *cur); err != nil {
			m.log.Warn("logs: save cursor failed", "source", p.key, "err", err)
		}
		p.window = min(p.window*2, fallbackMaxWindow)
	}
	return delivered, nil
}

// setMode switches how a per-service deploy poller reads its service and
// updates intermodal_log_fallback_active: 1 on the current fallback mode,
// no series while reading normally.
func (p *poller) setMode(mode fallbackMode) {
	for _, f := range []fallbackMode{modeDeployment, modeDeploymentLogs} {
		labels := []string{string(p.kind), p.project, p.environment, p.service, f.String()}
		if f == mode {
			telemetry.LogFallbackActive.WithLabelValues(labels...).Set(1)
		} else {
			telemetry.LogFallbackActive.DeleteLabelValues(labels...)
		}
	}
	p.mode = mode
	if mode == modeService {
		p.fallbackUntil = time.Time{}
	}
}

// unreadablePage handles a page whose body could not be read: too large for
// the client's cap, cut short, or invalid JSON. It halves the page size and
// asks for a retry (skip false, err nil). At one line it fails the round
// (skip false, err set), so the poller backs off and tries again; after
// badPageTries such rounds on the same cursor it steps the cursor past the
// line, records the gap and returns skip true.
func (m *Manager) unreadablePage(p *poller, cur *Cursor, horizon time.Time, limit int, err error) (skip bool, _ error) {
	p.failAt, p.failLimit = cur.TS, limit
	if limit > 1 {
		p.limit = max(limit/2, 1)
		m.log.Warn("logs: page unreadable; retrying with a smaller page",
			"source", p.key, "anchor", cur.TS, "limit", limit, "next_limit", p.limit, "err", err)
		return false, nil
	}
	if !p.badAt.Equal(cur.TS) {
		p.badAt, p.badTries = cur.TS, 0
	}
	p.badTries++
	if p.badTries < badPageTries {
		return false, fmt.Errorf("one-line page unreadable (try %d of %d before skipping it): %w", p.badTries, badPageTries, err)
	}
	to := cur.TS.Add(badPageSkip)
	if to.After(horizon) {
		to = horizon
	}
	if !to.After(cur.TS) {
		to = cur.TS.Add(time.Nanosecond)
	}
	m.recordGap(p, gapUnreadable, cur.TS, to, "err", err)
	p.badTries = 0
	*cur = Cursor{TS: to}
	p.setCursor(cur.TS)
	return true, nil
}

// recordGap counts and logs a stretch [from, to) of a source that was
// skipped and must be backfilled from Railway to be complete. source is the
// cursor key: deploy|<environment id>[|<service id>] or http|<deployment id>.
func (m *Manager) recordGap(p *poller, reason string, from, to time.Time, attrs ...any) {
	labels := []string{string(p.kind), p.project, p.environment, p.service, reason}
	telemetry.LogGaps.WithLabelValues(labels...).Inc()
	telemetry.LogGapSeconds.WithLabelValues(labels...).Add(to.Sub(from).Seconds())
	args := append([]any{
		"reason", reason, "source", p.key, "kind", string(p.kind),
		"project", p.project, "environment", p.environment, "service", p.service,
		"from", from.UTC().Format(time.RFC3339Nano), "to", to.UTC().Format(time.RFC3339Nano),
		"seconds", to.Sub(from).Seconds(),
	}, attrs...)
	m.log.Warn("logs: gap; these lines were skipped, backfill them from Railway", args...)
}

// budgetThrottle returns how much to stretch waits: 1 while more than
// budgetLowWater of Railway's request budget is left, rising in proportion
// as it runs out, up to maxThrottle. The budget is per token, so other
// intermodal instances and tools on the same token draw from it too.
func budgetThrottle() float64 {
	remaining, limit := telemetry.RateLimitBudget()
	if remaining < 0 || limit <= 0 {
		return 1
	}
	frac := float64(remaining) / float64(limit)
	if frac >= budgetLowWater {
		return 1
	}
	if remaining == 0 {
		return maxThrottle
	}
	return min(budgetLowWater/frac, maxThrottle)
}

// dispatchWait is dispatch with backpressure: it blocks while a sink queue is
// full instead of dropping.
func (m *Manager) dispatchWait(ctx context.Context, rec model.LogRecord) error {
	telemetry.LogsReceived.Inc()
	if !inScope(m.services, rec.ServiceID, rec.ServiceName) {
		return nil
	}
	for _, w := range m.workers {
		if err := w.enqueueWait(ctx, rec); err != nil {
			return err
		}
	}
	return nil
}

// marks snapshots every worker's queue position.
func (m *Manager) marks() []uint64 {
	out := make([]uint64, len(m.workers))
	for i, w := range m.workers {
		out[i] = w.mark()
	}
	return out
}

// waitWritten waits until every worker has written what was enqueued since
// marks, and fails if any of it was dropped.
func (m *Manager) waitWritten(ctx context.Context, marks []uint64) error {
	for i, w := range m.workers {
		ok, err := w.waitWritten(ctx, marks[i])
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w (sink %s)", errDelivery, w.sink.Name())
		}
	}
	return nil
}
