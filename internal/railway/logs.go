package railway

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// LogStreamParams configures an environmentLogs subscription.
type LogStreamParams struct {
	EnvironmentID string
	// Filter is Railway's log filter DSL, e.g. "@service:<id>" or "@level:error".
	Filter string
	// AfterDate resumes streaming after this instant (used on reconnect to
	// minimize gaps). Zero means "only new logs from now".
	AfterDate time.Time
	// BeforeLimit is how many historical lines to backfill on connect. Keep at
	// 0 for a drain to avoid re-delivering old logs on every reconnect.
	BeforeLimit int
}

const environmentLogsSubscription = `subscription intermodalEnvironmentLogs($environmentId: String!, $filter: String, $beforeLimit: Int!, $beforeDate: String, $anchorDate: String, $afterDate: String, $afterLimit: Int) {
  environmentLogs(environmentId: $environmentId, filter: $filter, beforeDate: $beforeDate, anchorDate: $anchorDate, afterDate: $afterDate, beforeLimit: $beforeLimit, afterLimit: $afterLimit) {
    timestamp
    message
    severity
    tags { projectId environmentId pluginId serviceId deploymentId deploymentInstanceId snapshotId }
    attributes { key value }
  }
}`

// StreamEnvironmentLogs opens a real-time subscription for an environment's
// logs and calls fn for each entry. It blocks until ctx is cancelled (returns
// nil) or the connection fails (returns the error, so the caller can reconnect).
func (c *Client) StreamEnvironmentLogs(ctx context.Context, p LogStreamParams, fn func(LogEntry) error) error {
	vars := map[string]any{
		"environmentId": p.EnvironmentID,
		"beforeLimit":   p.BeforeLimit,
	}
	if p.Filter != "" {
		vars["filter"] = p.Filter
	}
	if !p.AfterDate.IsZero() {
		vars["afterDate"] = p.AfterDate.UTC().Format(time.RFC3339Nano)
	}

	return c.subscribe(ctx, environmentLogsSubscription, vars, func(data json.RawMessage) error {
		var res struct {
			EnvironmentLogs []LogEntry `json:"environmentLogs"`
		}
		if err := json.Unmarshal(data, &res); err != nil {
			return err
		}
		for _, e := range res.EnvironmentLogs {
			if err := fn(e); err != nil {
				return err
			}
		}
		return nil
	})
}

// HTTPLogStreamParams configures an httpLogs (edge/router) subscription. HTTP
// logs are keyed by a single deployment and only exist for services with a
// public domain.
type HTTPLogStreamParams struct {
	DeploymentID string
	// Filter is Railway's HTTP-log filter DSL, e.g. "@httpStatus:>=500" or
	// "@path:/api".
	Filter      string
	AfterDate   time.Time
	BeforeLimit int
}

const httpLogsSubscription = `subscription intermodalHttpLogs($deploymentId: String!, $filter: String, $beforeLimit: Int!, $beforeDate: String, $anchorDate: String, $afterDate: String, $afterLimit: Int) {
  httpLogs(deploymentId: $deploymentId, filter: $filter, beforeDate: $beforeDate, anchorDate: $anchorDate, afterDate: $afterDate, beforeLimit: $beforeLimit, afterLimit: $afterLimit) {
    timestamp
    requestId
    method
    path
    host
    httpStatus
    upstreamProto
    downstreamProto
    responseDetails
    totalDuration
    upstreamAddress
    upstreamErrors
    clientUa
    upstreamRqDuration
    txBytes
    rxBytes
    srcIp
    edgeRegion
    deploymentId
    deploymentInstanceId
  }
}`

// StreamHTTPLogs opens a real-time subscription for a deployment's HTTP/edge
// logs and calls fn for each entry. It blocks until ctx is cancelled (returns
// nil) or the connection fails (returns the error, so the caller can reconnect).
func (c *Client) StreamHTTPLogs(ctx context.Context, p HTTPLogStreamParams, fn func(HTTPLogEntry) error) error {
	vars := map[string]any{
		"deploymentId": p.DeploymentID,
		"beforeLimit":  p.BeforeLimit,
	}
	if p.Filter != "" {
		vars["filter"] = p.Filter
	}
	if !p.AfterDate.IsZero() {
		vars["afterDate"] = p.AfterDate.UTC().Format(time.RFC3339Nano)
	}

	return c.subscribe(ctx, httpLogsSubscription, vars, func(data json.RawMessage) error {
		var res struct {
			HTTPLogs []HTTPLogEntry `json:"httpLogs"`
		}
		if err := json.Unmarshal(data, &res); err != nil {
			return err
		}
		for _, e := range res.HTTPLogs {
			if err := fn(e); err != nil {
				return err
			}
		}
		return nil
	})
}

// BuildLogStreamParams configures a buildLogs subscription. Build logs are a
// single deployment's build output — a finite stream that completes when the
// build's logs have been delivered (so this is a one-shot fetch, not a
// long-lived subscription).
type BuildLogStreamParams struct {
	DeploymentID string
	Filter       string
	Limit        int
}

const buildLogsSubscription = `subscription intermodalBuildLogs($deploymentId: String!, $filter: String, $limit: Int) {
  buildLogs(deploymentId: $deploymentId, filter: $filter, limit: $limit) {
    timestamp
    message
    severity
    tags { projectId environmentId pluginId serviceId deploymentId deploymentInstanceId snapshotId }
    attributes { key value }
  }
}`

// StreamBuildLogs streams a deployment's build logs and calls fn for each line.
// It returns when the build stream completes (nil), ctx is cancelled (nil), or
// the connection fails (error). Build logs reuse the LogEntry shape.
func (c *Client) StreamBuildLogs(ctx context.Context, p BuildLogStreamParams, fn func(LogEntry) error) error {
	vars := map[string]any{"deploymentId": p.DeploymentID}
	if p.Filter != "" {
		vars["filter"] = p.Filter
	}
	if p.Limit > 0 {
		vars["limit"] = p.Limit
	}

	return c.subscribe(ctx, buildLogsSubscription, vars, func(data json.RawMessage) error {
		var res struct {
			BuildLogs []LogEntry `json:"buildLogs"`
		}
		if err := json.Unmarshal(data, &res); err != nil {
			return err
		}
		for _, e := range res.BuildLogs {
			if err := fn(e); err != nil {
				return err
			}
		}
		return nil
	})
}

// LogPageParams selects one page of logs that start at an anchor. Railway's
// log history queries take anchorDate + afterLimit: they return up to
// AfterLimit lines at or after Anchor, oldest first. Other combinations do not
// page reliably: afterDate without an anchor ignores the date and returns the
// newest lines, and beforeDate returns lines newer than the date.
type LogPageParams struct {
	// ID is the environment ID for EnvironmentLogsPage and the deployment ID
	// for HTTPLogsPage.
	ID         string
	Filter     string
	Anchor     time.Time
	AfterLimit int
}

func (p LogPageParams) vars(idKey string) map[string]any {
	vars := map[string]any{
		idKey:         p.ID,
		"anchorDate":  p.Anchor.UTC().Format(time.RFC3339Nano),
		"beforeLimit": 0,
		"afterLimit":  p.AfterLimit,
	}
	if p.Filter != "" {
		vars["filter"] = p.Filter
	}
	return vars
}

const environmentLogsQuery = `query intermodalEnvironmentLogsPage($environmentId: String!, $filter: String, $beforeLimit: Int!, $anchorDate: String, $afterLimit: Int) {
  environmentLogs(environmentId: $environmentId, filter: $filter, anchorDate: $anchorDate, beforeLimit: $beforeLimit, afterLimit: $afterLimit) {
    timestamp
    message
    severity
    tags { projectId environmentId pluginId serviceId deploymentId deploymentInstanceId snapshotId }
    attributes { key value }
  }
}`

// EnvironmentLogsPage fetches one page of an environment's deploy logs
// starting at p.Anchor. Unlike the environmentLogs subscription, the history
// query returns every line Railway holds for the window.
func (c *Client) EnvironmentLogsPage(ctx context.Context, p LogPageParams) ([]LogEntry, error) {
	var res struct {
		EnvironmentLogs []LogEntry `json:"environmentLogs"`
	}
	err := c.Execute(ctx, Request{
		OpName:    "intermodalEnvironmentLogsPage",
		Query:     environmentLogsQuery,
		Variables: p.vars("environmentId"),
	}, &res)
	return res.EnvironmentLogs, err
}

const httpLogsQuery = `query intermodalHttpLogsPage($deploymentId: String!, $filter: String, $beforeLimit: Int!, $anchorDate: String, $afterLimit: Int) {
  httpLogs(deploymentId: $deploymentId, filter: $filter, anchorDate: $anchorDate, beforeLimit: $beforeLimit, afterLimit: $afterLimit) {
    timestamp
    requestId
    method
    path
    host
    httpStatus
    upstreamProto
    downstreamProto
    responseDetails
    totalDuration
    upstreamAddress
    upstreamErrors
    clientUa
    upstreamRqDuration
    txBytes
    rxBytes
    srcIp
    edgeRegion
    deploymentId
    deploymentInstanceId
  }
}`

// HTTPLogsPage fetches one page of a deployment's HTTP/edge logs starting at
// p.Anchor.
func (c *Client) HTTPLogsPage(ctx context.Context, p LogPageParams) ([]HTTPLogEntry, error) {
	var res struct {
		HTTPLogs []HTTPLogEntry `json:"httpLogs"`
	}
	err := c.Execute(ctx, Request{
		OpName:    "intermodalHttpLogsPage",
		Query:     httpLogsQuery,
		Variables: p.vars("deploymentId"),
	}, &res)
	return res.HTTPLogs, err
}

// DeploymentLogsParams selects a time window of one deployment's deploy logs.
// Unlike environmentLogs, deploymentLogs takes a startDate/endDate range and
// a limit, not an anchor. Measured against Railway: startDate is inclusive
// (at millisecond precision, so a few earlier lines in that millisecond come
// back too), endDate is exclusive, and a window holding more than Limit
// lines returns its newest Limit+1. A full result is therefore not the start
// of the window; callers narrow the window instead.
type DeploymentLogsParams struct {
	DeploymentID string
	Filter       string
	Start, End   time.Time
	Limit        int
}

const deploymentLogsQuery = `query intermodalDeploymentLogsRange($deploymentId: String!, $filter: String, $startDate: DateTime, $endDate: DateTime, $limit: Int) {
  deploymentLogs(deploymentId: $deploymentId, filter: $filter, startDate: $startDate, endDate: $endDate, limit: $limit) {
    timestamp
    message
    severity
    tags { projectId environmentId pluginId serviceId deploymentId deploymentInstanceId snapshotId }
    attributes { key value }
  }
}`

// DeploymentLogsRange fetches up to p.Limit deploy-log lines of one
// deployment between p.Start and p.End. It reads one deployment, so Railway
// accepts it for services whose environment-wide query scans too much data.
func (c *Client) DeploymentLogsRange(ctx context.Context, p DeploymentLogsParams) ([]LogEntry, error) {
	vars := map[string]any{
		"deploymentId": p.DeploymentID,
		// DateTime at millisecond precision, widened outward so the
		// window is never narrower than asked.
		"startDate": p.Start.UTC().Truncate(time.Millisecond).Format(msLayout),
		"endDate":   ceilMilli(p.End).Format(msLayout),
		"limit":     p.Limit,
	}
	if p.Filter != "" {
		vars["filter"] = p.Filter
	}
	var res struct {
		DeploymentLogs []LogEntry `json:"deploymentLogs"`
	}
	err := c.Execute(ctx, Request{
		OpName:    "intermodalDeploymentLogsRange",
		Query:     deploymentLogsQuery,
		Variables: vars,
	}, &res)
	return res.DeploymentLogs, err
}

const msLayout = "2006-01-02T15:04:05.000Z07:00"

func ceilMilli(t time.Time) time.Time {
	t = t.UTC()
	if r := t.Truncate(time.Millisecond); !r.Equal(t) {
		return r.Add(time.Millisecond)
	}
	return t
}

// IsQueryTooBroad reports whether Railway refused a log query because it
// would scan too much data ("This log query scans too much data. Narrow the
// time range or add a filter"). Repeating the same query will not help.
func IsQueryTooBroad(err error) bool {
	var ge *GraphQLError
	if !errors.As(err, &ge) {
		return false
	}
	for _, m := range ge.Messages {
		if strings.Contains(strings.ToLower(m), "scans too much data") {
			return true
		}
	}
	return false
}
