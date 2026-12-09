package outbox

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

const (
	// DefaultAttributionWindow is how long after sent_at a conversion event is
	// attributed to an emailed user when SummaryOptions.AttributionWindow is 0.
	DefaultAttributionWindow = 14 * 24 * time.Hour
	// MaxAttributionWindow bounds SummaryOptions.AttributionWindow.
	MaxAttributionWindow = 90 * 24 * time.Hour
	// DefaultRecentFailuresLimit is the default maximum number of grouped failure
	// entries returned by Summary.
	DefaultRecentFailuresLimit = 10
	// MaxRecentFailuresLimit bounds SummaryOptions.RecentFailuresLimit.
	MaxRecentFailuresLimit = 50
	// MaxConversionEvents bounds the number of conversion event names accepted
	// by Summary and GET /summary.
	MaxConversionEvents = 20
	// MaxSummaryRange bounds the maximum lookback window for Summary queries
	// and GET /summary?range=all.
	MaxSummaryRange = 365 * 24 * time.Hour
)

// DefaultConversionEvents are the journey event kinds or properties.event_type
// values counted as re-subscribe / recovery conversions when
// SummaryOptions.ConversionEvents is empty.
var DefaultConversionEvents = []string{
	"checkout_paid",
	"subscription_started",
	"subscription_renewed",
}

// ConversionEvent is one user conversion timestamp supplied by a custom
// AttributionQuery implementation.
type ConversionEvent struct {
	UserID     string
	OccurredAt time.Time
}

// AttributionRequest describes the window and conversion event names requested
// from a custom AttributionQuery.
type AttributionRequest struct {
	Scope            string
	Since            time.Time
	Before           time.Time
	ConversionEvents []string
}

// AttributionQuery supplies conversion events from an external source (such as
// a host's subscription table) when journey_events is not on the same database.
type AttributionQuery interface {
	Conversions(ctx context.Context, req AttributionRequest) ([]ConversionEvent, error)
}

// AttributionQueryFunc adapts a function to AttributionQuery.
type AttributionQueryFunc func(ctx context.Context, req AttributionRequest) ([]ConversionEvent, error)

// Conversions calls f(ctx, req).
func (f AttributionQueryFunc) Conversions(ctx context.Context, req AttributionRequest) ([]ConversionEvent, error) {
	return f(ctx, req)
}

// SummaryOptions configures Outbox.Summary.
type SummaryOptions struct {
	// Since, when non-zero, includes outbox records with created_at >= Since.
	Since time.Time
	// Before, when non-zero, includes outbox records with created_at < Before.
	Before time.Time
	// Channel, when non-empty ("email" or "sms"), restricts the summary to one channel.
	Channel string
	// Category, when non-empty, restricts the summary to one category.
	Category string
	// AttributionWindow is how long after sent_at a conversion is attributed to
	// a sent non-sensitive message. Defaults to DefaultAttributionWindow (14d).
	AttributionWindow time.Duration
	// ConversionEvents lists the journey event kinds (or checkout_paid
	// properties->>'event_type' values) counted as conversions. Defaults to
	// DefaultConversionEvents when empty.
	ConversionEvents []string
	// JourneySchema, when non-empty, joins against {JourneySchema}.journey_events
	// for conversion attribution. Overrides Config.JourneySchema.
	JourneySchema string
	// Attribution, when non-nil, supplies conversion events from a custom source
	// instead of {JourneySchema}.journey_events.
	Attribution AttributionQuery
	// RecentFailuresLimit bounds RecentFailures; defaults to 10, max 50.
	RecentFailuresLimit int
}

// Analytics is the operator-facing delivery, engagement, and recovery funnel
// summary for a scope over a time window.
type Analytics struct {
	Scope              string              `json:"scope"`
	Since              *time.Time          `json:"since,omitempty"`
	Before             *time.Time          `json:"before,omitempty"`
	AttributionEnabled bool                `json:"attribution_enabled"`
	AttributionWindow  int64               `json:"attribution_window_seconds"`
	Totals             AnalyticsTotals     `json:"totals"`
	Categories         []CategoryAnalytics `json:"categories"`
	RecentFailures     []FailureSummary    `json:"recent_failures"`
}

// AnalyticsTotals aggregates all outbox records in the query window.
type AnalyticsTotals struct {
	Queued              int64   `json:"queued"`
	Sending             int64   `json:"sending"`
	Sent                int64   `json:"sent"`
	Failed              int64   `json:"failed"`
	UniqueUsers         int64   `json:"unique_users"`
	TrackableSent       int64   `json:"trackable_sent"`
	Opened              int64   `json:"opened"`
	TotalOpens          int64   `json:"total_opens"`
	OpenRate            float64 `json:"open_rate"`
	Clicked             int64   `json:"clicked"`
	TotalClicks         int64   `json:"total_clicks"`
	ClickRate           float64 `json:"click_rate"`
	Converted           int64   `json:"converted"`
	ConvertedAfterClick int64   `json:"converted_after_click"`
	ConversionRate      float64 `json:"conversion_rate"`
}

// CategoryAnalytics aggregates one (category, channel) pair.
type CategoryAnalytics struct {
	Category            string  `json:"category"`
	Channel             string  `json:"channel"`
	Queued              int64   `json:"queued"`
	Sending             int64   `json:"sending"`
	Sent                int64   `json:"sent"`
	Failed              int64   `json:"failed"`
	UniqueUsers         int64   `json:"unique_users"`
	TrackableSent       int64   `json:"trackable_sent"`
	Opened              int64   `json:"opened"`
	TotalOpens          int64   `json:"total_opens"`
	OpenRate            float64 `json:"open_rate"`
	Clicked             int64   `json:"clicked"`
	TotalClicks         int64   `json:"total_clicks"`
	ClickRate           float64 `json:"click_rate"`
	Converted           int64   `json:"converted"`
	ConvertedAfterClick int64   `json:"converted_after_click"`
	ConversionRate      float64 `json:"conversion_rate"`
}

// FailureSummary groups recent delivery failures by category, channel, and
// sanitized error message (never exposing sensitive content or addresses).
type FailureSummary struct {
	Category     string    `json:"category"`
	Channel      string    `json:"channel"`
	Error        string    `json:"error"`
	Count        int64     `json:"count"`
	LastFailedAt time.Time `json:"last_failed_at"`
}

// Summary aggregates delivery counts, open/click engagement, recent failures,
// and optional recovery/re-subscribe conversion attribution for this outbox's
// scope.
func (o *Outbox) Summary(ctx context.Context, opts SummaryOptions) (Analytics, error) {
	if o.cfg.Scope == "" {
		return Analytics{}, errors.New("outbox: a scope is required")
	}
	if !opts.Since.IsZero() && !opts.Before.IsZero() {
		if !opts.Since.Before(opts.Before) {
			return Analytics{}, fmt.Errorf("%w: since must be before before", ErrInvalid)
		}
		if opts.Before.Sub(opts.Since) > MaxSummaryRange {
			return Analytics{}, fmt.Errorf("%w: time range must not exceed 365 days", ErrInvalid)
		}
	}
	ch := strings.TrimSpace(opts.Channel)
	if ch != "" && ch != ChannelEmail && ch != ChannelSMS {
		return Analytics{}, fmt.Errorf("%w: channel must be email or sms", ErrInvalid)
	}
	cat := strings.TrimSpace(opts.Category)
	if cat != "" && (len(cat) > 128 || !utf8.ValidString(cat) || strings.ContainsRune(cat, 0)) {
		return Analytics{}, fmt.Errorf("%w: invalid category filter", ErrInvalid)
	}
	window := opts.AttributionWindow
	if window == 0 {
		window = DefaultAttributionWindow
	}
	if window < 0 || window > MaxAttributionWindow {
		return Analytics{}, fmt.Errorf("%w: attribution window must be between 1s and 90d", ErrInvalid)
	}
	failLimit := opts.RecentFailuresLimit
	if failLimit == 0 {
		failLimit = DefaultRecentFailuresLimit
	}
	if failLimit < 0 || failLimit > MaxRecentFailuresLimit {
		return Analytics{}, fmt.Errorf("%w: recent failures limit must be 1-%d", ErrInvalid, MaxRecentFailuresLimit)
	}
	convEvents, err := normalizeConversionEvents(opts.ConversionEvents)
	if err != nil {
		return Analytics{}, err
	}
	journeyTable := o.journeyTable
	if strings.TrimSpace(opts.JourneySchema) != "" {
		jname, err := pgmigrate.Identifier(opts.JourneySchema)
		if err != nil {
			return Analytics{}, fmt.Errorf("%w: journey schema: %v", ErrInvalid, err)
		}
		journeyTable = jname + ".journey_events"
	}

	out := Analytics{
		Scope:             o.cfg.Scope,
		AttributionWindow: int64(window / time.Second),
		Categories:        []CategoryAnalytics{},
		RecentFailures:    []FailureSummary{},
	}
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		out.Since = &t
	}
	if !opts.Before.IsZero() {
		t := opts.Before.UTC()
		out.Before = &t
	}

	args := []any{o.cfg.Scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `o.scope = $1`
	if out.Since != nil {
		where += ` AND o.created_at >= ` + arg(*out.Since)
	}
	if out.Before != nil {
		where += ` AND o.created_at < ` + arg(*out.Before)
	}
	if ch != "" {
		where += ` AND o.channel = ` + arg(ch)
	}
	if cat != "" {
		where += ` AND o.category = ` + arg(cat)
	}

	var baseCTE string
	switch {
	case opts.Attribution != nil:
		out.AttributionEnabled = true
		req := AttributionRequest{
			Scope:            o.cfg.Scope,
			ConversionEvents: convEvents,
		}
		if out.Since != nil {
			req.Since = *out.Since
		}
		if out.Before != nil {
			req.Before = out.Before.Add(window)
		}
		events, err := opts.Attribution.Conversions(ctx, req)
		if err != nil {
			return Analytics{}, fmt.Errorf("outbox: attribution query: %w", err)
		}
		convUsers := make([]string, 0, len(events))
		convTimes := make([]time.Time, 0, len(events))
		for _, ev := range events {
			uid := strings.TrimSpace(ev.UserID)
			if uid == "" || ev.OccurredAt.IsZero() {
				continue
			}
			convUsers = append(convUsers, uid)
			convTimes = append(convTimes, ev.OccurredAt.UTC())
		}
		usersArg := arg(convUsers)
		timesArg := arg(convTimes)
		winArg := arg(window.Seconds())
		baseCTE = `WITH conversions AS (
	SELECT u AS user_id, t AS occurred_at
	FROM unnest(` + usersArg + `::text[], ` + timesArg + `::timestamptz[]) AS x(u, t)
),
base AS (
	SELECT
		o.category,
		o.channel,
		o.status,
		o.sensitive,
		o.user_id,
		o.opened_at,
		o.open_count,
		o.clicked_at,
		o.click_count,
		conv.conv_after_send,
		conv.conv_after_click
	FROM ` + o.table + ` o
	LEFT JOIN LATERAL (
		SELECT
			min(c.occurred_at) FILTER (WHERE c.occurred_at >= o.sent_at) AS conv_after_send,
			min(c.occurred_at) FILTER (WHERE o.clicked_at IS NOT NULL AND c.occurred_at >= o.clicked_at) AS conv_after_click
		FROM conversions c
		WHERE o.status = 'sent'
		  AND NOT o.sensitive
		  AND o.user_id IS NOT NULL
		  AND c.user_id = o.user_id
		  AND c.occurred_at >= o.sent_at
		  AND c.occurred_at <= o.sent_at + make_interval(secs => ` + winArg + `)
	) conv ON true
	WHERE ` + where + `
)`
	case journeyTable != "":
		out.AttributionEnabled = true
		eventsArg := arg(convEvents)
		winArg := arg(window.Seconds())
		baseCTE = `WITH scoped AS (
	SELECT
		o.scope,
		o.category,
		o.channel,
		o.status,
		o.sensitive,
		o.user_id,
		CASE
			WHEN o.user_id ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
			THEN o.user_id::uuid
		END AS user_uuid,
		o.sent_at,
		o.opened_at,
		o.open_count,
		o.clicked_at,
		o.click_count
	FROM ` + o.table + ` o
	WHERE ` + where + `
),
base AS (
	SELECT
		s.category,
		s.channel,
		s.status,
		s.sensitive,
		s.user_id,
		s.opened_at,
		s.open_count,
		s.clicked_at,
		s.click_count,
		conv.conv_after_send,
		conv.conv_after_click
	FROM scoped s
	LEFT JOIN LATERAL (
		SELECT
			min(j.occurred_at) FILTER (WHERE j.occurred_at >= s.sent_at) AS conv_after_send,
			min(j.occurred_at) FILTER (WHERE s.clicked_at IS NOT NULL AND j.occurred_at >= s.clicked_at) AS conv_after_click
		FROM ` + journeyTable + ` j
		WHERE s.status = 'sent'
		  AND NOT s.sensitive
		  AND s.user_uuid IS NOT NULL
		  AND j.scope = s.scope
		  AND j.user_id IS NOT NULL
		  AND j.user_id = s.user_uuid
		  AND (
		      j.kind = ANY(` + eventsArg + `::text[])
		      OR (j.kind = 'checkout_paid' AND COALESCE(j.properties->>'event_type', '') = ANY(` + eventsArg + `::text[]))
		  )
		  AND j.occurred_at >= s.sent_at
		  AND j.occurred_at <= s.sent_at + make_interval(secs => ` + winArg + `)
	) conv ON true
)`
	default:
		baseCTE = `WITH base AS (
	SELECT
		o.category,
		o.channel,
		o.status,
		o.sensitive,
		o.user_id,
		o.opened_at,
		o.open_count,
		o.clicked_at,
		o.click_count,
		NULL::timestamptz AS conv_after_send,
		NULL::timestamptz AS conv_after_click
	FROM ` + o.table + ` o
	WHERE ` + where + `
)`
	}

	aggQuery := baseCTE + `
SELECT
	(GROUPING(b.category, b.channel) = 3) AS is_total,
	COALESCE(b.category, '') AS category,
	COALESCE(b.channel, '') AS channel,
	COUNT(*) FILTER (WHERE b.status = 'queued')::bigint AS queued,
	COUNT(*) FILTER (WHERE b.status = 'sending')::bigint AS sending,
	COUNT(*) FILTER (WHERE b.status = 'sent')::bigint AS sent,
	COUNT(*) FILTER (WHERE b.status = 'failed')::bigint AS failed,
	COUNT(DISTINCT b.user_id) FILTER (WHERE b.status = 'sent' AND b.user_id IS NOT NULL)::bigint AS unique_users,
	COUNT(DISTINCT b.user_id) FILTER (WHERE b.status = 'sent' AND NOT b.sensitive AND b.user_id IS NOT NULL)::bigint AS eligible_users,
	COUNT(*) FILTER (WHERE b.status = 'sent' AND NOT b.sensitive AND b.channel = 'email')::bigint AS trackable_sent,
	COUNT(*) FILTER (WHERE b.status = 'sent' AND NOT b.sensitive AND b.channel = 'email' AND b.opened_at IS NOT NULL)::bigint AS opened,
	COALESCE(SUM(b.open_count) FILTER (WHERE b.status = 'sent' AND NOT b.sensitive AND b.channel = 'email'), 0)::bigint AS total_opens,
	COUNT(*) FILTER (WHERE b.status = 'sent' AND NOT b.sensitive AND b.channel = 'email' AND b.clicked_at IS NOT NULL)::bigint AS clicked,
	COALESCE(SUM(b.click_count) FILTER (WHERE b.status = 'sent' AND NOT b.sensitive AND b.channel = 'email'), 0)::bigint AS total_clicks,
	COUNT(DISTINCT b.user_id) FILTER (WHERE b.conv_after_send IS NOT NULL)::bigint AS converted,
	COUNT(DISTINCT b.user_id) FILTER (WHERE b.conv_after_click IS NOT NULL)::bigint AS converted_after_click
FROM base b
GROUP BY GROUPING SETS ((), (b.category, b.channel))
ORDER BY is_total DESC, sent DESC, failed DESC, category ASC, channel ASC`

	rows, err := o.cfg.Pool.Query(ctx, aggQuery, args...)
	if err != nil {
		return Analytics{}, err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			isTotal       bool
			category      string
			channel       string
			queued        int64
			sending       int64
			sent          int64
			failed        int64
			uniqueUsers   int64
			eligibleUsers int64
			trackableSent int64
			opened        int64
			totalOpens    int64
			clicked       int64
			totalClicks   int64
			converted     int64
			convClick     int64
		)
		if err := rows.Scan(
			&isTotal, &category, &channel,
			&queued, &sending, &sent, &failed,
			&uniqueUsers, &eligibleUsers, &trackableSent,
			&opened, &totalOpens, &clicked, &totalClicks,
			&converted, &convClick,
		); err != nil {
			return Analytics{}, err
		}
		openRate := safeRate(opened, trackableSent)
		clickRate := safeRate(clicked, trackableSent)
		convRate := safeRate(converted, eligibleUsers)
		if isTotal {
			out.Totals = AnalyticsTotals{
				Queued:              queued,
				Sending:             sending,
				Sent:                sent,
				Failed:              failed,
				UniqueUsers:         uniqueUsers,
				TrackableSent:       trackableSent,
				Opened:              opened,
				TotalOpens:          totalOpens,
				OpenRate:            openRate,
				Clicked:             clicked,
				TotalClicks:         totalClicks,
				ClickRate:           clickRate,
				Converted:           converted,
				ConvertedAfterClick: convClick,
				ConversionRate:      convRate,
			}
			continue
		}
		out.Categories = append(out.Categories, CategoryAnalytics{
			Category:            category,
			Channel:             channel,
			Queued:              queued,
			Sending:             sending,
			Sent:                sent,
			Failed:              failed,
			UniqueUsers:         uniqueUsers,
			TrackableSent:       trackableSent,
			Opened:              opened,
			TotalOpens:          totalOpens,
			OpenRate:            openRate,
			Clicked:             clicked,
			TotalClicks:         totalClicks,
			ClickRate:           clickRate,
			Converted:           converted,
			ConvertedAfterClick: convClick,
			ConversionRate:      convRate,
		})
	}
	if err := rows.Err(); err != nil {
		return Analytics{}, err
	}

	// Recent delivery failures breakdown (grouped by category, channel, error).
	failArgs := []any{o.cfg.Scope}
	farg := func(v any) string {
		failArgs = append(failArgs, v)
		return "$" + strconv.Itoa(len(failArgs))
	}
	fwhere := `scope = $1 AND status = 'failed'`
	if out.Since != nil {
		fwhere += ` AND created_at >= ` + farg(*out.Since)
	}
	if out.Before != nil {
		fwhere += ` AND created_at < ` + farg(*out.Before)
	}
	if ch != "" {
		fwhere += ` AND channel = ` + farg(ch)
	}
	if cat != "" {
		fwhere += ` AND category = ` + farg(cat)
	}
	limitArg := farg(failLimit)
	failQuery := `SELECT category, channel, COALESCE(error, 'failed') AS error, COUNT(*)::bigint AS count, MAX(updated_at) AS last_failed_at
FROM ` + o.table + `
WHERE ` + fwhere + `
GROUP BY category, channel, COALESCE(error, 'failed')
ORDER BY last_failed_at DESC, count DESC, category ASC
LIMIT ` + limitArg

	frows, err := o.cfg.Pool.Query(ctx, failQuery, failArgs...)
	if err != nil {
		return Analytics{}, err
	}
	defer frows.Close()

	for frows.Next() {
		var f FailureSummary
		if err := frows.Scan(&f.Category, &f.Channel, &f.Error, &f.Count, &f.LastFailedAt); err != nil {
			return Analytics{}, err
		}
		f.Error = sanitizeErrorText(f.Error)
		if f.Error == "" {
			f.Error = "failed"
		}
		out.RecentFailures = append(out.RecentFailures, f)
	}
	if err := frows.Err(); err != nil {
		return Analytics{}, err
	}

	return out, nil
}

func normalizeConversionEvents(raw []string) ([]string, error) {
	if len(raw) == 0 {
		out := make([]string, len(DefaultConversionEvents))
		copy(out, DefaultConversionEvents)
		return out, nil
	}
	if len(raw) > MaxConversionEvents {
		return nil, fmt.Errorf("%w: at most %d conversion events are allowed", ErrInvalid, MaxConversionEvents)
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, ev := range raw {
		ev = strings.TrimSpace(ev)
		if ev == "" || len(ev) > 128 || !utf8.ValidString(ev) || strings.ContainsRune(ev, 0) {
			return nil, fmt.Errorf("%w: invalid conversion event %q", ErrInvalid, ev)
		}
		if _, dup := seen[ev]; !dup {
			seen[ev] = struct{}{}
			out = append(out, ev)
		}
	}
	return out, nil
}

func safeRate(num, denom int64) float64 {
	if denom <= 0 || num <= 0 {
		return 0
	}
	return float64(num) / float64(denom)
}
