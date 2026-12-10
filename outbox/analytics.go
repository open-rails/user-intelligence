package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

// DefaultConversionEvents are the behavioral event kinds (or checkout_paid
// properties.event_type values) counted as re-subscribe / recovery conversions
// when SummaryOptions.ConversionEvents is empty.
var DefaultConversionEvents = []string{
	"checkout_paid",
	"subscription_started",
	"subscription_renewed",
	"commerce.purchase",
	"commerce.subscription_started",
	"commerce.subscription_renewed",
}

// ConversionEvent is one user conversion timestamp and optional monetary value
// supplied by a custom AttributionQuery implementation.
type ConversionEvent struct {
	UserID        string
	OccurredAt    time.Time
	Value         *float64
	ValueCurrency string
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
// a host's subscription table) when behavior_events is not on the same database.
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
	// ExperimentKey, when non-empty, restricts the summary to rows tagged with
	// that experiment key (including treatment and holdout cohorts).
	ExperimentKey string
	// AttributionWindow is how long after sent_at a conversion is attributed to
	// the most recent sent non-sensitive message. Defaults to DefaultAttributionWindow (14d).
	AttributionWindow time.Duration
	// ConversionEvents lists the behavior event kinds (or checkout_paid
	// properties->>'event_type' values) counted as conversions. Defaults to
	// DefaultConversionEvents when empty.
	ConversionEvents []string
	// EventsSchema, when non-empty, joins against {EventsSchema}.behavior_events
	// for last-touch conversion and revenue attribution. Takes precedence over
	// JourneySchema and Config.JourneySchema.
	EventsSchema string
	// JourneySchema is a backwards-compatible alias for EventsSchema that joins
	// against {JourneySchema}.behavior_events when EventsSchema is empty.
	JourneySchema string
	// Attribution, when non-nil, supplies conversion events from a custom source
	// instead of {EventsSchema}.behavior_events.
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
	Queued              int64              `json:"queued"`
	Sending             int64              `json:"sending"`
	Sent                int64              `json:"sent"`
	Failed              int64              `json:"failed"`
	UniqueUsers         int64              `json:"unique_users"`
	TrackableSent       int64              `json:"trackable_sent"`
	Opened              int64              `json:"opened"`
	TotalOpens          int64              `json:"total_opens"`
	OpenRate            float64            `json:"open_rate"`
	Clicked             int64              `json:"clicked"`
	TotalClicks         int64              `json:"total_clicks"`
	ClickRate           float64            `json:"click_rate"`
	Converted                 int64              `json:"converted"`
	ConvertedAfterClick       int64              `json:"converted_after_click"`
	ConversionRate            float64            `json:"conversion_rate"`
	AttributedRevenue         map[string]float64 `json:"attributed_revenue,omitempty"`
	HoldoutUsers              int64              `json:"holdout_users,omitempty"`
	HoldoutConverted          int64              `json:"holdout_converted,omitempty"`
	HoldoutConversionRate     float64            `json:"holdout_conversion_rate,omitempty"`
	HoldoutRevenue            map[string]float64 `json:"holdout_revenue,omitempty"`
	IncrementalConversionLift float64            `json:"incremental_conversion_lift,omitempty"`
	IncrementalRevenuePerUser map[string]float64 `json:"incremental_revenue_per_user,omitempty"`
}

// CategoryAnalytics aggregates one (category, channel) pair.
type CategoryAnalytics struct {
	Category            string             `json:"category"`
	Channel             string             `json:"channel"`
	Queued              int64              `json:"queued"`
	Sending             int64              `json:"sending"`
	Sent                int64              `json:"sent"`
	Failed              int64              `json:"failed"`
	UniqueUsers         int64              `json:"unique_users"`
	TrackableSent       int64              `json:"trackable_sent"`
	Opened              int64              `json:"opened"`
	TotalOpens          int64              `json:"total_opens"`
	OpenRate            float64            `json:"open_rate"`
	Clicked             int64              `json:"clicked"`
	TotalClicks         int64              `json:"total_clicks"`
	ClickRate           float64            `json:"click_rate"`
	Converted                 int64              `json:"converted"`
	ConvertedAfterClick       int64              `json:"converted_after_click"`
	ConversionRate            float64            `json:"conversion_rate"`
	AttributedRevenue         map[string]float64 `json:"attributed_revenue,omitempty"`
	HoldoutUsers              int64              `json:"holdout_users,omitempty"`
	HoldoutConverted          int64              `json:"holdout_converted,omitempty"`
	HoldoutConversionRate     float64            `json:"holdout_conversion_rate,omitempty"`
	HoldoutRevenue            map[string]float64 `json:"holdout_revenue,omitempty"`
	IncrementalConversionLift float64            `json:"incremental_conversion_lift,omitempty"`
	IncrementalRevenuePerUser map[string]float64 `json:"incremental_revenue_per_user,omitempty"`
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
// and optional last-touch recovery/re-subscribe conversion & revenue attribution
// for this outbox's scope.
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
	if ch != "" && !ValidChannel(ch) {
		return Analytics{}, fmt.Errorf("%w: channel must be email, sms, or discord_dm", ErrInvalid)
	}
	cat := strings.TrimSpace(opts.Category)
	if cat != "" && (len(cat) > 128 || !utf8.ValidString(cat) || strings.ContainsRune(cat, 0)) {
		return Analytics{}, fmt.Errorf("%w: invalid category filter", ErrInvalid)
	}
	expKey, err := validateExperimentKey(opts.ExperimentKey)
	if err != nil {
		return Analytics{}, err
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

	eventsSchema := strings.TrimSpace(opts.EventsSchema)
	if eventsSchema == "" {
		eventsSchema = strings.TrimSpace(opts.JourneySchema)
	}
	var eventsTable string
	if eventsSchema != "" {
		ename, err := pgmigrate.Identifier(eventsSchema)
		if err != nil {
			return Analytics{}, fmt.Errorf("%w: events schema: %v", ErrInvalid, err)
		}
		eventsTable = ename + ".behavior_events"
	} else if o.journeyTable != "" {
		eventsTable = strings.TrimSuffix(o.journeyTable, ".journey_events") + ".behavior_events"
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
	if expKey != "" {
		where += ` AND o.experiment_key = ` + arg(expKey)
	}

	scopedCTE := `WITH scoped AS MATERIALIZED (
	SELECT
		o.id,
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
		o.created_at,
		o.sent_at,
		o.opened_at,
		o.open_count,
		o.clicked_at,
		o.click_count
	FROM ` + o.table + ` o
	WHERE ` + where + `
)`

	attrQuery := opts.Attribution
	if attrQuery == nil {
		attrQuery = o.cfg.Attribution
	}

	var (
		attrCTEs  string
		convUsers []string
		convTimes []time.Time
		convVals  []*float64
		convCurrs []string
	)
	switch {
	case attrQuery != nil:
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
		events, err := attrQuery.Conversions(ctx, req)
		if err != nil {
			return Analytics{}, fmt.Errorf("outbox: attribution query: %w", err)
		}
		convUsers = make([]string, 0, len(events))
		convTimes = make([]time.Time, 0, len(events))
		convVals = make([]*float64, 0, len(events))
		convCurrs = make([]string, 0, len(events))
		for _, ev := range events {
			uid := canonicalUserID(ev.UserID)
			if uid == "" || ev.OccurredAt.IsZero() {
				continue
			}
			var val *float64
			if ev.Value != nil {
				if math.IsNaN(*ev.Value) || math.IsInf(*ev.Value, 0) {
					return Analytics{}, fmt.Errorf("%w: conversion value must be finite", ErrInvalid)
				}
				v := *ev.Value
				val = &v
			}
			curr := strings.ToUpper(strings.TrimSpace(ev.ValueCurrency))
			if curr == "" {
				curr = "UNKNOWN"
			}
			convUsers = append(convUsers, uid)
			convTimes = append(convTimes, ev.OccurredAt.UTC())
			convVals = append(convVals, val)
			convCurrs = append(convCurrs, curr)
		}
		usersArg := arg(convUsers)
		timesArg := arg(convTimes)
		valsArg := arg(convVals)
		currsArg := arg(convCurrs)
		winArg := arg(window.Seconds())
		attrCTEs = `,
conversions AS (
	SELECT u AS user_id, t AS occurred_at, v AS value, c AS currency
	FROM unnest(` + usersArg + `::text[], ` + timesArg + `::timestamptz[], ` + valsArg + `::double precision[], ` + currsArg + `::text[]) AS x(u, t, v, c)
),
attributed AS (
	SELECT
		s.id AS outbox_id,
		s.category,
		s.channel,
		s.user_id,
		(s.clicked_at IS NOT NULL AND c.occurred_at >= s.clicked_at) AS after_click,
		c.value,
		c.currency
	FROM conversions c
	JOIN LATERAL (
		SELECT o2.id
		FROM ` + o.table + ` o2
		WHERE o2.scope = $1
		  AND o2.status = 'sent'
		  AND NOT o2.sensitive
		  AND o2.user_id = c.user_id
		  AND o2.sent_at <= c.occurred_at
		  AND c.occurred_at <= o2.sent_at + make_interval(secs => ` + winArg + `)
		ORDER BY o2.sent_at DESC, o2.id DESC
		LIMIT 1
	) lt ON true
	JOIN scoped s ON s.id = lt.id
)`
	case eventsTable != "":
		out.AttributionEnabled = true
		eventsArg := arg(convEvents)
		winArg := arg(window.Seconds())
		attrCTEs = `,
eligible_users AS (
	SELECT
		user_uuid,
		min(sent_at) AS min_sent_at,
		max(sent_at) AS max_sent_at
	FROM scoped
	WHERE status = 'sent' AND NOT sensitive AND user_uuid IS NOT NULL
	GROUP BY user_uuid
),
conversions AS (
	SELECT
		e.user_id::text AS user_id,
		e.occurred_at,
		e.value,
		COALESCE(NULLIF(e.value_currency, ''), 'UNKNOWN') AS currency
	FROM eligible_users eu
	JOIN ` + eventsTable + ` e
	  ON e.scope = $1
	 AND e.user_id = eu.user_uuid
	 AND e.occurred_at >= eu.min_sent_at
	 AND e.occurred_at <= eu.max_sent_at + make_interval(secs => ` + winArg + `)
	 AND (
	     e.kind = ANY(` + eventsArg + `::text[])
	     OR (e.kind = 'checkout_paid' AND COALESCE(e.properties->>'event_type', '') = ANY(` + eventsArg + `::text[]))
	 )
),
attributed AS (
	SELECT
		s.id AS outbox_id,
		s.category,
		s.channel,
		s.user_id,
		(s.clicked_at IS NOT NULL AND c.occurred_at >= s.clicked_at) AS after_click,
		c.value,
		c.currency
	FROM conversions c
	JOIN LATERAL (
		SELECT o2.id
		FROM ` + o.table + ` o2
		WHERE o2.scope = $1
		  AND o2.status = 'sent'
		  AND NOT o2.sensitive
		  AND o2.user_id = c.user_id
		  AND o2.sent_at <= c.occurred_at
		  AND c.occurred_at <= o2.sent_at + make_interval(secs => ` + winArg + `)
		ORDER BY o2.sent_at DESC, o2.id DESC
		LIMIT 1
	) lt ON true
	JOIN scoped s ON s.id = lt.id
)`
	default:
		attrCTEs = `,
attributed AS (
	SELECT
		NULL::uuid AS outbox_id,
		''::text AS category,
		''::text AS channel,
		NULL::text AS user_id,
		false AS after_click,
		NULL::double precision AS value,
		''::text AS currency
	WHERE false
)`
	}

	aggQuery := scopedCTE + attrCTEs + `,
delivery AS (
	SELECT
		(GROUPING(s.category, s.channel) = 3) AS is_total,
		COALESCE(s.category, '') AS category,
		COALESCE(s.channel, '') AS channel,
		COUNT(*) FILTER (WHERE s.status = 'queued')::bigint AS queued,
		COUNT(*) FILTER (WHERE s.status = 'sending')::bigint AS sending,
		COUNT(*) FILTER (WHERE s.status = 'sent')::bigint AS sent,
		COUNT(*) FILTER (WHERE s.status = 'failed')::bigint AS failed,
		COUNT(DISTINCT s.user_id) FILTER (WHERE s.status = 'sent' AND s.user_id IS NOT NULL)::bigint AS unique_users,
		COUNT(DISTINCT s.user_id) FILTER (WHERE s.status = 'sent' AND NOT s.sensitive AND s.user_id IS NOT NULL)::bigint AS eligible_users,
		COUNT(DISTINCT s.user_id) FILTER (WHERE s.status = 'suppressed_holdout' AND NOT s.sensitive AND s.user_id IS NOT NULL)::bigint AS holdout_users,
		COUNT(*) FILTER (WHERE s.status = 'sent' AND NOT s.sensitive AND s.channel = 'email')::bigint AS trackable_sent,
		COUNT(*) FILTER (WHERE s.status = 'sent' AND NOT s.sensitive AND s.channel = 'email' AND s.opened_at IS NOT NULL)::bigint AS opened,
		COALESCE(SUM(s.open_count) FILTER (WHERE s.status = 'sent' AND NOT s.sensitive AND s.channel = 'email'), 0)::bigint AS total_opens,
		COUNT(*) FILTER (WHERE s.status = 'sent' AND NOT s.sensitive AND s.channel = 'email' AND s.clicked_at IS NOT NULL)::bigint AS clicked,
		COALESCE(SUM(s.click_count) FILTER (WHERE s.status = 'sent' AND NOT s.sensitive AND s.channel = 'email'), 0)::bigint AS total_clicks
	FROM scoped s
	GROUP BY GROUPING SETS ((), (s.category, s.channel))
),
conv_counts AS (
	SELECT
		(GROUPING(a.category, a.channel) = 3) AS is_total,
		COALESCE(a.category, '') AS category,
		COALESCE(a.channel, '') AS channel,
		COUNT(DISTINCT a.user_id)::bigint AS converted,
		COUNT(DISTINCT a.user_id) FILTER (WHERE a.after_click)::bigint AS converted_after_click
	FROM attributed a
	GROUP BY GROUPING SETS ((), (a.category, a.channel))
),
rev_by_curr AS (
	SELECT
		(GROUPING(a.category, a.channel) = 3) AS is_total,
		COALESCE(a.category, '') AS category,
		COALESCE(a.channel, '') AS channel,
		a.currency,
		SUM(a.value)::double precision AS revenue
	FROM attributed a
	WHERE a.value IS NOT NULL
	GROUP BY GROUPING SETS ((a.currency), (a.category, a.channel, a.currency))
),
rev_agg AS (
	SELECT
		is_total,
		category,
		channel,
		jsonb_object_agg(currency, revenue) AS attributed_revenue
	FROM rev_by_curr
	GROUP BY is_total, category, channel
)
SELECT
	d.is_total,
	d.category,
	d.channel,
	d.queued,
	d.sending,
	d.sent,
	d.failed,
	d.unique_users,
	d.eligible_users,
	d.holdout_users,
	d.trackable_sent,
	d.opened,
	d.total_opens,
	d.clicked,
	d.total_clicks,
	COALESCE(cc.converted, 0)::bigint AS converted,
	COALESCE(cc.converted_after_click, 0)::bigint AS converted_after_click,
	ra.attributed_revenue
FROM delivery d
LEFT JOIN conv_counts cc
  ON cc.is_total = d.is_total AND cc.category = d.category AND cc.channel = d.channel
LEFT JOIN rev_agg ra
  ON ra.is_total = d.is_total AND ra.category = d.category AND ra.channel = d.channel
ORDER BY d.is_total DESC, d.sent DESC, d.failed DESC, d.category ASC, d.channel ASC`

	rows, err := o.cfg.Pool.Query(ctx, aggQuery, args...)
	if err != nil {
		return Analytics{}, err
	}
	defer rows.Close()

	var (
		totalEligibleUsers int64
		totalHoldoutUsers  int64
	)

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
			holdoutUsers  int64
			trackableSent int64
			opened        int64
			totalOpens    int64
			clicked       int64
			totalClicks   int64
			converted     int64
			convClick     int64
			revRaw        []byte
		)
		if err := rows.Scan(
			&isTotal, &category, &channel,
			&queued, &sending, &sent, &failed,
			&uniqueUsers, &eligibleUsers, &holdoutUsers, &trackableSent,
			&opened, &totalOpens, &clicked, &totalClicks,
			&converted, &convClick, &revRaw,
		); err != nil {
			return Analytics{}, err
		}
		var attrRev map[string]float64
		if len(revRaw) > 0 {
			if err := json.Unmarshal(revRaw, &attrRev); err != nil {
				return Analytics{}, fmt.Errorf("outbox: decode attributed_revenue: %w", err)
			}
			if len(attrRev) == 0 {
				attrRev = nil
			}
		}
		openRate := safeRate(opened, trackableSent)
		clickRate := safeRate(clicked, trackableSent)
		convRate := safeRate(converted, eligibleUsers)
		if isTotal {
			totalEligibleUsers = eligibleUsers
			totalHoldoutUsers = holdoutUsers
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
				AttributedRevenue:   attrRev,
				HoldoutUsers:        holdoutUsers,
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
			AttributedRevenue:   attrRev,
		})
	}
	if err := rows.Err(); err != nil {
		return Analytics{}, err
	}

	// Holdout incremental lift calculation when suppressed_holdout rows exist.
	if totalHoldoutUsers > 0 && out.AttributionEnabled {
		hConverted, hRev, herr := o.computeHoldoutAttribution(
			ctx, out.Since, out.Before, ch, cat, expKey, window,
			attrQuery != nil, eventsTable, convEvents,
			convUsers, convTimes, convVals, convCurrs,
		)
		if herr != nil {
			return Analytics{}, herr
		}
		out.Totals.HoldoutConverted = hConverted
		out.Totals.HoldoutConversionRate = safeRate(hConverted, totalHoldoutUsers)
		out.Totals.HoldoutRevenue = hRev
		out.Totals.IncrementalConversionLift = out.Totals.ConversionRate - out.Totals.HoldoutConversionRate
		if len(out.Totals.AttributedRevenue) > 0 || len(hRev) > 0 {
			incRPU := make(map[string]float64, len(out.Totals.AttributedRevenue)+len(hRev))
			for curr := range out.Totals.AttributedRevenue {
				incRPU[curr] = 0
			}
			for curr := range hRev {
				incRPU[curr] = 0
			}
			for curr := range incRPU {
				var treatRPU, holdoutRPU float64
				if totalEligibleUsers > 0 {
					treatRPU = out.Totals.AttributedRevenue[curr] / float64(totalEligibleUsers)
				}
				if totalHoldoutUsers > 0 {
					holdoutRPU = hRev[curr] / float64(totalHoldoutUsers)
				}
				incRPU[curr] = treatRPU - holdoutRPU
			}
			out.Totals.IncrementalRevenuePerUser = incRPU
		}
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
	if expKey != "" {
		fwhere += ` AND experiment_key = ` + farg(expKey)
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

func (o *Outbox) computeHoldoutAttribution(
	ctx context.Context,
	since, before *time.Time,
	ch, cat, expKey string,
	window time.Duration,
	useCustom bool,
	eventsTable string,
	convEvents []string,
	convUsers []string,
	convTimes []time.Time,
	convVals []*float64,
	convCurrs []string,
) (int64, map[string]float64, error) {
	args := []any{o.cfg.Scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `o.scope = $1 AND o.status = 'suppressed_holdout' AND NOT o.sensitive AND o.user_id IS NOT NULL`
	if since != nil {
		where += ` AND o.created_at >= ` + arg(*since)
	}
	if before != nil {
		where += ` AND o.created_at < ` + arg(*before)
	}
	if ch != "" {
		where += ` AND o.channel = ` + arg(ch)
	}
	if cat != "" {
		where += ` AND o.category = ` + arg(cat)
	}
	if expKey != "" {
		where += ` AND o.experiment_key = ` + arg(expKey)
	}
	winArg := arg(window.Seconds())

	var query string
	if useCustom {
		usersArg := arg(convUsers)
		timesArg := arg(convTimes)
		valsArg := arg(convVals)
		currsArg := arg(convCurrs)
		query = `WITH holdout_rows AS MATERIALIZED (
	SELECT o.user_id, o.created_at
	FROM ` + o.table + ` o
	WHERE ` + where + `
),
conversions AS (
	SELECT u AS user_id, t AS occurred_at, v AS value, c AS currency
	FROM unnest(` + usersArg + `::text[], ` + timesArg + `::timestamptz[], ` + valsArg + `::double precision[], ` + currsArg + `::text[]) AS x(u, t, v, c)
),
holdout_convs AS (
	SELECT c.user_id, c.value, c.currency
	FROM conversions c
	WHERE EXISTS (
		SELECT 1 FROM holdout_rows hr
		WHERE hr.user_id = c.user_id
		  AND hr.created_at <= c.occurred_at
		  AND c.occurred_at <= hr.created_at + make_interval(secs => ` + winArg + `)
	)
)
SELECT
	(SELECT COUNT(DISTINCT user_id)::bigint FROM holdout_convs) AS holdout_converted,
	(SELECT jsonb_object_agg(currency, rev) FROM (
		SELECT currency, SUM(value)::double precision AS rev
		FROM holdout_convs
		WHERE value IS NOT NULL
		GROUP BY currency
	) r) AS holdout_revenue`
	} else {
		eventsArg := arg(convEvents)
		query = `WITH holdout_rows AS MATERIALIZED (
	SELECT
		o.user_id,
		CASE
			WHEN o.user_id ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
			THEN o.user_id::uuid
		END AS user_uuid,
		o.created_at
	FROM ` + o.table + ` o
	WHERE ` + where + `
),
holdout_users AS (
	SELECT user_uuid, min(created_at) AS min_at, max(created_at) AS max_at
	FROM holdout_rows
	WHERE user_uuid IS NOT NULL
	GROUP BY user_uuid
),
holdout_convs AS (
	SELECT
		e.user_id::text AS user_id,
		e.value,
		COALESCE(NULLIF(e.value_currency, ''), 'UNKNOWN') AS currency
	FROM holdout_users hu
	JOIN ` + eventsTable + ` e
	  ON e.scope = $1
	 AND e.user_id = hu.user_uuid
	 AND e.occurred_at >= hu.min_at
	 AND e.occurred_at <= hu.max_at + make_interval(secs => ` + winArg + `)
	 AND (
	     e.kind = ANY(` + eventsArg + `::text[])
	     OR (e.kind = 'checkout_paid' AND COALESCE(e.properties->>'event_type', '') = ANY(` + eventsArg + `::text[]))
	 )
	WHERE EXISTS (
		SELECT 1 FROM holdout_rows hr
		WHERE hr.user_uuid = e.user_id
		  AND hr.created_at <= e.occurred_at
		  AND e.occurred_at <= hr.created_at + make_interval(secs => ` + winArg + `)
	)
)
SELECT
	(SELECT COUNT(DISTINCT user_id)::bigint FROM holdout_convs) AS holdout_converted,
	(SELECT jsonb_object_agg(currency, rev) FROM (
		SELECT currency, SUM(value)::double precision AS rev
		FROM holdout_convs
		WHERE value IS NOT NULL
		GROUP BY currency
	) r) AS holdout_revenue`
	}

	var (
		converted int64
		revRaw    []byte
	)
	if err := o.cfg.Pool.QueryRow(ctx, query, args...).Scan(&converted, &revRaw); err != nil {
		return 0, nil, fmt.Errorf("outbox: compute holdout attribution: %w", err)
	}
	var rev map[string]float64
	if len(revRaw) > 0 {
		if err := json.Unmarshal(revRaw, &rev); err != nil {
			return 0, nil, fmt.Errorf("outbox: decode holdout_revenue: %w", err)
		}
		if len(rev) == 0 {
			rev = nil
		}
	}
	return converted, rev, nil
}
