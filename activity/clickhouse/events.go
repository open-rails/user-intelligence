package clickhouse

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/journey"
	"golang.org/x/sync/errgroup"
)

// Compile-time checks that *Store implements activity.EventQueryStore and behavior.AnalyticsStore.
var (
	_ activity.EventQueryStore = (*Store)(nil)
	_ behavior.AnalyticsStore  = (*Store)(nil)
)

var fallbackEventIDNamespace = uuid.MustParse("c3d5e7f9-1a2b-4c3d-8e4f-5a6b7c8d9e0f")

// stitchedPersonExpr resolves the stitched person UUID across a.subject and
// the LEFT ANY JOIN ui_links AS l external table.
const stitchedPersonExpr = "if(l.account = " + zeroUUID + ", a.subject, l.account)"

// activityQueryBuilder centralizes ClickHouse activity WHERE-clause assembly
// (tenant scoping, GDPR erasure filtering on raw subject and stitched person,
// event/action predicates, subject metadata filters, and time bounds).
type activityQueryBuilder struct {
	st     *Store
	prefix string // "" or "a."
	where  []string
	args   []any
}

func (st *Store) newActivityQuery(scope, alias string, withStitchedPerson bool) *activityQueryBuilder {
	prefix := ""
	if alias != "" {
		prefix = alias + "."
	}
	b := &activityQueryBuilder{
		st:     st,
		prefix: prefix,
		where:  make([]string, 0, 12),
		args:   make([]any, 0, 16),
	}
	b.addCond(prefix+"tenant = ?", scope)
	b.addCond(st.notErased(prefix+"subject"), scope)
	if withStitchedPerson {
		b.addCond(st.notErased(stitchedPersonExpr), scope)
	}
	return b
}

func (b *activityQueryBuilder) addCond(expr string, args ...any) {
	b.where = append(b.where, expr)
	b.args = append(b.args, args...)
}

func (b *activityQueryBuilder) addEventKinds(kinds []string) {
	if len(kinds) == 0 {
		return
	}
	b.addCond("("+b.prefix+"event IN ? OR ("+b.prefix+"event = '' AND "+b.prefix+"action IN ?))", kinds, kinds)
}

func (b *activityQueryBuilder) addEventKind(kind string) {
	b.addCond("("+b.prefix+"event = ? OR ("+b.prefix+"event = '' AND "+b.prefix+"action = ?))", kind, kind)
}

func (b *activityQueryBuilder) addSubjectFilters(sys, typ, id string) {
	if sys != "" {
		b.addCond("JSONExtractString("+b.prefix+"properties, '_meta', 'sub_sys') = ?", sys)
	}
	if typ != "" {
		b.addCond(b.prefix+"content_kind = ?", typ)
	}
	if id != "" {
		b.addCond("(JSONExtractString("+b.prefix+"properties, '_meta', 'sub_id') = ? OR (JSONExtractString("+b.prefix+"properties, '_meta', 'sub_id') = '' AND toString("+b.prefix+"content_id) = ?))", id, id)
	}
}

func (b *activityQueryBuilder) addTimeRange(since, before time.Time) {
	if !since.IsZero() {
		b.addCond(b.prefix+"ts >= ?", since.UTC())
	}
	if !before.IsZero() {
		b.addCond(b.prefix+"ts < ?", before.UTC())
	}
}

func (b *activityQueryBuilder) whereClause() string {
	return strings.Join(b.where, " AND ")
}

func (b *activityQueryBuilder) fromLinksJoin() string {
	return fmt.Sprintf("%s.activity AS a\nLEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject", b.st.db)
}

// ListEvents returns a newest-first keyset-paginated page of behavioral events
// from ClickHouse activity ordered by (ts DESC, event_id DESC), joining
// ui_links to stitch anonymous pre-login events to accounts, honoring GDPR
// erasures, and stripping internal "_meta" fields back into top-level
// behavior.Event fields.
func (st *Store) ListEvents(ctx context.Context, scope string, opts behavior.ListEventsOptions, links []activity.Link) (behavior.EventPage, error) {
	page := behavior.EventPage{Items: []behavior.Event{}}
	norm, err := behavior.ValidateListEventsOptions(scope, opts)
	if err != nil {
		return page, err
	}

	var subjects []uuid.UUID
	if norm.UserID != "" {
		acct := activity.SubjectUUID(norm.Scope, norm.UserID, nil)
		if acct != uuid.Nil {
			subjects = append(subjects, acct)
			for _, l := range links {
				if l.Account == acct && l.Anonymous != uuid.Nil {
					subjects = append(subjects, l.Anonymous)
				}
			}
		}
	}

	ctx, err = withLinks(ctx, links, subjects)
	if err != nil {
		return page, fmt.Errorf("clickhouse: list events external tables: %w", err)
	}
	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_execution_time": 15, "max_memory_usage": 1 << 30}))

	qb := st.newActivityQuery(norm.Scope, "a", true)
	if subjects != nil {
		qb.addCond("a.subject IN (SELECT subject FROM ui_subjects)")
	}
	if len(norm.Events) > 0 {
		kinds := make([]string, len(norm.Events))
		for i, k := range norm.Events {
			kinds[i] = string(k)
		}
		qb.addEventKinds(kinds)
	}
	qb.addSubjectFilters(norm.SubjectSystem, norm.SubjectType, norm.SubjectID)
	if norm.Surface != "" {
		qb.addCond("a.surface = ?", norm.Surface)
	}
	qb.addTimeRange(norm.Since, norm.Before)
	if norm.Cursor != nil {
		curAt := norm.Cursor.At.UTC()
		qb.addCond("(a.ts < ? OR (a.ts = ? AND a.event_id < ?))", curAt, curAt, norm.Cursor.ID)
	}

	q := fmt.Sprintf(`SELECT
 a.event_id,
 if(a.event != '', toString(a.event), toString(a.action)) AS ev_name,
 a.subject,
 l.account,
 a.ts,
 toString(a.content_kind),
 a.content_id,
 toString(a.access),
 a.request_id,
 toString(a.surface),
 a.position,
 toString(a.currency),
 a.amount,
 a.properties
FROM %s
WHERE %s
ORDER BY a.ts DESC, a.event_id DESC
LIMIT %d`, qb.fromLinksJoin(), qb.whereClause(), norm.Limit+1)

	rows, err := st.conn.Query(ctx, q, qb.args...)
	if err != nil {
		return page, fmt.Errorf("clickhouse: list events: %w", err)
	}
	defer rows.Close()

	items := make([]behavior.Event, 0, min(norm.Limit, 64))
	for rows.Next() {
		var (
			eventID     string
			evName      string
			subject     uuid.UUID
			linkedAcct  uuid.UUID
			ts          time.Time
			contentKind string
			contentID   uuid.UUID
			access      string
			reqUUID     uuid.UUID
			surface     string
			pos         uint16
			currency    string
			amount      float64
			propsRaw    string
		)
		if err := rows.Scan(
			&eventID, &evName, &subject, &linkedAcct, &ts,
			&contentKind, &contentID, &access, &reqUUID,
			&surface, &pos, &currency, &amount, &propsRaw,
		); err != nil {
			return page, fmt.Errorf("clickhouse: list events scan: %w", err)
		}

		userProps, meta := activity.DecodeEventProperties(propsRaw)
		ts = ts.UTC()
		if eventID == "" {
			eventID = uuid.NewSHA1(fallbackEventIDNamespace, []byte(fmt.Sprintf("%s:%s:%d:%s", norm.Scope, subject, ts.UnixMilli(), evName))).String()
		}

		var userID string
		switch {
		case linkedAcct != uuid.Nil:
			userID = linkedAcct.String()
		case !meta.Anon && access != activity.AccessAnonymous:
			userID = subject.String()
		}

		var subj *behavior.Subject
		var itemID string
		subID := meta.SubjectID
		if subID == "" && contentID != uuid.Nil {
			subID = contentID.String()
		}
		if subID != "" {
			subSys := meta.SubjectSystem
			if subSys == "" {
				subSys = behavior.DefaultSubjectSystem
			}
			subType := contentKind
			if subType == "" {
				subType = behavior.DefaultSubjectType
			}
			subj = &behavior.Subject{System: subSys, Type: subType, ID: subID}
			if subSys == behavior.DefaultSubjectSystem && subType == behavior.DefaultSubjectType {
				itemID = subID
			}
		}

		var val *float64
		if amount != 0 || currency != "" || meta.HasValue {
			v := amount
			val = &v
		}

		reqID := meta.RequestID
		if reqID == "" && reqUUID != uuid.Nil {
			reqID = reqUUID.String()
		}

		var posPtr *int
		if pos > 0 {
			p := int(pos)
			posPtr = &p
		}

		dc := meta.DeviceClass
		if dc == "" {
			dc = behavior.DeviceUnknown
		}

		items = append(items, behavior.Event{
			ID:                eventID,
			Scope:             norm.Scope,
			Event:             behavior.Kind(evName),
			UserID:            userID,
			ItemID:            itemID,
			Subject:           subj,
			Surface:           surface,
			Value:             val,
			ValueCurrency:     currency,
			IdempotencyKey:    meta.IdempotencyKey,
			RequestID:         reqID,
			Position:          posPtr,
			ResultCount:       meta.ResultCount,
			SignedIn:          meta.SignedIn,
			Country:           meta.Country,
			DeviceClass:       dc,
			Path:              meta.Path,
			ProductKey:        meta.ProductKey,
			CheckoutSessionID: meta.CheckoutSessionID,
			UTMSource:         meta.UTMSource,
			UTMMedium:         meta.UTMMedium,
			UTMCampaign:       meta.UTMCampaign,
			Referrer:          meta.Referrer,
			Affiliate:         meta.Affiliate,
			Properties:        userProps,
			OccurredAt:        ts,
		})
	}
	if err := rows.Err(); err != nil {
		return page, fmt.Errorf("clickhouse: list events rows: %w", err)
	}

	if len(items) > norm.Limit {
		items = items[:norm.Limit]
		last := items[norm.Limit-1]
		page.NextCursor = behavior.EncodeEventCursor(norm.Scope, norm.Filter, last.OccurredAt, last.ID)
		page.HasMore = true
	}
	page.Items = items
	return page, nil
}

// HasMatchingEvent performs a fast primary-key lookup on (tenant, subject, ts)
// using external table ui_subjects and GDPR erasure filtering for outbox
// abort_if_event guardrails.
func (st *Store) HasMatchingEvent(ctx context.Context, q activity.HasMatchingEventQuery) (bool, error) {
	scope, err := behavior.ValidateScope(q.Scope)
	if err != nil {
		return false, err
	}
	if len(q.Events) == 0 {
		return false, nil
	}
	kinds := make([]string, 0, len(q.Events))
	for _, k := range q.Events {
		vk, kerr := behavior.ValidateKind(k)
		if kerr != nil {
			return false, kerr
		}
		kinds = append(kinds, string(vk))
	}

	subjSet := make(map[uuid.UUID]struct{}, 1+len(q.Subjects))
	allSubjects := make([]uuid.UUID, 0, 1+len(q.Subjects))
	addSubj := func(id uuid.UUID) {
		if id == uuid.Nil {
			return
		}
		if _, dup := subjSet[id]; dup {
			return
		}
		subjSet[id] = struct{}{}
		allSubjects = append(allSubjects, id)
	}
	if strings.TrimSpace(q.UserID) != "" {
		addSubj(activity.SubjectUUID(scope, q.UserID, nil))
	}
	for _, id := range q.Subjects {
		addSubj(id)
	}
	if len(allSubjects) == 0 {
		return false, nil
	}

	table, err := ext.NewTable("ui_subjects", ext.Column("subject", "UUID"))
	if err != nil {
		return false, fmt.Errorf("clickhouse: has matching event table: %w", err)
	}
	for _, id := range allSubjects {
		if err := table.Append(id); err != nil {
			return false, fmt.Errorf("clickhouse: has matching event append: %w", err)
		}
	}

	ctx = ch.Context(ctx, ch.WithExternalTable(table), ch.WithSettings(ch.Settings{"max_execution_time": 5}))

	qb := st.newActivityQuery(scope, "", false)
	qb.addCond("subject IN (SELECT subject FROM ui_subjects)")
	qb.addEventKinds(kinds)
	qb.addTimeRange(q.Since, time.Time{})
	qb.addSubjectFilters(strings.TrimSpace(q.SubjectSystem), strings.TrimSpace(q.SubjectType), strings.TrimSpace(q.SubjectID))

	sqlQuery := fmt.Sprintf("SELECT 1 FROM %s.activity WHERE %s LIMIT 1", st.db, qb.whereClause())
	rows, err := st.conn.Query(ctx, sqlQuery, qb.args...)
	if err != nil {
		return false, fmt.Errorf("clickhouse: has matching event: %w", err)
	}
	defer rows.Close()

	matched := rows.Next()
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("clickhouse: has matching event rows: %w", err)
	}
	return matched, nil
}

// SubjectsMatchingEvent returns stitched person UUIDs in scope who recorded
// q.Event at least q.MinCount times (default 1) at or after q.Since, respecting
// ui_links and GDPR erasures, for profiles QuerySegments (HasEvent/NotEvent).
func (st *Store) SubjectsMatchingEvent(ctx context.Context, q activity.SubjectsMatchingEventQuery) ([]uuid.UUID, error) {
	scope, err := behavior.ValidateScope(q.Scope)
	if err != nil {
		return nil, err
	}
	evKind, err := behavior.ValidateKind(q.Event)
	if err != nil {
		return nil, err
	}
	minCount := q.MinCount
	if minCount < 1 {
		minCount = 1
	}

	ctx, err = withLinks(ctx, q.Links, nil)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: subjects matching event links: %w", err)
	}
	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_execution_time": 10, "max_memory_usage": 1 << 30}))

	qb := st.newActivityQuery(scope, "a", true)
	qb.addEventKind(string(evKind))
	qb.addTimeRange(q.Since, time.Time{})
	args := append(append([]any{}, qb.args...), uint64(minCount))

	sqlQuery := fmt.Sprintf(`SELECT %s AS person
FROM %s
WHERE %s
GROUP BY person
HAVING count() >= ?`, stitchedPersonExpr, qb.fromLinksJoin(), qb.whereClause())

	rows, err := st.conn.Query(ctx, sqlQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: subjects matching event: %w", err)
	}
	defer rows.Close()

	out := []uuid.UUID{}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("clickhouse: subjects matching event scan: %w", err)
		}
		if id != uuid.Nil {
			out = append(out, id)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: subjects matching event rows: %w", err)
	}
	return out, nil
}

// Conversions loads deduplicated conversion records for outbox attribution
// using LIMIT 1 BY person, if(idem != '', idem, event_id) to collapse duplicate
// webhook/event deliveries while preserving distinct purchases.
func (st *Store) Conversions(ctx context.Context, q activity.ConversionsQuery) ([]activity.ConversionRecord, error) {
	scope, err := behavior.ValidateScope(q.Scope)
	if err != nil {
		return nil, err
	}
	if len(q.ConversionEvents) == 0 {
		return []activity.ConversionRecord{}, nil
	}

	ctx, err = withLinks(ctx, q.Links, nil)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: conversions links: %w", err)
	}
	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_execution_time": 15, "max_memory_usage": 1 << 30}))

	qb := st.newActivityQuery(scope, "a", true)
	qb.addCond("(a.event IN ? OR (a.event = 'checkout_paid' AND JSONExtractString(a.properties, 'event_type') IN ?))", q.ConversionEvents, q.ConversionEvents)
	qb.addTimeRange(q.Since, q.Before)

	sqlQuery := fmt.Sprintf(`SELECT person, ts, amount, currency, has_val
FROM (
 SELECT
  %s AS person,
  a.ts AS ts,
  a.amount AS amount,
  toString(a.currency) AS currency,
  toBool(a.amount != 0 OR a.currency != '' OR JSONExtractBool(a.properties, '_meta', 'has_val')) AS has_val,
  JSONExtractString(a.properties, '_meta', 'idem') AS idem,
  a.event_id AS event_id
 FROM %s
 WHERE %s
)
ORDER BY ts ASC, event_id ASC
LIMIT 1 BY person, if(idem != '', idem, event_id)`, stitchedPersonExpr, qb.fromLinksJoin(), qb.whereClause())

	rows, err := st.conn.Query(ctx, sqlQuery, qb.args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: conversions: %w", err)
	}
	defer rows.Close()

	out := []activity.ConversionRecord{}
	for rows.Next() {
		var (
			person   uuid.UUID
			ts       time.Time
			amount   float64
			currency string
			hasVal   bool
		)
		if err := rows.Scan(&person, &ts, &amount, &currency, &hasVal); err != nil {
			return nil, fmt.Errorf("clickhouse: conversions scan: %w", err)
		}
		var val *float64
		if hasVal {
			v := amount
			val = &v
		}
		out = append(out, activity.ConversionRecord{
			UserID:        person.String(),
			OccurredAt:    ts.UTC(),
			Value:         val,
			ValueCurrency: currency,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: conversions rows: %w", err)
	}
	return out, nil
}

// EvaluateFunnel computes strict ordered funnel conversion using native
// ClickHouse windowFunnel(<windowMs>, 'strict_once') grouped by stitched person
// (ui_links) with GDPR erasure filtering, global filters, per-step matchers,
// and optional hour/day grain bucketing (run concurrently with overall counts).
func (st *Store) EvaluateFunnel(ctx context.Context, p journey.EvaluateFunnelParams, links []activity.Link) (journey.EvaluatedFunnel, error) {
	norm, err := journey.ValidateEvaluateFunnelParams(p)
	if err != nil {
		return journey.EvaluatedFunnel{}, err
	}
	if len(norm.Steps) == 0 {
		return journey.EvaluatedFunnel{}, fmt.Errorf("%w: clickhouse EvaluateFunnel requires resolved inline steps", journey.ErrInvalid)
	}

	windowSec := norm.WindowSeconds
	effectiveWindowSec := int64(windowSec)
	if effectiveWindowSec <= 0 {
		if !norm.From.IsZero() && !norm.To.IsZero() {
			effectiveWindowSec = int64(math.Ceil(norm.To.Sub(norm.From).Seconds())) + 1
		} else {
			effectiveWindowSec = int64(journey.MaxFunnelWindowSeconds)
		}
	}
	windowMs := effectiveWindowSec * 1000

	// Build per-step condition SQL and arguments once.
	numSteps := len(norm.Steps)
	stepExprs := make([]string, numSteps)
	stepArgs := make([]any, 0, numSteps*4)
	eventNames := make([]string, 0, numSteps)
	for i, step := range norm.Steps {
		evStr := string(step.Event)
		if !slices.Contains(eventNames, evStr) {
			eventNames = append(eventNames, evStr)
		}
		parts := []string{"(a.event = ? OR (a.event = '' AND a.action = ?))"}
		stepArgs = append(stepArgs, evStr, evStr)

		if step.Path != "" {
			if strings.HasSuffix(step.Path, "*") {
				parts = append(parts, "startsWith(JSONExtractString(a.properties, '_meta', 'path'), ?)")
				stepArgs = append(stepArgs, strings.TrimSuffix(step.Path, "*"))
			} else {
				parts = append(parts, "JSONExtractString(a.properties, '_meta', 'path') = ?")
				stepArgs = append(stepArgs, step.Path)
			}
		}
		if step.CTA != "" {
			parts = append(parts, "JSONExtractString(a.properties, 'cta') = ?")
			stepArgs = append(stepArgs, step.CTA)
		}
		if step.ProductKey != "" {
			parts = append(parts, "JSONExtractString(a.properties, '_meta', 'pk') = ?")
			stepArgs = append(stepArgs, step.ProductKey)
		}
		if step.SignedIn != nil {
			if *step.SignedIn {
				parts = append(parts, "JSONExtractBool(a.properties, '_meta', 'si') = 1")
			} else {
				parts = append(parts, "JSONExtractBool(a.properties, '_meta', 'si') = 0")
			}
		}
		stepExprs[i] = "(" + strings.Join(parts, " AND ") + ")"
	}

	qb := st.newActivityQuery(norm.Scope, "a", true)
	qb.addEventKinds(eventNames)
	qb.addTimeRange(norm.From, norm.To)
	if norm.Country != "" {
		qb.addCond("JSONExtractString(a.properties, '_meta', 'cc') = ?", norm.Country)
	}
	if norm.Source != "" {
		qb.addCond("JSONExtractString(a.properties, '_meta', 'us') = ?", norm.Source)
	}
	if norm.Campaign != "" {
		qb.addCond("JSONExtractString(a.properties, '_meta', 'uc') = ?", norm.Campaign)
	}
	if norm.ProductKey != "" {
		qb.addCond("JSONExtractString(a.properties, '_meta', 'pk') = ?", norm.ProductKey)
	}
	if norm.SignedIn != nil {
		if *norm.SignedIn {
			qb.addCond("JSONExtractBool(a.properties, '_meta', 'si') = 1")
		} else {
			qb.addCond("JSONExtractBool(a.properties, '_meta', 'si') = 0")
		}
	}

	condSelects := make([]string, numSteps)
	condFilter := make([]string, numSteps)
	wfConds := make([]string, numSteps)
	countExprs := make([]string, numSteps)
	for i := 0; i < numSteps; i++ {
		condSelects[i] = fmt.Sprintf("toUInt8(%s) AS c%d", stepExprs[i], i)
		condFilter[i] = fmt.Sprintf("c%d = 1", i)
		wfConds[i] = fmt.Sprintf("c%d = 1", i)
		countExprs[i] = fmt.Sprintf("countIf(lvl >= %d)", i+1)
	}

	allArgs := append(append([]any{}, stepArgs...), qb.args...)
	fromJoin := qb.fromLinksJoin()
	whereSQL := qb.whereClause()

	overallQuery := fmt.Sprintf(`SELECT %s
FROM (
 SELECT
  person,
  windowFunnel(%d, 'strict_once')(ts_ms, %s) AS lvl
 FROM (
  SELECT
   %s AS person,
   toUInt64(toUnixTimestamp64Milli(a.ts)) AS ts_ms,
   %s
  FROM %s
  WHERE %s
 )
 WHERE %s
 GROUP BY person
)`,
		strings.Join(countExprs, ", "),
		windowMs,
		strings.Join(wfConds, ", "),
		stitchedPersonExpr,
		strings.Join(condSelects, ", "),
		fromJoin,
		whereSQL,
		strings.Join(condFilter, " OR "),
	)

	overallCounts := make([]int64, numSteps)
	var buckets []journey.EvaluatedBucket

	runWithFreshLinks := func(qctx context.Context) (context.Context, error) {
		lctx, lerr := withLinks(qctx, links, nil)
		if lerr != nil {
			return nil, fmt.Errorf("clickhouse: evaluate funnel links: %w", lerr)
		}
		return ch.Context(lctx, ch.WithSettings(ch.Settings{"max_execution_time": 20, "max_memory_usage": 1 << 30})), nil
	}

	g, gctx := errgroup.WithContext(ctx)

	// 1. Overall funnel counts.
	g.Go(func() error {
		qctx, qerr := runWithFreshLinks(gctx)
		if qerr != nil {
			return qerr
		}
		rows, rerr := st.conn.Query(qctx, overallQuery, allArgs...)
		if rerr != nil {
			return fmt.Errorf("clickhouse: evaluate funnel overall: %w", rerr)
		}
		defer rows.Close()
		if rows.Next() {
			rawCounts := make([]uint64, numSteps)
			dest := make([]any, numSteps)
			for i := range rawCounts {
				dest[i] = &rawCounts[i]
			}
			if serr := rows.Scan(dest...); serr != nil {
				return fmt.Errorf("clickhouse: evaluate funnel overall scan: %w", serr)
			}
			for i, c := range rawCounts {
				overallCounts[i] = int64(c)
			}
		}
		if rerr := rows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: evaluate funnel overall rows: %w", rerr)
		}
		return nil
	})

	// 2. Optional hour/day time-bucketed funnel counts (parallel with overall).
	if norm.Grain != "" {
		buckets = []journey.EvaluatedBucket{}
		bucketExpr := "toStartOfHour(a.ts)"
		upperSpanSec := int64(3600) + effectiveWindowSec
		if norm.Grain == "day" {
			bucketExpr = "toStartOfDay(a.ts)"
			upperSpanSec = int64(86400) + effectiveWindowSec
		}
		if windowSec == 0 {
			if norm.Grain == "hour" {
				upperSpanSec = 31 * 86400
			} else {
				upperSpanSec = 366 * 86400
			}
		}

		bucketWFConds := make([]string, numSteps)
		bucketWFConds[0] = "m.c0 = 1 AND m.ev_bucket = eb.bucket"
		for i := 1; i < numSteps; i++ {
			bucketWFConds[i] = fmt.Sprintf("m.c%d = 1", i)
		}

		bucketQuery := fmt.Sprintf(`WITH matched AS (
 SELECT *
 FROM (
  SELECT
   %s AS person,
   a.ts AS ts,
   toUInt64(toUnixTimestamp64Milli(a.ts)) AS ts_ms,
   %s AS ev_bucket,
   %s
  FROM %s
  WHERE %s
 )
 WHERE %s
),
entry_buckets AS (
 SELECT DISTINCT person, ev_bucket AS bucket
 FROM matched
 WHERE c0 = 1
)
SELECT
 bucket,
 %s
FROM (
 SELECT
  eb.bucket AS bucket,
  eb.person AS person,
  windowFunnel(%d, 'strict_once')(m.ts_ms, %s) AS lvl
 FROM entry_buckets AS eb
 INNER JOIN matched AS m ON m.person = eb.person
 WHERE m.ts >= eb.bucket AND m.ts <= eb.bucket + toIntervalSecond(%d)
 GROUP BY eb.bucket, eb.person
)
GROUP BY bucket
ORDER BY bucket ASC`,
			stitchedPersonExpr,
			bucketExpr,
			strings.Join(condSelects, ", "),
			fromJoin,
			whereSQL,
			strings.Join(condFilter, " OR "),
			strings.Join(countExprs, ", "),
			windowMs,
			strings.Join(bucketWFConds, ", "),
			upperSpanSec,
		)

		g.Go(func() error {
			qctx, qerr := runWithFreshLinks(gctx)
			if qerr != nil {
				return qerr
			}
			bRows, rerr := st.conn.Query(qctx, bucketQuery, allArgs...)
			if rerr != nil {
				return fmt.Errorf("clickhouse: evaluate funnel buckets: %w", rerr)
			}
			defer bRows.Close()

			out := []journey.EvaluatedBucket{}
			for bRows.Next() {
				var bTime time.Time
				rawCounts := make([]uint64, numSteps)
				dest := make([]any, numSteps+1)
				dest[0] = &bTime
				for i := range rawCounts {
					dest[i+1] = &rawCounts[i]
				}
				if serr := bRows.Scan(dest...); serr != nil {
					return fmt.Errorf("clickhouse: evaluate funnel bucket scan: %w", serr)
				}
				counts := make([]int64, numSteps)
				for i, c := range rawCounts {
					counts[i] = int64(c)
				}
				out = append(out, journey.EvaluatedBucket{
					Bucket: bTime.UTC(),
					Steps:  journey.ComputeEvaluatedSteps(norm.Steps, counts),
				})
			}
			if rerr := bRows.Err(); rerr != nil {
				return fmt.Errorf("clickhouse: evaluate funnel bucket rows: %w", rerr)
			}
			buckets = out
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return journey.EvaluatedFunnel{}, err
	}

	return journey.EvaluatedFunnel{
		Slug:          norm.Slug,
		WindowSeconds: windowSec,
		From:          norm.From,
		To:            norm.To,
		Grain:         norm.Grain,
		Steps:         journey.ComputeEvaluatedSteps(norm.Steps, overallCounts),
		Buckets:       buckets,
	}, nil
}

// SearchAnalytics aggregates search volume, zero-result rate, request_id click
// attribution (CTR, average click position, MRR), top queries, and top
// zero-result queries concurrently from ClickHouse activity.
func (st *Store) SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}
	if !opts.Since.IsZero() && !opts.Until.IsZero() && !opts.Since.Before(opts.Until) {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("%w: since must precede until", behavior.ErrInvalid)
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxSearchAnalyticsLimit {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxSearchAnalyticsLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultSearchAnalyticsLimit
	}

	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_execution_time": 15, "max_memory_usage": 1 << 30}))

	var sincePtr, untilPtr *time.Time
	searchQB := st.newActivityQuery(scope, "a", false)
	searchQB.addCond("a.action = 'search'")
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		sincePtr = &t
	}
	if !opts.Until.IsZero() {
		t := opts.Until.UTC()
		untilPtr = &t
	}
	searchQB.addTimeRange(opts.Since, opts.Until)
	searchWhereSQL := searchQB.whereClause()

	clickQB := st.newActivityQuery(scope, "c", false)
	clickQB.addCond("s.request_id != " + zeroUUID)
	clickQB.addCond("c.action != 'search'")
	clickQB.addCond("c.ts >= s.search_ts")
	if sincePtr != nil {
		clickQB.addCond("c.ts >= ?", *sincePtr)
	}
	clickWhereSQL := clickQB.whereClause()

	const zeroResultExpr = `((JSONHas(a.properties, '_meta', 'rc') AND JSONExtractInt(a.properties, '_meta', 'rc') = 0) OR (NOT JSONHas(a.properties, '_meta', 'rc') AND a.event = '' AND empty(a.results)))`

	summarySQL := fmt.Sprintf(`WITH searches AS (
 SELECT
  if(a.event_id != '', a.event_id, concat(toString(a.subject), ':', toString(toUnixTimestamp64Milli(a.ts)), ':', toString(a.request_id))) AS search_id,
  a.request_id AS request_id,
  a.ts AS search_ts,
  toUInt8(%s) AS is_zero
 FROM %s.activity AS a
 WHERE %s
),
clicks AS (
 SELECT
  s.search_id AS search_id,
  c.position AS pos
 FROM searches AS s
 INNER JOIN %s.activity AS c
  ON c.request_id = s.request_id
 WHERE %s
),
per_search_clicks AS (
 SELECT
  search_id,
  minIf(pos, pos > 0) AS best_pos
 FROM clicks
 GROUP BY search_id
)
SELECT
 (SELECT count() FROM searches) AS total_searches,
 (SELECT countIf(is_zero = 1) FROM searches) AS zero_result_searches,
 (SELECT count() FROM per_search_clicks) AS clicked_searches,
 (SELECT count() FROM clicks) AS attributed_clicks,
 (SELECT if(countIf(pos > 0) > 0, avgIf(toFloat64(pos), pos > 0), 0.0) FROM clicks) AS avg_click_pos,
 (SELECT toFloat64(sum(if(best_pos > 0, 1.0 / toFloat64(best_pos), 0.0))) FROM per_search_clicks) AS sum_rr`,
		zeroResultExpr, st.db, searchWhereSQL, st.db, clickWhereSQL,
	)

	topQuerySQL := fmt.Sprintf(`WITH searches AS (
 SELECT
  if(a.event_id != '', a.event_id, concat(toString(a.subject), ':', toString(toUnixTimestamp64Milli(a.ts)), ':', toString(a.request_id))) AS search_id,
  a.request_id AS request_id,
  a.ts AS search_ts,
  lower(trimBoth(a.query)) AS q,
  toUInt8(%s) AS is_zero
 FROM %s.activity AS a
 WHERE %s
  AND lower(trimBoth(a.query)) != ''
),
per_search_clicks AS (
 SELECT
  s.search_id AS search_id,
  count() AS click_count
 FROM searches AS s
 INNER JOIN %s.activity AS c
  ON c.request_id = s.request_id
 WHERE %s
 GROUP BY s.search_id
)
SELECT
 s.q AS top_q,
 count() AS cnt,
 countIf(s.is_zero = 1) AS zero_result_count,
 toUInt64(sum(ifNull(p.click_count, 0))) AS attributed_clicks,
 countIf(ifNull(p.click_count, 0) > 0) AS clicked_searches,
 max(s.search_ts) AS last_seen_at
FROM searches AS s
LEFT JOIN per_search_clicks AS p ON p.search_id = s.search_id
GROUP BY s.q
ORDER BY cnt DESC, last_seen_at DESC, top_q ASC
LIMIT %d`,
		zeroResultExpr, st.db, searchWhereSQL, st.db, clickWhereSQL, limit,
	)

	noResSQL := fmt.Sprintf(`SELECT
 lower(trimBoth(a.query)) AS q,
 count() AS cnt,
 max(a.ts) AS last_seen_at
FROM %s.activity AS a
WHERE %s
 AND %s
 AND lower(trimBoth(a.query)) != ''
GROUP BY q
ORDER BY cnt DESC, last_seen_at DESC, q ASC
LIMIT %d`, st.db, searchWhereSQL, zeroResultExpr, limit)

	summaryArgs := append(append([]any{}, searchQB.args...), clickQB.args...)

	var (
		totalSearches      uint64
		zeroResultSearches uint64
		clickedSearches    uint64
		attributedClicks   uint64
		avgClickPos        float64
		sumRR              float64
		topQueries         = []behavior.TopSearchQuery{}
		topNoResults       = []behavior.NoResultQuery{}
	)

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		rows, qerr := st.conn.Query(gctx, summarySQL, summaryArgs...)
		if qerr != nil {
			return fmt.Errorf("clickhouse: search analytics: %w", qerr)
		}
		defer rows.Close()
		if rows.Next() {
			if serr := rows.Scan(
				&totalSearches,
				&zeroResultSearches,
				&clickedSearches,
				&attributedClicks,
				&avgClickPos,
				&sumRR,
			); serr != nil {
				return fmt.Errorf("clickhouse: search analytics scan: %w", serr)
			}
		}
		if rerr := rows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: search analytics rows: %w", rerr)
		}
		return nil
	})

	g.Go(func() error {
		tqRows, qerr := st.conn.Query(gctx, topQuerySQL, summaryArgs...)
		if qerr != nil {
			return fmt.Errorf("clickhouse: search top queries: %w", qerr)
		}
		defer tqRows.Close()
		out := []behavior.TopSearchQuery{}
		for tqRows.Next() {
			var (
				qStr       string
				cnt        uint64
				zeroCnt    uint64
				attrClicks uint64
				clickedCnt uint64
				lastAt     time.Time
			)
			if serr := tqRows.Scan(&qStr, &cnt, &zeroCnt, &attrClicks, &clickedCnt, &lastAt); serr != nil {
				return fmt.Errorf("clickhouse: search top queries scan: %w", serr)
			}
			var qCTR float64
			if cnt > 0 {
				qCTR = float64(clickedCnt) / float64(cnt)
			}
			out = append(out, behavior.TopSearchQuery{
				Query:            qStr,
				Count:            int64(cnt),
				ZeroResultCount:  int64(zeroCnt),
				AttributedClicks: int64(attrClicks),
				ClickThroughRate: qCTR,
				LastSeenAt:       lastAt.UTC(),
			})
		}
		if rerr := tqRows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: search top queries rows: %w", rerr)
		}
		topQueries = out
		return nil
	})

	g.Go(func() error {
		nrRows, qerr := st.conn.Query(gctx, noResSQL, searchQB.args...)
		if qerr != nil {
			return fmt.Errorf("clickhouse: search no-results: %w", qerr)
		}
		defer nrRows.Close()
		out := []behavior.NoResultQuery{}
		for nrRows.Next() {
			var (
				qStr   string
				cnt    uint64
				lastAt time.Time
			)
			if serr := nrRows.Scan(&qStr, &cnt, &lastAt); serr != nil {
				return fmt.Errorf("clickhouse: search no-results scan: %w", serr)
			}
			out = append(out, behavior.NoResultQuery{
				Query:      qStr,
				Count:      int64(cnt),
				LastSeenAt: lastAt.UTC(),
			})
		}
		if rerr := nrRows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: search no-results rows: %w", rerr)
		}
		topNoResults = out
		return nil
	})

	if err := g.Wait(); err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}

	var zeroRate, ctr, mrr float64
	if totalSearches > 0 {
		zeroRate = float64(zeroResultSearches) / float64(totalSearches)
		ctr = float64(clickedSearches) / float64(totalSearches)
		mrr = sumRR / float64(totalSearches)
	}

	return behavior.SearchAnalyticsSummary{
		Scope:                scope,
		Since:                sincePtr,
		Until:                untilPtr,
		TotalSearches:        int64(totalSearches),
		ZeroResultSearches:   int64(zeroResultSearches),
		ZeroResultRate:       zeroRate,
		AttributedClicks:     int64(attributedClicks),
		ClickThroughRate:     ctr,
		AverageClickPosition: avgClickPos,
		MRR:                  mrr,
		TopQueries:           topQueries,
		TopNoResultQueries:   topNoResults,
	}, nil
}

// EventUsage aggregates behavioral event volume, distinct subjects (signed-in
// and anonymous), breakdown by event kind/action and surface, and daily UTC
// buckets concurrently from ClickHouse activity.
func (st *Store) EventUsage(ctx context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return behavior.EventUsageSummary{}, err
	}
	if !opts.Since.IsZero() && !opts.Until.IsZero() && !opts.Since.Before(opts.Until) {
		return behavior.EventUsageSummary{}, fmt.Errorf("%w: since must precede until", behavior.ErrInvalid)
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxEventUsageLimit {
		return behavior.EventUsageSummary{}, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxEventUsageLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultEventUsageLimit
	}

	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_execution_time": 15, "max_memory_usage": 1 << 30}))

	var sincePtr, untilPtr *time.Time
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		sincePtr = &t
	}
	if !opts.Until.IsZero() {
		t := opts.Until.UTC()
		untilPtr = &t
	}
	qb := st.newActivityQuery(scope, "a", false)
	qb.addTimeRange(opts.Since, opts.Until)
	whereClause := qb.whereClause()

	const isAnonExpr = `(JSONExtractBool(a.properties, '_meta', 'anon') = 1 OR a.access = 'anonymous')`

	totalsSQL := fmt.Sprintf(`SELECT
 count() AS total_events,
 uniqExact(a.subject) AS unique_subjects,
 uniqExactIf(a.subject, NOT %s) AS unique_users,
 uniqExactIf(a.subject, %s) AS unique_anonymous
FROM %s.activity AS a
WHERE %s`, isAnonExpr, isAnonExpr, st.db, whereClause)

	byKindSQL := fmt.Sprintf(`SELECT
 if(a.event != '', toString(a.event), toString(a.action)) AS ev_kind,
 toString(a.action) AS ev_action,
 count() AS cnt,
 uniqExact(a.subject) AS unique_subjects
FROM %s.activity AS a
WHERE %s
GROUP BY ev_kind, ev_action
ORDER BY cnt DESC, ev_kind ASC, ev_action ASC
LIMIT %d`, st.db, whereClause, limit)

	bySurfaceSQL := fmt.Sprintf(`SELECT
 toString(a.surface) AS ev_surface,
 count() AS cnt
FROM %s.activity AS a
WHERE %s
GROUP BY ev_surface
ORDER BY cnt DESC, ev_surface ASC
LIMIT %d`, st.db, whereClause, limit)

	dailySQL := fmt.Sprintf(`SELECT
 toString(toDate(a.ts, 'UTC')) AS ev_day,
 count() AS total_events,
 uniqExact(a.subject) AS unique_subjects,
 countIf(a.action = 'search' OR a.event = 'search_performed') AS searches
FROM %s.activity AS a
WHERE %s
GROUP BY ev_day
ORDER BY ev_day ASC`, st.db, whereClause)

	var (
		totalEvents     uint64
		uniqueSubjects  uint64
		uniqueUsers     uint64
		uniqueAnonymous uint64
		byKind          = []behavior.EventKindCount{}
		bySurface       = []behavior.EventSurfaceCount{}
		daily           = []behavior.EventUsageBucket{}
	)

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		tRows, qerr := st.conn.Query(gctx, totalsSQL, qb.args...)
		if qerr != nil {
			return fmt.Errorf("clickhouse: event usage totals: %w", qerr)
		}
		defer tRows.Close()
		if tRows.Next() {
			if serr := tRows.Scan(&totalEvents, &uniqueSubjects, &uniqueUsers, &uniqueAnonymous); serr != nil {
				return fmt.Errorf("clickhouse: event usage totals scan: %w", serr)
			}
		}
		if rerr := tRows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: event usage totals rows: %w", rerr)
		}
		return nil
	})

	g.Go(func() error {
		kRows, qerr := st.conn.Query(gctx, byKindSQL, qb.args...)
		if qerr != nil {
			return fmt.Errorf("clickhouse: event usage by kind: %w", qerr)
		}
		defer kRows.Close()
		out := []behavior.EventKindCount{}
		for kRows.Next() {
			var (
				kindStr   string
				actionStr string
				cnt       uint64
				uniqSubj  uint64
			)
			if serr := kRows.Scan(&kindStr, &actionStr, &cnt, &uniqSubj); serr != nil {
				return fmt.Errorf("clickhouse: event usage by kind scan: %w", serr)
			}
			out = append(out, behavior.EventKindCount{
				Kind:           behavior.Kind(kindStr),
				Action:         actionStr,
				Count:          int64(cnt),
				UniqueSubjects: int64(uniqSubj),
			})
		}
		if rerr := kRows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: event usage by kind rows: %w", rerr)
		}
		byKind = out
		return nil
	})

	g.Go(func() error {
		sRows, qerr := st.conn.Query(gctx, bySurfaceSQL, qb.args...)
		if qerr != nil {
			return fmt.Errorf("clickhouse: event usage by surface: %w", qerr)
		}
		defer sRows.Close()
		out := []behavior.EventSurfaceCount{}
		for sRows.Next() {
			var (
				surface string
				cnt     uint64
			)
			if serr := sRows.Scan(&surface, &cnt); serr != nil {
				return fmt.Errorf("clickhouse: event usage by surface scan: %w", serr)
			}
			out = append(out, behavior.EventSurfaceCount{
				Surface: surface,
				Count:   int64(cnt),
			})
		}
		if rerr := sRows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: event usage by surface rows: %w", rerr)
		}
		bySurface = out
		return nil
	})

	g.Go(func() error {
		dRows, qerr := st.conn.Query(gctx, dailySQL, qb.args...)
		if qerr != nil {
			return fmt.Errorf("clickhouse: event usage daily: %w", qerr)
		}
		defer dRows.Close()
		out := []behavior.EventUsageBucket{}
		for dRows.Next() {
			var (
				day      string
				tot      uint64
				uniqSubj uint64
				searches uint64
			)
			if serr := dRows.Scan(&day, &tot, &uniqSubj, &searches); serr != nil {
				return fmt.Errorf("clickhouse: event usage daily scan: %w", serr)
			}
			out = append(out, behavior.EventUsageBucket{
				Day:            day,
				TotalEvents:    int64(tot),
				UniqueSubjects: int64(uniqSubj),
				Searches:       int64(searches),
			})
		}
		if rerr := dRows.Err(); rerr != nil {
			return fmt.Errorf("clickhouse: event usage daily rows: %w", rerr)
		}
		daily = out
		return nil
	})

	if err := g.Wait(); err != nil {
		return behavior.EventUsageSummary{}, err
	}

	return behavior.EventUsageSummary{
		Scope:           scope,
		Since:           sincePtr,
		Until:           untilPtr,
		TotalEvents:     int64(totalEvents),
		UniqueSubjects:  int64(uniqueSubjects),
		UniqueUsers:     int64(uniqueUsers),
		UniqueAnonymous: int64(uniqueAnonymous),
		ByKind:          byKind,
		BySurface:       bySurface,
		Daily:           daily,
	}, nil
}
