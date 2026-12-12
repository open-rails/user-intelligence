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
)

// Compile-time checks that *Store implements activity.EventQueryStore and behavior.AnalyticsStore.
var (
	_ activity.EventQueryStore = (*Store)(nil)
	_ behavior.AnalyticsStore  = (*Store)(nil)
)

var fallbackEventIDNamespace = uuid.MustParse("c3d5e7f9-1a2b-4c3d-8e4f-5a6b7c8d9e0f")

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

	personExpr := "if(l.account = " + zeroUUID + ", a.subject, l.account)"
	where := []string{
		"a.tenant = ?",
		st.notErased("a.subject"),
		st.notErased(personExpr),
	}
	args := []any{norm.Scope, norm.Scope, norm.Scope}

	if subjects != nil {
		where = append(where, "a.subject IN (SELECT subject FROM ui_subjects)")
	}
	if len(norm.Events) > 0 {
		kinds := make([]string, len(norm.Events))
		for i, k := range norm.Events {
			kinds[i] = string(k)
		}
		where = append(where, "(a.event IN ? OR (a.event = '' AND a.action IN ?))")
		args = append(args, kinds, kinds)
	}
	if norm.SubjectSystem != "" {
		where = append(where, "JSONExtractString(a.properties, '_meta', 'sub_sys') = ?")
		args = append(args, norm.SubjectSystem)
	}
	if norm.SubjectType != "" {
		where = append(where, "a.content_kind = ?")
		args = append(args, norm.SubjectType)
	}
	if norm.SubjectID != "" {
		where = append(where, "(JSONExtractString(a.properties, '_meta', 'sub_id') = ? OR (JSONExtractString(a.properties, '_meta', 'sub_id') = '' AND toString(a.content_id) = ?))")
		args = append(args, norm.SubjectID, norm.SubjectID)
	}
	if norm.Surface != "" {
		where = append(where, "a.surface = ?")
		args = append(args, norm.Surface)
	}
	if !norm.Since.IsZero() {
		where = append(where, "a.ts >= ?")
		args = append(args, norm.Since.UTC())
	}
	if !norm.Before.IsZero() {
		where = append(where, "a.ts < ?")
		args = append(args, norm.Before.UTC())
	}
	if norm.Cursor != nil {
		curAt := norm.Cursor.At.UTC()
		where = append(where, "(a.ts < ? OR (a.ts = ? AND a.event_id < ?))")
		args = append(args, curAt, curAt, norm.Cursor.ID)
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
FROM %s.activity AS a
LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
WHERE %s
ORDER BY a.ts DESC, a.event_id DESC
LIMIT %d`, st.db, strings.Join(where, " AND "), norm.Limit+1)

	rows, err := st.conn.Query(ctx, q, args...)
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

	where := []string{
		"tenant = ?",
		"subject IN (SELECT subject FROM ui_subjects)",
		"(event IN ? OR (event = '' AND action IN ?))",
		st.notErased("subject"),
	}
	args := []any{scope, kinds, kinds, scope}

	if !q.Since.IsZero() {
		where = append(where, "ts >= ?")
		args = append(args, q.Since.UTC())
	}
	if sys := strings.TrimSpace(q.SubjectSystem); sys != "" {
		where = append(where, "JSONExtractString(properties, '_meta', 'sub_sys') = ?")
		args = append(args, sys)
	}
	if typ := strings.TrimSpace(q.SubjectType); typ != "" {
		where = append(where, "content_kind = ?")
		args = append(args, typ)
	}
	if id := strings.TrimSpace(q.SubjectID); id != "" {
		where = append(where, "(JSONExtractString(properties, '_meta', 'sub_id') = ? OR (JSONExtractString(properties, '_meta', 'sub_id') = '' AND toString(content_id) = ?))")
		args = append(args, id, id)
	}

	sqlQuery := fmt.Sprintf("SELECT 1 FROM %s.activity WHERE %s LIMIT 1", st.db, strings.Join(where, " AND "))
	rows, err := st.conn.Query(ctx, sqlQuery, args...)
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

	personExpr := "if(l.account = " + zeroUUID + ", a.subject, l.account)"
	where := []string{
		"a.tenant = ?",
		"(a.event = ? OR (a.event = '' AND a.action = ?))",
		st.notErased("a.subject"),
		st.notErased(personExpr),
	}
	args := []any{scope, string(evKind), string(evKind), scope, scope}
	if !q.Since.IsZero() {
		where = append(where, "a.ts >= ?")
		args = append(args, q.Since.UTC())
	}
	args = append(args, uint64(minCount))

	sqlQuery := fmt.Sprintf(`SELECT %s AS person
FROM %s.activity AS a
LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
WHERE %s
GROUP BY person
HAVING count() >= ?`, personExpr, st.db, strings.Join(where, " AND "))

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

	personExpr := "if(l.account = " + zeroUUID + ", a.subject, l.account)"
	where := []string{
		"a.tenant = ?",
		"(a.event IN ? OR (a.event = 'checkout_paid' AND JSONExtractString(a.properties, 'event_type') IN ?))",
		st.notErased("a.subject"),
		st.notErased(personExpr),
	}
	args := []any{scope, q.ConversionEvents, q.ConversionEvents, scope, scope}
	if !q.Since.IsZero() {
		where = append(where, "a.ts >= ?")
		args = append(args, q.Since.UTC())
	}
	if !q.Before.IsZero() {
		where = append(where, "a.ts < ?")
		args = append(args, q.Before.UTC())
	}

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
 FROM %s.activity AS a
 LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
 WHERE %s
)
ORDER BY ts ASC, event_id ASC
LIMIT 1 BY person, if(idem != '', idem, event_id)`, personExpr, st.db, strings.Join(where, " AND "))

	rows, err := st.conn.Query(ctx, sqlQuery, args...)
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
// and optional hour/day grain bucketing.
func (st *Store) EvaluateFunnel(ctx context.Context, p journey.EvaluateFunnelParams, links []activity.Link) (journey.EvaluatedFunnel, error) {
	norm, err := journey.ValidateEvaluateFunnelParams(p)
	if err != nil {
		return journey.EvaluatedFunnel{}, err
	}
	if len(norm.Steps) == 0 {
		return journey.EvaluatedFunnel{}, fmt.Errorf("%w: clickhouse EvaluateFunnel requires resolved inline steps", journey.ErrInvalid)
	}

	ctx, err = withLinks(ctx, links, nil)
	if err != nil {
		return journey.EvaluatedFunnel{}, fmt.Errorf("clickhouse: evaluate funnel links: %w", err)
	}
	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_execution_time": 20, "max_memory_usage": 1 << 30}))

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

	personExpr := "if(l.account = " + zeroUUID + ", a.subject, l.account)"
	globalWhere := []string{
		"a.tenant = ?",
		"(a.event IN ? OR (a.event = '' AND a.action IN ?))",
		st.notErased("a.subject"),
		st.notErased(personExpr),
	}
	globalArgs := []any{norm.Scope, eventNames, eventNames, norm.Scope, norm.Scope}

	if !norm.From.IsZero() {
		globalWhere = append(globalWhere, "a.ts >= ?")
		globalArgs = append(globalArgs, norm.From.UTC())
	}
	if !norm.To.IsZero() {
		globalWhere = append(globalWhere, "a.ts < ?")
		globalArgs = append(globalArgs, norm.To.UTC())
	}
	if norm.Country != "" {
		globalWhere = append(globalWhere, "JSONExtractString(a.properties, '_meta', 'cc') = ?")
		globalArgs = append(globalArgs, norm.Country)
	}
	if norm.Source != "" {
		globalWhere = append(globalWhere, "JSONExtractString(a.properties, '_meta', 'us') = ?")
		globalArgs = append(globalArgs, norm.Source)
	}
	if norm.Campaign != "" {
		globalWhere = append(globalWhere, "JSONExtractString(a.properties, '_meta', 'uc') = ?")
		globalArgs = append(globalArgs, norm.Campaign)
	}
	if norm.ProductKey != "" {
		globalWhere = append(globalWhere, "JSONExtractString(a.properties, '_meta', 'pk') = ?")
		globalArgs = append(globalArgs, norm.ProductKey)
	}
	if norm.SignedIn != nil {
		if *norm.SignedIn {
			globalWhere = append(globalWhere, "JSONExtractBool(a.properties, '_meta', 'si') = 1")
		} else {
			globalWhere = append(globalWhere, "JSONExtractBool(a.properties, '_meta', 'si') = 0")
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

	allArgs := append(append([]any{}, stepArgs...), globalArgs...)

	// 1. Overall funnel counts.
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
  FROM %s.activity AS a
  LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
  WHERE %s
 )
 WHERE %s
 GROUP BY person
)`,
		strings.Join(countExprs, ", "),
		windowMs,
		strings.Join(wfConds, ", "),
		personExpr,
		strings.Join(condSelects, ", "),
		st.db,
		strings.Join(globalWhere, " AND "),
		strings.Join(condFilter, " OR "),
	)

	overallCounts := make([]int64, numSteps)
	rows, err := st.conn.Query(ctx, overallQuery, allArgs...)
	if err != nil {
		return journey.EvaluatedFunnel{}, fmt.Errorf("clickhouse: evaluate funnel overall: %w", err)
	}
	if rows.Next() {
		rawCounts := make([]uint64, numSteps)
		dest := make([]any, numSteps)
		for i := range rawCounts {
			dest[i] = &rawCounts[i]
		}
		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			return journey.EvaluatedFunnel{}, fmt.Errorf("clickhouse: evaluate funnel overall scan: %w", err)
		}
		for i, c := range rawCounts {
			overallCounts[i] = int64(c)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return journey.EvaluatedFunnel{}, fmt.Errorf("clickhouse: evaluate funnel overall rows: %w", err)
	}
	rows.Close()

	// 2. Optional hour/day time-bucketed funnel counts.
	var buckets []journey.EvaluatedBucket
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
  FROM %s.activity AS a
  LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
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
			personExpr,
			bucketExpr,
			strings.Join(condSelects, ", "),
			st.db,
			strings.Join(globalWhere, " AND "),
			strings.Join(condFilter, " OR "),
			strings.Join(countExprs, ", "),
			windowMs,
			strings.Join(bucketWFConds, ", "),
			upperSpanSec,
		)

		bRows, err := st.conn.Query(ctx, bucketQuery, allArgs...)
		if err != nil {
			return journey.EvaluatedFunnel{}, fmt.Errorf("clickhouse: evaluate funnel buckets: %w", err)
		}
		defer bRows.Close()

		for bRows.Next() {
			var bTime time.Time
			rawCounts := make([]uint64, numSteps)
			dest := make([]any, numSteps+1)
			dest[0] = &bTime
			for i := range rawCounts {
				dest[i+1] = &rawCounts[i]
			}
			if err := bRows.Scan(dest...); err != nil {
				return journey.EvaluatedFunnel{}, fmt.Errorf("clickhouse: evaluate funnel bucket scan: %w", err)
			}
			counts := make([]int64, numSteps)
			for i, c := range rawCounts {
				counts[i] = int64(c)
			}
			buckets = append(buckets, journey.EvaluatedBucket{
				Bucket: bTime.UTC(),
				Steps:  journey.ComputeEvaluatedSteps(norm.Steps, counts),
			})
		}
		if err := bRows.Err(); err != nil {
			return journey.EvaluatedFunnel{}, fmt.Errorf("clickhouse: evaluate funnel bucket rows: %w", err)
		}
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
// attribution (CTR, average click position, MRR), and top zero-result queries
// directly from ClickHouse activity.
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
	searchWhere := []string{
		"a.tenant = ?",
		"a.action = 'search'",
		st.notErased("a.subject"),
	}
	searchArgs := []any{scope, scope}
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		sincePtr = &t
		searchWhere = append(searchWhere, "a.ts >= ?")
		searchArgs = append(searchArgs, t)
	}
	if !opts.Until.IsZero() {
		t := opts.Until.UTC()
		untilPtr = &t
		searchWhere = append(searchWhere, "a.ts < ?")
		searchArgs = append(searchArgs, t)
	}

	clickWhere := []string{
		"s.request_id != " + zeroUUID,
		"c.tenant = ?",
		"c.action != 'search'",
		"c.ts >= s.search_ts",
		st.notErased("c.subject"),
	}
	clickArgs := []any{scope, scope}
	if sincePtr != nil {
		clickWhere = append(clickWhere, "c.ts >= ?")
		clickArgs = append(clickArgs, *sincePtr)
	}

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
		zeroResultExpr,
		st.db,
		strings.Join(searchWhere, " AND "),
		st.db,
		strings.Join(clickWhere, " AND "),
	)

	var (
		totalSearches      uint64
		zeroResultSearches uint64
		clickedSearches    uint64
		attributedClicks   uint64
		avgClickPos        float64
		sumRR              float64
	)
	summaryArgs := append(append([]any{}, searchArgs...), clickArgs...)
	rows, err := st.conn.Query(ctx, summarySQL, summaryArgs...)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search analytics: %w", err)
	}
	if rows.Next() {
		if err := rows.Scan(
			&totalSearches,
			&zeroResultSearches,
			&clickedSearches,
			&attributedClicks,
			&avgClickPos,
			&sumRR,
		); err != nil {
			rows.Close()
			return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search analytics scan: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search analytics rows: %w", err)
	}
	rows.Close()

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
		zeroResultExpr,
		st.db,
		strings.Join(searchWhere, " AND "),
		st.db,
		strings.Join(clickWhere, " AND "),
		limit,
	)

	tqRows, err := st.conn.Query(ctx, topQuerySQL, summaryArgs...)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search top queries: %w", err)
	}
	topQueries := []behavior.TopSearchQuery{}
	for tqRows.Next() {
		var (
			qStr       string
			cnt        uint64
			zeroCnt    uint64
			attrClicks uint64
			clickedCnt uint64
			lastAt     time.Time
		)
		if err := tqRows.Scan(&qStr, &cnt, &zeroCnt, &attrClicks, &clickedCnt, &lastAt); err != nil {
			tqRows.Close()
			return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search top queries scan: %w", err)
		}
		var qCTR float64
		if cnt > 0 {
			qCTR = float64(clickedCnt) / float64(cnt)
		}
		topQueries = append(topQueries, behavior.TopSearchQuery{
			Query:            qStr,
			Count:            int64(cnt),
			ZeroResultCount:  int64(zeroCnt),
			AttributedClicks: int64(attrClicks),
			ClickThroughRate: qCTR,
			LastSeenAt:       lastAt.UTC(),
		})
	}
	if err := tqRows.Err(); err != nil {
		tqRows.Close()
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search top queries rows: %w", err)
	}
	tqRows.Close()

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
LIMIT %d`, st.db, strings.Join(searchWhere, " AND "), zeroResultExpr, limit)

	nrRows, err := st.conn.Query(ctx, noResSQL, searchArgs...)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search no-results: %w", err)
	}
	defer nrRows.Close()

	topNoResults := []behavior.NoResultQuery{}
	for nrRows.Next() {
		var (
			qStr   string
			cnt    uint64
			lastAt time.Time
		)
		if err := nrRows.Scan(&qStr, &cnt, &lastAt); err != nil {
			return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search no-results scan: %w", err)
		}
		topNoResults = append(topNoResults, behavior.NoResultQuery{
			Query:      qStr,
			Count:      int64(cnt),
			LastSeenAt: lastAt.UTC(),
		})
	}
	if err := nrRows.Err(); err != nil {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("clickhouse: search no-results rows: %w", err)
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
// buckets directly from ClickHouse activity.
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
	where := []string{
		"a.tenant = ?",
		st.notErased("a.subject"),
	}
	args := []any{scope, scope}
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		sincePtr = &t
		where = append(where, "a.ts >= ?")
		args = append(args, t)
	}
	if !opts.Until.IsZero() {
		t := opts.Until.UTC()
		untilPtr = &t
		where = append(where, "a.ts < ?")
		args = append(args, t)
	}
	whereClause := strings.Join(where, " AND ")

	const isAnonExpr = `(JSONExtractBool(a.properties, '_meta', 'anon') = 1 OR a.access = 'anonymous')`

	totalsSQL := fmt.Sprintf(`SELECT
 count() AS total_events,
 uniqExact(a.subject) AS unique_subjects,
 uniqExactIf(a.subject, NOT %s) AS unique_users,
 uniqExactIf(a.subject, %s) AS unique_anonymous
FROM %s.activity AS a
WHERE %s`, isAnonExpr, isAnonExpr, st.db, whereClause)

	var (
		totalEvents     uint64
		uniqueSubjects  uint64
		uniqueUsers     uint64
		uniqueAnonymous uint64
	)
	tRows, err := st.conn.Query(ctx, totalsSQL, args...)
	if err != nil {
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage totals: %w", err)
	}
	if tRows.Next() {
		if err := tRows.Scan(&totalEvents, &uniqueSubjects, &uniqueUsers, &uniqueAnonymous); err != nil {
			tRows.Close()
			return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage totals scan: %w", err)
		}
	}
	if err := tRows.Err(); err != nil {
		tRows.Close()
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage totals rows: %w", err)
	}
	tRows.Close()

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

	kRows, err := st.conn.Query(ctx, byKindSQL, args...)
	if err != nil {
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage by kind: %w", err)
	}
	byKind := []behavior.EventKindCount{}
	for kRows.Next() {
		var (
			kindStr   string
			actionStr string
			cnt       uint64
			uniqSubj  uint64
		)
		if err := kRows.Scan(&kindStr, &actionStr, &cnt, &uniqSubj); err != nil {
			kRows.Close()
			return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage by kind scan: %w", err)
		}
		byKind = append(byKind, behavior.EventKindCount{
			Kind:           behavior.Kind(kindStr),
			Action:         actionStr,
			Count:          int64(cnt),
			UniqueSubjects: int64(uniqSubj),
		})
	}
	if err := kRows.Err(); err != nil {
		kRows.Close()
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage by kind rows: %w", err)
	}
	kRows.Close()

	bySurfaceSQL := fmt.Sprintf(`SELECT
 toString(a.surface) AS ev_surface,
 count() AS cnt
FROM %s.activity AS a
WHERE %s
GROUP BY ev_surface
ORDER BY cnt DESC, ev_surface ASC
LIMIT %d`, st.db, whereClause, limit)

	sRows, err := st.conn.Query(ctx, bySurfaceSQL, args...)
	if err != nil {
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage by surface: %w", err)
	}
	bySurface := []behavior.EventSurfaceCount{}
	for sRows.Next() {
		var (
			surface string
			cnt     uint64
		)
		if err := sRows.Scan(&surface, &cnt); err != nil {
			sRows.Close()
			return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage by surface scan: %w", err)
		}
		bySurface = append(bySurface, behavior.EventSurfaceCount{
			Surface: surface,
			Count:   int64(cnt),
		})
	}
	if err := sRows.Err(); err != nil {
		sRows.Close()
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage by surface rows: %w", err)
	}
	sRows.Close()

	dailySQL := fmt.Sprintf(`SELECT
 toString(toDate(a.ts, 'UTC')) AS ev_day,
 count() AS total_events,
 uniqExact(a.subject) AS unique_subjects,
 countIf(a.action = 'search' OR a.event = 'search_performed') AS searches
FROM %s.activity AS a
WHERE %s
GROUP BY ev_day
ORDER BY ev_day ASC`, st.db, whereClause)

	dRows, err := st.conn.Query(ctx, dailySQL, args...)
	if err != nil {
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage daily: %w", err)
	}
	daily := []behavior.EventUsageBucket{}
	for dRows.Next() {
		var (
			day      string
			tot      uint64
			uniqSubj uint64
			searches uint64
		)
		if err := dRows.Scan(&day, &tot, &uniqSubj, &searches); err != nil {
			dRows.Close()
			return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage daily scan: %w", err)
		}
		daily = append(daily, behavior.EventUsageBucket{
			Day:            day,
			TotalEvents:    int64(tot),
			UniqueSubjects: int64(uniqSubj),
			Searches:       int64(searches),
		})
	}
	if err := dRows.Err(); err != nil {
		dRows.Close()
		return behavior.EventUsageSummary{}, fmt.Errorf("clickhouse: event usage daily rows: %w", err)
	}
	dRows.Close()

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
