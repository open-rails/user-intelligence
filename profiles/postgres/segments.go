package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/profiles"
)

type segmentCursor struct {
	Scope string `json:"s"`
	After string `json:"a"`
}

func encodeSegmentCursor(scope, afterUserID string) string {
	b, _ := json.Marshal(segmentCursor{Scope: scope, After: afterUserID})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeSegmentCursor(scope, raw string) (string, error) {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return "", fmt.Errorf("%w: invalid cursor", profiles.ErrInvalid)
	}
	var c segmentCursor
	if err := json.Unmarshal(b, &c); err != nil || c.Scope != scope {
		return "", fmt.Errorf("%w: invalid cursor", profiles.ErrInvalid)
	}
	uid, err := profiles.ValidateUserID(c.After)
	if err != nil {
		return "", fmt.Errorf("%w: invalid cursor", profiles.ErrInvalid)
	}
	return uid, nil
}

// QuerySegments evaluates a keyset-paginated cohort query over non-erased
// customer profiles in scope. It uses profiles_traits_gin_idx for TraitsEquals,
// checks active rows in suppressions when ExcludeSuppressed is true, and
// evaluates HasEvent / NotEvent against behavior_events in the same schema.
func (s *Store) QuerySegments(ctx context.Context, scope string, q profiles.SegmentQuery) (profiles.SegmentPage, error) {
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.SegmentPage{}, err
	}
	q, err = profiles.ValidateSegmentQuery(q)
	if err != nil {
		return profiles.SegmentPage{}, err
	}

	var afterUserID string
	if q.Cursor != "" {
		afterUserID, err = decodeSegmentCursor(scope, q.Cursor)
		if err != nil {
			return profiles.SegmentPage{}, err
		}
	}

	schemaPrefix := strings.TrimSuffix(s.profiles, `.profiles`)
	suppressionsTable := schemaPrefix + `.suppressions`
	behaviorTable := schemaPrefix + `.behavior_events`

	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff30d := now.Add(-profiles.ProactiveWindow)

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	where := `p.scope = $1 AND p.erased_at IS NULL`

	if q.BillingActive != nil {
		where += ` AND p.billing_active = ` + arg(*q.BillingActive)
	}
	if len(q.BillingStatus) > 0 {
		where += ` AND p.billing_status = ANY(` + arg(q.BillingStatus) + `::text[])`
	}
	if len(q.BillingPlanKeys) > 0 {
		where += ` AND p.billing_plan_key = ANY(` + arg(q.BillingPlanKeys) + `::text[])`
	}
	if len(q.TraitsEquals) > 0 {
		traitsJSON, err := json.Marshal(q.TraitsEquals)
		if err != nil {
			return profiles.SegmentPage{}, fmt.Errorf("%w: marshal traits_equals: %w", profiles.ErrInvalid, err)
		}
		where += ` AND p.traits @> ` + arg(traitsJSON) + `::jsonb`
	}
	switch q.ConsentChannel {
	case "email":
		where += ` AND p.consent_email_marketing = true`
	case "sms":
		where += ` AND p.consent_sms_marketing = true`
	case "discord_dm":
		where += ` AND p.consent_discord_dm = true`
	case "proactive":
		where += ` AND p.consent_proactive_outreach = true`
	}
	if q.ConsentTopic != "" {
		where += ` AND (p.consent_topics->>` + arg(q.ConsentTopic) + `) = 'true'`
	}
	if q.ExcludeSuppressed {
		supCond := `s.scope = p.scope AND s.user_id = p.user_id::text AND s.lifted_at IS NULL`
		if q.ConsentChannel == "email" || q.ConsentChannel == "sms" || q.ConsentChannel == "discord_dm" {
			supCond += ` AND s.channel = ` + arg(q.ConsentChannel)
		}
		where += ` AND NOT EXISTS (SELECT 1 FROM ` + suppressionsTable + ` s WHERE ` + supCond + `)`
	}
	if q.MinProactiveCooldownSeconds > 0 {
		coolCutoff := now.Add(-time.Duration(q.MinProactiveCooldownSeconds) * time.Second)
		where += ` AND (p.last_proactive_at IS NULL OR p.last_proactive_at <= ` + arg(coolCutoff) + `::timestamptz)`
	}
	if q.MaxProactive30d != nil {
		where += ` AND coalesce((SELECT count(*)::int FROM unnest(p.proactive_send_times) AS ts WHERE ts >= ` + arg(cutoff30d) + `::timestamptz), 0) <= ` + arg(*q.MaxProactive30d)
	}
	if q.HasEvent != nil {
		if s.eventResolver != nil {
			matchedIDs, rerr := s.eventResolver.SubjectsMatchingEvent(ctx, scope, *q.HasEvent, now)
			if rerr != nil {
				return profiles.SegmentPage{}, fmt.Errorf("profiles: resolve segment has_event: %w", rerr)
			}
			if len(matchedIDs) == 0 {
				return profiles.SegmentPage{Items: []profiles.Profile{}}, nil
			}
			where += ` AND p.user_id = ANY(` + arg(matchedIDs) + `::uuid[])`
		} else {
			evCond := `e.scope = p.scope AND e.user_id = p.user_id AND e.kind = ` + arg(q.HasEvent.Event)
			if q.HasEvent.WithinSeconds > 0 {
				since := now.Add(-time.Duration(q.HasEvent.WithinSeconds) * time.Second)
				evCond += ` AND e.occurred_at >= ` + arg(since) + `::timestamptz`
			}
			if q.HasEvent.MinCount <= 1 {
				where += ` AND EXISTS (SELECT 1 FROM ` + behaviorTable + ` e WHERE ` + evCond + `)`
			} else {
				where += ` AND (SELECT count(*) FROM ` + behaviorTable + ` e WHERE ` + evCond + `) >= ` + arg(q.HasEvent.MinCount)
			}
		}
	}
	if q.NotEvent != nil {
		if s.eventResolver != nil {
			matchedIDs, rerr := s.eventResolver.SubjectsMatchingEvent(ctx, scope, *q.NotEvent, now)
			if rerr != nil {
				return profiles.SegmentPage{}, fmt.Errorf("profiles: resolve segment not_event: %w", rerr)
			}
			if len(matchedIDs) > 0 {
				where += ` AND NOT (p.user_id = ANY(` + arg(matchedIDs) + `::uuid[]))`
			}
		} else {
			evCond := `e.scope = p.scope AND e.user_id = p.user_id AND e.kind = ` + arg(q.NotEvent.Event)
			if q.NotEvent.WithinSeconds > 0 {
				since := now.Add(-time.Duration(q.NotEvent.WithinSeconds) * time.Second)
				evCond += ` AND e.occurred_at >= ` + arg(since) + `::timestamptz`
			}
			if q.NotEvent.MinCount <= 1 {
				where += ` AND NOT EXISTS (SELECT 1 FROM ` + behaviorTable + ` e WHERE ` + evCond + `)`
			} else {
				where += ` AND (SELECT count(*) FROM ` + behaviorTable + ` e WHERE ` + evCond + `) < ` + arg(q.NotEvent.MinCount)
			}
		}
	}
	if afterUserID != "" {
		where += ` AND p.user_id > ` + arg(afterUserID) + `::uuid`
	}

	limitArg := arg(q.Limit + 1)
	sqlQuery := `SELECT ` + profileSelectCols + `
FROM ` + s.profiles + ` p
WHERE ` + where + `
ORDER BY p.user_id ASC
LIMIT ` + limitArg

	rows, err := s.readPool.Query(ctx, sqlQuery, args...)
	if err != nil {
		return profiles.SegmentPage{}, fmt.Errorf("profiles: query segments: %w", err)
	}
	defer rows.Close()

	items := make([]profiles.Profile, 0, min(q.Limit, 64))
	for rows.Next() {
		p, err := scanProfile(rows, cutoff30d)
		if err != nil {
			return profiles.SegmentPage{}, fmt.Errorf("profiles: scan segment profile: %w", err)
		}
		items = append(items, p)
	}
	if err := rows.Err(); err != nil {
		return profiles.SegmentPage{}, fmt.Errorf("profiles: segment rows: %w", err)
	}

	page := profiles.SegmentPage{Items: items}
	if len(items) > q.Limit {
		page.Items = items[:q.Limit]
		page.HasMore = true
		page.NextCursor = encodeSegmentCursor(scope, page.Items[q.Limit-1].UserID)
	}
	return page, nil
}
