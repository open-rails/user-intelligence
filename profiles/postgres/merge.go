package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/profiles"
)

type mergeRow struct {
	profile            profiles.Profile
	proactiveSendTimes []time.Time
}

func scanMergeRow(row pgx.Row) (mergeRow, error) {
	var r mergeRow
	var traitsRaw, topicsRaw []byte
	err := row.Scan(
		&r.profile.Scope,
		&r.profile.UserID,
		&traitsRaw,
		&r.profile.Billing.Status,
		&r.profile.Billing.PlanKey,
		&r.profile.Billing.Active,
		&r.profile.Billing.UpdatedAt,
		&r.profile.Consent.EmailMarketing,
		&r.profile.Consent.SMSMarketing,
		&r.profile.Consent.DiscordDM,
		&r.profile.Consent.ProactiveOutreach,
		&topicsRaw,
		&r.profile.Consent.ConsentedAt,
		&r.profile.Consent.ConsentSource,
		&r.profile.Timezone,
		&r.profile.MergedIntoUserID,
		&r.profile.LastProactiveAt,
		&r.proactiveSendTimes,
		&r.profile.CreatedAt,
		&r.profile.UpdatedAt,
		&r.profile.ErasedAt,
	)
	if err != nil {
		return mergeRow{}, err
	}
	r.profile.CreatedAt = r.profile.CreatedAt.UTC()
	r.profile.UpdatedAt = r.profile.UpdatedAt.UTC()
	if r.profile.Billing.UpdatedAt != nil {
		ts := r.profile.Billing.UpdatedAt.UTC()
		r.profile.Billing.UpdatedAt = &ts
	}
	if r.profile.Consent.ConsentedAt != nil {
		ts := r.profile.Consent.ConsentedAt.UTC()
		r.profile.Consent.ConsentedAt = &ts
	}
	if r.profile.LastProactiveAt != nil {
		ts := r.profile.LastProactiveAt.UTC()
		r.profile.LastProactiveAt = &ts
	}
	if r.profile.ErasedAt != nil {
		ts := r.profile.ErasedAt.UTC()
		r.profile.ErasedAt = &ts
	}
	if len(traitsRaw) > 0 {
		var m map[string]any
		if err := json.Unmarshal(traitsRaw, &m); err != nil {
			return mergeRow{}, err
		}
		if len(m) > 0 {
			r.profile.Traits = m
		}
	}
	if len(topicsRaw) > 0 {
		var m map[string]bool
		if err := json.Unmarshal(topicsRaw, &m); err != nil {
			return mergeRow{}, err
		}
		if len(m) > 0 {
			r.profile.Consent.Topics = m
		}
	}
	return r, nil
}

// MergeTx atomically merges sourceUserID into targetUserID on the profiles
// table inside tx. It locks both user IDs in canonical ascending UUID order to
// prevent deadlocks under concurrent merges.
//
// Merge semantics:
//   - Idempotent retry: if source was already merged into target, returns
//     (target, true, nil) without modifying state.
//   - Erased fence: if target is erased (or source was erased without merging
//     into target), returns profiles.ErrErased.
//   - Traits: shallow merge of source || target (target wins on conflict),
//     stripping nulls and enforcing profiles.MaxTraitsBytes.
//   - Billing: newer billing_updated_at wins; tie-breaks prefer active=true.
//   - Consent: stricter opt-out wins (logical AND across channels and topics
//     when both profiles exist).
//   - Timezone: target timezone if non-empty, else source timezone.
//   - Proactive history: unioned timestamps trimmed to the rolling 30d window.
//   - Source fencing: sets merged_into_user_id = target, clears all traits,
//     billing, consent, timezone, and counters, and stamps erased_at = now().
func (s *Store) MergeTx(ctx context.Context, tx pgx.Tx, scope, sourceUserID, targetUserID string) (profiles.Profile, bool, error) {
	if tx == nil {
		return profiles.Profile{}, false, fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, false, err
	}
	srcUID, err := profiles.ValidateUserID(sourceUserID)
	if err != nil {
		return profiles.Profile{}, false, fmt.Errorf("source_user_id: %w", err)
	}
	tgtUID, err := profiles.ValidateUserID(targetUserID)
	if err != nil {
		return profiles.Profile{}, false, fmt.Errorf("target_user_id: %w", err)
	}
	if srcUID == tgtUID {
		return profiles.Profile{}, false, fmt.Errorf("%w: source_user_id and target_user_id must differ", profiles.ErrInvalid)
	}

	// Acquire transaction-scoped advisory locks in canonical ascending UUID order
	// so concurrent merges (including A->B vs B->A or missing-row inserts) never
	// deadlock before row locks exist.
	firstID, secondID := srcUID, tgtUID
	if firstID > secondID {
		firstID, secondID = secondID, firstID
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0::bigint))`, scope+":profile:"+firstID); err != nil {
		return profiles.Profile{}, false, fmt.Errorf("profiles: lock first user: %w", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0::bigint))`, scope+":profile:"+secondID); err != nil {
		return profiles.Profile{}, false, fmt.Errorf("profiles: lock second user: %w", err)
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-profiles.ProactiveWindow)

	// Lock existing profile rows in canonical ascending UUID order.
	rows, err := tx.Query(ctx,
		`SELECT scope,user_id::text,traits,billing_status,billing_plan_key,billing_active,billing_updated_at,
consent_email_marketing,consent_sms_marketing,consent_discord_dm,consent_proactive_outreach,consent_topics,
consented_at,consent_source,timezone,coalesce(merged_into_user_id::text,''),last_proactive_at,proactive_send_times,
created_at,updated_at,erased_at
FROM `+s.profiles+`
WHERE scope=$1 AND user_id = ANY($2::uuid[])
ORDER BY user_id ASC
FOR UPDATE`,
		scope, []string{firstID, secondID},
	)
	if err != nil {
		return profiles.Profile{}, false, fmt.Errorf("profiles: lock for merge: %w", err)
	}
	var srcRow, tgtRow mergeRow
	var hasSrc, hasTgt bool
	for rows.Next() {
		r, scanErr := scanMergeRow(rows)
		if scanErr != nil {
			rows.Close()
			return profiles.Profile{}, false, fmt.Errorf("profiles: scan merge row: %w", scanErr)
		}
		switch r.profile.UserID {
		case srcUID:
			srcRow, hasSrc = r, true
		case tgtUID:
			tgtRow, hasTgt = r, true
		}
	}
	if err := rows.Err(); err != nil {
		return profiles.Profile{}, false, fmt.Errorf("profiles: merge rows: %w", err)
	}

	if hasTgt && tgtRow.profile.ErasedAt != nil {
		return profiles.Profile{}, false, profiles.ErrErased
	}

	// Idempotent retry: source was already merged into target.
	if hasSrc && srcRow.profile.MergedIntoUserID == tgtUID {
		if hasTgt {
			tgtRow.profile.ProactiveCount30d = countSince(tgtRow.proactiveSendTimes, cutoff)
			return tgtRow.profile, true, nil
		}
		p, err := s.GetTx(ctx, tx, scope, tgtUID)
		if err != nil {
			return profiles.Profile{}, false, err
		}
		return p, true, nil
	}

	if hasSrc && srcRow.profile.ErasedAt != nil {
		return profiles.Profile{}, false, profiles.ErrErased
	}

	// Merge traits: source || target (target wins on conflict), strip nulls.
	mergedTraits := mergeTraits(srcRow.profile.Traits, tgtRow.profile.Traits)
	traitsJSON := []byte("{}")
	if len(mergedTraits) > 0 {
		cleanTraits, err := profiles.ValidateTraits(mergedTraits)
		if err != nil {
			return profiles.Profile{}, false, err
		}
		traitsJSON, err = json.Marshal(cleanTraits)
		if err != nil {
			return profiles.Profile{}, false, fmt.Errorf("%w: marshal merged traits: %w", profiles.ErrInvalid, err)
		}
		if len(traitsJSON) > profiles.MaxTraitsBytes {
			return profiles.Profile{}, false, fmt.Errorf("%w: merged traits exceed %d bytes", profiles.ErrInvalid, profiles.MaxTraitsBytes)
		}
	}

	// Merge billing: newer billing_updated_at wins; tie-break prefers active=true.
	mergedBilling := mergeBilling(srcRow.profile.Billing, hasSrc, tgtRow.profile.Billing, hasTgt)

	// Merge consent: stricter opt-out wins (AND across channels & topics when both exist).
	mergedConsent := mergeConsent(srcRow.profile.Consent, hasSrc, tgtRow.profile.Consent, hasTgt, now)
	topicsJSON := []byte("{}")
	if len(mergedConsent.Topics) > 0 {
		if len(mergedConsent.Topics) > profiles.MaxConsentTopics {
			return profiles.Profile{}, false, fmt.Errorf("%w: merged consent topics exceed %d entries", profiles.ErrInvalid, profiles.MaxConsentTopics)
		}
		topicsJSON, err = json.Marshal(mergedConsent.Topics)
		if err != nil {
			return profiles.Profile{}, false, fmt.Errorf("%w: marshal merged consent topics: %w", profiles.ErrInvalid, err)
		}
	}

	// Merge timezone: target wins if non-empty, else source.
	mergedTZ := tgtRow.profile.Timezone
	if mergedTZ == "" {
		mergedTZ = srcRow.profile.Timezone
	}

	// Merge proactive send history: union and trim to rolling 30d window.
	mergedSendTimes := make([]time.Time, 0, len(srcRow.proactiveSendTimes)+len(tgtRow.proactiveSendTimes))
	for _, ts := range srcRow.proactiveSendTimes {
		u := ts.UTC().Truncate(time.Microsecond)
		if !u.Before(cutoff) {
			mergedSendTimes = append(mergedSendTimes, u)
		}
	}
	for _, ts := range tgtRow.proactiveSendTimes {
		u := ts.UTC().Truncate(time.Microsecond)
		if !u.Before(cutoff) {
			mergedSendTimes = append(mergedSendTimes, u)
		}
	}
	slices.SortFunc(mergedSendTimes, func(a, b time.Time) int {
		return a.Compare(b)
	})
	var mergedLastProactive *time.Time
	if srcRow.profile.LastProactiveAt != nil {
		t := srcRow.profile.LastProactiveAt.UTC()
		mergedLastProactive = &t
	}
	if tgtRow.profile.LastProactiveAt != nil {
		t := tgtRow.profile.LastProactiveAt.UTC()
		if mergedLastProactive == nil || t.After(*mergedLastProactive) {
			mergedLastProactive = &t
		}
	}

	// Upsert merged target profile.
	mergedProfile, err := scanProfile(tx.QueryRow(ctx,
		`INSERT INTO `+s.profiles+` (
	scope,user_id,traits,
	billing_status,billing_plan_key,billing_active,billing_updated_at,
	consent_email_marketing,consent_sms_marketing,consent_discord_dm,consent_proactive_outreach,consent_topics,
	consented_at,consent_source,timezone,
	last_proactive_at,proactive_count_30d,proactive_send_times,
	created_at,updated_at
) VALUES (
	$1,$2,jsonb_strip_nulls($3::jsonb),
	$4,$5,$6,$7,
	$8,$9,$10,$11,$12::jsonb,
	$13,$14,$15,
	$16,$17,$18::timestamptz[],
	$19,$19
)
ON CONFLICT (scope, user_id) DO UPDATE SET
	traits = EXCLUDED.traits,
	billing_status = EXCLUDED.billing_status,
	billing_plan_key = EXCLUDED.billing_plan_key,
	billing_active = EXCLUDED.billing_active,
	billing_updated_at = EXCLUDED.billing_updated_at,
	consent_email_marketing = EXCLUDED.consent_email_marketing,
	consent_sms_marketing = EXCLUDED.consent_sms_marketing,
	consent_discord_dm = EXCLUDED.consent_discord_dm,
	consent_proactive_outreach = EXCLUDED.consent_proactive_outreach,
	consent_topics = EXCLUDED.consent_topics,
	consented_at = EXCLUDED.consented_at,
	consent_source = EXCLUDED.consent_source,
	timezone = EXCLUDED.timezone,
	last_proactive_at = EXCLUDED.last_proactive_at,
	proactive_count_30d = EXCLUDED.proactive_count_30d,
	proactive_send_times = EXCLUDED.proactive_send_times,
	updated_at = $19
WHERE `+s.profiles+`.erased_at IS NULL
RETURNING `+profileSelectCols("$20"),
		scope, tgtUID, traitsJSON,
		mergedBilling.Status, mergedBilling.PlanKey, mergedBilling.Active, mergedBilling.UpdatedAt,
		mergedConsent.EmailMarketing, mergedConsent.SMSMarketing, mergedConsent.DiscordDM, mergedConsent.ProactiveOutreach, topicsJSON,
		mergedConsent.ConsentedAt, mergedConsent.ConsentSource, mergedTZ,
		mergedLastProactive, len(mergedSendTimes), mergedSendTimes,
		now, cutoff,
	))
	if err != nil {
		return profiles.Profile{}, false, fmt.Errorf("profiles: upsert merged target: %w", err)
	}

	// Fence source profile: point merged_into_user_id -> target, clear all data,
	// and stamp erased_at so future writes to source are rejected.
	if _, err := tx.Exec(ctx,
		`INSERT INTO `+s.profiles+` (
	scope,user_id,traits,
	billing_status,billing_plan_key,billing_active,billing_updated_at,
	consent_email_marketing,consent_sms_marketing,consent_discord_dm,consent_proactive_outreach,consent_topics,
	consented_at,consent_source,timezone,merged_into_user_id,
	last_proactive_at,proactive_count_30d,proactive_send_times,
	created_at,updated_at,erased_at
) VALUES (
	$1,$2,'{}'::jsonb,
	'','',false,NULL,
	false,false,false,false,'{}'::jsonb,
	NULL,'','',$3::uuid,
	NULL,0,'{}'::timestamptz[],
	$4,$4,$4
)
ON CONFLICT (scope, user_id) DO UPDATE SET
	traits = '{}'::jsonb,
	billing_status = '',
	billing_plan_key = '',
	billing_active = false,
	billing_updated_at = NULL,
	consent_email_marketing = false,
	consent_sms_marketing = false,
	consent_discord_dm = false,
	consent_proactive_outreach = false,
	consent_topics = '{}'::jsonb,
	consented_at = NULL,
	consent_source = '',
	timezone = '',
	merged_into_user_id = $3::uuid,
	last_proactive_at = NULL,
	proactive_count_30d = 0,
	proactive_send_times = '{}'::timestamptz[],
	updated_at = $4,
	erased_at = coalesce(`+s.profiles+`.erased_at, $4)`,
		scope, srcUID, tgtUID, now,
	); err != nil {
		return profiles.Profile{}, false, fmt.Errorf("profiles: fence merged source: %w", err)
	}

	return mergedProfile, false, nil
}

func countSince(times []time.Time, cutoff time.Time) int {
	n := 0
	for _, ts := range times {
		if !ts.UTC().Before(cutoff) {
			n++
		}
	}
	return n
}

func mergeTraits(src, tgt map[string]any) map[string]any {
	if len(src) == 0 && len(tgt) == 0 {
		return nil
	}
	out := make(map[string]any, len(src)+len(tgt))
	for k, v := range src {
		if v != nil {
			out[k] = v
		}
	}
	for k, v := range tgt {
		if v == nil {
			delete(out, k)
		} else {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func hasBillingData(b profiles.Billing) bool {
	return b.UpdatedAt != nil || b.Status != "" || b.PlanKey != "" || b.Active
}

func mergeBilling(src profiles.Billing, hasSrc bool, tgt profiles.Billing, hasTgt bool) profiles.Billing {
	srcHas := hasSrc && hasBillingData(src)
	tgtHas := hasTgt && hasBillingData(tgt)
	switch {
	case !srcHas && !tgtHas:
		return profiles.Billing{}
	case srcHas && !tgtHas:
		return src
	case !srcHas && tgtHas:
		return tgt
	}
	// Both have billing snapshots: newer billing_updated_at wins.
	if src.UpdatedAt != nil && tgt.UpdatedAt != nil {
		if src.UpdatedAt.After(*tgt.UpdatedAt) {
			return src
		}
		if tgt.UpdatedAt.After(*src.UpdatedAt) {
			return tgt
		}
	} else if src.UpdatedAt != nil && tgt.UpdatedAt == nil {
		return src
	} else if tgt.UpdatedAt != nil && src.UpdatedAt == nil {
		return tgt
	}
	// Tie-break: active=true wins.
	if src.Active && !tgt.Active {
		return src
	}
	return tgt
}

func mergeConsent(src profiles.Consent, hasSrc bool, tgt profiles.Consent, hasTgt bool, now time.Time) profiles.Consent {
	switch {
	case !hasSrc && !hasTgt:
		return profiles.Consent{}
	case hasSrc && !hasTgt:
		return src
	case !hasSrc && hasTgt:
		return tgt
	}
	// Both profiles exist: stricter opt-out wins (AND across channels & topics).
	out := profiles.Consent{
		EmailMarketing:    src.EmailMarketing && tgt.EmailMarketing,
		SMSMarketing:      src.SMSMarketing && tgt.SMSMarketing,
		DiscordDM:         src.DiscordDM && tgt.DiscordDM,
		ProactiveOutreach: src.ProactiveOutreach && tgt.ProactiveOutreach,
		ConsentSource:     "profile_merge",
	}
	if len(src.Topics) > 0 || len(tgt.Topics) > 0 {
		topics := make(map[string]bool, len(src.Topics)+len(tgt.Topics))
		for k := range src.Topics {
			topics[k] = src.Topics[k] && tgt.Topics[k]
		}
		for k := range tgt.Topics {
			topics[k] = src.Topics[k] && tgt.Topics[k]
		}
		if len(topics) > 0 {
			out.Topics = topics
		}
	}
	var latest *time.Time
	if src.ConsentedAt != nil {
		t := src.ConsentedAt.UTC()
		latest = &t
	}
	if tgt.ConsentedAt != nil {
		t := tgt.ConsentedAt.UTC()
		if latest == nil || t.After(*latest) {
			latest = &t
		}
	}
	if latest == nil {
		t := now.UTC()
		latest = &t
	}
	out.ConsentedAt = latest
	return out
}
