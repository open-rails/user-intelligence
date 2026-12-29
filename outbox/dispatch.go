package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/profiles"
)

// Dispatch decisions returned by Outbox.Dispatch.
const (
	DecisionQueued            = "queued"
	DecisionScheduled         = "scheduled"
	DecisionHeld              = "held"
	DecisionSentInbox         = "sent_inbox"
	DecisionSuppressed        = "suppressed"
	DecisionSuppressedHoldout = "suppressed_holdout"
	DecisionAborted           = "aborted"
	// DecisionFailed and DecisionDiscarded answer a repeated ID whose earlier
	// row ended that way: nothing is sent, and Reason is why. OncePerCategory
	// sends it again instead.
	DecisionFailed    = "failed"
	DecisionDiscarded = "discarded"
)

// ProactiveRecorder is an optional interface implemented by ProfileReader
// backends (including *profiles/postgres.Store) to record proactive outreach
// send timestamps after delivery succeeds.
type ProactiveRecorder interface {
	RecordProactiveSend(ctx context.Context, scope, userID string, sentAt time.Time) (profiles.Profile, error)
}

// RecipientAddress holds resolved delivery addresses for a user.
type RecipientAddress struct {
	Name          string
	Email         string
	Phone         string
	PhoneVerified bool
	DiscordUserID string
	Locale        string
}

// AbortEventChecker evaluates AbortIfEvent guardrails against an external
// event store (such as ClickHouse activity) instead of PostgreSQL
// behavior_events.
type AbortEventChecker interface {
	HasMatchingEvent(ctx context.Context, scope, userID string, rule AbortIfEvent) (bool, error)
}

// AbortEventCheckerFunc adapts a function to AbortEventChecker.
type AbortEventCheckerFunc func(ctx context.Context, scope, userID string, rule AbortIfEvent) (bool, error)

// HasMatchingEvent calls f(ctx, scope, userID, rule).
func (f AbortEventCheckerFunc) HasMatchingEvent(ctx context.Context, scope, userID string, rule AbortIfEvent) (bool, error) {
	return f(ctx, scope, userID, rule)
}

// ContactResolver resolves delivery destinations on demand during Dispatch
// when DispatchRequest.Destination is empty.
type ContactResolver interface {
	ResolveContact(ctx context.Context, scope, userID string) (RecipientAddress, error)
}

// ContactResolverFunc adapts a function to ContactResolver.
type ContactResolverFunc func(ctx context.Context, scope, userID string) (RecipientAddress, error)

// ResolveContact calls f(ctx, scope, userID).
func (f ContactResolverFunc) ResolveContact(ctx context.Context, scope, userID string) (RecipientAddress, error) {
	return f(ctx, scope, userID)
}

// DispatchRequest describes one guardrail-enforced outreach, marketing, or
// transactional delivery across inbox, email, sms, or discord_dm.
// Web Push is intentionally unsupported.
type DispatchRequest struct {
	ID             string           `json:"id,omitempty"`
	UserID         string           `json:"user_id"`
	Channel        string           `json:"channel"`
	Category       string           `json:"category"`
	Classification string           `json:"classification,omitempty"`
	Destination    string           `json:"destination,omitempty"`
	Title          string           `json:"title"`
	Body           string           `json:"body,omitempty"`
	Fields         []message.Field  `json:"fields,omitempty"`
	Link           *message.Link    `json:"link,omitempty"`
	Locale         string           `json:"locale,omitempty"`
	Brand          string           `json:"brand,omitempty"`
	From           *message.Address `json:"from,omitempty"`
	ReplyTo        *message.Address `json:"reply_to,omitempty"`
	ToName         string           `json:"to_name,omitempty"`
	Unsubscribe    string           `json:"unsubscribe,omitempty"`
	Guardrails     *GuardrailPolicy `json:"guardrails,omitempty"`
	ExperimentKey  string           `json:"experiment_key,omitempty"`
	// OncePerCategory atomically suppresses duplicate deliveries for
	// (scope, user_id, category) across transactional, outreach, and marketing
	// sends whenever an active or sent outbox row (queued, sending, sent, held)
	// already exists. For channel == "inbox", it also checks non-withdrawn
	// inbox notifications in the same scope; outbound channel dedupe and
	// CheckNotifiedCategory inspect the outbox ledger. A repeated ID whose
	// earlier row failed, or was aborted, suppressed or discarded, is sent
	// again with this request's content.
	//
	// The ledger is the outbox itself, so this lasts only as long as Retain
	// (90 days by default): a user whose row has expired is notified again. Set
	// RetainForever where once must mean ever.
	OncePerCategory bool `json:"once_per_category,omitempty"`
	// ThreadID continues that thread, whose messages must be UserID's or name no
	// user; those that name none become UserID's. Another user's thread is
	// ErrInvalid. Empty starts a new thread, or follows InReplyTo.
	ThreadID string `json:"thread_id,omitempty"`
	// InReplyTo is the RFCMessageID of the inbound message this answers. Without
	// a ThreadID it joins that message's thread, unless it is another user's.
	// It is recorded, not sent as a header.
	InReplyTo  string `json:"in_reply_to,omitempty"`
	AuthorKind string `json:"author_kind,omitempty"`
	AuthorID   string `json:"author_id,omitempty"`
}

// DispatchResult is the deterministic outcome of Outbox.Dispatch.
type DispatchResult struct {
	Decision      string     `json:"decision"`
	Reason        string     `json:"reason,omitempty"`
	DeliveryID    string     `json:"delivery_id,omitempty"`
	ThreadID      string     `json:"thread_id,omitempty"`
	ScheduledFor  *time.Time `json:"scheduled_for,omitempty"`
	ExperimentKey string     `json:"experiment_key,omitempty"`
}

// DeliverySummary is a strictly zero-PII delivery metadata summary safe to
// pass directly to an LLM in GET /v1/outreach/context/{user_id}.
// It never exposes recipient Address, Title, Body, Fields, Link, or Error.
type DeliverySummary struct {
	ID             string     `json:"id"`
	Channel        string     `json:"channel"`
	Category       string     `json:"category"`
	Classification string     `json:"classification"`
	Status         string     `json:"status"`
	ExperimentKey  string     `json:"experiment_key,omitempty"`
	SentAt         *time.Time `json:"sent_at,omitempty"`
	OpenedAt       *time.Time `json:"opened_at,omitempty"`
	OpenCount      int        `json:"open_count"`
	ClickedAt      *time.Time `json:"clicked_at,omitempty"`
	ClickCount     int        `json:"click_count"`
	CreatedAt      time.Time  `json:"created_at"`
}

// ValidDispatchChannel reports whether ch is a supported Dispatch channel:
// inbox, email, sms, or discord_dm (Web Push is intentionally unsupported).
func ValidDispatchChannel(ch string) bool {
	return ch == ChannelInbox || ValidChannel(ch)
}

// Dispatch evaluates the ordered outreach guardrail pipeline and queues,
// schedules, delivers to inbox, suppresses, holds out, or aborts the message.
//
// Ordered pipeline:
//  1. Validate request, load profile, and resolve recipient destination.
//  2. Enforce erasure and channel/proactive/topic consent (bypassed for transactional).
//  3. Enforce unified suppressions ledger.
//  4. Enforce per-channel & global rolling frequency caps + profile 30d proactive cap & cooldown (bypassed for transactional).
//  5. Evaluate AbortIfEvent immediately against behavior_events.
//  6. Evaluate QuietHours in profile.Timezone (bypassed for transactional).
//  7. Evaluate deterministic Holdout LAST among deliverable users (bypassed for transactional).
//  8. Queue into outbox (or publish into inbox when channel == "inbox").
func (o *Outbox) Dispatch(ctx context.Context, scope string, req DispatchRequest) (DispatchResult, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return DispatchResult{}, fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	uid, err := profiles.ValidateUserID(req.UserID)
	if err != nil {
		return DispatchResult{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	ch := strings.ToLower(strings.TrimSpace(req.Channel))
	if !ValidDispatchChannel(ch) {
		return DispatchResult{}, fmt.Errorf("%w: channel must be inbox, email, sms, or discord_dm", ErrInvalid)
	}
	category := strings.TrimSpace(req.Category)
	if !ValidCategory(category) {
		return DispatchResult{}, fmt.Errorf("%w: invalid category %q", ErrInvalid, req.Category)
	}
	cls := strings.ToLower(strings.TrimSpace(req.Classification))
	if cls == "" {
		cls = ClassificationOutreach
	}
	if !ValidClassification(cls) {
		return DispatchResult{}, fmt.Errorf("%w: invalid classification %q", ErrInvalid, req.Classification)
	}
	threadID, err := parseThreadID(req.ThreadID)
	if err != nil {
		return DispatchResult{}, err
	}
	inReplyTo := strings.TrimSpace(req.InReplyTo)
	if len(inReplyTo) > maxHeaderBytes || !utf8.ValidString(inReplyTo) || strings.ContainsAny(inReplyTo, "\r\n\x00") {
		return DispatchResult{}, fmt.Errorf("%w: invalid in_reply_to", ErrInvalid)
	}
	authorKind := strings.ToLower(strings.TrimSpace(req.AuthorKind))
	if authorKind == "" {
		authorKind = AuthorKindSystem
	}
	if !ValidAuthorKind(authorKind) {
		return DispatchResult{}, fmt.Errorf("%w: author_kind must be system, human, or llm", ErrInvalid)
	}
	authorID := strings.TrimSpace(req.AuthorID)
	if authorID != "" && (len(authorID) > maxAuthorIDBytes || !utf8.ValidString(authorID) || strings.ContainsRune(authorID, 0)) {
		return DispatchResult{}, fmt.Errorf("%w: invalid author_id", ErrInvalid)
	}
	meta := dispatchRowMeta{
		oncePerCategory: req.OncePerCategory,
		threadID:        threadID,
		inReplyTo:       inReplyTo,
		authorKind:      authorKind,
		authorID:        authorID,
	}
	now := o.cfg.Now().UTC().Truncate(time.Microsecond)

	policy, guardrailsJSON, err := ValidateGuardrailPolicy(req.Guardrails, now)
	if err != nil {
		return DispatchResult{}, err
	}
	expKey, err := validateExperimentKey(req.ExperimentKey)
	if err != nil {
		return DispatchResult{}, err
	}
	if policy != nil && policy.Holdout != nil {
		if expKey != "" && expKey != policy.Holdout.ExperimentKey {
			return DispatchResult{}, fmt.Errorf("%w: experiment_key conflicts with guardrails.holdout.experiment_key", ErrInvalid)
		}
		expKey = policy.Holdout.ExperimentKey
	}

	// Step 1: Load profile and resolve destination address.
	var (
		profile    profiles.Profile
		hasProfile bool
	)
	if o.cfg.Profiles != nil {
		p, perr := o.cfg.Profiles.Get(ctx, scope, uid)
		switch {
		case perr == nil:
			profile = p
			hasProfile = true
		case errors.Is(perr, profiles.ErrNotFound):
			hasProfile = false
		default:
			return DispatchResult{}, fmt.Errorf("outbox: dispatch load profile: %w", perr)
		}
	}

	dest := strings.TrimSpace(req.Destination)
	toName := strings.TrimSpace(req.ToName)
	msgLocale := strings.TrimSpace(req.Locale)
	if ch != ChannelInbox && dest == "" {
		if o.cfg.Contacts != nil {
			contact, cerr := o.cfg.Contacts.ResolveContact(ctx, scope, uid)
			if cerr != nil {
				return DispatchResult{}, fmt.Errorf("outbox: dispatch resolve contact: %w", cerr)
			}
			if toName == "" {
				toName = strings.TrimSpace(contact.Name)
			}
			if msgLocale == "" {
				msgLocale = strings.TrimSpace(contact.Locale)
			}
			switch ch {
			case ChannelEmail:
				dest = strings.TrimSpace(contact.Email)
			case ChannelSMS:
				if contact.PhoneVerified {
					dest = strings.TrimSpace(contact.Phone)
				}
			case ChannelDiscordDM:
				dest = strings.TrimSpace(contact.DiscordUserID)
			}
		}
		if ch == ChannelDiscordDM && dest == "" {
			snowflake, derr := o.lookupDiscordUserID(ctx, scope, uid)
			if derr != nil {
				return DispatchResult{}, derr
			}
			dest = snowflake
		}
	}

	msg := message.Message{
		ID:          strings.TrimSpace(req.ID),
		Category:    category,
		Title:       strings.TrimSpace(req.Title),
		Body:        strings.TrimSpace(req.Body),
		Fields:      req.Fields,
		Link:        req.Link,
		Locale:      msgLocale,
		Brand:       strings.TrimSpace(req.Brand),
		From:        req.From,
		ReplyTo:     req.ReplyTo,
		Unsubscribe: strings.TrimSpace(req.Unsubscribe),
		To: message.Recipient{
			UserID: uid,
			Name:   toName,
		},
	}
	msg = WithClassification(msg, cls)

	var addr string
	if ch == ChannelInbox {
		if msg.Title == "" && msg.Body == "" {
			return DispatchResult{}, fmt.Errorf("%w: title or body is required", ErrInvalid)
		}
		msg.Locale = o.resolveLocale(msg.Locale, msg.Brand)
	} else {
		switch ch {
		case ChannelEmail:
			msg.To.Email = dest
		case ChannelSMS:
			msg.To.Phone = dest
		case ChannelDiscordDM:
			msg = WithDiscordUserID(msg, dest)
		}
		msg, addr, _, err = o.addressedMeta(ch, msg)
		if err != nil {
			return DispatchResult{}, err
		}
	}

	// Step 2: Enforce erasure and channel/proactive/topic consent.
	if hasProfile && profile.ErasedAt != nil {
		return DispatchResult{
			Decision:      DecisionSuppressed,
			Reason:        profiles.ReasonErased,
			ExperimentKey: expKey,
		}, nil
	}
	var topic string
	if policy != nil {
		topic = policy.Topic
	}
	if cls != ClassificationTransactional {
		if !hasProfile && o.cfg.Profiles != nil {
			return DispatchResult{
				Decision:      DecisionSuppressed,
				Reason:        profiles.ReasonNotOptedIn,
				ExperimentKey: expKey,
			}, nil
		}
		if hasProfile {
			if ok, reason := checkDispatchConsent(profile, ch, cls, topic, now); !ok {
				return DispatchResult{
					Decision:      DecisionSuppressed,
					Reason:        reason,
					ExperimentKey: expKey,
				}, nil
			}
		}
	}

	// Step 2b: Fast-path OncePerCategory check (applies to transactional,
	// outreach, and marketing alike so already-notified users never produce
	// duplicate rows or spurious aborted/holdout records). Enforced again
	// atomically under pg_advisory_xact_lock at insert time.
	if req.OncePerCategory {
		existingID, existingTID, found, cerr := o.findNotifiedCategoryRow(ctx, o.cfg.Pool, scope, category, uid)
		if cerr != nil {
			return DispatchResult{}, cerr
		}
		if found {
			return DispatchResult{
				Decision:      DecisionSuppressed,
				Reason:        ReasonAlreadyNotifiedCategory,
				DeliveryID:    existingID,
				ThreadID:      existingTID,
				ExperimentKey: expKey,
			}, nil
		}
		if ch == ChannelInbox {
			existingNotifID, nfound, nerr := o.findNotifiedInboxRow(ctx, o.cfg.Pool, scope, category, uid)
			if nerr != nil {
				return DispatchResult{}, nerr
			}
			if nfound {
				return DispatchResult{
					Decision:      DecisionSuppressed,
					Reason:        ReasonAlreadyNotifiedCategory,
					DeliveryID:    existingNotifID,
					ExperimentKey: expKey,
				}, nil
			}
		}
	}

	// Step 3-5: Evaluate in-memory proactive caps first, then run all applicable
	// PostgreSQL pre-checks (suppression ledger, channel & global frequency caps,
	// PG abort_if_event) in 1 combined round-trip.
	if cls == ClassificationOutreach && hasProfile && policy != nil {
		if policy.ProactiveCooldown > 0 && profile.LastProactiveAt != nil {
			if now.Before(profile.LastProactiveAt.Add(policy.ProactiveCooldown)) {
				return DispatchResult{
					Decision:      DecisionSuppressed,
					Reason:        profiles.ReasonCooldownActive,
					ExperimentKey: expKey,
				}, nil
			}
		}
		if policy.MaxProactive30d > 0 && profile.ProactiveCount30d >= policy.MaxProactive30d {
			return DispatchResult{
				Decision:      DecisionSuppressed,
				Reason:        profiles.ReasonMonthlyCapReached,
				ExperimentKey: expKey,
			}, nil
		}
	}

	var chCap FrequencyCap
	var hasChCap bool
	var globalCap *FrequencyCap
	if cls != ClassificationTransactional && policy != nil {
		if c, ok := policy.ChannelCaps[ch]; ok && ch != ChannelInbox {
			chCap, hasChCap = c, true
		}
		globalCap = policy.GlobalCap
	}
	var pgAbortRule *AbortIfEvent
	if policy != nil && policy.AbortIfEvent != nil && o.cfg.AbortEvents == nil {
		pgAbortRule = policy.AbortIfEvent
	}

	pre, perr := o.runDispatchPrechecks(ctx, scope, ch, uid, addr, now, ch != ChannelInbox, hasChCap, chCap, globalCap, pgAbortRule)
	if perr != nil {
		return DispatchResult{}, perr
	}
	if ch != ChannelInbox {
		for _, reason := range pre.suppressionReasons {
			if SuppressionBlocks(cls, false, reason) {
				return DispatchResult{
					Decision:      DecisionSuppressed,
					Reason:        reason,
					ExperimentKey: expKey,
				}, nil
			}
		}
	}
	if hasChCap && pre.channelCount >= int64(chCap.MaxSends) {
		return DispatchResult{
			Decision:      DecisionSuppressed,
			Reason:        "frequency_cap:" + ch,
			ExperimentKey: expKey,
		}, nil
	}
	if globalCap != nil && pre.globalCount >= int64(globalCap.MaxSends) {
		return DispatchResult{
			Decision:      DecisionSuppressed,
			Reason:        "frequency_cap:global",
			ExperimentKey: expKey,
		}, nil
	}

	// Step 5: Evaluate AbortIfEvent (external AbortEvents checker or PG result above).
	if policy != nil && policy.AbortIfEvent != nil {
		matched := pre.abortMatched
		if o.cfg.AbortEvents != nil {
			var aerr error
			matched, aerr = o.hasAbortEvent(ctx, scope, uid, *policy.AbortIfEvent)
			if aerr != nil {
				return DispatchResult{}, aerr
			}
		}
		if matched {
			if ch == ChannelInbox {
				return DispatchResult{
					Decision:      DecisionAborted,
					Reason:        "abort_if_event",
					ExperimentKey: expKey,
				}, nil
			}
			return o.insertDispatchedRow(ctx, scope, ch, msg, addr, cls, StatusAborted, nil, "aborted: abort_if_event", expKey, guardrailsJSON, meta)
		}
	}

	// Step 6: Evaluate QuietHours in profile.Timezone (bypassed for transactional).
	decision := DecisionQueued
	dueAt := now
	var scheduledFor *time.Time
	if cls != ClassificationTransactional && policy != nil && policy.QuietHours != nil {
		inQuiet, nextAllowed := EvaluateQuietHours(now, profile.Timezone, *policy.QuietHours)
		if inQuiet {
			if policy.QuietHours.Action == QuietHoursActionAbort {
				if ch == ChannelInbox {
					return DispatchResult{
						Decision:      DecisionAborted,
						Reason:        "quiet_hours",
						ExperimentKey: expKey,
					}, nil
				}
				return o.insertDispatchedRow(ctx, scope, ch, msg, addr, cls, StatusAborted, nil, "aborted: quiet_hours", expKey, guardrailsJSON, meta)
			}
			decision = DecisionScheduled
			dueAt = nextAllowed.UTC().Truncate(time.Microsecond)
			t := dueAt
			scheduledFor = &t
		}
	}

	// Step 7: Evaluate Holdout LAST (statistical fairness: only among deliverable users).
	if cls != ClassificationTransactional && policy != nil && policy.Holdout != nil && policy.Holdout.Percent > 0 {
		if InHoldout(scope, policy.Holdout.ExperimentKey, uid, policy.Holdout.Percent) {
			if ch == ChannelInbox {
				return DispatchResult{
					Decision:      DecisionSuppressedHoldout,
					Reason:        StatusSuppressedHoldout,
					ExperimentKey: expKey,
				}, nil
			}
			return o.insertDispatchedRow(ctx, scope, ch, msg, addr, cls, StatusSuppressedHoldout, nil, StatusSuppressedHoldout, expKey, guardrailsJSON, meta)
		}
	}

	// Step 8: Publish to inbox or queue into outbox.
	if ch == ChannelInbox {
		if req.OncePerCategory {
			res, ierr := o.deliverInboxOncePerCategory(ctx, scope, uid, msg, now, expKey)
			if ierr != nil {
				return DispatchResult{}, ierr
			}
			if res.Decision == DecisionSentInbox && cls == ClassificationOutreach {
				if rec, ok := o.cfg.Profiles.(ProactiveRecorder); ok {
					if _, rerr := rec.RecordProactiveSend(ctx, scope, uid, now); rerr != nil {
						o.log.WarnContext(ctx, "outbox: record proactive send after inbox dispatch failed", "scope", scope, "error", rerr)
					}
				}
			}
			return res, nil
		}
		deliveryID, ierr := o.deliverInbox(ctx, scope, uid, msg, now)
		if ierr != nil {
			return DispatchResult{}, ierr
		}
		if cls == ClassificationOutreach {
			if rec, ok := o.cfg.Profiles.(ProactiveRecorder); ok {
				if _, rerr := rec.RecordProactiveSend(ctx, scope, uid, now); rerr != nil {
					o.log.WarnContext(ctx, "outbox: record proactive send after inbox dispatch failed", "scope", scope, "error", rerr)
				}
			}
		}
		return DispatchResult{
			Decision:      DecisionSentInbox,
			DeliveryID:    deliveryID,
			ExperimentKey: expKey,
		}, nil
	}

	mode, merr := o.effectiveDeliveryMode(ctx, scope)
	if merr != nil {
		return DispatchResult{}, merr
	}
	if mode == DeliveryModeHold {
		return o.insertDispatchedRow(ctx, scope, ch, msg, addr, cls, StatusHeld, nil, "", expKey, guardrailsJSON, meta)
	}

	res, err := o.insertDispatchedRow(ctx, scope, ch, msg, addr, cls, StatusQueued, &dueAt, "", expKey, guardrailsJSON, meta)
	if err != nil {
		return DispatchResult{}, err
	}
	if res.Decision == DecisionQueued || res.Decision == DecisionScheduled {
		if decision == DecisionScheduled && scheduledFor != nil {
			res.Decision = DecisionScheduled
			res.ScheduledFor = scheduledFor
		}
		if !dueAt.After(now) {
			o.poke()
		}
	}
	return res, nil
}

func checkDispatchConsent(p profiles.Profile, channel, classification, topic string, now time.Time) (bool, string) {
	if p.ErasedAt != nil {
		return false, profiles.ReasonErased
	}
	switch classification {
	case ClassificationOutreach:
		if channel == ChannelInbox {
			return profiles.CanSendProactive(p, topic, now, 0, 0)
		}
		return profiles.CanSendChannel(p, channel, topic, now, 0, 0)
	case ClassificationMarketing:
		if topic = strings.TrimSpace(topic); topic != "" && !p.Consent.Topics[topic] {
			return false, profiles.ReasonTopicNotConsented
		}
		switch channel {
		case ChannelEmail:
			if !p.Consent.EmailMarketing {
				return false, profiles.ReasonChannelNotOptedIn
			}
		case ChannelSMS:
			if !p.Consent.SMSMarketing {
				return false, profiles.ReasonChannelNotOptedIn
			}
		case ChannelDiscordDM:
			if !p.Consent.DiscordDM {
				return false, profiles.ReasonChannelNotOptedIn
			}
		case ChannelInbox:
			if !p.Consent.EmailMarketing && !p.Consent.ProactiveOutreach {
				return false, profiles.ReasonNotOptedIn
			}
		default:
			return false, profiles.ReasonUnsupportedChannel
		}
		return true, ""
	default:
		return true, ""
	}
}

type dispatchPrecheckResult struct {
	suppressionReasons []string
	channelCount       int64
	globalCount        int64
	abortMatched       bool
}

// runDispatchPrechecks folds suppression ledger lookup, channel frequency cap,
// global frequency cap, and PostgreSQL abort_if_event into 1 SQL round-trip.
func (o *Outbox) runDispatchPrechecks(
	ctx context.Context,
	scope, ch, uid, addr string,
	now time.Time,
	checkSup bool,
	hasChCap bool, chCap FrequencyCap,
	globalCap *FrequencyCap,
	abortRule *AbortIfEvent,
) (dispatchPrecheckResult, error) {
	var destHash []byte
	if checkSup {
		destHash = HashDestination(scope, ch, addr)
		if uid == "" && len(destHash) == 0 {
			checkSup = false
		}
	}
	checkAbort := abortRule != nil && len(abortRule.Events) > 0 && uid != ""
	if checkAbort {
		if _, err := uuid.Parse(uid); err != nil {
			checkAbort = false
		}
	}
	if !checkSup && !hasChCap && globalCap == nil && !checkAbort {
		return dispatchPrecheckResult{}, nil
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	uidArg := ""
	if uid != "" {
		uidArg = arg(uid)
	}

	supExpr := `'{}'::text[]`
	if checkSup {
		chArg := arg(ch)
		var match string
		switch {
		case uid != "" && len(destHash) > 0:
			match = `(user_id=` + uidArg + ` OR destination_hash=` + arg(destHash) + `)`
		case uid != "":
			match = `user_id=` + uidArg
		default:
			match = `destination_hash=` + arg(destHash)
		}
		supExpr = `COALESCE(ARRAY(SELECT reason FROM ` + o.suppressions + ` WHERE scope=$1 AND channel=` + chArg + ` AND lifted_at IS NULL AND ` + match + ` ` + suppressionOrderSQL + `), '{}'::text[])`
	}

	chCapExpr := `0::bigint`
	if hasChCap {
		sinceArg := arg(now.Add(-chCap.Window).UTC())
		chCapExpr = `(SELECT count(*)::bigint FROM ` + o.table + ` WHERE scope=$1 AND user_id=` + uidArg + ` AND channel=` + arg(ch) + ` AND classification <> 'transactional' AND ((status='sent' AND sent_at >= ` + sinceArg + `) OR (status IN ('queued','sending','held') AND created_at >= ` + sinceArg + `)))`
	}

	globalCapExpr := `0::bigint`
	if globalCap != nil {
		sinceArg := arg(now.Add(-globalCap.Window).UTC())
		globalCapExpr = `(SELECT count(*)::bigint FROM ` + o.table + ` WHERE scope=$1 AND user_id=` + uidArg + ` AND classification <> 'transactional' AND ((status='sent' AND sent_at >= ` + sinceArg + `) OR (status IN ('queued','sending','held') AND created_at >= ` + sinceArg + `)))`
	}

	abortExpr := `false`
	if checkAbort {
		kinds := make([]string, len(abortRule.Events))
		for i, k := range abortRule.Events {
			kinds[i] = string(k)
		}
		where := `scope=$1 AND user_id=` + uidArg + `::uuid AND kind = ANY(` + arg(kinds) + `::text[]) AND occurred_at >= ` + arg(abortRule.Since.UTC())
		if abortRule.SubjectSystem != "" {
			where += ` AND subject_system=` + arg(abortRule.SubjectSystem)
		}
		if abortRule.SubjectType != "" {
			where += ` AND subject_type=` + arg(abortRule.SubjectType)
		}
		if abortRule.SubjectID != "" {
			where += ` AND subject_id=` + arg(abortRule.SubjectID)
		}
		abortExpr = `EXISTS(SELECT 1 FROM ` + o.eventsTable + ` WHERE ` + where + `)`
	}

	var res dispatchPrecheckResult
	if err := o.cfg.Pool.QueryRow(ctx,
		`SELECT `+supExpr+`, `+chCapExpr+`, `+globalCapExpr+`, `+abortExpr,
		args...,
	).Scan(&res.suppressionReasons, &res.channelCount, &res.globalCount, &res.abortMatched); err != nil {
		return dispatchPrecheckResult{}, fmt.Errorf("outbox: dispatch prechecks: %w", err)
	}
	return res, nil
}

func (o *Outbox) hasAbortEvent(ctx context.Context, scope, uid string, rule AbortIfEvent) (bool, error) {
	if len(rule.Events) == 0 || uid == "" {
		return false, nil
	}
	if o.cfg.AbortEvents != nil {
		matched, err := o.cfg.AbortEvents.HasMatchingEvent(ctx, scope, uid, rule)
		if err != nil {
			return false, fmt.Errorf("outbox: evaluate abort_if_event: %w", err)
		}
		return matched, nil
	}
	if _, err := uuid.Parse(uid); err != nil {
		return false, nil
	}
	kinds := make([]string, len(rule.Events))
	for i, k := range rule.Events {
		kinds[i] = string(k)
	}
	args := []any{scope, uid, kinds, rule.Since.UTC()}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND user_id=$2::uuid AND kind = ANY($3::text[]) AND occurred_at >= $4`
	if rule.SubjectSystem != "" {
		where += ` AND subject_system=` + arg(rule.SubjectSystem)
	}
	if rule.SubjectType != "" {
		where += ` AND subject_type=` + arg(rule.SubjectType)
	}
	if rule.SubjectID != "" {
		where += ` AND subject_id=` + arg(rule.SubjectID)
	}
	var matched bool
	if err := o.cfg.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM `+o.eventsTable+` WHERE `+where+`)`, args...).Scan(&matched); err != nil {
		return false, fmt.Errorf("outbox: evaluate abort_if_event: %w", err)
	}
	return matched, nil
}

func (o *Outbox) lookupDiscordUserID(ctx context.Context, scope, uid string) (string, error) {
	store, err := o.notifyStore(scope)
	if err != nil {
		return "", fmt.Errorf("outbox: init notify store for discord lookup: %w", err)
	}
	return store.DiscordUserID(ctx, uid)
}

func (o *Outbox) deliverInbox(ctx context.Context, scope, uid string, m message.Message, now time.Time) (string, error) {
	data, err := json.Marshal(content{
		Title:  m.Title,
		Body:   m.Body,
		Fields: stripInternalFields(m.Fields),
		Link:   m.Link,
		Locale: m.Locale,
		Brand:  m.Brand,
	})
	if err != nil {
		return "", err
	}
	pubID := m.ID
	if pubID == "" {
		pubID = uuid.NewString()
	}
	store, err := o.notifyStore(scope)
	if err != nil {
		return "", fmt.Errorf("outbox: init notify store for inbox dispatch: %w", err)
	}
	pub, err := store.Publisher(notify.Producer{
		Origin:     notify.OriginScope{System: "outreach", Scope: scope},
		Visibility: notify.VisibilityTenant,
	})
	if err != nil {
		return "", fmt.Errorf("outbox: init inbox publisher: %w", err)
	}
	if err := pub.Publish(ctx, []hnotify.Publication{{
		RecipientID: uid,
		ID:          "outreach:" + pubID,
		Sequence:    now.UnixMicro(),
		Kind:        m.Category,
		Data:        data,
		CreatedAt:   now,
	}}); err != nil {
		return "", fmt.Errorf("outbox: publish inbox outreach: %w", err)
	}
	return "outreach:" + pubID, nil
}

type dispatchRowMeta struct {
	oncePerCategory bool
	threadID        string
	inReplyTo       string
	authorKind      string
	authorID        string
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (o *Outbox) findNotifiedCategoryRow(ctx context.Context, qr queryRower, scope, category, uid string) (deliveryID, threadID string, found bool, err error) {
	err = qr.QueryRow(ctx,
		`SELECT id::text, coalesce(thread_id::text, '')
FROM `+o.table+`
WHERE scope=$1 AND category=$2 AND user_id=$3
  AND status IN ('queued','sending','sent','held')
ORDER BY created_at DESC, id DESC
LIMIT 1`,
		scope, category, uid,
	).Scan(&deliveryID, &threadID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, fmt.Errorf("outbox: check once_per_category: %w", err)
	}
	return deliveryID, threadID, true, nil
}

func (o *Outbox) findNotifiedInboxRow(ctx context.Context, qr queryRower, scope, category, uid string) (notifID string, found bool, err error) {
	parsedUID, uerr := uuid.Parse(uid)
	if uerr != nil {
		return "", false, nil
	}
	err = qr.QueryRow(ctx,
		`SELECT id FROM `+o.notificationsTable+`
WHERE scope=$1 AND audience='user' AND recipient=$2 AND kind=$3 AND NOT withdrawn
ORDER BY created_at DESC
LIMIT 1`,
		scope, parsedUID, category,
	).Scan(&notifID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("outbox: check inbox once_per_category: %w", err)
	}
	return notifID, true, nil
}

func (o *Outbox) deliverInboxOncePerCategory(ctx context.Context, scope, uid string, m message.Message, now time.Time, expKey string) (DispatchResult, error) {
	data, err := json.Marshal(content{
		Title:  m.Title,
		Body:   m.Body,
		Fields: stripInternalFields(m.Fields),
		Link:   m.Link,
		Locale: m.Locale,
		Brand:  m.Brand,
	})
	if err != nil {
		return DispatchResult{}, err
	}
	pubID := m.ID
	if pubID == "" {
		pubID = uuid.NewString()
	}
	store, err := o.notifyStore(scope)
	if err != nil {
		return DispatchResult{}, fmt.Errorf("outbox: init notify store for inbox dispatch: %w", err)
	}
	pub, err := store.Publisher(notify.Producer{
		Origin:     notify.OriginScope{System: "outreach", Scope: scope},
		Visibility: notify.VisibilityTenant,
	})
	if err != nil {
		return DispatchResult{}, fmt.Errorf("outbox: init inbox publisher: %w", err)
	}

	var result DispatchResult
	err = o.inTx(ctx, func(tx pgx.Tx) error {
		if lerr := o.lockCategory(ctx, tx, scope, uid, m.Category); lerr != nil {
			return lerr
		}
		if existingID, existingTID, found, cerr := o.findNotifiedCategoryRow(ctx, tx, scope, m.Category, uid); cerr != nil {
			return cerr
		} else if found {
			result = DispatchResult{
				Decision:      DecisionSuppressed,
				Reason:        ReasonAlreadyNotifiedCategory,
				DeliveryID:    existingID,
				ThreadID:      existingTID,
				ExperimentKey: expKey,
			}
			return nil
		}
		if existingNotifID, found, nerr := o.findNotifiedInboxRow(ctx, tx, scope, m.Category, uid); nerr != nil {
			return nerr
		} else if found {
			result = DispatchResult{
				Decision:      DecisionSuppressed,
				Reason:        ReasonAlreadyNotifiedCategory,
				DeliveryID:    existingNotifID,
				ExperimentKey: expKey,
			}
			return nil
		}
		if perr := pub.Publish(ctx, []hnotify.Publication{{
			RecipientID: uid,
			ID:          "outreach:" + pubID,
			Sequence:    now.UnixMicro(),
			Kind:        m.Category,
			Data:        data,
			CreatedAt:   now,
		}}, tx); perr != nil {
			return fmt.Errorf("outbox: publish inbox outreach: %w", perr)
		}
		result = DispatchResult{
			Decision:      DecisionSentInbox,
			DeliveryID:    "outreach:" + pubID,
			ExperimentKey: expKey,
		}
		return nil
	})
	return result, err
}

// retryableStatuses are the final statuses of a row that reached nobody.
const retryableStatuses = `('failed','aborted','suppressed','suppressed_holdout','discarded')`

// dispatchedRow is one evaluated Dispatch as it is written.
type dispatchedRow struct {
	scope, channel, uid, address, classification string
	message                                      message.Message
	status, errReason, experimentKey             string
	dueAt                                        *time.Time
	guardrails                                   []byte
	meta                                         dispatchRowMeta
	threadID                                     string
	// retryID is the earlier row under the same message ID to send again.
	retryID string
}

func (o *Outbox) insertDispatchedRow(
	ctx context.Context,
	scope, ch string,
	m message.Message,
	addr, cls, status string,
	dueAt *time.Time,
	errReason, expKey string,
	guardrailsJSON []byte,
	meta dispatchRowMeta,
) (DispatchResult, error) {
	uid := canonicalUserID(m.To.UserID)
	row := dispatchedRow{scope: scope, channel: ch, uid: uid, address: addr, classification: cls, message: m,
		status: status, errReason: errReason, experimentKey: expKey, dueAt: dueAt, guardrails: guardrailsJSON, meta: meta}
	once := meta.oncePerCategory && uid != "" && (status == StatusQueued || status == StatusHeld)
	if !once && meta.threadID == "" && meta.inReplyTo == "" {
		res, _, err := o.writeDispatchedRow(ctx, o.cfg.Pool, row)
		return res, err
	}
	var res DispatchResult
	err := o.inTx(ctx, func(tx pgx.Tx) error {
		if once {
			if err := o.lockCategory(ctx, tx, scope, uid, m.Category); err != nil {
				return err
			}
			existingID, existingTID, found, err := o.findNotifiedCategoryRow(ctx, tx, scope, m.Category, uid)
			if err != nil {
				return err
			}
			if found {
				res = DispatchResult{
					Decision:      DecisionSuppressed,
					Reason:        ReasonAlreadyNotifiedCategory,
					DeliveryID:    existingID,
					ThreadID:      existingTID,
					ExperimentKey: expKey,
				}
				return nil
			}
		}
		threadID, joined, err := o.joinThread(ctx, tx, scope, uid, meta)
		if err != nil {
			return err
		}
		row.threadID = threadID
		if once && m.ID != "" {
			var retryThread string
			err := tx.QueryRow(ctx,
				`SELECT id::text, coalesce(thread_id::text,'') FROM `+o.table+`
WHERE scope=$1 AND message_id=$2 AND channel=$3 AND user_id=$4 AND category=$5 AND NOT sensitive AND status IN `+retryableStatuses+`
FOR UPDATE`,
				scope, m.ID, ch, uid, m.Category,
			).Scan(&row.retryID, &retryThread)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("outbox: find row to retry: %w", err)
			}
			if row.threadID == "" {
				row.threadID = retryThread
			}
		}
		var written bool
		res, written, err = o.writeDispatchedRow(ctx, tx, row)
		if err != nil || !written || !joined {
			return err
		}
		return o.claimThread(ctx, tx, scope, threadID, uid)
	})
	if err != nil {
		return DispatchResult{}, err
	}
	return res, nil
}

// joinThread locks and returns the thread a dispatch to uid continues, empty
// for a new one, and whether it already holds messages.
func (o *Outbox) joinThread(ctx context.Context, tx pgx.Tx, scope, uid string, meta dispatchRowMeta) (string, bool, error) {
	threadID := meta.threadID
	if threadID == "" {
		var err error
		if threadID, err = o.threadByMessageIDs(ctx, tx, scope, messageIDs(meta.inReplyTo, ""), uid); err != nil || threadID == "" {
			return "", false, err
		}
	}
	st, err := o.lockThread(ctx, tx, scope, threadID, uid)
	if err != nil {
		return "", false, err
	}
	switch {
	case st.owner != "" && st.owner != uid && meta.threadID != "":
		return "", false, fmt.Errorf("%w: thread %s is another user's", ErrInvalid, threadID)
	case meta.threadID == "" && (!st.exists || st.owner != "" && st.owner != uid):
		return "", false, nil
	}
	return threadID, st.exists, nil
}

// writeDispatchedRow inserts row, or sends its retryID again, and reports
// whether it wrote: a repeated message ID answers for the earlier row.
func (o *Outbox) writeDispatchedRow(ctx context.Context, qr queryRower, row dispatchedRow) (DispatchResult, bool, error) {
	m, scope, ch, status, dueAt := row.message, row.scope, row.channel, row.status, row.dueAt
	threadID := row.threadID
	if threadID == "" {
		threadID = newUUIDv7()
	}
	replyTo := m.ReplyTo
	if ch == ChannelEmail && replyTo == nil && o.replyTo != nil && o.replyTo.domain != "" {
		replyAddr, rerr := o.replyTo.mintAddress(scope, threadID)
		if rerr != nil {
			return DispatchResult{}, false, rerr
		}
		replyTo = &message.Address{Name: o.replyTo.name, Email: replyAddr}
	}
	data, err := json.Marshal(content{
		Title:       m.Title,
		Body:        m.Body,
		Fields:      stripInternalFields(m.Fields),
		Link:        m.Link,
		Locale:      m.Locale,
		From:        m.From,
		ReplyTo:     replyTo,
		Brand:       m.Brand,
		ToName:      m.To.Name,
		Unsubscribe: m.Unsubscribe,
	})
	if err != nil {
		return DispatchResult{}, false, err
	}
	var trackingToken, trackedURL *string
	if (status == StatusQueued || status == StatusHeld) && o.tracker != nil && ch == ChannelEmail {
		tok, terr := newRawTrackingToken()
		if terr != nil {
			return DispatchResult{}, false, terr
		}
		trackingToken = &tok
		if m.Link != nil && isSafeRedirectURL(m.Link.URL) {
			u := m.Link.URL
			trackedURL = &u
		}
	}
	var errPtr *string
	if strings.TrimSpace(row.errReason) != "" {
		s := boundedText(row.errReason)
		errPtr = &s
	}
	var guardrailsArg []byte
	if len(row.guardrails) > 0 {
		guardrailsArg = row.guardrails
	}
	now := o.cfg.Now().UTC().Truncate(time.Microsecond)

	var id string
	if row.retryID != "" {
		err = qr.QueryRow(ctx,
			`UPDATE `+o.table+` SET classification=$3,address=$4,content=$5,status=$6,attempts=0,due_at=$7,error=$8,
	created_at=$9,updated_at=$9,tracking_token=$10,tracked_url=$11,experiment_key=$12,guardrails=$13,
	thread_id=$14::uuid,in_reply_to=$15,author_kind=$16,author_id=$17
WHERE scope=$1 AND id=$2::uuid RETURNING id::text`,
			scope, row.retryID, row.classification, row.address, data, status, dueAt, errPtr,
			now, trackingToken, trackedURL, text(row.experimentKey), guardrailsArg,
			threadID, text(row.meta.inReplyTo), row.meta.authorKind, text(row.meta.authorID),
		).Scan(&id)
	} else {
		err = qr.QueryRow(ctx,
			`INSERT INTO `+o.table+` (
	scope,message_id,user_id,channel,category,classification,sensitive,address,content,
	status,attempts,due_at,error,created_at,updated_at,tracking_token,tracked_url,experiment_key,guardrails,
	thread_id,in_reply_to,author_kind,author_id
) VALUES (
	$1,$2,$3,$4,$5,$6,false,$7,$8,
	$9,0,$10,$11,$12,$12,$13,$14,$15,$16,
	$17::uuid,$18,$19,$20
) ON CONFLICT (scope,message_id,channel) DO NOTHING RETURNING id::text`,
			scope, text(m.ID), text(row.uid), ch, m.Category, row.classification, row.address, data,
			status, dueAt, errPtr, now, trackingToken, trackedURL, text(row.experimentKey), guardrailsArg,
			threadID, text(row.meta.inReplyTo), row.meta.authorKind, text(row.meta.authorID),
		).Scan(&id)
	}
	if errors.Is(err, pgx.ErrNoRows) && m.ID != "" {
		// Idempotent replay of an existing message_id on (scope, channel).
		var (
			existingStatus string
			existingTID    string
			existingDue    *time.Time
			existingErr    *string
			existingExpKey *string
		)
		if selErr := qr.QueryRow(ctx,
			`SELECT id::text,coalesce(thread_id::text,''),status,due_at,error,experiment_key FROM `+o.table+` WHERE scope=$1 AND message_id=$2 AND channel=$3`,
			scope, m.ID, ch,
		).Scan(&id, &existingTID, &existingStatus, &existingDue, &existingErr, &existingExpKey); selErr != nil {
			return DispatchResult{}, false, fmt.Errorf("outbox: load existing dispatched row: %w", selErr)
		}
		res := DispatchResult{
			Decision:   statusToDecision(existingStatus, existingDue, now),
			DeliveryID: id,
			ThreadID:   existingTID,
		}
		if existingDue != nil && res.Decision == DecisionScheduled {
			t := existingDue.UTC()
			res.ScheduledFor = &t
		}
		if existingErr != nil {
			res.Reason = *existingErr
		}
		if existingExpKey != nil {
			res.ExperimentKey = *existingExpKey
		}
		return res, false, nil
	}
	if err != nil {
		return DispatchResult{}, false, fmt.Errorf("outbox: write dispatched row: %w", err)
	}

	res := DispatchResult{
		Decision:      statusToDecision(status, dueAt, now),
		DeliveryID:    id,
		ThreadID:      threadID,
		ExperimentKey: row.experimentKey,
	}
	if status == StatusAborted {
		res.Reason = strings.TrimPrefix(row.errReason, "aborted: ")
	} else if status == StatusSuppressedHoldout {
		res.Reason = StatusSuppressedHoldout
	}
	if dueAt != nil && res.Decision == DecisionScheduled {
		t := dueAt.UTC()
		res.ScheduledFor = &t
	}
	return res, true, nil
}

func statusToDecision(status string, dueAt *time.Time, now time.Time) string {
	switch status {
	case StatusQueued:
		if dueAt != nil && dueAt.After(now) {
			return DecisionScheduled
		}
		return DecisionQueued
	case StatusHeld:
		return DecisionHeld
	case StatusSuppressedHoldout:
		return DecisionSuppressedHoldout
	case StatusSuppressed:
		return DecisionSuppressed
	case StatusAborted:
		return DecisionAborted
	case StatusFailed:
		return DecisionFailed
	case StatusDiscarded:
		return DecisionDiscarded
	default:
		return DecisionQueued
	}
}

// ListDeliverySummaries returns a user's recent deliveries in scope with
// strictly zero PII (never exposing address, title, body, fields, link, or
// error text), newest first.
func (o *Outbox) ListDeliverySummaries(ctx context.Context, scope, userID string, limit int) ([]DeliverySummary, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return nil, fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	uid := canonicalUserID(userID)
	if uid == "" {
		return nil, fmt.Errorf("%w: user ID is required", ErrInvalid)
	}
	if limit == 0 {
		limit = 20
	}
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("%w: limit must be 1-100", ErrInvalid)
	}
	rows, err := o.readPool.Query(ctx,
		`SELECT id::text,channel,category,classification,status,coalesce(experiment_key,''),sent_at,opened_at,open_count,clicked_at,click_count,created_at
FROM `+o.table+`
WHERE scope=$1 AND user_id=$2
ORDER BY created_at DESC, id DESC
LIMIT $3`,
		scope, uid, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("outbox: list delivery summaries: %w", err)
	}
	defer rows.Close()
	out := make([]DeliverySummary, 0, min(limit, 32))
	for rows.Next() {
		var d DeliverySummary
		if err := rows.Scan(
			&d.ID, &d.Channel, &d.Category, &d.Classification, &d.Status, &d.ExperimentKey,
			&d.SentAt, &d.OpenedAt, &d.OpenCount, &d.ClickedAt, &d.ClickCount, &d.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("outbox: scan delivery summary: %w", err)
		}
		d.CreatedAt = d.CreatedAt.UTC()
		if d.SentAt != nil {
			t := d.SentAt.UTC()
			d.SentAt = &t
		}
		if d.OpenedAt != nil {
			t := d.OpenedAt.UTC()
			d.OpenedAt = &t
		}
		if d.ClickedAt != nil {
			t := d.ClickedAt.UTC()
			d.ClickedAt = &t
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: delivery summary rows: %w", err)
	}
	return out, nil
}

// IsSuppressedLedger checks ONLY the suppressions ledger table (without reading
// profile consent) for (scope, channel, classification, userID, address).
func (o *Outbox) IsSuppressedLedger(ctx context.Context, scope, channel, classification string, sensitive bool, userID, address string) (bool, string, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return false, "", fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	channel = strings.TrimSpace(channel)
	if !ValidChannel(channel) {
		return false, "", fmt.Errorf("%w: invalid channel %q", ErrInvalid, channel)
	}
	if classification = strings.TrimSpace(classification); classification == "" {
		classification = ClassificationTransactional
	}
	if !ValidClassification(classification) {
		return false, "", fmt.Errorf("%w: invalid classification %q", ErrInvalid, classification)
	}
	uid := canonicalUserID(userID)
	return o.querySuppressionLedger(ctx, scope, channel, classification, sensitive, uid, HashDestination(scope, channel, address))
}

// MergeUserTx atomically migrates active suppressions and outbox history in
// scope from sourceUserID to targetUserID inside tx. Active suppressions are
// copied onto targetUserID without violating partial unique indexes and source
// suppression rows are removed.
func (o *Outbox) MergeUserTx(ctx context.Context, tx pgx.Tx, scope, sourceUserID, targetUserID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", ErrInvalid)
	}
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	srcUID := canonicalUserID(sourceUserID)
	tgtUID := canonicalUserID(targetUserID)
	if srcUID == "" || tgtUID == "" {
		return fmt.Errorf("%w: source and target user IDs are required", ErrInvalid)
	}
	if srcUID == tgtUID {
		return fmt.Errorf("%w: source and target user IDs must differ", ErrInvalid)
	}

	for _, uid := range []string{min(srcUID, tgtUID), max(srcUID, tgtUID)} {
		if err := o.lockUser(ctx, tx, scope, uid); err != nil {
			return err
		}
	}

	type activeSup struct {
		channel   string
		destHash  []byte
		reason    string
		source    string
		createdAt time.Time
	}

	rows, err := tx.Query(ctx,
		`SELECT channel,destination_hash,reason,source,created_at
FROM `+o.suppressions+`
WHERE scope=$1 AND user_id=$2 AND lifted_at IS NULL`,
		scope, srcUID,
	)
	if err != nil {
		return fmt.Errorf("outbox: read source suppressions for merge: %w", err)
	}
	var active []activeSup
	for rows.Next() {
		var s activeSup
		if err := rows.Scan(&s.channel, &s.destHash, &s.reason, &s.source, &s.createdAt); err != nil {
			rows.Close()
			return fmt.Errorf("outbox: scan source suppression for merge: %w", err)
		}
		active = append(active, s)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("outbox: iterate source suppressions for merge: %w", err)
	}

	// Delete source suppression rows first so re-inserting destination_hash
	// onto target never self-conflicts with source's active row.
	if _, err := tx.Exec(ctx,
		`DELETE FROM `+o.suppressions+` WHERE scope=$1 AND user_id=$2`,
		scope, srcUID,
	); err != nil {
		return fmt.Errorf("outbox: delete source suppressions for merge: %w", err)
	}

	for _, s := range active {
		tag, ierr := tx.Exec(ctx,
			`INSERT INTO `+o.suppressions+` (scope,channel,user_id,destination_hash,reason,source,created_at)
VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT DO NOTHING`,
			scope, s.channel, tgtUID, s.destHash, s.reason, s.source, s.createdAt,
		)
		if ierr != nil {
			return fmt.Errorf("outbox: merge active suppression: %w", ierr)
		}
		if tag.RowsAffected() == 0 && len(s.destHash) > 0 {
			// One of the partial unique indexes already had an active row on
			// target; ensure both the user_id and destination_hash keys stay covered.
			if _, uerr := tx.Exec(ctx,
				`INSERT INTO `+o.suppressions+` (scope,channel,user_id,destination_hash,reason,source,created_at)
VALUES ($1,$2,$3,NULL,$4,$5,$6)
ON CONFLICT DO NOTHING`,
				scope, s.channel, tgtUID, s.reason, s.source, s.createdAt,
			); uerr != nil {
				return fmt.Errorf("outbox: merge active user suppression: %w", uerr)
			}
			if _, derr := tx.Exec(ctx,
				`INSERT INTO `+o.suppressions+` (scope,channel,user_id,destination_hash,reason,source,created_at)
VALUES ($1,$2,NULL,$3,$4,$5,$6)
ON CONFLICT DO NOTHING`,
				scope, s.channel, s.destHash, s.reason, s.source, s.createdAt,
			); derr != nil {
				return fmt.Errorf("outbox: merge active destination suppression: %w", derr)
			}
		}
	}

	// Re-point outbox delivery and inbound reply history from source -> target.
	if _, err := tx.Exec(ctx,
		`UPDATE `+o.table+` SET user_id=$3 WHERE scope=$1 AND user_id=$2`,
		scope, srcUID, tgtUID,
	); err != nil {
		return fmt.Errorf("outbox: merge delivery rows: %w", err)
	}
	if threads, err := o.hasThreads(ctx, tx); err != nil || !threads {
		return err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE `+o.inbound+` SET user_id=$3 WHERE scope=$1 AND user_id=$2`,
		scope, srcUID, tgtUID,
	); err != nil {
		return fmt.Errorf("outbox: merge inbound rows: %w", err)
	}

	return nil
}
