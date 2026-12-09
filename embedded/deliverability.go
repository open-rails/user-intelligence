package embedded

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/client"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
)

// DeliverabilityStore persists deliverability events and manages the
// suppression ledger for embedded.Engine.
type DeliverabilityStore interface {
	RecordDeliverabilityEvents(ctx context.Context, scope string, events []client.DeliverabilityEvent) (client.DeliverabilityIngestResult, error)
	ListSuppressions(ctx context.Context, scope string, opts client.ListSuppressionsOptions) ([]client.Suppression, error)
	LiftSuppression(ctx context.Context, scope string, req client.LiftSuppressionRequest) (int64, error)
}

type normalizedDeliverabilityEvent struct {
	kind    client.DeliverabilityEventKind
	channel string
	reason  string
	userID  string
	address string
	source  string
}

func normalizeDeliverabilityEvent(ev client.DeliverabilityEvent) (normalizedDeliverabilityEvent, error) {
	kind := client.DeliverabilityEventKind(strings.ToLower(strings.TrimSpace(string(ev.Kind))))
	var defaultChannel, reason string
	switch kind {
	case client.DeliverabilityHardBounce:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonHardBounce
	case client.DeliverabilitySoftBounce:
		defaultChannel = outbox.ChannelEmail
	case client.DeliverabilitySpamComplaint:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonSpamComplaint
	case client.DeliverabilitySMSStop:
		defaultChannel, reason = outbox.ChannelSMS, outbox.ReasonSMSStop
	case client.DeliverabilitySMSStart:
		defaultChannel, reason = outbox.ChannelSMS, outbox.ReasonSMSStop
	case client.DeliverabilityUnsubscribe:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonUnsubscribe
	case client.DeliverabilityDiscordDMClosed:
		defaultChannel, reason = outbox.ChannelDiscordDM, outbox.ReasonDiscordDMClosed
	default:
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: unsupported deliverability event kind %q", outbox.ErrInvalid, ev.Kind)
	}

	ch := strings.ToLower(strings.TrimSpace(ev.Channel))
	if ch == "" {
		ch = defaultChannel
	}
	if !outbox.ValidChannel(ch) {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: invalid channel %q", outbox.ErrInvalid, ev.Channel)
	}
	if (kind == client.DeliverabilitySMSStop || kind == client.DeliverabilitySMSStart) && ch != outbox.ChannelSMS {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires channel sms", outbox.ErrInvalid, kind)
	}
	if kind == client.DeliverabilityDiscordDMClosed && ch != outbox.ChannelDiscordDM {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires channel discord_dm", outbox.ErrInvalid, kind)
	}

	var uid string
	if rawUID := strings.TrimSpace(ev.UserID); rawUID != "" {
		var err error
		uid, err = profiles.ValidateUserID(rawUID)
		if err != nil {
			return normalizedDeliverabilityEvent{}, err
		}
	}

	var addr string
	switch ch {
	case outbox.ChannelEmail:
		addr = strings.TrimSpace(ev.Email)
	case outbox.ChannelSMS:
		addr = strings.TrimSpace(ev.Phone)
		if addr != "" && !outbox.ValidE164(addr) {
			return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: phone must be E.164", outbox.ErrInvalid)
		}
	case outbox.ChannelDiscordDM:
		addr = strings.TrimSpace(ev.DiscordUserID)
		if addr != "" && !outbox.ValidDiscordUserID(addr) {
			return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: discord_user_id must be a 17-22 digit snowflake", outbox.ErrInvalid)
		}
	}

	if kind != client.DeliverabilitySoftBounce && uid == "" && addr == "" {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires user_id or channel address", outbox.ErrInvalid, kind)
	}

	source := strings.TrimSpace(ev.Source)
	if source == "" {
		source = "deliverability_" + string(kind)
	}
	if len(source) > outbox.MaxSuppressionSourceBytes || !utf8.ValidString(source) || strings.ContainsRune(source, 0) {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: source must be <= %d valid UTF-8 bytes", outbox.ErrInvalid, outbox.MaxSuppressionSourceBytes)
	}

	return normalizedDeliverabilityEvent{
		kind:    kind,
		channel: ch,
		reason:  reason,
		userID:  uid,
		address: addr,
		source:  source,
	}, nil
}

func normalizeLiftRequest(req client.LiftSuppressionRequest) (channel, userID, address string, err error) {
	channel = strings.ToLower(strings.TrimSpace(req.Channel))
	if !outbox.ValidChannel(channel) {
		return "", "", "", fmt.Errorf("%w: channel must be email, sms, or discord_dm", outbox.ErrInvalid)
	}
	if rawUID := strings.TrimSpace(req.UserID); rawUID != "" {
		userID, err = profiles.ValidateUserID(rawUID)
		if err != nil {
			return "", "", "", err
		}
	}
	switch channel {
	case outbox.ChannelEmail:
		address = strings.TrimSpace(req.Email)
	case outbox.ChannelSMS:
		address = strings.TrimSpace(req.Phone)
		if address != "" && !outbox.ValidE164(address) {
			return "", "", "", fmt.Errorf("%w: phone must be E.164", outbox.ErrInvalid)
		}
	case outbox.ChannelDiscordDM:
		address = strings.TrimSpace(req.DiscordUserID)
		if address != "" && !outbox.ValidDiscordUserID(address) {
			return "", "", "", fmt.Errorf("%w: discord_user_id must be a 17-22 digit snowflake", outbox.ErrInvalid)
		}
	}
	if userID == "" && address == "" {
		return "", "", "", fmt.Errorf("%w: user_id or channel address is required", outbox.ErrInvalid)
	}
	if reason := strings.TrimSpace(req.Reason); reason != "" && !outbox.ValidSuppressionReason(reason) {
		return "", "", "", fmt.Errorf("%w: invalid suppression reason %q", outbox.ErrInvalid, req.Reason)
	}
	return channel, userID, address, nil
}

type pgDeliverabilityStore struct {
	pool     *pgxpool.Pool
	schema   string
	profiles *profilespg.Store
	outbox   *outbox.Outbox
}

func (s *pgDeliverabilityStore) RecordDeliverabilityEvents(ctx context.Context, scope string, events []client.DeliverabilityEvent) (client.DeliverabilityIngestResult, error) {
	if len(events) == 0 {
		return client.DeliverabilityIngestResult{}, nil
	}
	norm := make([]normalizedDeliverabilityEvent, len(events))
	for i, ev := range events {
		n, err := normalizeDeliverabilityEvent(ev)
		if err != nil {
			return client.DeliverabilityIngestResult{}, err
		}
		norm[i] = n
	}

	notifyStore, err := notifypg.New(s.pool, notifypg.Config{Schema: s.schema, Scope: scope})
	if err != nil {
		return client.DeliverabilityIngestResult{}, fmt.Errorf("embedded: init notify store for deliverability: %w", err)
	}

	var res client.DeliverabilityIngestResult
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, ev := range norm {
			switch ev.kind {
			case client.DeliverabilitySoftBounce:
				res.Ignored++
			case client.DeliverabilitySMSStart:
				n, lerr := s.outbox.LiftSuppressionTx(ctx, tx, scope, outbox.ChannelSMS, ev.userID, ev.address, outbox.ReasonSMSStop)
				if lerr != nil {
					return lerr
				}
				res.Lifted += int(n)
				res.Processed++
			default:
				if serr := s.outbox.SuppressTx(ctx, tx, scope, ev.channel, ev.userID, ev.address, ev.reason, ev.source); serr != nil {
					return serr
				}
				if ev.userID != "" {
					if rerr := s.profiles.RevokeChannelConsentTx(ctx, tx, scope, ev.userID, ev.channel, ev.source); rerr != nil {
						return rerr
					}
					if ev.channel == outbox.ChannelEmail {
						if merr := notifyStore.SetMarketingTx(ctx, tx, ev.userID, false); merr != nil {
							return merr
						}
					}
				}
				if _, cerr := s.outbox.CancelQueuedTx(ctx, tx, scope, ev.channel, ev.userID, ev.address, []string{outbox.ClassificationMarketing, outbox.ClassificationOutreach}, ev.reason); cerr != nil {
					return cerr
				}
				res.Suppressed++
				res.Processed++
			}
		}
		return nil
	})
	if err != nil {
		return client.DeliverabilityIngestResult{}, err
	}
	return res, nil
}

func (s *pgDeliverabilityStore) ListSuppressions(ctx context.Context, scope string, opts client.ListSuppressionsOptions) ([]client.Suppression, error) {
	rows, err := s.outbox.ListSuppressions(ctx, scope, outbox.ListSuppressionsOptions{
		Channel:       opts.Channel,
		UserID:        opts.UserID,
		Reason:        opts.Reason,
		IncludeLifted: opts.IncludeLifted,
		Limit:         opts.Limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]client.Suppression, len(rows))
	for i, r := range rows {
		out[i] = client.Suppression{
			ID:              r.ID,
			Scope:           r.Scope,
			Channel:         r.Channel,
			UserID:          r.UserID,
			DestinationHash: r.DestinationHash,
			Reason:          r.Reason,
			Source:          r.Source,
			CreatedAt:       r.CreatedAt,
			LiftedAt:        r.LiftedAt,
		}
	}
	return out, nil
}

func (s *pgDeliverabilityStore) LiftSuppression(ctx context.Context, scope string, req client.LiftSuppressionRequest) (int64, error) {
	ch, uid, addr, err := normalizeLiftRequest(req)
	if err != nil {
		return 0, err
	}
	return s.outbox.LiftSuppression(ctx, scope, ch, uid, addr, strings.TrimSpace(req.Reason))
}
