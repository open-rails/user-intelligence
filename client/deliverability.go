package client

import (
	"context"
	"time"
)

// DeliverabilityEventKind classifies an inbound email/SMS/Discord delivery
// feedback signal (bounce, complaint, carrier STOP/START, unsubscribe, or
// Discord DM 50007 closed).
type DeliverabilityEventKind string

const (
	DeliverabilityHardBounce      DeliverabilityEventKind = "hard_bounce"
	DeliverabilitySoftBounce      DeliverabilityEventKind = "soft_bounce"
	DeliverabilitySpamComplaint   DeliverabilityEventKind = "spam_complaint"
	DeliverabilitySMSStop         DeliverabilityEventKind = "sms_stop"
	DeliverabilitySMSStart        DeliverabilityEventKind = "sms_start"
	DeliverabilityUnsubscribe     DeliverabilityEventKind = "unsubscribe"
	DeliverabilityDiscordDMClosed DeliverabilityEventKind = "discord_dm_closed"
)

// DeliverabilityEvent is one provider or carrier deliverability feedback event.
type DeliverabilityEvent struct {
	Kind          DeliverabilityEventKind `json:"kind"`
	Channel       string                  `json:"channel,omitempty"`
	UserID        string                  `json:"user_id,omitempty"`
	Email         string                  `json:"email,omitempty"`
	Phone         string                  `json:"phone,omitempty"`
	DiscordUserID string                  `json:"discord_user_id,omitempty"`
	Source        string                  `json:"source,omitempty"`
	OccurredAt    time.Time               `json:"occurred_at,omitempty"`
}

// DeliverabilityIngestResult summarizes how RecordDeliverabilityEvents processed
// a batch of deliverability events.
type DeliverabilityIngestResult struct {
	Processed  int `json:"processed"`
	Suppressed int `json:"suppressed"`
	Lifted     int `json:"lifted"`
	Ignored    int `json:"ignored"`
}

// Suppression is one PII-minimized entry in the unified suppression ledger.
type Suppression struct {
	ID              string     `json:"id"`
	Scope           string     `json:"scope"`
	Channel         string     `json:"channel"`
	UserID          string     `json:"user_id,omitempty"`
	DestinationHash string     `json:"destination_hash,omitempty"`
	Reason          string     `json:"reason"`
	Source          string     `json:"source,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	LiftedAt        *time.Time `json:"lifted_at,omitempty"`
}

// ListSuppressionsOptions filters ListSuppressions.
type ListSuppressionsOptions struct {
	Channel       string
	UserID        string
	Reason        string
	IncludeLifted bool
	Limit         int
}

// LiftSuppressionRequest identifies active suppressions to lift via
// LiftSuppression.
type LiftSuppressionRequest struct {
	Channel       string `json:"channel"`
	UserID        string `json:"user_id,omitempty"`
	Email         string `json:"email,omitempty"`
	Phone         string `json:"phone,omitempty"`
	DiscordUserID string `json:"discord_user_id,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// RecordDeliverabilityEvents ingests one or more deliverability feedback events
// (hard_bounce, spam_complaint, sms_stop, sms_start, unsubscribe,
// discord_dm_closed, soft_bounce).
func (c *Client) RecordDeliverabilityEvents(ctx context.Context, events ...DeliverabilityEvent) (DeliverabilityIngestResult, error) {
	if len(events) == 0 {
		return DeliverabilityIngestResult{}, nil
	}
	return c.backend.RecordDeliverabilityEvents(ctx, events)
}

// ListSuppressions lists suppression ledger rows for this client's scope.
func (c *Client) ListSuppressions(ctx context.Context, opts ListSuppressionsOptions) ([]Suppression, error) {
	items, err := c.backend.ListSuppressions(ctx, opts)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []Suppression{}
	}
	return items, nil
}

// LiftSuppression marks matching active suppressions as lifted and returns how
// many rows were lifted.
func (c *Client) LiftSuppression(ctx context.Context, req LiftSuppressionRequest) (int64, error) {
	return c.backend.LiftSuppression(ctx, req)
}
