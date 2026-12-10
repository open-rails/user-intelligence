package client

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/activity"
)

// ListReadingState returns a keyset-paginated page of active reading/playback
// state rows for userID via GET /v1/reading-state.
func (c *Client) ListReadingState(ctx context.Context, userID string, opts activity.ListReadingStateOptions) (activity.ReadingStatePage, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return activity.ReadingStatePage{Items: []activity.ReadingState{}}, fmt.Errorf("%w: userID is required", activity.ErrInvalid)
	}
	page, err := c.backend.ListReadingState(ctx, uid, opts)
	if page.Items == nil {
		page.Items = []activity.ReadingState{}
	}
	return page, err
}

// DeleteReadingState soft-deletes one content item from userID's reading_state
// (dropping buffered ticks and clearing ClickHouse seen/hidden history when
// attached) via DELETE /v1/reading-state/{content_id}. Idempotent.
func (c *Client) DeleteReadingState(ctx context.Context, userID, contentID string) error {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return fmt.Errorf("%w: userID is required", activity.ErrInvalid)
	}
	cid, err := activity.ValidateContentID(contentID)
	if err != nil {
		return err
	}
	return c.backend.DeleteReadingState(ctx, uid, cid)
}

// ClearReadingState soft-deletes all active reading_state rows for userID
// (optionally filtered to contentKind), drops buffered ticks, and clears
// ClickHouse seen/hidden history when attached via DELETE /v1/reading-state.
// Returns the number of reading_state rows soft-deleted.
func (c *Client) ClearReadingState(ctx context.Context, userID, contentKind string) (int64, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return 0, fmt.Errorf("%w: userID is required", activity.ErrInvalid)
	}
	kind, err := activity.ValidateOptionalContentKind(contentKind)
	if err != nil {
		return 0, err
	}
	return c.backend.ClearReadingState(ctx, uid, kind)
}

// ListReadingStateChanges returns incremental reading_state changes (including
// soft-deleted tombstones) ordered by change_seq ASC via
// GET /v1/reading-state/changes.
func (c *Client) ListReadingStateChanges(ctx context.Context, opts activity.ListReadingStateChangesOptions) (activity.ReadingStateChangesPage, error) {
	page, err := c.backend.ListReadingStateChanges(ctx, opts)
	if page.Changes == nil {
		page.Changes = []activity.ReadingState{}
	}
	return page, err
}

func (b *httpBackend) ListReadingState(ctx context.Context, userID string, opts activity.ListReadingStateOptions) (activity.ReadingStatePage, error) {
	q := url.Values{}
	if k := strings.TrimSpace(opts.ContentKind); k != "" {
		q.Set("content_kind", k)
	}
	for _, cid := range opts.ContentIDs {
		if trimmed := strings.TrimSpace(cid); trimmed != "" {
			q.Add("content_id", trimmed)
		}
	}
	if opts.Hidden != nil {
		q.Set("hidden", strconv.FormatBool(*opts.Hidden))
	}
	if opts.MinOutcome != nil {
		q.Set("min_outcome", strconv.Itoa(int(*opts.MinOutcome)))
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if c := strings.TrimSpace(opts.Cursor); c != "" {
		q.Set("cursor", c)
	}
	path := "/v1/reading-state"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out activity.ReadingStatePage
	err := b.do(ctx, http.MethodGet, path, true, map[string]string{HeaderUserID: userID}, nil, &out)
	if out.Items == nil {
		out.Items = []activity.ReadingState{}
	}
	return out, err
}

func (b *httpBackend) DeleteReadingState(ctx context.Context, userID, contentID string) error {
	path := "/v1/reading-state/" + url.PathEscape(contentID)
	return b.do(ctx, http.MethodDelete, path, true, map[string]string{HeaderUserID: userID}, nil, nil)
}

func (b *httpBackend) ClearReadingState(ctx context.Context, userID, contentKind string) (int64, error) {
	path := "/v1/reading-state"
	if k := strings.TrimSpace(contentKind); k != "" {
		q := url.Values{}
		q.Set("content_kind", k)
		path += "?" + q.Encode()
	}
	var resp struct {
		Deleted int64 `json:"deleted"`
	}
	if err := b.do(ctx, http.MethodDelete, path, true, map[string]string{HeaderUserID: userID}, nil, &resp); err != nil {
		return 0, err
	}
	return resp.Deleted, nil
}

func (b *httpBackend) ListReadingStateChanges(ctx context.Context, opts activity.ListReadingStateChangesOptions) (activity.ReadingStateChangesPage, error) {
	q := url.Values{}
	if c := strings.TrimSpace(opts.Cursor); c != "" {
		q.Set("cursor", c)
	}
	if !opts.Since.IsZero() {
		q.Set("since", opts.Since.UTC().Format(time.RFC3339Nano))
	}
	if uid := strings.TrimSpace(opts.UserID); uid != "" {
		q.Set("user_id", uid)
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	path := "/v1/reading-state/changes"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out activity.ReadingStateChangesPage
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	if out.Changes == nil {
		out.Changes = []activity.ReadingState{}
	}
	return out, err
}
