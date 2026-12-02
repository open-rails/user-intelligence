package river

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/notify"
)

// RemoteConfig is an inbox another process serves (inbox.Inbox.Handler) and
// one producer declared there.
type RemoteConfig struct {
	// BaseURL is where that host mounts the inbox handler.
	BaseURL string
	// Producer is the producer's name in the receiving inbox.
	Producer string
	// Token returns the bearer credential for each attempt; it never enters a job.
	Token func(context.Context) (string, error)
	// HTTPClient defaults to a 15-second timeout. Redirects are never followed.
	HTTPClient *http.Client
}

// Remote is a Transport that posts each batch to the receiving inbox's
// producer route. Only the inbox's own refusals cancel the job: 400 with
// notify.CodeInvalidRequest is notify.ErrInvalid and 409 with
// notify.CodeConflict is notify.ErrConflict. Every other answer retries,
// including a refused credential, a 413 and a proxy's 400: a batch EncodeBatch
// accepted is within the inbox's bound, so only something in between refuses it.
func Remote(cfg RemoteConfig) (Transport, error) {
	u, err := url.Parse(strings.TrimRight(cfg.BaseURL, "/"))
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "https" && u.Scheme != "http" {
		return nil, fmt.Errorf("notify delivery: remote base URL %q", cfg.BaseURL)
	}
	if !notify.ValidProducerName(cfg.Producer) || cfg.Token == nil {
		return nil, errors.New("notify delivery: remote destination needs a producer name and a token source")
	}
	h := http.Client{Timeout: 15 * time.Second}
	if cfg.HTTPClient != nil {
		h = *cfg.HTTPClient
	}
	if h.Timeout <= 0 {
		h.Timeout = 15 * time.Second
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	endpoint := u.String() + "/notifications/" + cfg.Producer
	return func(ctx context.Context, batch []notify.Mutation) error {
		body, err := EncodeBatch(batch)
		if err != nil || len(batch) == 0 {
			return err
		}
		token, err := cfg.Token(ctx)
		if err != nil {
			return err
		}
		if strings.TrimSpace(token) == "" {
			return errors.New("notify delivery: remote credential unavailable")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := h.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode == http.StatusNoContent {
			return nil
		}
		raw, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
		var answer struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &answer)
		switch {
		case res.StatusCode == http.StatusBadRequest && answer.Error.Code == notify.CodeInvalidRequest:
			return fmt.Errorf("%w: remote inbox refused the batch: %s", notify.ErrInvalid, answer.Error.Message)
		case res.StatusCode == http.StatusConflict && answer.Error.Code == notify.CodeConflict:
			return fmt.Errorf("%w: remote inbox: %s", notify.ErrConflict, answer.Error.Message)
		}
		return fmt.Errorf("notify delivery: remote inbox answered HTTP %d %q", res.StatusCode, answer.Error.Code)
	}, nil
}
