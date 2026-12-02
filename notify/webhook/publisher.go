package webhook

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/notify"
)

// Config is a receiving inbox's producer route and the secret this producer
// signs with there.
type Config struct {
	// BaseURL is where the receiving host mounts the inbox handler.
	BaseURL string
	// Producer is this producer's name in the receiving inbox.
	Producer string
	// Secret is the producer's signing secret (ParseSecret).
	Secret string
	// HTTPClient defaults to a 15-second timeout. Redirects are never followed.
	HTTPClient *http.Client
}

// NewPublisher is a notify.Publisher that posts each batch to the receiving
// inbox's producer route, signed. A call is one attempt: the caller retries
// any error but the inbox's own refusals, 400 with notify.CodeInvalidRequest
// (notify.ErrInvalid) and 409 with notify.CodeConflict (notify.ErrConflict).
// A refused signature, a stale timestamp, a proxy's 4xx and a 5xx are other
// errors, retried until the cause is fixed. It joins no transaction.
func NewPublisher(cfg Config) (notify.Publisher, error) {
	u, err := url.Parse(strings.TrimRight(cfg.BaseURL, "/"))
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "https" && u.Scheme != "http" {
		return nil, fmt.Errorf("webhook: base URL %q", cfg.BaseURL)
	}
	if !notify.ValidProducerName(cfg.Producer) {
		return nil, fmt.Errorf("webhook: producer name %q", cfg.Producer)
	}
	secret, err := ParseSecret(cfg.Secret)
	if err != nil {
		return nil, err
	}
	h := http.Client{Timeout: 15 * time.Second}
	if cfg.HTTPClient != nil {
		h = *cfg.HTTPClient
	}
	if h.Timeout <= 0 {
		h.Timeout = 15 * time.Second
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &publisher{endpoint: u.String() + "/notifications/" + cfg.Producer, secret: secret, client: &h}, nil
}

type publisher struct {
	endpoint string
	secret   Secret
	client   *http.Client
}

func (p *publisher) Publish(ctx context.Context, batch []notify.Publication, tx ...pgx.Tx) error {
	changes, err := notify.Publications(batch)
	if err != nil {
		return err
	}
	return p.send(ctx, changes, tx)
}

func (p *publisher) Withdraw(ctx context.Context, batch []notify.Withdrawal, tx ...pgx.Tx) error {
	changes, err := notify.Withdrawals(batch)
	if err != nil {
		return err
	}
	return p.send(ctx, changes, tx)
}

func (p *publisher) send(ctx context.Context, changes []notify.Mutation, tx []pgx.Tx) error {
	if len(tx) > 0 {
		return fmt.Errorf("%w: an HTTP publisher joins no transaction", notify.ErrInvalid)
	}
	if len(changes) == 0 {
		return nil
	}
	body, err := encode(changes)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	// The same batch is the same message: a retry keeps its id.
	digest := sha256.Sum256(body)
	Sign(req.Header, p.secret, "msg_"+hex.EncodeToString(digest[:16]), time.Now(), body)
	res, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 200 && res.StatusCode < 300 {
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
		return fmt.Errorf("%w: the inbox refused the batch: %s", notify.ErrInvalid, answer.Error.Message)
	case res.StatusCode == http.StatusConflict && answer.Error.Code == notify.CodeConflict:
		return fmt.Errorf("%w: the inbox: %s", notify.ErrConflict, answer.Error.Message)
	}
	return fmt.Errorf("webhook: the inbox answered HTTP %d %q", res.StatusCode, answer.Error.Code)
}

// encode is a batch's body, within the receiver's notify.MaxBatchBytes.
func encode(changes []notify.Mutation) ([]byte, error) {
	if len(changes) > notify.MaxMutations {
		return nil, fmt.Errorf("%w: at most %d mutations", notify.ErrInvalid, notify.MaxMutations)
	}
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	// HTML escaping would inflate a valid batch past the receiver's bound.
	enc.SetEscapeHTML(false)
	if err := enc.Encode(struct {
		Mutations []notify.Mutation `json:"mutations"`
	}{changes}); err != nil {
		return nil, err
	}
	if body.Len() > notify.MaxBatchBytes {
		return nil, fmt.Errorf("%w: batch exceeds %d bytes", notify.ErrInvalid, notify.MaxBatchBytes)
	}
	return body.Bytes(), nil
}
