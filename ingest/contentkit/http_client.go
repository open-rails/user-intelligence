package contentkit

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
)

// httpClient is the shared redirect-disabled JSON HTTP client used by both
// HTTPEventSource and HTTPContentSource.
type httpClient struct {
	baseURL          string
	bearerToken      string
	client           *http.Client
	maxResponseBytes int64
}

func newHTTPClient(baseURL, bearerToken string, rawClient *http.Client, timeout time.Duration, maxBytes int64) (*httpClient, error) {
	rawBase := strings.TrimSpace(baseURL)
	if rawBase == "" {
		return nil, fmt.Errorf("%w: BaseURL is required", ErrInvalidConfig)
	}
	parsed, err := url.Parse(rawBase)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("%w: BaseURL must be a valid http(s) URL", ErrInvalidConfig)
	}

	var hc http.Client
	if rawClient != nil {
		hc = *rawClient
	}
	if hc.Timeout <= 0 {
		if timeout <= 0 {
			timeout = DefaultHTTPTimeout
		}
		hc.Timeout = timeout
	}
	// Never follow redirects so Authorization headers cannot be leaked.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	if maxBytes <= 0 {
		maxBytes = DefaultMaxResponseBytes
	}

	return &httpClient{
		baseURL:          strings.TrimRight(rawBase, "/"),
		bearerToken:      strings.TrimSpace(bearerToken),
		client:           &hc,
		maxResponseBytes: maxBytes,
	}, nil
}

func (c *httpClient) getJSON(ctx context.Context, path string, query url.Values, label string, dst any) error {
	endpoint := c.baseURL + path
	if encoded := query.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("contentkit: build %s request: %w", label, err)
	}
	req.Header.Set("Accept", "application/json")
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("contentkit: request %s: %w", label, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("contentkit: read %s response: %w", label, err)
	}
	if int64(len(body)) > c.maxResponseBytes {
		return fmt.Errorf("contentkit: %s response exceeds %d bytes", label, c.maxResponseBytes)
	}

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return &HTTPError{
			StatusCode: resp.StatusCode,
			Code:       "redirect_not_allowed",
			Message:    fmt.Sprintf("unexpected HTTP redirect from ContentKit %s endpoint", label),
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		code, msg := parseErrorBody(body)
		return &HTTPError{
			StatusCode: resp.StatusCode,
			Code:       code,
			Message:    msg,
		}
	}

	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("contentkit: decode %s page: %w", label, err)
	}
	return nil
}

type catalogFlushCounts struct {
	upserted    int
	unpublished int
	deleted     int
}

// flushCatalogOps writes bounded catalog.MaxBatchSize chunks of upserts,
// unpublishes (falling back to deletes when sink does not implement
// CatalogUnpublisher), and deletes into sink.
func flushCatalogOps(ctx context.Context, sink CatalogSink, opPrefix, opSuffix string, upserts []catalog.Item, unpublishes, deletes []catalog.DeleteRef) (catalogFlushCounts, error) {
	var counts catalogFlushCounts

	n, err := flushBatches(upserts, opPrefix+"upsert"+opSuffix, "item", func(chunk []catalog.Item) (client.BatchResult, error) {
		return sink.UpsertCatalogItems(ctx, chunk...)
	})
	counts.upserted = n
	if err != nil {
		return counts, err
	}

	if len(unpublishes) > 0 {
		if unpubSink, ok := sink.(CatalogUnpublisher); ok {
			n, err := flushBatches(unpublishes, opPrefix+"unpublish"+opSuffix, "ref", func(chunk []catalog.DeleteRef) (client.BatchResult, error) {
				return unpubSink.UnpublishCatalogItems(ctx, chunk...)
			})
			counts.unpublished = n
			if err != nil {
				return counts, err
			}
		} else {
			deletes = append(deletes, unpublishes...)
		}
	}

	n, err = flushBatches(deletes, opPrefix+"delete"+opSuffix, "ref", func(chunk []catalog.DeleteRef) (client.BatchResult, error) {
		return sink.DeleteCatalogItems(ctx, chunk...)
	})
	counts.deleted = n
	if err != nil {
		return counts, err
	}
	return counts, nil
}

func flushBatches[T any](items []T, op, noun string, write func([]T) (client.BatchResult, error)) (int, error) {
	written := 0
	for start := 0; start < len(items); start += catalog.MaxBatchSize {
		end := min(start+catalog.MaxBatchSize, len(items))
		res, err := write(items[start:end])
		if err != nil {
			return written, fmt.Errorf("contentkit: %s: %w", op, err)
		}
		if len(res.Rejected) > 0 {
			return written, fmt.Errorf("contentkit: %s rejected %d %s(s): index %d (%s): %s",
				op, len(res.Rejected), noun, res.Rejected[0].Index, res.Rejected[0].Code, res.Rejected[0].Message)
		}
		written += end - start
	}
	return written, nil
}
