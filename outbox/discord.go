package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/internal/locale"
)

const (
	// ChannelDiscordDM is the outbox channel for opt-in Discord direct messages
	// sent to users who share a server with the host's Discord bot.
	ChannelDiscordDM = "discord_dm"

	// FieldDiscordUserID is the message.FieldData key carrying a recipient's
	// 17-22 digit Discord user snowflake on message.Message. Outbox persists it
	// only in outbox.address (never duplicated in content JSON, and never kept
	// on sensitive sends).
	FieldDiscordUserID = "discord_user_id"

	// DefaultDiscordDMMaxLength is Discord's maximum DM content length (2000 Unicode runes).
	DefaultDiscordDMMaxLength = 2000
	// MaxDiscordDMMaxLength is the upper bound for configurable Discord DM length.
	MaxDiscordDMMaxLength = 2000

	// DefaultDiscordAPIBaseURL is the Discord REST API v10 root.
	DefaultDiscordAPIBaseURL = "https://discord.com/api/v10"
	// DefaultDiscordDMCacheSize bounds the in-memory user_id -> dm_channel_id cache.
	DefaultDiscordDMCacheSize = 4096

	discordCodeCannotSendToUser = 50007
	discordCodeUnknownUser      = 10013
	discordMaxResponseBytes     = 64 << 10
)

var (
	// ErrInvalidDiscordUserID indicates a Discord user ID is not a 17-22 digit snowflake.
	ErrInvalidDiscordUserID = errors.New("outbox: discord user ID must be a 17-22 digit snowflake")
	// ErrDiscordDMTooLong indicates a rendered Discord DM exceeds the 2000-rune limit.
	ErrDiscordDMTooLong = errors.New("outbox: discord dm exceeds maximum length")
	// ErrDiscordDMClosed indicates Discord refused delivery with error code 50007
	// ("Cannot send messages to this user" — DMs disabled, blocked bot, or no shared server).
	ErrDiscordDMClosed = errors.New("outbox: discord dm closed by recipient (code 50007)")
)

// WithDiscordUserID returns a copy of m carrying discordUserID in a FieldData
// entry keyed by FieldDiscordUserID.
func WithDiscordUserID(m message.Message, discordUserID string) message.Message {
	fields := make([]message.Field, 0, len(m.Fields)+1)
	for _, f := range m.Fields {
		if f.Type == message.FieldData && f.Key == FieldDiscordUserID {
			continue
		}
		fields = append(fields, f)
	}
	if id := strings.TrimSpace(discordUserID); id != "" {
		fields = append(fields, message.Field{
			Key:   FieldDiscordUserID,
			Value: id,
			Type:  message.FieldData,
		})
	}
	m.Fields = fields
	return m
}

// DiscordDMMessage is a rendered plain-text/Markdown DM handed to a DiscordDMSender transport.
type DiscordDMMessage struct {
	// ID is the producer's stable message ID, if any.
	ID string
	// To is the recipient's 17-22 digit Discord user snowflake.
	To string
	// Content is the rendered Discord message content (<= 2000 runes).
	Content string
	// Category is the namespaced message category (e.g., "openrails.payment_method_failed").
	Category string
	// Locale is the resolved BCP-47 language tag (e.g., "en", "ja").
	Locale string
	// Sensitive marks a secret (such as a one-time code).
	Sensitive bool
}

// DiscordDMSender delivers opt-in Discord direct messages. CheckHealth reports,
// without sending, whether Send would reach Discord.
type DiscordDMSender interface {
	Send(ctx context.Context, msg DiscordDMMessage) error
	CheckHealth(ctx context.Context) error
}

// DiscordDMOption configures NewDiscordDMSender.
type DiscordDMOption func(*discordDMSenderAdapter) error

// WithDiscordDMMaxLength sets the maximum rendered Discord DM length in runes
// (1..MaxDiscordDMMaxLength). Default is DefaultDiscordDMMaxLength (2000).
func WithDiscordDMMaxLength(maxRunes int) DiscordDMOption {
	return func(a *discordDMSenderAdapter) error {
		if maxRunes < 1 || maxRunes > MaxDiscordDMMaxLength {
			return fmt.Errorf("outbox: Discord DM max length must be 1-%d", MaxDiscordDMMaxLength)
		}
		a.maxLength = maxRunes
		return nil
	}
}

type discordDMSenderAdapter struct {
	transport DiscordDMSender
	maxLength int
}

var _ message.Sender = (*discordDMSenderAdapter)(nil)

// NewDiscordDMSender wraps a vendor-neutral DiscordDMSender as a message.Sender,
// formatting messages for Discord DM delivery and enforcing snowflake and
// 2000-rune bounds before calling transport.Send.
func NewDiscordDMSender(transport DiscordDMSender, opts ...DiscordDMOption) (message.Sender, error) {
	if transport == nil {
		return nil, errors.New("outbox: a DiscordDMSender transport is required")
	}
	a := &discordDMSenderAdapter{
		transport: transport,
		maxLength: DefaultDiscordDMMaxLength,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(a); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func (a *discordDMSenderAdapter) Send(ctx context.Context, m message.Message) error {
	to := strings.TrimSpace(m.Value(FieldDiscordUserID))
	if to == "" {
		return message.ErrNoAddress
	}
	if !ValidDiscordUserID(to) {
		return ErrInvalidDiscordUserID
	}
	if err := validateDiscordMessage(m); err != nil {
		return err
	}
	content := FormatDiscordDM(m)
	if err := checkDiscordDMContent(content, a.maxLength); err != nil {
		return err
	}
	return a.transport.Send(ctx, DiscordDMMessage{
		ID:        m.ID,
		To:        to,
		Content:   content,
		Category:  m.Category,
		Locale:    locale.Resolve(m.Locale),
		Sensitive: m.Sensitive,
	})
}

func (a *discordDMSenderAdapter) CheckHealth(ctx context.Context) error {
	return a.transport.CheckHealth(ctx)
}

func validateDiscordMessage(m message.Message) error {
	probe := m
	if strings.TrimSpace(probe.To.Email) == "" && strings.TrimSpace(probe.To.Phone) == "" {
		probe.To.Email = "discord@probe.invalid"
	}
	return validateOutboxMessage(probe)
}

// ValidDiscordUserID reports whether id is a valid 17-22 digit Discord snowflake.
func ValidDiscordUserID(id string) bool {
	id = strings.TrimSpace(id)
	if len(id) < 17 || len(id) > 22 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < '0' || id[i] > '9' {
			return false
		}
	}
	return true
}

// FormatDiscordDM renders m as concise Markdown/plain text suitable for a
// Discord DM: bold title, body, shown fields, and optional link URL.
func FormatDiscordDM(m message.Message) string {
	title := strings.TrimSpace(m.Title)
	body := strings.TrimSpace(m.Body)

	var parts []string
	switch {
	case title != "" && body != "":
		parts = append(parts, "**"+title+"**\n\n"+body)
	case body != "":
		parts = append(parts, body)
	case title != "":
		parts = append(parts, "**"+title+"**")
	}

	var fieldLines []string
	for _, f := range m.Shown() {
		val := strings.TrimSpace(f.Value)
		if val == "" {
			continue
		}
		if f.Type == message.FieldCode && body != "" && strings.Contains(body, val) {
			continue
		}
		if lbl := strings.TrimSpace(f.Label); lbl != "" {
			fieldLines = append(fieldLines, lbl+": "+val)
		} else {
			fieldLines = append(fieldLines, val)
		}
	}
	if len(fieldLines) > 0 {
		parts = append(parts, strings.Join(fieldLines, "\n"))
	}
	if m.Link != nil {
		if u := strings.TrimSpace(m.Link.URL); u != "" {
			if lbl := strings.TrimSpace(m.Link.Label); lbl != "" {
				parts = append(parts, lbl+": "+u)
			} else {
				parts = append(parts, u)
			}
		}
	}
	return strings.Join(parts, "\n\n")
}

func checkDiscordDMContent(body string, maxRunes int) error {
	if strings.TrimSpace(body) == "" {
		return errors.New("outbox: discord dm content must not be empty")
	}
	if !utf8.ValidString(body) || strings.ContainsRune(body, 0) {
		return errors.New("outbox: discord dm content must be valid UTF-8 without NUL bytes")
	}
	if n := utf8.RuneCountInString(body); n > maxRunes {
		return fmt.Errorf("%w: %d runes (max %d)", ErrDiscordDMTooLong, n, maxRunes)
	}
	return nil
}

// DiscordBotOption configures NewDiscordBotSender.
type DiscordBotOption func(*discordBotSender) error

// WithDiscordAPIBaseURL overrides the Discord REST API base URL (default
// DefaultDiscordAPIBaseURL). Primarily for tests or API proxies.
func WithDiscordAPIBaseURL(baseURL string) DiscordBotOption {
	return func(s *discordBotSender) error {
		raw := strings.TrimRight(strings.TrimSpace(baseURL), "/")
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
			return fmt.Errorf("outbox: invalid Discord API base URL %q", baseURL)
		}
		s.baseURL = raw
		return nil
	}
}

// WithDiscordHTTPClient overrides the HTTP client used by NewDiscordBotSender.
// A shallow copy is made with redirects disabled so bot tokens are never leaked.
func WithDiscordHTTPClient(hc *http.Client) DiscordBotOption {
	return func(s *discordBotSender) error {
		if hc == nil {
			return nil
		}
		cp := *hc
		cp.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		s.httpClient = &cp
		return nil
	}
}

// WithDiscordDMCacheSize bounds the in-memory recipient -> DM channel ID cache
// (default DefaultDiscordDMCacheSize = 4096; 0 disables caching).
func WithDiscordDMCacheSize(size int) DiscordBotOption {
	return func(s *discordBotSender) error {
		if size < 0 {
			return errors.New("outbox: Discord DM cache size must not be negative")
		}
		s.cacheLimit = size
		return nil
	}
}

type discordBotSender struct {
	botToken   string
	baseURL    string
	httpClient *http.Client
	cacheLimit int

	mu         sync.Mutex
	dmChannels map[string]string
	cacheOrder []string
}

var _ DiscordDMSender = (*discordBotSender)(nil)

// NewDiscordBotSender creates a zero-dependency Discord REST API v10 bot
// transport using stdlib net/http. It opens DM channels via POST /users/@me/channels
// (cached in a bounded in-memory map), posts messages via POST /channels/{id}/messages,
// verifies credentials via GET /users/@me, maps HTTP 403 {"code":50007} to
// ErrDiscordDMClosed, and treats HTTP 429 as a transient retryable error.
func NewDiscordBotSender(botToken string, opts ...DiscordBotOption) (DiscordDMSender, error) {
	tok := strings.TrimSpace(botToken)
	if tok == "" || strings.ContainsAny(tok, "\r\n\x00") {
		return nil, errors.New("outbox: a valid Discord bot token is required")
	}
	hc := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	s := &discordBotSender{
		botToken:   tok,
		baseURL:    DefaultDiscordAPIBaseURL,
		httpClient: hc,
		cacheLimit: DefaultDiscordDMCacheSize,
		dmChannels: map[string]string{},
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *discordBotSender) CheckHealth(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/users/@me", nil)
	if err != nil {
		return fmt.Errorf("outbox: discord health request: %w", err)
	}
	s.setHeaders(req, false)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("outbox: discord health check: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, discordMaxResponseBytes))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return s.classifyHTTPError(resp, raw)
}

func (s *discordBotSender) Send(ctx context.Context, msg DiscordDMMessage) error {
	if !ValidDiscordUserID(msg.To) {
		return ErrInvalidDiscordUserID
	}
	if err := checkDiscordDMContent(msg.Content, DefaultDiscordDMMaxLength); err != nil {
		return err
	}

	channelID, cached := s.getCachedChannel(msg.To)
	if !cached {
		var err error
		channelID, err = s.openDMChannel(ctx, msg.To)
		if err != nil {
			return err
		}
		s.putCachedChannel(msg.To, channelID)
	}

	err := s.postChannelMessage(ctx, channelID, msg.Content)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrDiscordDMClosed) {
		s.deleteCachedChannel(msg.To)
		return err
	}
	// If a cached DM channel disappeared (404), evict and re-open once.
	if cached && errors.Is(err, errDiscordChannelNotFound) {
		s.deleteCachedChannel(msg.To)
		channelID, openErr := s.openDMChannel(ctx, msg.To)
		if openErr != nil {
			return openErr
		}
		s.putCachedChannel(msg.To, channelID)
		return s.postChannelMessage(ctx, channelID, msg.Content)
	}
	return err
}

var errDiscordChannelNotFound = errors.New("outbox: discord dm channel not found")

func (s *discordBotSender) openDMChannel(ctx context.Context, recipientID string) (string, error) {
	body, err := json.Marshal(struct {
		RecipientID string `json:"recipient_id"`
	}{RecipientID: recipientID})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+"/users/@me/channels", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	s.setHeaders(req, true)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("outbox: discord open dm: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, discordMaxResponseBytes))
	if err != nil {
		return "", fmt.Errorf("outbox: discord open dm read: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", s.classifyHTTPError(resp, raw)
	}
	var out struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || strings.TrimSpace(out.ID) == "" {
		return "", errors.New("outbox: discord open dm returned invalid channel id")
	}
	return strings.TrimSpace(out.ID), nil
}

func (s *discordBotSender) postChannelMessage(ctx context.Context, channelID, content string) error {
	body, err := json.Marshal(struct {
		Content string `json:"content"`
	}{Content: content})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+"/channels/"+url.PathEscape(channelID)+"/messages", bytes.NewReader(body))
	if err != nil {
		return err
	}
	s.setHeaders(req, true)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("outbox: discord send dm: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, discordMaxResponseBytes))
	if err != nil {
		return fmt.Errorf("outbox: discord send dm read: %w", err)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusNotFound {
		return errDiscordChannelNotFound
	}
	return s.classifyHTTPError(resp, raw)
}

func (s *discordBotSender) setHeaders(req *http.Request, hasJSON bool) {
	req.Header.Set("Authorization", "Bot "+s.botToken)
	req.Header.Set("User-Agent", "OpenRails-UserIntelligence (https://github.com/open-rails/user-intelligence, 1.0)")
	req.Header.Set("Accept", "application/json")
	if hasJSON {
		req.Header.Set("Content-Type", "application/json")
	}
}

func (s *discordBotSender) classifyHTTPError(resp *http.Response, raw []byte) error {
	var apiErr struct {
		Code       int     `json:"code"`
		RetryAfter float64 `json:"retry_after"`
	}
	_ = json.Unmarshal(raw, &apiErr)

	if resp.StatusCode == http.StatusTooManyRequests {
		retryAfter := strings.TrimSpace(resp.Header.Get("Retry-After"))
		if retryAfter == "" && apiErr.RetryAfter > 0 {
			retryAfter = strconv.FormatFloat(apiErr.RetryAfter, 'f', -1, 64)
		}
		if retryAfter != "" {
			return fmt.Errorf("outbox: discord rate limited (429, retry_after=%s)", retryAfter)
		}
		return errors.New("outbox: discord rate limited (429)")
	}
	if resp.StatusCode == http.StatusForbidden && apiErr.Code == discordCodeCannotSendToUser {
		return ErrDiscordDMClosed
	}
	if (resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusNotFound) && apiErr.Code == discordCodeUnknownUser {
		return message.Refuse("unknown_discord_user")
	}
	if apiErr.Code != 0 {
		return fmt.Errorf("outbox: discord API error (status %d, code %d)", resp.StatusCode, apiErr.Code)
	}
	return fmt.Errorf("outbox: discord API error (status %d)", resp.StatusCode)
}

func (s *discordBotSender) getCachedChannel(userID string) (string, bool) {
	if s.cacheLimit == 0 {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.dmChannels[userID]
	return id, ok
}

func (s *discordBotSender) putCachedChannel(userID, channelID string) {
	if s.cacheLimit == 0 || userID == "" || channelID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.dmChannels[userID]; exists {
		s.dmChannels[userID] = channelID
		return
	}
	if len(s.cacheOrder) >= s.cacheLimit {
		evict := s.cacheOrder[0]
		s.cacheOrder = s.cacheOrder[1:]
		delete(s.dmChannels, evict)
	}
	s.dmChannels[userID] = channelID
	s.cacheOrder = append(s.cacheOrder, userID)
}

func (s *discordBotSender) deleteCachedChannel(userID string) {
	if s.cacheLimit == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.dmChannels[userID]; !exists {
		return
	}
	delete(s.dmChannels, userID)
	for i, k := range s.cacheOrder {
		if k == userID {
			s.cacheOrder = append(s.cacheOrder[:i], s.cacheOrder[i+1:]...)
			break
		}
	}
}
