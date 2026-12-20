// Package polls implements first-class single-select and multi-select polls
// (max_choices >= 1) with optional subject attachment (e.g. a ContentKit post
// or channel), authenticated or privacy-preserving anonymous voting, and exact
// unique-voter percentage accounting.
package polls

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/internal/cursor"
)

// Bounds enforced on poll questions, options, and votes.
const (
	MinOptions           = 2
	MaxOptions           = 20
	MaxScopeBytes        = 512
	MaxAppIDBytes        = 512
	MaxQuestionLength    = 1000
	MaxOptionLabelLength = 256
	MaxImageKeyBytes     = 512
	MaxLanguageBytes     = 32
	MaxVisitorTokenBytes = 256
	MaxSubjectIDBytes    = 512
	MaxVoteOptionsInput  = 100
	DefaultListLimit     = 50
	MaxListLimit         = 100
)

var (
	// ErrInvalid indicates invalid question, option, vote, or query input.
	ErrInvalid = errors.New("polls: invalid input")
	// ErrUnauthenticated is Identify's answer for a request without valid credentials.
	ErrUnauthenticated = errors.New("polls: unauthenticated")
	// ErrForbidden is Identify's answer for an authenticated caller lacking operator permissions.
	ErrForbidden = errors.New("polls: forbidden")
	// ErrNotFound indicates the poll question does not exist in scope.
	ErrNotFound = errors.New("polls: question not found")
	// ErrPollClosed indicates the poll is inactive, not yet live, or past closes_at.
	ErrPollClosed = errors.New("polls: poll is closed or not yet live")
	// ErrTooManyChoices indicates more distinct options were submitted than max_choices allows.
	ErrTooManyChoices = errors.New("polls: too many choices selected")
	// ErrInvalidOption indicates one or more option IDs do not belong to the question.
	ErrInvalidOption = errors.New("polls: invalid option for question")
	// ErrAlreadyVoted indicates the viewer already voted on a poll that disallows vote changes.
	ErrAlreadyVoted = errors.New("polls: viewer has already voted")
	// ErrNotDraft indicates an operation requires an unpublished draft poll.
	ErrNotDraft = errors.New("polls: question is not a draft")
	// ErrNotClosed indicates an operation requires a closed poll.
	ErrNotClosed = errors.New("polls: question is not closed")
)

// Subject is an optional reference into another system, such as
// {System: "contentkit", Type: "post", ID: "post_123"}. Nothing checks that it exists.
type Subject struct {
	System string `json:"system"`
	Type   string `json:"type"`
	ID     string `json:"id"`
}

// Option is one selectable choice in a poll question.
// VoterShare is VoteCount / TotalVoters (0 when TotalVoters == 0), representing
// the fraction of unique voters who selected this option. On multi-select polls
// (MaxChoices > 1), VoterShare values across options can sum to more than 1.0.
type Option struct {
	ID         string  `json:"id"`
	QuestionID string  `json:"question_id"`
	Label      string  `json:"label"`
	ImageKey   string  `json:"image_key,omitempty"`
	Position   int     `json:"position"`
	VoteCount  int64   `json:"vote_count"`
	VoterShare float64 `json:"voter_share"`
}

// Question is a poll question with its ordered options, aggregate vote counts,
// and the current viewer's selected option IDs.
type Question struct {
	ID              string     `json:"id"`
	Scope           string     `json:"scope"`
	AppID           string     `json:"app_id,omitempty"`
	Question        string     `json:"question"`
	Language        string     `json:"language"`
	MaxChoices      int        `json:"max_choices"`
	AllowVoteChange bool       `json:"allow_vote_change"`
	IsActive        bool       `json:"is_active"`
	LiveAt          time.Time  `json:"live_at"`
	ClosesAt        *time.Time `json:"closes_at"`
	Subject         *Subject   `json:"subject"`
	Options         []Option   `json:"options"`
	TotalVoters     int64      `json:"total_voters"`
	TotalVotes      int64      `json:"total_votes"`
	ViewerChoices   []string   `json:"viewer_choices"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// IsOpen reports whether q is active, live, and not past ClosesAt at now.
func (q Question) IsOpen(now time.Time) bool {
	if !q.IsActive {
		return false
	}
	if now.Before(q.LiveAt) {
		return false
	}
	if q.ClosesAt != nil && !now.Before(*q.ClosesAt) {
		return false
	}
	return true
}

// OptionInput defines one option when creating a poll question.
type OptionInput struct {
	ID       string `json:"id,omitempty"`
	Label    string `json:"label"`
	ImageKey string `json:"image_key,omitempty"`
}

// CreateQuestionInput creates a poll question with 2-20 options.
type CreateQuestionInput struct {
	ID              string        `json:"id,omitempty"`
	Scope           string        `json:"scope"`
	AppID           string        `json:"app_id,omitempty"`
	Question        string        `json:"question"`
	Language        string        `json:"language,omitempty"`
	MaxChoices      int           `json:"max_choices,omitempty"`
	AllowVoteChange bool          `json:"allow_vote_change,omitempty"`
	IsActive        *bool         `json:"is_active,omitempty"`
	LiveAt          time.Time     `json:"live_at,omitempty"`
	ClosesAt        *time.Time    `json:"closes_at,omitempty"`
	Subject         *Subject      `json:"subject,omitempty"`
	Options         []OptionInput `json:"options"`
}

// Bool returns a pointer to v for optional boolean inputs such as IsActive.
func Bool(v bool) *bool { return &v }

// OptionalTime distinguishes an omitted JSON field from explicit null or a timestamp.
type OptionalTime struct {
	Set   bool
	Value *time.Time
}

// TimeValue constructs a set OptionalTime (pass nil to represent explicit JSON null).
func TimeValue(t *time.Time) OptionalTime {
	return OptionalTime{Set: true, Value: t}
}

// UnmarshalJSON marks the field as present and decodes either null or an RFC3339 timestamp.
func (o *OptionalTime) UnmarshalJSON(data []byte) error {
	o.Set = true
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		o.Value = nil
		return nil
	}
	var t time.Time
	if err := json.Unmarshal(trimmed, &t); err != nil {
		return err
	}
	o.Value = &t
	return nil
}

// MarshalJSON encodes an unset or nil OptionalTime as null, otherwise as RFC3339.
func (o OptionalTime) MarshalJSON() ([]byte, error) {
	if !o.Set || o.Value == nil {
		return []byte("null"), nil
	}
	return json.Marshal(*o.Value)
}

// UpdateQuestionInput updates an existing poll question.
// Metadata fields (Question, Language, AllowVoteChange, ClosesAt) may be
// updated on non-deleted polls subject to state invariants. Structural fields
// (Options, MaxChoices) may only be updated on unpublished zero-vote drafts so
// live or voted polls never corrupt existing vote records.
type UpdateQuestionInput struct {
	Scope           string        `json:"scope"`
	AppID           string        `json:"app_id,omitempty"`
	QuestionID      string        `json:"question_id,omitempty"`
	Question        *string       `json:"question,omitempty"`
	Language        *string       `json:"language,omitempty"`
	MaxChoices      *int          `json:"max_choices,omitempty"`
	AllowVoteChange *bool         `json:"allow_vote_change,omitempty"`
	ClosesAt        OptionalTime  `json:"closes_at,omitempty"`
	Options         []OptionInput `json:"options,omitempty"`
}

// ViewerRef identifies whose selections to populate in Question.ViewerChoices,
// and optionally scopes question reads to one AppID within a tenant scope.
// Set at most one of UserID or AnonymousID; leaving both empty yields empty ViewerChoices.
type ViewerRef struct {
	UserID      string
	AnonymousID string
	AppID       string
}

// ListQuestionsOptions filters ListQuestions.
type ListQuestionsOptions struct {
	Scope           string
	AppID           string
	Language        string
	Subject         *Subject
	Viewer          ViewerRef
	IncludeClosed   bool
	IncludeInactive bool
	// Month optionally restricts results to polls whose live_at falls within
	// the given UTC calendar month ("YYYY-MM").
	Month  string
	Limit  int
	Cursor string
}

// QuestionPage is one newest-first cursor-paginated page of poll questions.
// Items is always non-nil; HasMore is true iff NextCursor is non-empty.
type QuestionPage struct {
	Items      []Question `json:"items"`
	NextCursor string     `json:"next_cursor"`
	HasMore    bool       `json:"has_more"`
}

// QuestionCursor holds the decoded composite (live_at, id) keyset cursor for
// ListQuestions bound to scope and filter fingerprint.
type QuestionCursor struct {
	Scope  string    `json:"s"`
	Filter string    `json:"f"`
	LiveAt time.Time `json:"t"`
	ID     string    `json:"id"`
}

// VoteInput submits a viewer's selection(s) on a poll question.
// Specify either UserID (authenticated) or AnonymousID (anonymous), never both.
type VoteInput struct {
	Scope       string   `json:"scope"`
	AppID       string   `json:"app_id,omitempty"`
	QuestionID  string   `json:"question_id"`
	OptionIDs   []string `json:"option_ids"`
	UserID      string   `json:"user_id,omitempty"`
	AnonymousID string   `json:"anonymous_id,omitempty"`
}

// ValidatedVote is the canonical representation of a VoteInput ready for storage.
// Raw VisitorToken is hashed into VisitorHash (32-byte SHA-256) and discarded.
type ValidatedVote struct {
	Scope       string
	AppID       string
	QuestionID  string
	OptionIDs   []string
	UserID      string
	VisitorHash []byte
}

var (
	keyRe      = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)
	languageRe = regexp.MustCompile(`^[a-zA-Z]{2,8}(?:-[a-zA-Z0-9]{1,8})*$`)
)

// ValidKey reports whether v is a valid subject system or type:
// 1-64 of a-z, 0-9, '-' and '_', starting with a letter.
func ValidKey(v string) bool {
	return keyRe.MatchString(v)
}

// HashVisitor computes the 32-byte scope-salted SHA-256 digest of scope + ":" + token.
// Raw visitor tokens and raw IP addresses are never stored.
func HashVisitor(scope, token string) []byte {
	sum := sha256.Sum256([]byte(scope + ":" + token))
	return sum[:]
}

// ComputeVoterShare computes voteCount / totalVoters, returning 0 when totalVoters <= 0.
func ComputeVoterShare(voteCount, totalVoters int64) float64 {
	if totalVoters <= 0 || voteCount <= 0 {
		return 0
	}
	return float64(voteCount) / float64(totalVoters)
}

// ValidateScope validates and trims a tenant/site scope.
func ValidateScope(scope string) (string, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || len(scope) > MaxScopeBytes || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
		return "", fmt.Errorf("%w: scope must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxScopeBytes)
	}
	return scope, nil
}

// ValidateAppID validates and trims an optional per-site application identifier.
// Empty/whitespace input returns "", nil.
func ValidateAppID(appID string) (string, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return "", nil
	}
	if len(appID) > MaxAppIDBytes || !utf8.ValidString(appID) || strings.ContainsRune(appID, 0) {
		return "", fmt.Errorf("%w: app_id must be at most %d valid UTF-8 bytes", ErrInvalid, MaxAppIDBytes)
	}
	return appID, nil
}

// ValidateUUID validates and canonicalizes a nonzero UUID string.
func ValidateUUID(field, id string) (string, error) {
	id = strings.TrimSpace(id)
	u, err := uuid.Parse(id)
	if err != nil || u == uuid.Nil {
		return "", fmt.Errorf("%w: %s must be a nonzero UUID", ErrInvalid, field)
	}
	return u.String(), nil
}

// ValidateUserID canonicalizes a non-empty user UUID to lowercase hyphenated form.
func ValidateUserID(id string) (string, error) {
	u, err := uuid.Parse(id)
	if err != nil || u == uuid.Nil {
		return "", fmt.Errorf("%w: user ID must be a nonzero UUID", ErrInvalid)
	}
	return u.String(), nil
}

// ValidateVisitorToken validates and trims an opaque first-party visitor token.
func ValidateVisitorToken(token string) (string, error) {
	token = strings.TrimSpace(token)
	if token == "" || len(token) > MaxVisitorTokenBytes || !utf8.ValidString(token) || strings.ContainsRune(token, 0) {
		return "", fmt.Errorf("%w: visitor token must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxVisitorTokenBytes)
	}
	return token, nil
}

// ValidateLanguage validates an optional BCP-47 language tag (empty returns "").
func ValidateLanguage(lang string) (string, error) {
	lang = strings.TrimSpace(lang)
	if lang == "" {
		return "", nil
	}
	if len(lang) > MaxLanguageBytes || !languageRe.MatchString(lang) {
		return "", fmt.Errorf("%w: invalid language %q", ErrInvalid, lang)
	}
	return lang, nil
}

// ValidateSubject accepts nil or a complete Subject reference.
func ValidateSubject(s *Subject) (*Subject, error) {
	if s == nil {
		return nil, nil
	}
	system := strings.TrimSpace(s.System)
	kind := strings.TrimSpace(s.Type)
	id := strings.TrimSpace(s.ID)
	if !ValidKey(system) || !ValidKey(kind) || id == "" || len(id) > MaxSubjectIDBytes || strings.ContainsRune(id, 0) || !utf8.ValidString(id) {
		return nil, fmt.Errorf("%w: subject needs a valid system, type and ID", ErrInvalid)
	}
	return &Subject{System: system, Type: kind, ID: id}, nil
}

// ValidateViewerRef validates an optional ViewerRef for read operations and
// returns canonical (userID, visitorHash).
func ValidateViewerRef(scope string, v ViewerRef) (string, []byte, error) {
	if _, err := ValidateAppID(v.AppID); err != nil {
		return "", nil, err
	}
	uidRaw := strings.TrimSpace(v.UserID)
	tokRaw := strings.TrimSpace(v.AnonymousID)
	if uidRaw != "" && tokRaw != "" {
		return "", nil, fmt.Errorf("%w: viewer must specify either user_id or anonymous_id, not both", ErrInvalid)
	}
	if uidRaw != "" {
		uid, err := ValidateUserID(uidRaw)
		if err != nil {
			return "", nil, err
		}
		return uid, nil, nil
	}
	if tokRaw != "" {
		tok, err := ValidateVisitorToken(tokRaw)
		if err != nil {
			return "", nil, err
		}
		return "", HashVisitor(scope, tok), nil
	}
	return "", nil, nil
}

// ParseMonth validates an optional "YYYY-MM" UTC calendar month filter and
// returns its half-open [start, end) UTC window and canonical string.
// Empty/whitespace input returns zero times and empty string with nil error.
func ParseMonth(raw string) (start, end time.Time, canonical string, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, time.Time{}, "", nil
	}
	if len(s) != 7 || s[4] != '-' {
		return time.Time{}, time.Time{}, "", fmt.Errorf("%w: month must be YYYY-MM", ErrInvalid)
	}
	t, perr := time.Parse("2006-01", s)
	if perr != nil {
		return time.Time{}, time.Time{}, "", fmt.Errorf("%w: month must be YYYY-MM", ErrInvalid)
	}
	start = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
	end = start.AddDate(0, 1, 0)
	return start, end, start.Format("2006-01"), nil
}

// QuestionFilterFingerprint returns a deterministic SHA-256 fingerprint for
// ListQuestions filter parameters so cursors cannot cross filters.
func QuestionFilterFingerprint(language string, subject *Subject, includeClosed, includeInactive bool) string {
	return cursor.Fingerprint(language, subject, includeClosed, includeInactive)
}

// QuestionFilterFingerprintForOptions returns a deterministic SHA-256
// fingerprint including an optional canonical month filter. When month is
// empty it matches QuestionFilterFingerprint for cursor compatibility.
func QuestionFilterFingerprintForOptions(language string, subject *Subject, includeClosed, includeInactive bool, month string) string {
	if month == "" {
		return QuestionFilterFingerprint(language, subject, includeClosed, includeInactive)
	}
	return cursor.Fingerprint(language, subject, includeClosed, includeInactive, month)
}

// QuestionFilterFingerprintWithApp returns a deterministic SHA-256 fingerprint
// binding cursors to an optional appID in addition to all list filters. When
// appID is empty it matches QuestionFilterFingerprintForOptions for cursor
// compatibility.
func QuestionFilterFingerprintWithApp(appID, language string, subject *Subject, includeClosed, includeInactive bool, month string) string {
	if appID == "" {
		return QuestionFilterFingerprintForOptions(language, subject, includeClosed, includeInactive, month)
	}
	return cursor.Fingerprint(appID, language, subject, includeClosed, includeInactive, month)
}

// EncodeQuestionCursor encodes a composite (live_at, id) keyset cursor bound to
// scope and filterFingerprint as unpadded base64url JSON.
func EncodeQuestionCursor(scope, filterFingerprint string, liveAt time.Time, id string) string {
	return cursor.Encode(scope, filterFingerprint, liveAt, id)
}

// DecodeQuestionCursor decodes and verifies a poll keyset cursor against scope
// and filterFingerprint.
func DecodeQuestionCursor(raw, scope, filterFingerprint string) (QuestionCursor, error) {
	ks, err := cursor.Decode(raw, scope, filterFingerprint, 0, true)
	if err != nil {
		return QuestionCursor{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
	}
	return QuestionCursor{Scope: ks.Scope, Filter: ks.Filter, LiveAt: ks.At, ID: ks.ID}, nil
}

// ValidateCreateQuestion checks in and returns its canonical copy.
// Zero MaxChoices defaults to 1 (single-select); nil IsActive defaults to true;
// empty Language defaults to "en".
func ValidateCreateQuestion(in CreateQuestionInput) (CreateQuestionInput, error) {
	var err error
	if in.Scope, err = ValidateScope(in.Scope); err != nil {
		return CreateQuestionInput{}, err
	}
	if in.AppID, err = ValidateAppID(in.AppID); err != nil {
		return CreateQuestionInput{}, err
	}
	if in.ID != "" {
		if in.ID, err = ValidateUUID("question ID", in.ID); err != nil {
			return CreateQuestionInput{}, err
		}
	}
	in.Question = strings.TrimSpace(in.Question)
	if in.Question == "" || !utf8.ValidString(in.Question) || strings.ContainsRune(in.Question, 0) || utf8.RuneCountInString(in.Question) > MaxQuestionLength {
		return CreateQuestionInput{}, fmt.Errorf("%w: question must be 1-%d characters", ErrInvalid, MaxQuestionLength)
	}
	if in.Language == "" {
		in.Language = "en"
	} else {
		if in.Language, err = ValidateLanguage(in.Language); err != nil {
			return CreateQuestionInput{}, err
		}
	}
	if len(in.Options) < MinOptions || len(in.Options) > MaxOptions {
		return CreateQuestionInput{}, fmt.Errorf("%w: options must have %d-%d choices", ErrInvalid, MinOptions, MaxOptions)
	}
	if in.MaxChoices == 0 {
		in.MaxChoices = 1
	}
	if in.MaxChoices < 1 || in.MaxChoices > len(in.Options) {
		return CreateQuestionInput{}, fmt.Errorf("%w: max_choices must be between 1 and %d", ErrInvalid, len(in.Options))
	}
	if in.IsActive == nil {
		in.IsActive = Bool(true)
	} else {
		in.IsActive = Bool(*in.IsActive)
	}
	if !in.LiveAt.IsZero() {
		in.LiveAt = in.LiveAt.UTC().Truncate(time.Microsecond)
	}
	if in.ClosesAt != nil {
		if in.ClosesAt.IsZero() {
			return CreateQuestionInput{}, fmt.Errorf("%w: closes_at must be nonzero when set", ErrInvalid)
		}
		closed := in.ClosesAt.UTC().Truncate(time.Microsecond)
		if !in.LiveAt.IsZero() && !closed.After(in.LiveAt) {
			return CreateQuestionInput{}, fmt.Errorf("%w: closes_at must be after live_at", ErrInvalid)
		}
		in.ClosesAt = &closed
	}
	if in.Subject, err = ValidateSubject(in.Subject); err != nil {
		return CreateQuestionInput{}, err
	}

	opts := make([]OptionInput, len(in.Options))
	seenIDs := make(map[string]struct{}, len(in.Options))
	for i, opt := range in.Options {
		if opt.ID != "" {
			opt.ID, err = ValidateUUID("option ID", opt.ID)
			if err != nil {
				return CreateQuestionInput{}, err
			}
			if _, dup := seenIDs[opt.ID]; dup {
				return CreateQuestionInput{}, fmt.Errorf("%w: duplicate option ID %q", ErrInvalid, opt.ID)
			}
			seenIDs[opt.ID] = struct{}{}
		}
		opt.Label = strings.TrimSpace(opt.Label)
		if opt.Label == "" || !utf8.ValidString(opt.Label) || strings.ContainsRune(opt.Label, 0) || utf8.RuneCountInString(opt.Label) > MaxOptionLabelLength {
			return CreateQuestionInput{}, fmt.Errorf("%w: option %d label must be 1-%d characters", ErrInvalid, i, MaxOptionLabelLength)
		}
		opt.ImageKey = strings.TrimSpace(opt.ImageKey)
		if opt.ImageKey != "" && (len(opt.ImageKey) > MaxImageKeyBytes || !utf8.ValidString(opt.ImageKey) || strings.ContainsRune(opt.ImageKey, 0)) {
			return CreateQuestionInput{}, fmt.Errorf("%w: option %d image_key exceeds %d bytes or is invalid UTF-8", ErrInvalid, i, MaxImageKeyBytes)
		}
		opts[i] = opt
	}
	in.Options = opts
	return in, nil
}

// ValidateUpdateQuestion checks in and returns its canonical copy.
func ValidateUpdateQuestion(in UpdateQuestionInput) (UpdateQuestionInput, error) {
	var err error
	if in.Scope, err = ValidateScope(in.Scope); err != nil {
		return UpdateQuestionInput{}, err
	}
	if in.AppID, err = ValidateAppID(in.AppID); err != nil {
		return UpdateQuestionInput{}, err
	}
	if in.QuestionID, err = ValidateUUID("question_id", in.QuestionID); err != nil {
		return UpdateQuestionInput{}, err
	}
	if in.Question == nil && in.Language == nil && in.MaxChoices == nil &&
		in.AllowVoteChange == nil && !in.ClosesAt.Set && in.Options == nil {
		return UpdateQuestionInput{}, fmt.Errorf("%w: at least one field must be provided", ErrInvalid)
	}
	if in.Question != nil {
		q := strings.TrimSpace(*in.Question)
		if q == "" || !utf8.ValidString(q) || strings.ContainsRune(q, 0) || utf8.RuneCountInString(q) > MaxQuestionLength {
			return UpdateQuestionInput{}, fmt.Errorf("%w: question must be 1-%d characters", ErrInvalid, MaxQuestionLength)
		}
		in.Question = &q
	}
	if in.Language != nil {
		lang, lerr := ValidateLanguage(*in.Language)
		if lerr != nil || lang == "" {
			if lerr != nil {
				return UpdateQuestionInput{}, lerr
			}
			return UpdateQuestionInput{}, fmt.Errorf("%w: language must be non-empty", ErrInvalid)
		}
		in.Language = &lang
	}
	if in.AllowVoteChange != nil {
		in.AllowVoteChange = Bool(*in.AllowVoteChange)
	}
	if in.ClosesAt.Set && in.ClosesAt.Value != nil {
		if in.ClosesAt.Value.IsZero() {
			return UpdateQuestionInput{}, fmt.Errorf("%w: closes_at must be nonzero when set", ErrInvalid)
		}
		c := in.ClosesAt.Value.UTC().Truncate(time.Microsecond)
		in.ClosesAt = TimeValue(&c)
	}
	if in.Options != nil {
		if len(in.Options) < MinOptions || len(in.Options) > MaxOptions {
			return UpdateQuestionInput{}, fmt.Errorf("%w: options must have %d-%d choices", ErrInvalid, MinOptions, MaxOptions)
		}
		opts := make([]OptionInput, len(in.Options))
		seenIDs := make(map[string]struct{}, len(in.Options))
		for i, opt := range in.Options {
			if opt.ID != "" {
				opt.ID, err = ValidateUUID("option ID", opt.ID)
				if err != nil {
					return UpdateQuestionInput{}, err
				}
				if _, dup := seenIDs[opt.ID]; dup {
					return UpdateQuestionInput{}, fmt.Errorf("%w: duplicate option ID %q", ErrInvalid, opt.ID)
				}
				seenIDs[opt.ID] = struct{}{}
			}
			opt.Label = strings.TrimSpace(opt.Label)
			if opt.Label == "" || !utf8.ValidString(opt.Label) || strings.ContainsRune(opt.Label, 0) || utf8.RuneCountInString(opt.Label) > MaxOptionLabelLength {
				return UpdateQuestionInput{}, fmt.Errorf("%w: option %d label must be 1-%d characters", ErrInvalid, i, MaxOptionLabelLength)
			}
			opt.ImageKey = strings.TrimSpace(opt.ImageKey)
			if opt.ImageKey != "" && (len(opt.ImageKey) > MaxImageKeyBytes || !utf8.ValidString(opt.ImageKey) || strings.ContainsRune(opt.ImageKey, 0)) {
				return UpdateQuestionInput{}, fmt.Errorf("%w: option %d image_key exceeds %d bytes or is invalid UTF-8", ErrInvalid, i, MaxImageKeyBytes)
			}
			opts[i] = opt
		}
		in.Options = opts
	}
	if in.MaxChoices != nil {
		mc := *in.MaxChoices
		if mc < 1 {
			return UpdateQuestionInput{}, fmt.Errorf("%w: max_choices must be at least 1", ErrInvalid)
		}
		if in.Options != nil && mc > len(in.Options) {
			return UpdateQuestionInput{}, fmt.Errorf("%w: max_choices must be between 1 and %d", ErrInvalid, len(in.Options))
		}
		in.MaxChoices = &mc
	}
	return in, nil
}

// ValidateVote checks in, deduplicates OptionIDs preserving order, validates
// actor identity (UserID XOR VisitorToken), and hashes VisitorToken server-side.
func ValidateVote(in VoteInput) (ValidatedVote, error) {
	scope, err := ValidateScope(in.Scope)
	if err != nil {
		return ValidatedVote{}, err
	}
	appID, err := ValidateAppID(in.AppID)
	if err != nil {
		return ValidatedVote{}, err
	}
	qid, err := ValidateUUID("question_id", in.QuestionID)
	if err != nil {
		return ValidatedVote{}, err
	}
	if len(in.OptionIDs) == 0 {
		return ValidatedVote{}, fmt.Errorf("%w: option_ids must be non-empty", ErrInvalid)
	}
	if len(in.OptionIDs) > MaxVoteOptionsInput {
		return ValidatedVote{}, fmt.Errorf("%w: too many option_ids entries", ErrTooManyChoices)
	}

	dedup := make([]string, 0, len(in.OptionIDs))
	seen := make(map[string]struct{}, len(in.OptionIDs))
	for _, raw := range in.OptionIDs {
		oid, err := ValidateUUID("option_id", raw)
		if err != nil {
			return ValidatedVote{}, err
		}
		if _, ok := seen[oid]; ok {
			continue
		}
		seen[oid] = struct{}{}
		dedup = append(dedup, oid)
	}

	uidRaw := strings.TrimSpace(in.UserID)
	tokRaw := strings.TrimSpace(in.AnonymousID)
	if uidRaw != "" && tokRaw != "" {
		return ValidatedVote{}, fmt.Errorf("%w: vote must specify either user_id or anonymous_id, not both", ErrInvalid)
	}
	if uidRaw == "" && tokRaw == "" {
		return ValidatedVote{}, fmt.Errorf("%w: vote requires authenticated user_id or anonymous_id", ErrInvalid)
	}

	var userID string
	var visitorHash []byte
	if uidRaw != "" {
		userID, err = ValidateUserID(uidRaw)
		if err != nil {
			return ValidatedVote{}, err
		}
	} else {
		tok, err := ValidateVisitorToken(tokRaw)
		if err != nil {
			return ValidatedVote{}, err
		}
		visitorHash = HashVisitor(scope, tok)
	}

	return ValidatedVote{
		Scope:       scope,
		AppID:       appID,
		QuestionID:  qid,
		OptionIDs:   dedup,
		UserID:      userID,
		VisitorHash: visitorHash,
	}, nil
}
