package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/ingest/openrails"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/webhook"
)

// OpenRailsWebhookConfig binds one or more OpenRails Standard Webhooks signing
// secrets ("whsec_<base64(24-64 bytes)>") to a fixed User Intelligence tenant
// scope. The verified secret determines the target scope; payload scope fields
// are never trusted.
type OpenRailsWebhookConfig struct {
	Scope   string   `json:"scope"`
	Secret  string   `json:"secret,omitempty"`
	Secrets []string `json:"secrets,omitempty"`
}

// AuthKitWebhookConfig binds one or more AuthKit Standard Webhooks signing
// secrets ("whsec_<base64(24-64 bytes)>") to a fixed User Intelligence tenant
// scope. The verified secret determines the target scope; payload scope fields
// are never trusted.
type AuthKitWebhookConfig struct {
	Scope   string   `json:"scope"`
	Secret  string   `json:"secret,omitempty"`
	Secrets []string `json:"secrets,omitempty"`
}

type compiledWebhookScope struct {
	scope string
	keys  [][]byte
}

func compileOpenRailsWebhooks(cfgs []OpenRailsWebhookConfig) ([]compiledWebhookScope, error) {
	if len(cfgs) == 0 {
		return nil, nil
	}
	raw := make([]webhookScopeSpec, len(cfgs))
	for i, c := range cfgs {
		raw[i] = webhookScopeSpec{scope: c.Scope, secret: c.Secret, secrets: c.Secrets}
	}
	return compileWebhookScopes("openrails", raw)
}

func compileAuthKitWebhooks(cfgs []AuthKitWebhookConfig) ([]compiledWebhookScope, error) {
	if len(cfgs) == 0 {
		return nil, nil
	}
	raw := make([]webhookScopeSpec, len(cfgs))
	for i, c := range cfgs {
		raw[i] = webhookScopeSpec{scope: c.Scope, secret: c.Secret, secrets: c.Secrets}
	}
	return compileWebhookScopes("authkit", raw)
}

type webhookScopeSpec struct {
	scope   string
	secret  string
	secrets []string
}

func compileWebhookScopes(kind string, specs []webhookScopeSpec) ([]compiledWebhookScope, error) {
	out := make([]compiledWebhookScope, 0, len(specs))
	seenKeys := make(map[string]string)

	for i, spec := range specs {
		scope := strings.TrimSpace(spec.scope)
		if scope == "" || len(scope) > 512 || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
			return nil, fmt.Errorf("server: %s webhook %d has invalid scope", kind, i)
		}
		var all []string
		if s := strings.TrimSpace(spec.secret); s != "" {
			all = append(all, s)
		}
		for _, s := range spec.secrets {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				all = append(all, trimmed)
			}
		}
		if len(all) == 0 {
			return nil, fmt.Errorf("server: %s webhook %d for scope %q requires at least one signing secret", kind, i, scope)
		}
		keys := make([][]byte, 0, len(all))
		for _, secret := range all {
			keyBytes, err := webhook.ParseStandardSecret(secret)
			if err != nil {
				return nil, fmt.Errorf("server: %s webhook %d for scope %q: %w", kind, i, scope, err)
			}
			keyStr := string(keyBytes)
			if prevScope, exists := seenKeys[keyStr]; exists && prevScope != scope {
				return nil, fmt.Errorf("server: %s webhook signing secret cannot be bound to multiple scopes (%q and %q)", kind, prevScope, scope)
			}
			seenKeys[keyStr] = scope
			keys = append(keys, keyBytes)
		}
		out = append(out, compiledWebhookScope{
			scope: scope,
			keys:  keys,
		})
	}
	return out, nil
}

// verifyWebhookScope verifies Standard Webhooks headers and HMAC-SHA256
// signatures across all configured scopes without early-exiting on secret
// mismatch, returning the scope cryptographically bound to the matching secret.
func verifyWebhookScope(header http.Header, body []byte, scopes []compiledWebhookScope, now time.Time, maxSkew time.Duration) (string, error) {
	var (
		matched      bool
		matchedScope string
		staleErr     error
	)
	for _, entry := range scopes {
		err := webhook.VerifyStandardKeys(header, body, entry.keys, now, maxSkew)
		if err == nil {
			matched = true
			matchedScope = entry.scope
		} else if errors.Is(err, webhook.ErrStaleTimestamp) {
			staleErr = err
		}
	}
	if matched {
		return matchedScope, nil
	}
	if staleErr != nil {
		return "", staleErr
	}
	return "", webhook.ErrInvalidSignature
}

// serverOpenRailsSink adapts Server's Profiles and Behavior stores to
// openrails.Sink while strictly enforcing the verified webhook scope.
type serverOpenRailsSink struct {
	scope    string
	profiles ProfileStore
	behavior BehaviorStore
}

func (s *serverOpenRailsSink) RecordEvents(ctx context.Context, events ...behavior.EventInput) (client.EventBatchResult, error) {
	if len(events) == 0 {
		return client.EventBatchResult{Rejected: []client.BatchRejection{}, Events: []behavior.Event{}}, nil
	}
	scoped := make([]behavior.EventInput, len(events))
	for i, ev := range events {
		ev.Scope = s.scope
		scoped[i] = ev
	}
	stored, err := s.behavior.RecordBatch(ctx, scoped)
	if err != nil {
		return client.EventBatchResult{Rejected: []client.BatchRejection{}, Events: []behavior.Event{}}, err
	}
	if stored == nil {
		stored = []behavior.Event{}
	}
	return client.EventBatchResult{
		Accepted: len(stored),
		Rejected: []client.BatchRejection{},
		Events:   stored,
	}, nil
}

func (s *serverOpenRailsSink) UpsertProfile(ctx context.Context, p client.ProfileUpsert) (profiles.Profile, error) {
	if upserter, ok := s.profiles.(ProfileUpserter); ok {
		traits := p.Traits
		if traits == nil && p.Billing == nil && p.Consent == nil {
			traits = map[string]any{}
		}
		return upserter.Upsert(ctx, s.scope, p.UserID, profiles.UpsertInput{
			Traits:  traits,
			Billing: p.Billing,
			Consent: p.Consent,
		})
	}
	var (
		out profiles.Profile
		err error
	)
	if p.Traits != nil || (p.Billing == nil && p.Consent == nil) {
		out, err = s.profiles.UpsertTraits(ctx, s.scope, p.UserID, p.Traits)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if p.Billing != nil {
		out, err = s.profiles.UpdateBilling(ctx, s.scope, p.UserID, *p.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if p.Consent != nil {
		out, err = s.profiles.SetConsent(ctx, s.scope, p.UserID, *p.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	return out, nil
}

// handleOpenRailsWebhook serves POST /v1/webhooks/openrails.
func (s *Server) handleOpenRailsWebhook(w http.ResponseWriter, r *http.Request) {
	if len(s.openrailsWebhooks) == 0 {
		replyError(w, http.StatusServiceUnavailable, CodeNotConfigured, "openrails webhooks are not configured")
		return
	}
	if s.behavior == nil || s.profiles == nil {
		replyError(w, http.StatusServiceUnavailable, CodeNotConfigured, "profiles and behavior subsystems are not configured")
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	boundScope, err := verifyWebhookScope(r.Header, raw, s.openrailsWebhooks, s.now(), s.webhookMaxSkew)
	if err != nil {
		replyError(w, http.StatusUnauthorized, CodeUnauthenticated, err.Error())
		return
	}
	w.Header().Set(HeaderBoundScope, boundScope)

	var evt openrails.Event
	if err := json.Unmarshal(raw, &evt); err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON webhook payload")
		return
	}

	sink := &serverOpenRailsSink{
		scope:    boundScope,
		profiles: s.profiles,
		behavior: s.behavior,
	}
	res, err := openrails.IngestEvent(r.Context(), sink, evt)
	if err != nil {
		if errors.Is(err, openrails.ErrInvalidEvent) || errors.Is(err, openrails.ErrMissingUserID) {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		s.internal(w, r, "openrails_webhook", err)
		return
	}
	if res.Ignored {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"ignored": true,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"event_kind":        res.EventKind,
		"user_id":           res.UserID,
		"behavior_recorded": res.BehaviorRecorded,
		"profile_updated":   res.ProfileUpdated,
	})
}

// authkitWebhookPayload decodes AuthKit account webhook payloads in both flat
// (iam.Event + optional profile fields) and nested (data / user) shapes.
type authkitWebhookPayload struct {
	ID                string             `json:"id,omitempty"`
	Type              string             `json:"type,omitempty"`
	Event             string             `json:"event,omitempty"`
	UserID            string             `json:"user_id,omitempty"`
	SubjectID         string             `json:"subject_id,omitempty"`
	OccurredAt        time.Time          `json:"occurred_at,omitempty"`
	CreatedAt         *time.Time         `json:"created_at,omitempty"`
	Current           string             `json:"current,omitempty"`
	Agreement         string             `json:"agreement,omitempty"`
	Username          *string            `json:"username,omitempty"`
	Locale            *string            `json:"locale,omitempty"`
	PreferredLanguage *string            `json:"preferred_language,omitempty"`
	EmailVerified     *bool              `json:"email_verified,omitempty"`
	PhoneVerified     *bool              `json:"phone_verified,omitempty"`
	HasEmail          *bool              `json:"has_email,omitempty"`
	HasPhone          *bool              `json:"has_phone,omitempty"`
	Status            *string            `json:"status,omitempty"`
	AccountStatus     *string            `json:"account_status,omitempty"`
	MFARequired       *bool              `json:"mfa_required,omitempty"`
	Email             *string            `json:"email,omitempty"`
	Phone             *string            `json:"phone,omitempty"`
	Data              *authkitNestedData `json:"data,omitempty"`
	User              *authkitNestedData `json:"user,omitempty"`
}

type authkitNestedData struct {
	ID                string     `json:"id,omitempty"`
	UserID            string     `json:"user_id,omitempty"`
	CreatedAt         *time.Time `json:"created_at,omitempty"`
	Current           string     `json:"current,omitempty"`
	Agreement         string     `json:"agreement,omitempty"`
	Username          *string    `json:"username,omitempty"`
	Locale            *string    `json:"locale,omitempty"`
	PreferredLanguage *string    `json:"preferred_language,omitempty"`
	EmailVerified     *bool      `json:"email_verified,omitempty"`
	PhoneVerified     *bool      `json:"phone_verified,omitempty"`
	HasEmail          *bool      `json:"has_email,omitempty"`
	HasPhone          *bool      `json:"has_phone,omitempty"`
	Status            *string    `json:"status,omitempty"`
	AccountStatus     *string    `json:"account_status,omitempty"`
	MFARequired       *bool      `json:"mfa_required,omitempty"`
	Email             *string    `json:"email,omitempty"`
	Phone             *string    `json:"phone,omitempty"`
}

func (p *authkitWebhookPayload) mergeNested(n *authkitNestedData) {
	if n == nil {
		return
	}
	if strings.TrimSpace(p.UserID) == "" {
		if u := strings.TrimSpace(n.UserID); u != "" {
			p.UserID = u
		} else if u := strings.TrimSpace(n.ID); u != "" {
			p.UserID = u
		}
	}
	if p.CreatedAt == nil && n.CreatedAt != nil {
		p.CreatedAt = n.CreatedAt
	}
	if strings.TrimSpace(p.Current) == "" {
		p.Current = n.Current
	}
	if strings.TrimSpace(p.Agreement) == "" {
		p.Agreement = n.Agreement
	}
	if p.Username == nil {
		p.Username = n.Username
	}
	if p.Locale == nil {
		p.Locale = n.Locale
	}
	if p.PreferredLanguage == nil {
		p.PreferredLanguage = n.PreferredLanguage
	}
	if p.EmailVerified == nil {
		p.EmailVerified = n.EmailVerified
	}
	if p.PhoneVerified == nil {
		p.PhoneVerified = n.PhoneVerified
	}
	if p.HasEmail == nil {
		p.HasEmail = n.HasEmail
	}
	if p.HasPhone == nil {
		p.HasPhone = n.HasPhone
	}
	if p.Status == nil {
		p.Status = n.Status
	}
	if p.AccountStatus == nil {
		p.AccountStatus = n.AccountStatus
	}
	if p.MFARequired == nil {
		p.MFARequired = n.MFARequired
	}
	if p.Email == nil {
		p.Email = n.Email
	}
	if p.Phone == nil {
		p.Phone = n.Phone
	}
}

// handleAuthKitWebhook serves POST /v1/webhooks/authkit.
func (s *Server) handleAuthKitWebhook(w http.ResponseWriter, r *http.Request) {
	if len(s.authkitWebhooks) == 0 {
		replyError(w, http.StatusServiceUnavailable, CodeNotConfigured, "authkit webhooks are not configured")
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	boundScope, err := verifyWebhookScope(r.Header, raw, s.authkitWebhooks, s.now(), s.webhookMaxSkew)
	if err != nil {
		replyError(w, http.StatusUnauthorized, CodeUnauthenticated, err.Error())
		return
	}
	w.Header().Set(HeaderBoundScope, boundScope)

	var payload authkitWebhookPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON webhook payload")
		return
	}
	payload.mergeNested(payload.User)
	payload.mergeNested(payload.Data)

	eventType := strings.ToLower(strings.TrimSpace(payload.Type))
	if eventType == "" {
		eventType = strings.ToLower(strings.TrimSpace(payload.Event))
	}

	rawUserID := strings.TrimSpace(payload.UserID)
	if rawUserID == "" {
		rawUserID = strings.TrimSpace(payload.SubjectID)
	}

	switch eventType {
	case "user.purged", "user.deleted", "account.purged", "account.deleted":
		userID, err := profiles.ValidateUserID(rawUserID)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		var email, phone string
		if payload.Email != nil {
			email = strings.TrimSpace(*payload.Email)
		}
		if payload.Phone != nil {
			phone = strings.TrimSpace(*payload.Phone)
		}
		if err := s.eraseUser(r.Context(), boundScope, userID, email, phone, ""); err != nil {
			s.internal(w, r, "authkit_webhook_erase", err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"action":  "erased",
			"user_id": userID,
		})
		return

	case "user.registered",
		"user.created",
		"user.updated",
		"user.profile_updated",
		"user.restored",
		"user.banned",
		"user.unbanned",
		"user.email_verified",
		"user.phone_verified",
		"user.email_changed",
		"user.phone_changed",
		"user.username_changed",
		"user.locale_changed",
		"user.agreement_accepted":
		if s.profiles == nil {
			replyError(w, http.StatusServiceUnavailable, CodeNotConfigured, "profiles subsystem is not configured")
			return
		}
		userID, err := profiles.ValidateUserID(rawUserID)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		traits := extractAuthKitTraits(eventType, payload)
		if len(traits) == 0 {
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":      true,
				"ignored": true,
			})
			return
		}
		if _, err := s.profiles.UpsertTraits(r.Context(), boundScope, userID, traits); err != nil {
			if errors.Is(err, profiles.ErrErased) {
				writeJSON(w, http.StatusOK, map[string]any{
					"ok":      true,
					"ignored": true,
				})
				return
			}
			s.failProfiles(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"action":  "profile_updated",
			"user_id": userID,
		})
		return

	default:
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"ignored": true,
		})
	}
}

// extractAuthKitTraits extracts strictly non-PII profile traits from an AuthKit
// account webhook payload. Raw email addresses and phone numbers are NEVER
// stored in traits (only boolean presence/verification flags).
func extractAuthKitTraits(eventType string, p authkitWebhookPayload) map[string]any {
	traits := map[string]any{}

	switch eventType {
	case "user.registered", "user.created":
		traits["account_status"] = "active"
		traits["banned"] = false
		traits["deleted"] = false
	case "user.banned":
		traits["account_status"] = "banned"
		traits["banned"] = true
	case "user.unbanned":
		traits["account_status"] = "active"
		traits["banned"] = false
	case "user.restored":
		traits["account_status"] = "active"
		traits["deleted"] = false
	case "user.email_verified":
		traits["email_verified"] = true
		traits["has_email"] = true
	case "user.phone_verified":
		traits["phone_verified"] = true
		traits["has_phone"] = true
	case "user.email_changed":
		has := strings.TrimSpace(p.Current) != ""
		traits["has_email"] = has
		if !has {
			traits["email_verified"] = false
		}
	case "user.phone_changed":
		has := strings.TrimSpace(p.Current) != ""
		traits["has_phone"] = has
		if !has {
			traits["phone_verified"] = false
		}
	case "user.username_changed":
		if u := strings.TrimSpace(p.Current); u != "" {
			traits["username"] = u
		} else {
			traits["username"] = nil
		}
	case "user.locale_changed":
		if loc := strings.TrimSpace(p.Current); loc != "" {
			traits["locale"] = loc
		} else {
			traits["locale"] = nil
		}
	case "user.agreement_accepted":
		if ag := strings.TrimSpace(p.Agreement); ag != "" {
			traits["last_agreement"] = ag
			if ver := strings.TrimSpace(p.Current); ver != "" {
				traits["last_agreement_version"] = ver
			}
		}
	}

	if p.AccountStatus != nil {
		if st := strings.TrimSpace(*p.AccountStatus); st != "" {
			traits["account_status"] = st
		}
	} else if p.Status != nil {
		if st := strings.TrimSpace(*p.Status); st != "" {
			traits["account_status"] = st
		}
	}

	if p.Username != nil {
		if u := strings.TrimSpace(*p.Username); u != "" {
			traits["username"] = u
		} else {
			traits["username"] = nil
		}
	}

	if p.Locale != nil {
		if loc := strings.TrimSpace(*p.Locale); loc != "" {
			traits["locale"] = loc
		} else {
			traits["locale"] = nil
		}
	} else if p.PreferredLanguage != nil {
		if loc := strings.TrimSpace(*p.PreferredLanguage); loc != "" {
			traits["locale"] = loc
		} else {
			traits["locale"] = nil
		}
	}

	if p.EmailVerified != nil {
		traits["email_verified"] = *p.EmailVerified
	}
	if p.PhoneVerified != nil {
		traits["phone_verified"] = *p.PhoneVerified
	}
	if p.HasEmail != nil {
		traits["has_email"] = *p.HasEmail
	} else if p.Email != nil {
		// Derive boolean presence only; never store the raw email address.
		traits["has_email"] = strings.TrimSpace(*p.Email) != ""
	}
	if p.HasPhone != nil {
		traits["has_phone"] = *p.HasPhone
	} else if p.Phone != nil {
		// Derive boolean presence only; never store the raw phone number.
		traits["has_phone"] = strings.TrimSpace(*p.Phone) != ""
	}
	if p.MFARequired != nil {
		traits["mfa_required"] = *p.MFARequired
	}
	if p.CreatedAt != nil && !p.CreatedAt.IsZero() {
		traits["created_at"] = p.CreatedAt.UTC().Format(time.RFC3339)
	}
	if !p.OccurredAt.IsZero() {
		traits["auth_updated_at"] = p.OccurredAt.UTC().Format(time.RFC3339)
	}

	return traits
}
