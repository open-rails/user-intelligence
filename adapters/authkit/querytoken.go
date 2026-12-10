package authkit

import (
	"context"
	"errors"

	"github.com/open-rails/authkit/keys"
	"github.com/open-rails/user-intelligence/querytoken"
)

type sourceKeyProvider struct {
	src keys.Source
}

func (p sourceKeyProvider) SigningKeys() []querytoken.AsymmetricKey {
	signers := p.src.Signers()
	out := make([]querytoken.AsymmetricKey, 0, len(signers))
	for _, s := range signers {
		if s != nil {
			out = append(out, s)
		}
	}
	return out
}

type sourcePublicKeyProvider struct {
	src keys.Source
}

func (p sourcePublicKeyProvider) PublicKeys(_ context.Context) ([]querytoken.PublicKey, error) {
	vkeys := keys.VerificationKeys(p.src)
	out := make([]querytoken.PublicKey, 0, len(vkeys))
	for kid, pk := range vkeys {
		out = append(out, querytoken.PublicKey{
			KID:       kid,
			Algorithm: pk.Alg,
			Key:       pk.Key,
		})
	}
	return out, nil
}

// NewQueryTokenSigner builds an asymmetric querytoken.AsymmetricSigner backed
// by AuthKit's live keys.Source (ML-DSA-65 by default, automatic rotation).
func NewQueryTokenSigner(scope, issuer string, src keys.Source) (*querytoken.AsymmetricSigner, error) {
	if src == nil {
		return nil, errors.New("authkit: keys.Source is required")
	}
	return querytoken.NewAsymmetricSigner(scope, issuer, sourceKeyProvider{src: src})
}

// NewQueryTokenVerifier builds a querytoken.Verifier backed by AuthKit's live
// keys.Source for embedded hosts (zero shared secrets, automatic rotation).
func NewQueryTokenVerifier(scope, issuer string, src keys.Source) (*querytoken.Verifier, error) {
	if src == nil {
		return nil, errors.New("authkit: keys.Source is required")
	}
	return querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
		Issuers: []querytoken.IssuerConfig{{
			Scope:    scope,
			Issuer:   issuer,
			Provider: sourcePublicKeyProvider{src: src},
		}},
	})
}
