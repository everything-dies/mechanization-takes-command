package factory

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/dunglas/httpsfv"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/yaronf/httpsign"
)

type partnerSignatureStore interface {
	ClaimPartnerSignature(context.Context, string, []byte, time.Time) (bool, error)
}

var errPartnerSignature = Status{http.StatusUnauthorized, "missing or invalid signature"}

func (runtime *Runtime) identifyPartner(writer http.ResponseWriter, request *http.Request, maxSkew time.Duration, maxBytes int64) (platform.Identity, error) {
	return runtime.identifyPartnerWithContext(request.Context(), writer, request, maxSkew, maxBytes)
}

func (runtime *Runtime) identifyPartnerWithContext(ctx context.Context, writer http.ResponseWriter, request *http.Request, maxSkew time.Duration, maxBytes int64) (platform.Identity, error) {
	store, ok := runtime.Deps.Store.(partnerSignatureStore)
	if !ok || runtime.Deps.Partners == nil || maxSkew <= 0 {
		return platform.Identity{}, errPartnerSignature
	}
	signatures, err := httpsfv.UnmarshalDictionary(request.Header.Values("Signature"))
	if err != nil || len(signatures.Names()) == 0 || len(request.Header.Values("Idempotency-Key")) > 1 {
		return platform.Identity{}, errPartnerSignature
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	var body io.ReadCloser = http.NoBody
	if request.Body != nil {
		body = http.MaxBytesReader(writer, request.Body, maxBytes)
	}
	if err := httpsign.ValidateContentDigestHeader(request.Header.Values("Content-Digest"), &body, []string{"sha-256", "sha-512"}); err != nil {
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) {
			return platform.Identity{}, Status{http.StatusRequestEntityTooLarge, "the body exceeds its size limit"}
		}
		return platform.Identity{}, errPartnerSignature
	}

	// Signature coverage is over the headers. The digest already verified the buffered body.
	signed := *request
	signed.Body, signed.Trailer = nil, nil
	fields := httpsign.Headers("@method", "@path", "@query", "content-digest")
	if len(request.Header.Values("Idempotency-Key")) != 0 {
		fields.AddHeader("idempotency-key")
	}
	for _, label := range signatures.Names() {
		member, _ := signatures.Get(label)
		item, _ := member.(httpsfv.Item)
		signature, ok := item.Value.([]byte)
		if !ok {
			continue
		}
		partner, expiresAt := runtime.verifyPartnerMember(ctx, &signed, label, maxSkew, fields)
		if partner.ID == "" {
			continue
		}
		claimed, err := store.ClaimPartnerSignature(ctx, partner.ID, signature, expiresAt)
		if err != nil || !claimed {
			return platform.Identity{}, errPartnerSignature
		}
		request.Body = body
		return platform.Identity{
			UserID: "partner:" + partner.ID, Partner: partner.ID, APIKey: partner.ID,
			Tenant: partner.Tenant, Roles: []string{"partner"}, Grants: partner.Grants,
		}, nil
	}
	return platform.Identity{}, errPartnerSignature
}

func (runtime *Runtime) verifyPartnerMember(ctx context.Context, request *http.Request, label string, maxSkew time.Duration, fields httpsign.Fields) (platform.PartnerCredentials, time.Time) {
	details, err := httpsign.RequestDetails(label, request)
	if err != nil || details.KeyID == nil || *details.KeyID == "" || details.Created == nil {
		return platform.PartnerCredentials{}, time.Time{}
	}
	partner, found, err := runtime.Deps.Partners.Lookup(ctx, *details.KeyID)
	if err != nil || !found || !partner.Active || partner.ID != *details.KeyID {
		return platform.PartnerCredentials{}, time.Time{}
	}
	config := httpsign.NewVerifyConfig().SetKeyID(partner.ID).SetNotOlderThan(maxSkew).SetNotNewerThan(maxSkew)
	for _, secret := range partner.Secrets {
		verifier, err := httpsign.NewHMACSHA256Verifier([]byte(secret), config, fields)
		if err == nil && httpsign.VerifyRequest(label, *verifier, request) == nil {
			return partner, details.Created.Add(maxSkew)
		}
	}
	return platform.PartnerCredentials{}, time.Time{}
}
