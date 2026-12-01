package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/antigravity"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/home"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestAntigravityTokenExchangeExplicitTerminalAndRetryHint(t *testing.T) {
	err := newAntigravityOAuthStatusErr(http.StatusBadRequest, nil, []byte(`{"error":"invalid_grant","error_subtype":"invalid_rapt"}`), "")
	if cause, ok := errors.AsType[antigravity.TerminalOAuthGrantError](err); err.StatusCode() != http.StatusUnauthorized || !ok || cause != "invalid_rapt" {
		t.Fatal("token exchange did not preserve explicit terminal grant denial")
	}
	generic := newAntigravityOAuthStatusErr(http.StatusBadRequest, nil, []byte(`{"error":"invalid_grant","error_description":"Bad Request"}`), "")
	if _, ok := errors.AsType[antigravity.TerminalOAuthGrantError](generic); generic.StatusCode() != http.StatusBadRequest || ok {
		t.Fatal("ambiguous bad request was made terminal")
	}
	h := make(http.Header)
	h.Set("Retry-After-Ms", "1250")
	h.Set("Retry-After", "10")
	limited := newAntigravityOAuthStatusErr(http.StatusTooManyRequests, h, []byte(`{"error":"rate_limit_exceeded"}`), "")
	if delay := limited.RetryAfter(); delay == nil || *delay != 1250*time.Millisecond {
		t.Fatal("OAuth rate limit did not preserve the millisecond retry hint")
	}
}

func TestAntigravityRejectedGrantBlocksAutomaticRefreshButAllowsExplicitRefresh(t *testing.T) {
	calls := 0
	rt := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"access_token":"new-mock-token","expires_in":3600}`))}, nil
	})
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", http.RoundTripper(rt))
	auth := &cliproxyauth.Auth{ID: t.Name(), Provider: "antigravity", RequiresSignIn: true, RejectedRefreshToken: "mock-refresh-token", Metadata: map[string]any{"refresh_token": "mock-refresh-token"}}
	e := NewAntigravityExecutor(&config.Config{})
	if _, err := e.refreshTokenWithOptions(ctx, auth, ctx, false); err == nil || calls != 0 {
		t.Fatal("automatic refresh used a previously rejected grant")
	}
	if _, err := e.refreshTokenWithOptions(cliproxyauth.WithForceRefresh(ctx), auth, ctx, false); err != nil || calls != 1 {
		t.Fatalf("explicit refresh did not reach the provider once: %v", err)
	}
}

func TestAntigravityAICodeRejectedGrantPreservesValidBroadToken(t *testing.T) {
	t.Setenv("USE_AICODE", "")
	t.Setenv("AICODE_ENDPOINT_URL", "")
	cliproxyauth.SetDeleteUnauthorizedAuth(true)
	t.Cleanup(func() { cliproxyauth.SetDeleteUnauthorizedAuth(false) })

	const model = "gemini-2.5-flash"
	ctx := t.Context()
	cfg := &config.Config{
		Antigravity: config.AntigravityConfig{AICodeEndpointMode: config.AntigravityAICodeEndpointModeV1Alpha},
	}
	manager := cliproxyauth.NewManager(nil, &cliproxyauth.FillFirstSelector{}, nil)
	manager.SetConfig(cfg)
	manager.RegisterExecutor(NewAntigravityExecutor(cfg))
	manager.SetRoundTripperProvider(antigravityTestTransportProvider{roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		t.Fatalf("rejected grant triggered an upstream call to %s", req.URL)
		return nil, nil
	})})
	auth := newAntigravity401TestAuth(t.Name(), "https://fallback.invalid", "valid-broad-token", "rejected-grant")
	auth.RequiresSignIn = true
	auth.RejectedRefreshToken = "rejected-grant"
	if _, errRegister := manager.Register(ctx, auth); errRegister != nil {
		t.Fatalf("register credential: %v", errRegister)
	}
	models := registry.GetGlobalRegistry()
	models.RegisterClient(auth.ID, "antigravity", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { models.UnregisterClient(auth.ID) })

	_, errExec := manager.Execute(ctx, []string{"antigravity"}, cliproxyexecutor.Request{
		Model:   model,
		Payload: []byte(`{"request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatAntigravity})
	if antigravityStatusCodeFromError(errExec) != http.StatusUnauthorized {
		t.Fatalf("Execute() error = %v, want rejected-grant 401", errExec)
	}
	stored, ok := manager.GetByID(auth.ID)
	if !ok || !stored.HasValidAccessToken(time.Now()) || stored.RejectedRefreshToken != auth.RejectedRefreshToken {
		t.Fatal("rejected AICode grant invalidated the usable broad token")
	}
}

func TestAntigravityHomeShortLivedTokenIsNotCached(t *testing.T) {
	now := time.Unix(1800000000, 0)
	oldClock := antigravityNow
	oldFetcher := antigravityHomeAICodeForceRefreshFetcher
	t.Cleanup(func() { antigravityNow = oldClock; antigravityHomeAICodeForceRefreshFetcher = oldFetcher })
	antigravityNow = func() time.Time { return now }
	calls := 0
	antigravityHomeAICodeForceRefreshFetcher = func(_ context.Context, _, _, _, _ string) (string, int, error) {
		calls++
		return "mock-downscoped-token", 60, nil
	}
	auth := &cliproxyauth.Auth{ID: t.Name(), Index: "testing-home-index", Provider: "antigravity", Metadata: map[string]any{"access_token": "mock-access-token"}}
	e := NewAntigravityExecutor(&config.Config{})
	key := antigravityAICodeCacheKey(auth)
	t.Cleanup(func() { deleteAICodeCachedToken(key) })
	for range 2 {
		if _, err := e.ensureAICodeAccessToken(t.Context(), auth); err != nil {
			t.Fatalf("temporary token failed: %v", err)
		}
	}
	if _, exists := aicodeAccessTokenCache.Get(key); exists || calls != 2 {
		t.Fatal("short-lived Home token was retained in cache")
	}
	antigravityHomeAICodeForceRefreshFetcher = func(_ context.Context, _, _, _, _ string) (string, int, error) {
		return "", 0, home.ErrAntigravityAICodeScopeInsufficient
	}
	if _, err := e.ensureAICodeAccessToken(t.Context(), auth); !errors.Is(err, errAICodeScopeMissing) {
		t.Fatalf("scope error = %v, want missing scope", err)
	}
}
