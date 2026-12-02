package databricks

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/databricks/databricks-sdk-go"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// scopedWorkspace is a workspace whose OAuth secret was generated with a set of scopes.
// Its token endpoint answers the way Databricks does: a request for a scope the secret
// does not have is refused as a whole, and a request with no scope is refused too.
type scopedWorkspace struct {
	server *httptest.Server
	// assigned holds the scopes of the secret. Nil means a secret with no scopes,
	// which has all-apis and can request any scope.
	assigned []string

	// failing holds scopes whose single-scope request fails with a 500, as a token
	// endpoint that is down for a moment answers.
	failing map[string]bool

	mu        sync.Mutex
	requested []string
	tokens    map[string][]string
}

func newScopedWorkspace(t *testing.T, assigned []string) *scopedWorkspace {
	t.Helper()
	w := &scopedWorkspace{assigned: assigned, tokens: map[string][]string{}}
	w.server = httptest.NewServer(http.HandlerFunc(w.serve))
	t.Cleanup(w.server.Close)
	return w
}

func (w *scopedWorkspace) serve(rw http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/oidc/.well-known/oauth-authorization-server":
		writeJson(rw, http.StatusOK, map[string]any{
			"authorization_endpoint": w.server.URL + "/oidc/v1/authorize",
			"token_endpoint":         w.server.URL + "/oidc/v1/token",
		})
	case r.URL.Path == "/oidc/v1/token":
		w.issueToken(rw, r)
	case strings.HasPrefix(r.URL.Path, "/api/"):
		token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		w.mu.Lock()
		scopes, known := w.tokens[token]
		w.mu.Unlock()
		if !known {
			writeJson(rw, http.StatusUnauthorized, map[string]any{"error_code": "401", "message": "Invalid Token"})
			return
		}
		if !slices.Contains(scopes, "all-apis") && !slices.Contains(scopes, "sql") {
			rw.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(rw, "Invalid scope, required scopes: sql")
			return
		}
		rw.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(rw, currentUserResponse)
	default:
		writeJson(rw, http.StatusNotFound, map[string]any{"error_code": "NOT_FOUND", "message": "no such path " + r.URL.Path})
	}
}

func (w *scopedWorkspace) issueToken(rw http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	scope := r.PostForm.Get("scope")
	w.mu.Lock()
	w.requested = append(w.requested, scope)
	w.mu.Unlock()
	clientId, clientSecret, ok := r.BasicAuth()
	if !ok || clientId != fakeClientId || clientSecret != fakeClientSecret {
		writeJson(rw, http.StatusUnauthorized, map[string]any{"error": "invalid_client"})
		return
	}
	if scope == "" {
		writeJson(rw, http.StatusBadRequest, map[string]any{
			"error": "invalid_scope", "error_description": "Request must specify at least one valid scope",
		})
		return
	}
	requested := strings.Fields(scope)
	w.mu.Lock()
	failing := len(requested) == 1 && w.failing[requested[0]]
	w.mu.Unlock()
	if failing {
		writeJson(rw, http.StatusInternalServerError, map[string]any{"error": "server_error"})
		return
	}
	var missing []string
	for _, s := range requested {
		if !slices.Contains(knownTestScopes, s) {
			writeJson(rw, http.StatusBadRequest, map[string]any{"error": "invalid_scope", "error_description": "Invalid scope: " + s})
			return
		}
		if w.assigned != nil && !slices.Contains(w.assigned, s) {
			missing = append(missing, s)
		}
	}
	if len(missing) > 0 {
		writeJson(rw, http.StatusBadRequest, map[string]any{
			"error":             "access_denied",
			"error_description": fmt.Sprintf("Scopes '%s' are not assigned to the client %s", strings.Join(missing, ","), clientId),
		})
		return
	}
	w.mu.Lock()
	token := fmt.Sprintf("token-%d", len(w.tokens)+1)
	w.tokens[token] = requested
	w.mu.Unlock()
	writeJson(rw, http.StatusOK, map[string]any{
		"access_token": token, "token_type": "Bearer", "expires_in": 3600, "scope": scope,
	})
}

// knownTestScopes are the scope names the workspace knows. It refuses any other name.
var knownTestScopes = []string{"all-apis", "clusters", "sql", "unity-catalog", "jobs", "workspace", "dashboards", "apps", "tags", "scim"}

func (w *scopedWorkspace) requestedScopes() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.requested...)
}

func (w *scopedWorkspace) workspaceClient(t *testing.T) *databricks.WorkspaceClient {
	t.Helper()
	client, err := NewWorkspaceClient(&databricks.Config{
		Host:         w.server.URL,
		ClientID:     fakeClientId,
		ClientSecret: fakeClientSecret,
	})
	require.NoError(t, err)
	return client
}

// TestM2mWithScopedSecret is the failure a customer reported: the service principal's
// secret was generated with a set of scopes, the client asked for all-apis, and the
// workspace refused the token, so nothing worked.
func TestM2mWithScopedSecret(t *testing.T) {
	ws := newScopedWorkspace(t, []string{"sql", "unity-catalog", "jobs"})
	client := ws.workspaceClient(t)

	_, err := client.CurrentUser.Me(context.Background())
	require.NoError(t, err)
	require.Equal(t, "sql unity-catalog jobs", ws.requestedScopes()[len(ws.requestedScopes())-1])
}

// TestM2mWithUnscopedSecret pins that a secret with no scopes is asked for all-apis
// alone: it can request any scope, so nothing is probed.
func TestM2mWithUnscopedSecret(t *testing.T) {
	ws := newScopedWorkspace(t, nil)
	client := ws.workspaceClient(t)

	_, err := client.CurrentUser.Me(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"all-apis"}, ws.requestedScopes())
}

func (w *scopedWorkspace) tokenConfig(secret string) *clientcredentials.Config {
	return &clientcredentials.Config{
		ClientID:     fakeClientId,
		ClientSecret: secret,
		AuthStyle:    oauth2.AuthStyleInHeader,
		TokenURL:     w.server.URL + "/oidc/v1/token",
	}
}

// TestM2mRenewalAsksForTheScopesFound pins that the scopes are found once for a
// secret: a renewal, also from another client of the same secret, asks for them
// directly and probes nothing.
func TestM2mRenewalAsksForTheScopesFound(t *testing.T) {
	ws := newScopedWorkspace(t, []string{"sql", "scim"})
	ctx := context.Background()

	_, err := negotiatedToken(ctx, ws.tokenConfig(fakeClientSecret))
	require.NoError(t, err)
	probed := len(ws.requestedScopes())
	require.Equal(t, 1+len(M2mScopes)+1, probed, "all-apis, each scope alone, then the scopes found")

	_, err = negotiatedToken(ctx, ws.tokenConfig(fakeClientSecret))
	require.NoError(t, err)
	require.Equal(t, []string{"sql scim"}, ws.requestedScopes()[probed:])
}

// TestM2mScopesAreFoundAgainWhenTheSecretChanges covers a secret whose scopes are not
// the ones found: the renewal is refused, and the scopes are found again.
func TestM2mScopesAreFoundAgainWhenTheSecretChanges(t *testing.T) {
	ws := newScopedWorkspace(t, []string{"sql", "scim"})
	ctx := context.Background()

	_, err := negotiatedToken(ctx, ws.tokenConfig(fakeClientSecret))
	require.NoError(t, err)

	ws.mu.Lock()
	ws.assigned = []string{"sql"}
	ws.mu.Unlock()
	probed := len(ws.requestedScopes())

	_, err = negotiatedToken(ctx, ws.tokenConfig(fakeClientSecret))
	require.NoError(t, err)
	requested := ws.requestedScopes()[probed:]
	require.Equal(t, "sql scim", requested[0], "the renewal asks for the scopes found")
	require.Equal(t, "all-apis", requested[1], "and the refusal starts the search again")
	require.Equal(t, "sql", requested[len(requested)-1])
}

// TestM2mWrongSecretProbesNothing pins that a refused client id and secret is returned
// as it is: probing the scopes would only repeat the refusal.
func TestM2mWrongSecretProbesNothing(t *testing.T) {
	ws := newScopedWorkspace(t, []string{"sql"})

	_, err := negotiatedToken(context.Background(), ws.tokenConfig("wrong-secret"))
	require.Error(t, err)
	require.True(t, IsAuthError(err))
	require.Equal(t, []string{"all-apis"}, ws.requestedScopes())
}

// TestM2mSecretWithNoneOfTheScopes covers a secret with scopes the integration does not
// use: there is no token to ask for, and the error names the scopes it needs.
func TestM2mSecretWithNoneOfTheScopes(t *testing.T) {
	ws := newScopedWorkspace(t, []string{"clusters"})

	_, err := negotiatedToken(context.Background(), ws.tokenConfig(fakeClientSecret))
	require.ErrorContains(t, err, "the secret has none of the scopes sql, unity-catalog")
	require.ErrorContains(t, err, "not assigned to the client")
}

// TestSqlDriverUsesTheWorkspaceToken pins that the SQL driver is authenticated with
// the token of the workspace client, with the scopes found for the secret. The
// driver's own OAuth M2M authenticator adds all-apis, which a secret with scopes is
// refused.
func TestSqlDriverUsesTheWorkspaceToken(t *testing.T) {
	ws := newScopedWorkspace(t, []string{"sql", "unity-catalog"})
	client := ws.workspaceClient(t)

	req := httptest.NewRequest(http.MethodPost, ws.server.URL+"/sql/1.0/warehouses/abc", nil)
	require.NoError(t, workspaceAuthenticator{config: client.Config}.Authenticate(req))

	token, _ := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	ws.mu.Lock()
	scopes := ws.tokens[token]
	ws.mu.Unlock()
	require.Equal(t, []string{"sql", "unity-catalog"}, scopes)
}

// TestM2mProbeFailureKeepsNoScopes covers a token endpoint that fails while the scopes
// are probed. A failure that is not a refusal of the scope says nothing about the
// secret, so the token request fails and no scopes are kept. Keeping the others would
// leave the scope out of every renewal until the process restarts.
func TestM2mProbeFailureKeepsNoScopes(t *testing.T) {
	ws := newScopedWorkspace(t, []string{"sql", "unity-catalog"})
	ws.failing = map[string]bool{"sql": true}
	ctx := context.Background()

	_, err := negotiatedToken(ctx, ws.tokenConfig(fakeClientSecret))
	require.Error(t, err)

	ws.mu.Lock()
	ws.failing = nil
	ws.mu.Unlock()
	probed := len(ws.requestedScopes())

	_, err = negotiatedToken(ctx, ws.tokenConfig(fakeClientSecret))
	require.NoError(t, err)
	requested := ws.requestedScopes()[probed:]
	require.Equal(t, "all-apis", requested[0], "nothing was kept, so the scopes are found again")
	require.Equal(t, "sql unity-catalog", requested[len(requested)-1])
}
