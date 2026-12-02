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
)

// scopedWorkspace is a workspace whose OAuth secret was generated with a set of scopes.
// Its token endpoint answers the way Databricks does: a request for a scope the secret
// does not have is refused as a whole, and a request with no scope is refused too.
type scopedWorkspace struct {
	server *httptest.Server
	// assigned holds the scopes of the secret. Nil means a secret with no scopes,
	// which has all-apis and can request any scope.
	assigned []string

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
	clientId, clientSecret, ok := r.BasicAuth()
	if !ok || clientId != fakeClientId || clientSecret != fakeClientSecret {
		writeJson(rw, http.StatusUnauthorized, map[string]any{"error": "invalid_client"})
		return
	}
	_ = r.ParseForm()
	scope := r.PostForm.Get("scope")
	w.mu.Lock()
	w.requested = append(w.requested, scope)
	w.mu.Unlock()
	if scope == "" {
		writeJson(rw, http.StatusBadRequest, map[string]any{
			"error": "invalid_scope", "error_description": "Request must specify at least one valid scope",
		})
		return
	}
	requested := strings.Fields(scope)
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
	require.Equal(t, "jobs sql unity-catalog", ws.requestedScopes()[len(ws.requestedScopes())-1])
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
