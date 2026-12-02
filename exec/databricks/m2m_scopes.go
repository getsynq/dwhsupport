package databricks

import (
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"sync"

	"github.com/pkg/errors"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// allApisScope is the scope that covers every API the service principal is permitted
// to call. A secret generated with no scopes has it.
const allApisScope = "all-apis"

// M2mScopes is the minimal set of OAuth scopes for everything the integration reads:
//
//   - sql: statements on the SQL warehouse, SQL warehouses, query history, saved
//     queries, legacy dashboards and data sources
//   - unity-catalog: catalogs, schemas and tables
//   - jobs: jobs and their runs
//   - workspace: notebooks
//   - dashboards: AI/BI dashboards
//   - apps: apps
//   - tags: tag assignments on notebooks, dashboards and apps
//   - scim: users and service principals
var M2mScopes = []string{"sql", "unity-catalog", "jobs", "workspace", "dashboards", "apps", "tags", "scim"}

// m2mScopeKey names one OAuth secret at one token endpoint. The secret is kept as a
// hash, so the cache holds no credential.
type m2mScopeKey struct {
	tokenURL   string
	clientID   string
	secretHash [sha256.Size]byte
}

// negotiatedScopes holds, for each secret, the scopes its tokens are asked for. It is
// shared by every client in the process, as a client is built for each job run and its
// own token cache goes with it.
var negotiatedScopes sync.Map

// negotiatedToken asks the token endpoint for a token with the widest scopes the secret
// has.
//
// It asks for all-apis first. A secret generated with scopes gets that refused, as
// Databricks refuses a request with any scope the secret does not have, and it does not
// narrow the request to the scopes the secret has. Then each scope of M2mScopes is asked
// for alone, and the token is asked for with the scopes that were issued. A call that
// needs a missing scope is refused by the workspace with "required scopes: <scope>",
// which names it to the caller.
//
// The scopes found are kept for the secret, so a renewal asks for them directly. If a
// renewal is refused for its scopes, the scopes of the secret changed, and they are
// found again.
func negotiatedToken(ctx context.Context, tokenConfig *clientcredentials.Config) (*oauth2.Token, error) {
	key := m2mScopeKey{
		tokenURL:   tokenConfig.TokenURL,
		clientID:   tokenConfig.ClientID,
		secretHash: sha256.Sum256([]byte(tokenConfig.ClientSecret)),
	}
	if cached, ok := negotiatedScopes.Load(key); ok {
		token, err := withScopes(tokenConfig, cached.([]string)).Token(ctx)
		if err == nil || !isScopeRefusal(err) {
			return token, err
		}
		negotiatedScopes.Delete(key)
	}

	token, err := withScopes(tokenConfig, []string{allApisScope}).Token(ctx)
	if err == nil {
		negotiatedScopes.Store(key, []string{allApisScope})
		return token, nil
	}
	if !isScopeRefusal(err) {
		return nil, err
	}

	granted, probeErr := grantedScopes(ctx, tokenConfig)
	if probeErr != nil {
		return nil, errors.Wrap(probeErr, "failed to find the scopes of the secret")
	}
	if len(granted) == 0 {
		return nil, errors.Wrapf(err, "the secret has none of the scopes %s", strings.Join(M2mScopes, ", "))
	}
	token, err = withScopes(tokenConfig, granted).Token(ctx)
	if err != nil {
		return nil, err
	}
	negotiatedScopes.Store(key, granted)
	return token, nil
}

// grantedScopes asks for a token with each scope of M2mScopes alone and returns the
// scopes that were issued, in the order of M2mScopes. A scope is left out only if the
// token endpoint refuses it. Any other failure says nothing about the secret, and is
// returned, so that no scopes are kept from it.
//
// The requests go one at a time: they run while the SDK configures the credentials,
// and its client for token requests reads the config it is configuring, so concurrent
// requests race on it. This runs once for a secret in a process.
func grantedScopes(ctx context.Context, tokenConfig *clientcredentials.Config) ([]string, error) {
	var granted []string
	for _, scope := range M2mScopes {
		_, err := withScopes(tokenConfig, []string{scope}).Token(ctx)
		switch {
		case err == nil:
			granted = append(granted, scope)
		case !isScopeRefusal(err):
			return nil, err
		}
	}
	return granted, nil
}

func withScopes(tokenConfig *clientcredentials.Config, scopes []string) *clientcredentials.Config {
	c := *tokenConfig
	c.Scopes = slices.Clone(scopes)
	return &c
}

// isScopeRefusal reports whether the token endpoint refused the scopes of a request,
// rather than the client id and secret. Databricks answers a scope the secret does not
// have with access_denied ("Scopes 'all-apis' are not assigned to the client ..."), and
// a scope it does not know with invalid_scope. The SDK's client for token requests
// turns the answer into an error with the response body as its text, so the body is
// matched there when the error is not an oauth2.RetrieveError.
func isScopeRefusal(err error) bool {
	if err == nil {
		return false
	}
	code, description := "", err.Error()
	var retrieveErr *oauth2.RetrieveError
	if errors.As(err, &retrieveErr) {
		code, description = retrieveErr.ErrorCode, retrieveErr.ErrorDescription
	}
	text := strings.ToLower(code + " " + description)
	return strings.Contains(text, "invalid_scope") ||
		(strings.Contains(text, "access_denied") && strings.Contains(text, "scope"))
}
