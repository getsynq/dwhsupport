package databricks

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
)

// AwaitTurn waits until the workspace's throttle lets the caller send its next
// request, and returns a context that carries that turn to the request.
//
// A request that waits inside the transport waits under the SDK's per-attempt
// inactivity timeout, which starts before the request reaches the transport. When
// many requests of one process queue behind a workspace that is paced at its widest
// spacing, the last of them waits longer than that timeout and fails with "request
// timed out after ... of inactivity", which is not a rate limit and so is not
// retried. A caller that sends many requests to one workspace, such as the Unity
// Catalog lineage walk, waits here first, outside of any timeout but its own ctx.
//
// The transport sends a request that carries a turn at once. If the workspace
// refuses it, the transport does not wait to retry it under the timeout either: it
// fails the request with a RateLimitedError, and the caller awaits its next turn.
func AwaitTurn(ctx context.Context, workspaceUrl string) (context.Context, error) {
	host := workspaceHost(workspaceUrl)
	if _, err := throttleForHost(host, DefaultPacing).Acquire(ctx); err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, turnKey{}, &turn{host: host}), nil
}

type turnKey struct{}

// turn is one send slot that a caller took from a workspace's throttle before it
// built its request. Only the first request of the workspace that the context
// reaches uses it.
type turn struct {
	host string
	used atomic.Bool
}

// claimTurn reports whether the request goes out on a turn its caller already
// waited for. Only a request authenticated by the config can claim it. The SDK
// sends its OIDC discovery and token requests through the transport with the same
// context, and those must not take the turn of the request that waits for them.
func (t *pacedTransport) claimTurn(req *http.Request) bool {
	claimed, ok := req.Context().Value(turnKey{}).(*turn)
	if !ok {
		return false
	}
	if !strings.EqualFold(claimed.host, req.URL.Host) || !t.carriesConfigToken(req) {
		return false
	}
	return claimed.used.CompareAndSwap(false, true)
}
