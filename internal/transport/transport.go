// Package transport exposes the same command engine to agents over HTTP,
// through agentctl and through the local MCP adapter.
package transport

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/controller"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	authentication "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authtyped "k8s.io/client-go/kubernetes/typed/authentication/v1"
)

const peerCacheTTL = 250 * time.Millisecond

type (
	Authenticate func(context.Context, string) (string, error)
	Leadership   interface {
		Active() bool
		Peer(context.Context) string
	}
	Server struct {
		Engine  *controller.Engine
		Auth    Authenticate
		Cluster string
	}
)

func TokenReview(client authtyped.AuthenticationV1Interface, audience string) Authenticate {
	return func(ctx context.Context, token string) (string, error) {
		review, err := client.TokenReviews().Create(ctx, &authentication.TokenReview{Spec: authentication.TokenReviewSpec{Token: token, Audiences: []string{audience}}}, metav1.CreateOptions{})
		if err != nil {
			return "", v.Err(503, "AUTH_UNAVAILABLE", "identity service unavailable")
		}
		if s := review.Status; !s.Authenticated || s.User.Username == "" || s.User.Username == "system:anonymous" || !slices.Contains(s.Audiences, audience) {
			return "", v.Err(401, "UNAUTHENTICATED", "invalid or expired credential")
		}
		return review.Status.User.Username, nil
	}
}
func PeerTransport(leaf *x509.Certificate, name string) (*http.Transport, error) {
	if leaf == nil || leaf.VerifyHostname(name) != nil {
		return nil, errors.New("controller TLS certificate must cover " + name)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: name, RootCAs: roots, VerifyConnection: func(s tls.ConnectionState) error {
		return contract.Pick[error](bytes.Equal(leaf.Raw, s.PeerCertificates[0].Raw), nil, errors.New("peer serving certificate mismatch"))
	}}, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, TLSHandshakeTimeout: 3 * time.Second, IdleConnTimeout: 60 * time.Second, MaxIdleConnsPerHost: 16, ResponseHeaderTimeout: 55 * time.Second}, nil
}
func bearerToken(r *http.Request) (string, bool) {
	scheme, tok, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	return tok, ok && strings.EqualFold(scheme, "Bearer") && tok != "" && len(tok) <= 16384
}
func (s *Server) HA(standby context.Context, term Leadership, peers http.RoundTripper, port string) http.Handler {
	local, hop, cachedHost, cachedExp := s.Handler(), "X-Agentcd-Relayed", "", time.Time{}
	var mu sync.Mutex
	unavail := func(w http.ResponseWriter, r *http.Request, reset bool) {
		contract.DoIf(reset, func() { mu.Lock() }, func() { cachedHost, cachedExp = "", time.Time{} }, func() { mu.Unlock() })
		w.Header().Set("Retry-After", "2")
		failure(w, r, v.Err(503, "RECOVERING", "leader unavailable, retry with the original request ID"))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		active, path := term.Active(), r.URL.Path
		if path == "/healthz" || active && path != "/leaderz" {
			local.ServeHTTP(w, r)
			return
		} else if path == "/leaderz" && active && s.Engine.Ready.Load() {
			send(w, 200, map[string]bool{"leader": true})
			return
		} else if _, ok := bearerToken(r); path != "/leaderz" && path != "/readyz" && !ok { // SEC-04: reject unauthenticated traffic before Lease Peer lookup
			failure(w, r, v.Err(401, "UNAUTHENTICATED", "provide an AgentCD audience bearer token"))
			return
		}
		host := ""
		if path != "/leaderz" && standby.Err() == nil && peers != nil && len(r.Header.Values(hop)) == 0 {
			mu.Lock()
			if host = cachedHost; host == "" || !time.Now().Before(cachedExp) {
				mu.Unlock()
				host = term.Peer(r.Context())
				mu.Lock()
				cachedHost, cachedExp = host, time.Now().Add(peerCacheTTL)
			}
			mu.Unlock()
		}
		if host == "" {
			unavail(w, r, false)
			return
		}
		dest := &url.URL{Scheme: "https", Host: net.JoinHostPort(host, port)}
		if r.URL.Path == "/readyz" {
			ctx, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, dest.String()+"/leaderz", nil)
			if resp, err := peers.RoundTrip(req); err == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
				if resp.StatusCode == 200 {
					send(w, 200, map[string]bool{"ready": true})
					return
				}
			}
			unavail(w, r, true)
			return
		}
		relay, cancel := context.WithCancel(r.Context())
		defer cancel()
		defer context.AfterFunc(standby, cancel)()
		(&httputil.ReverseProxy{Transport: peers, ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) { unavail(w, r, true) }, Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(dest)
			p.Out = p.Out.WithContext(relay)
			p.Out.URL.RawQuery = p.In.URL.RawQuery
			p.Out.Header.Set(hop, "1")
		}}).ServeHTTP(w, r)
	})
}
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { send(w, 200, map[string]bool{"alive": true}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		ok := s.Engine.Ready.Load()
		send(w, contract.Pick(ok, 200, 503), map[string]bool{"ready": ok})
	})
	for _, op := range contract.Operations {
		if op.Method != "LOCAL" {
			mux.HandleFunc(op.Method+" "+op.Path, s.Engine.Telemetry.Handler(op.Method+" "+op.Path, s.handle(op)))
		}
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		failure(w, r, v.Err(404, "NOT_FOUND", "unknown endpoint"))
	})
	return mux
}
func (s *Server) handle(op contract.Operation) http.HandlerFunc {
	allowed := op.QueryFields()
	return func(w http.ResponseWriter, r *http.Request) {
		val, err := s.dispatch(op, allowed, w, r)
		if err != nil {
			failure(w, r, err)
			return
		}
		status := http.StatusOK
		if reply, ok := val.(v.Response); ok {
			val = s.Engine.CompactReceipt(reply)
			if r.Method != http.MethodGet {
				status = contract.Pick(reply.Replayed, http.StatusOK, http.StatusAccepted)
				w.Header().Set("Location", "/v1/requests/"+reply.RequestID)
			}
		}
		send(w, status, val)
	}
}
func (s *Server) dispatch(op contract.Operation, allowed []string, w http.ResponseWriter, r *http.Request) (_ any, err error) {
	defer contract.Catch(&err)
	contract.Ensure(s.Engine.Ready.Load(), v.Err(503, "RECOVERING", "service is recovering"))
	tok, ok := bearerToken(r)
	contract.Ensure(ok, v.Err(401, "UNAUTHENTICATED", "provide an AgentCD audience bearer token"))
	who := contract.Must(s.Auth(r.Context(), tok))
	r.Body = http.MaxBytesReader(w, r.Body, v.MaxCommand)
	if op.Kind != "" {
		return s.command(op, r, who)
	}
	return s.read(op, allowed, r, who)
}
func (s *Server) command(op contract.Operation, r *http.Request, who string) (any, error) {
	b, rerr := io.ReadAll(r.Body)
	contract.Ensure(rerr == nil, v.Err(413, "COMMAND_TOO_LARGE", "body exceeds %d bytes", v.MaxCommand))
	var args contract.Args
	contract.Check(op.Decode(b, &args))
	id, keys := r.PathValue("runId"), r.Header.Values("Idempotency-Key")
	contract.Ensure(id == "" || args.RunID == "" || args.RunID == id, v.Err(400, "RUN_MISMATCH", "body and path run IDs differ"))
	args.RunID = cmp.Or(id, args.RunID)
	contract.Ensure(args.RequestID == "", v.Err(400, "INVALID_ARGUMENT", "use Idempotency-Key for requestId"))
	contract.Check(op.Validate(args))
	if op.Preview(args) {
		contract.Ensure(len(keys) == 0, v.Err(400, "INVALID_ARGUMENT", "omit Idempotency-Key for read-only previews"))
		switch op.Kind {
		case "adopt":
			return s.Engine.AdoptionPlan(r.Context(), who, *args.Target, args.ReleaseVersion)
		case "rebaseline":
			return s.Engine.RebaselinePlan(r.Context(), who, *args.Target, args.ReleaseVersion, args.EvidenceRefs)
		case "reconcileTemplate":
			return s.Engine.ReconcileTemplatePlan(r.Context(), who, *args.Target, args.ReleaseVersion, args.EvidenceRefs)
		default:
			return s.Engine.Inspect(r.Context(), who, *args.Target)
		}
	}
	contract.Ensure(len(keys) == 1 && keys[0] != "", v.Err(400, "REQUEST_ID_REQUIRED", "supply one Idempotency-Key"))
	return s.Engine.Submit(r.Context(), who, keys[0], op.Command(args))
}
func parseReadQuery(r *http.Request, allowed []string) (q url.Values, limit int, wait time.Duration, err error) {
	if r.URL.RawQuery == "" {
		return nil, 0, 0, nil
	} else if q, err = url.ParseQuery(r.URL.RawQuery); err != nil {
		return nil, 0, 0, v.Err(400, "INVALID_ARGUMENT", "malformed query string")
	}
	for k, vals := range q {
		if !slices.Contains(allowed, k) || len(vals) != 1 {
			return nil, 0, 0, v.Err(400, "INVALID_ARGUMENT", "unexpected or repeated query parameter %s", k)
		}
	}
	contract.DoIf(q.Has("limit"), func() { limit, err = contract.Number("limit", q.Get("limit")) })
	if err == nil && q.Has("waitSeconds") {
		w, e := contract.Number("waitSeconds", q.Get("waitSeconds"))
		wait, err = time.Duration(w)*time.Second, e
	}
	return q, limit, wait, err
}
func (s *Server) read(op contract.Operation, allowed []string, r *http.Request, who string) (any, error) {
	q, limit, wait, qerr := parseReadQuery(r, allowed)
	contract.Check(qerr)
	ctx, e, t, runID, after, view := r.Context(), s.Engine, v.Target{Namespace: r.PathValue("namespace"), App: r.PathValue("app")}, r.PathValue("runId"), q.Get("after"), q.Get("view")
	qt := contract.Pick(q.Has("namespace") || q.Has("app"), &v.Target{Namespace: q.Get("namespace"), App: q.Get("app")}, nil)
	switch op.Name {
	case "run_revision":
		return e.Revision(ctx, who, runID, contract.Must(contract.Number("revision", r.PathValue("revision"))))
	case "target_get":
		return e.Target(ctx, who, t)
	case "run_list", "request_list":
		contract.DoIf(qt != nil, func() { contract.Check(workflow.Target(*qt)) })
		return e.ListByTask(ctx, who, contract.Pick(op.Name == "run_list", store.Runs, store.Requests), after, limit, qt, view, q.Get("externalTaskId"))
	case "app_list":
		return e.Applications(ctx, who, after, limit)
	case "approval_get":
		return e.Approval(ctx, who, t)
	case "app_inspect":
		return e.ApplicationView(ctx, who, t, view)
	case "retention_status":
		return e.RetentionStatus(ctx, who, t)
	case "archive_list":
		return e.Archives(ctx, who, t, q.Get("category"), after, limit)
	case "rollback_readiness":
		return e.RollbackReadiness(ctx, who, t, q.Get("releaseVersion"))
	case "release_plan":
		return e.ReleasePlan(ctx, who, t, q.Get("releaseVersion"))
	case "webhook_status":
		return e.WebhookStatus(ctx, who, t, after, limit, q.Get("lane"))
	case "notification_preview":
		return e.NotificationPreview(ctx, who, t, q.Get("eventType"))
	case "notification_status":
		return e.NotificationStatus(ctx, who, t, q.Get("policy"), q.Get("destination"), q.Get("lane"), q.Get("runId"), q.Get("eventId"), after, limit)
	case "artifact_list":
		return e.Artifacts(ctx, who, t, after, limit)
	case "release_history":
		return e.ReleaseHistory(ctx, who, t, after, limit)
	case "request_get":
		return e.Request(ctx, who, r.PathValue("requestId"))
	case "run_context":
		return e.WaitContext(ctx, who, runID, view, q.Get("cursor"), wait, q.Get("until"))
	case "run_watch":
		return e.Watch(ctx, who, runID, q.Get("cursor"), wait, q.Get("until"))
	case "identity_get":
		info := contract.Identity{Subject: who, Cluster: s.Cluster, RequestIDTag: e.RequestIDTag()}
		if q.Has("view") {
			contract.Ensure(view == "permissions", v.Err(400, "INVALID_ARGUMENT", "unknown identity view"))
			info.Extensions = contract.EligibleTools(contract.Must(policy.DiscoveryGrants(ctx, e.Policy, who)))
		}
		return info, nil
	case "agent_inbox":
		sub, isEv := q.Get("subscription"), view == "events" || view == ""
		switch {
		case view == "actionable" && !q.Has("subscription"):
			return e.Actionable(ctx, who, qt, after, limit, wait)
		case isEv && qt != nil:
			return e.TargetInbox(ctx, who, *qt, sub, after, limit, wait)
		case isEv:
			return e.Inbox(ctx, who, sub, after, limit, wait)
		case view == "pending" && !q.Has("subscription") && !q.Has("waitSeconds"):
			return e.Pending(ctx, who, qt, after, limit)
		}
		return nil, v.Err(400, "INVALID_ARGUMENT", "choose events, actionable, or pending without subscription or wait")
	}
	return nil, v.Err(404, "NOT_FOUND", "unknown endpoint")
}
func failure(w http.ResponseWriter, r *http.Request, err error) {
	fault, ok := errors.AsType[*v.Error](err)
	switch {
	case ok:
		fault = new(*fault)
	case errors.Is(err, store.NotFound):
		fault = v.Err(404, "NOT_FOUND", "record does not exist")
	case errors.Is(err, store.Conflict):
		fault = v.Err(503, "CONCURRENT_UPDATE", "state changed concurrently, retry using the same request ID")
	default:
		slog.Warn("backend request failed", "method", r.Method, "route", r.Pattern, "category", http.StatusText(503))
		fault = v.Err(503, "UNAVAILABLE", "service temporarily unavailable, query with the original ID")
	}
	id := cmp.Or(r.Header.Get("Idempotency-Key"), r.PathValue("requestId"))
	contract.SetIf(&fault.RequestID, fault.RequestID == "" && id != "" && len(id) <= 128, id)
	contract.DoIf(fault.Status == 401, func() { w.Header().Set("WWW-Authenticate", `Bearer realm="agentcd"`) })
	send(w, fault.Status, map[string]any{"error": fault})
}
func send(w http.ResponseWriter, status int, value any) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
