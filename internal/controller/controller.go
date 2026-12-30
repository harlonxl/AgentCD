// Package controller coordinates durable commands and asynchronous operations.
package controller

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/notification"
	"agentcd/internal/policy"
	"agentcd/internal/registry"
	"agentcd/internal/store"
	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
	"k8s.io/client-go/util/workqueue"
)

const (
	watermark, maxState, recheckInterval, envelope, repairActor                 = "retention-cutoff", 780 << 10, 5 * time.Second, 2048, "system:agentcd:repair"
	pageEntries, retainedEvents, inboxName, inboxBatch, inboxWatch              = 64, 2048, "_inbox", 8, "_all_events"
	vMaxSubjectSubs, vMaxNamedSubs, vMaxTargetSubs, vMaxDeadPages               = 8, 48, 64, 32 // BUG-21 (SEC-06), BUG-22 (STAB-06)
	vMaxDestinationsPerTarget, vMaxPolicyPinLag                                 = notification.MaxDestinationsPerTarget, 4096
	maxIDSkew                                                                   = 5 * time.Minute
	standardLane, incidentLane, laneCount                          deliveryLane = 0, 1, 2
)

var (
	staleWorker, errRescan, errTargetMismatch, errRunMismatch, errArchiveVerify, errArchivePage = errors.New("attempt is no longer active"), errors.New("target changed during retention scan"), errors.New("target identity mismatch"), errors.New("current run target mismatch"), errors.New("archive write verification failed"), errors.New("archive page integrity mismatch")
	metaCache                                                                                   = boundCache[v.Target, *targetMeta]{cap: 512}
	externalTaskPattern, keyPattern                                                             = regexp.MustCompile(ct.ExternalTaskPattern), regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9][a-zA-Z0-9._-]{0,95}$`)
	decPermMap, decHandoffMap, cmdActMap, scopeTool                                             = map[string]string{"rollback": "rollback", "takeover": "takeover", "stop": "cancel"}, map[string]string{"takeover": v.Delegated, "rollback": "rollback", "stop": "cancel"}, map[string]string{"inboxAck": "subscribe", "unsubscribe": "subscribe", "review": "approve", "vote": "approve", "notifyControl": "delivery"}, map[string]string{"release": "release_submit", "adopt": "app_adopt", "rebaseline": "app_rebaseline", reconcileTemplate: "app_reconcile_template", "repair": "app_repair"}
	workPri, gateDiagMap                                                                        = map[string]int{"resolution": 0, "recovery": 0, "intervention": 1, "offer": 1, "drift": 3}, map[string][2]string{"Pending": {"APPROVAL_REQUIRED", "Inspect run_context.reviews and collect independent votes on this gate before continuing."}, "Rejected": {"APPROVAL_REJECTED", "Read the review reason. Keep traffic unchanged and consider rollback before the deadline."}}
	allPermActions, targetPermActions                                                           = strings.Fields("read subscribe propose approve coordinate delivery repair register adopt rebaseline reconcileTemplate manage release submit decide control takeover handback pause resume cancel rollback rollbackCreated operation"), []string{"submit", "operation", "logs", "takeover", "rollback"}
	chClaim, chWithdrawRel, chOfferRenewRel, chAccept, reqModeReason, reqDecision, reqAction    = []string{"claim"}, []string{"withdraw", "release"}, []string{"offer", "renew", "release"}, []string{"accept"}, []string{"mode", "reason"}, []string{"decision"}, []string{"action"}
	reqReview, chReview, reqResolve, chResolve, reqContRelease, reqEmpty                        = []string{"mode", "reason", "evidenceRefs"}, []string{"approve", "reject"}, []string{"resolution", "evidence"}, []string{v.Succeeded, v.Failed}, []string{"reason", "evidenceRefs"}, []string{}
	offerInputs                                                                                 = map[string]choiceInput{"offer": {Required: []string{"assignee"}}}
	decideTbl                                                                                   [2][8]decideEnt
	emptyStrings, emptyDiags, emptyRecords, emptyFacts, emptyGates                              = []string{}, []diagnosis{}, []v.Record{}, []attemptFact{}, []v.GateReview{}
)

func init() {
	for rel := range 2 {
		for mask := 1; mask < 8; mask++ {
			in := map[string]choiceInput{}
			for i, c := range [3]string{"continue", "takeover", "stop"} {
				ct.DoIf(mask&(1<<i) != 0, func() {
					decideTbl[rel][mask].ch, in[c] = append(decideTbl[rel][mask].ch, c), choiceInput{Required: ct.Pick(i == 0 && rel == 1, reqContRelease, reqEmpty)}
				})
			}
			decideTbl[rel][mask].in = in
		}
	}
}

type (
	M               = map[string]any
	deliveryLane    uint8
	catRev          [3]string
	configConsumers map[string]v.Target
	decideEnt       struct {
		ch []string
		in map[string]choiceInput
	}
	verVal[T any] struct {
		uid, ver           string
		specLen, statusLen int
		val                T
	}
	kvSlot[K comparable, V any] struct {
		k K
		v V
	}
	boundCache[K comparable, V any] struct {
		hot   atomic.Pointer[kvSlot[K, V]]
		cap   int
		mu    sync.RWMutex
		items map[K]V
	}
	targetMeta struct {
		target                v.Target
		id, appName, specJSON string
		val                   any
		err                   error
	}
	cachedRev struct {
		rev v.Revision
		idx map[string]int
	}
	projStrKV struct {
		k, s string
		idx  uint32
	}
	projNumKV struct {
		k   string
		n   uint64
		idx uint32
	}
	projPlanStep struct {
		id, typ, name string
		needsNil      bool
	}
	projStep struct {
		id, typ, state, stepID, actor string
		sent, hasEnded, hasDead, rNil bool
		iter, num, rev, resLen        int
		epoch, changedAt              int64
		startedAt, endedAt, deadline  time.Time
	}
	projEntry struct {
		uid, version       string
		specLen, statusLen int
		spec, status       []byte
		owner              v.RunRef
		run                *v.Run
		planSteps          []projPlanStep
		steps              []projStep
		sKVs               []projStrKV
		bKVs, iKVs, fKVs   []projNumKV
	}
	targetSchedule struct {
		needsProjection bool
		uid, version    string
		deadline        time.Time
	}
	workItem struct {
		Release     *v.ReleaseRecord
		Baselines   []v.Baseline
		PrepareErr  error
		Target      v.Target
		RunID       string
		Attempt     v.Attempt
		Step        v.Step
		Undo        *v.Change
		InRestore   bool
		Hook        *executor.HookTaskContext
		DrainRoutes []*v.Change
		DrainPorts  map[string][]v.PortSpec
		Expected    *v.Run
		Protect     *v.Availability
	}
	EventHook interface {
		Matches(v.Target, string) bool
		Route() string
		DeliverEvent(context.Context, string, v.Target, v.DeliveryEvent) string
	}
	patrolDriver interface {
		ObserveStable(context.Context, v.Application, v.VersionRef) (v.Inspection, error)
		RepairStable(context.Context, v.Application, v.VersionRef, v.Inspection, string, func() error) (*v.Inspection, error)
	}
	applicationDriver interface {
		VerifyGate(context.Context, *v.Run) error
		ReuseConfig(context.Context, v.Target, v.Artifact) (bool, error)
		CheckStable(context.Context, v.Application, v.VersionRef) error
		GatewayStatus(context.Context, v.Target, string) error
	}
	registryCheck struct {
		rev  catRev
		src  v.ArtifactSource
		pins map[string]string
	}
	artifactRow struct {
		version string
		verAny  any
		tmpl    M
	}
	artifactListing struct {
		inactive              int
		inactiveAny, totalAny any
		rows                  []artifactRow
	}
	pinIndex struct {
		pins    map[string]v.Registration
		configs map[string]string
		pages   map[string]bool
	}
	refSet      struct{ versions, configs, runs map[string]bool }
	historyItem struct {
		row            store.Record
		ended          time.Time
		held, incident bool
		resources      []v.Resource
	}
	bindingItem struct {
		row   store.Record
		spec  v.Binding
		state v.BindingState
	}
	targetInventory struct {
		snapshot        store.Record
		runs, summaries map[string]historyItem
		pages           []store.Record
		deliveries      []store.Record
		notices         map[string]store.Record
		bindings        []bindingItem
		requests        map[string]bool
		parents         map[string]string
		pending         bool
	}
	orderedPage[T any] struct {
		after string
		limit int
		key   func(T) string
		items []T
	}
	snapSum struct {
		appDig, out string
		tmpl        M
	}
	appEnt struct {
		spec                 v.Application
		digest, activeDigest string
		meta                 *targetMeta
		activeSum            M
	}
	targetSnap struct {
		target                                                           v.Target
		meta                                                             *targetMeta
		state                                                            v.TargetState
		stateAny                                                         any
		runView                                                          *releaseView
		sumCache                                                         atomic.Pointer[snapSum]
		cursor, cluster                                                  string
		blockers, active, unknownIDs                                     []string
		decIndices                                                       []int
		remPlan                                                          *v.Plan
		ctxTmpl, baseArg, takeoverArg, cancelArg, pauseArg, singleDecArg M
		hasRestore, issuesStatic, outcomeStatic, hasGateReviews          bool
	}
	application struct {
		limits                             []v.RollbackLimit
		historyFloor, digest, cachedDigest string
		sumTmpl                            M
		catalog                            []v.Registration
		spec                               v.Application
		state                              v.ApplicationState
		current                            *releaseView
		targetRecord                       store.Record
		ent                                *appEnt
		snap                               *targetSnap
		auth                               policy.Access
	}
	releaseView struct {
		ExternalTaskID string `json:"externalTaskId,omitempty"`
		v.RunRef
		State    string           `json:"runState"`
		Revision int              `json:"appliedRevision,omitempty"`
		Created  time.Time        `json:"createdAt"`
		EndedAt  *time.Time       `json:"endedAt"`
		Release  *v.ReleaseRecord `json:"release"`
		Restore  *v.Restore       `json:"rollback"`
		histTmpl M
	}
	choiceInput struct {
		Required []string `json:"required"`
	}
	invocation struct {
		RequiresRole string                 `json:"requiresRole,omitempty"`
		Inputs       map[string]choiceInput `json:"choiceInputs,omitempty"`
		Tool         string                 `json:"tool"`
		Arguments    M                      `json:"arguments"`
		Required     []string               `json:"required,omitempty"`
		Choices      []string               `json:"choices,omitempty"`
	}
	attemptFact struct {
		Effect          *v.JobEffect       `json:"effect,omitempty"`
		Template        string             `json:"template,omitempty"`
		BusinessVerdict string             `json:"businessVerdict,omitempty"`
		PolicyVersion   string             `json:"policyVersion,omitempty"`
		ID              string             `json:"operationId"`
		Step            string             `json:"stepId"`
		Action          string             `json:"type"`
		Actor           string             `json:"actor"`
		State           string             `json:"state"`
		Iteration       int                `json:"iteration"`
		Attempt         int                `json:"attempt"`
		Revision        int                `json:"revision"`
		Epoch           int64              `json:"controlEpoch"`
		Manual          bool               `json:"manual,omitempty"`
		Dispatched      bool               `json:"dispatched,omitempty"`
		Resource        string             `json:"resource,omitempty"`
		Code            string             `json:"code,omitempty"`
		Message         string             `json:"message,omitempty"`
		RetryAt         *time.Time         `json:"retryAt,omitempty"`
		Deadline        *time.Time         `json:"deadline,omitempty"`
		UndoOf          string             `json:"undoOf,omitempty"`
		Evidence        string             `json:"evidence,omitempty"`
		Decision        string             `json:"decision,omitempty"`
		DecidedBy       string             `json:"decidedBy,omitempty"`
		Reason          string             `json:"reason,omitempty"`
		EvidenceRefs    []string           `json:"evidenceRefs,omitempty"`
		HookStage       string             `json:"hookStage,omitempty"`
		HookOutcome     string             `json:"hookOutcome,omitempty"`
		JobName         string             `json:"jobName,omitempty"`
		JobUID          string             `json:"jobUid,omitempty"`
		ExitCode        *int               `json:"exitCode,omitempty"`
		HookSummary     string             `json:"hookSummary,omitempty"`
		HookMetrics     map[string]float64 `json:"hookMetrics,omitempty"`
	}
	hookSummary struct {
		Stage          string             `json:"stage"`
		StepID         string             `json:"stepId"`
		Template       string             `json:"template"`
		TemplateDigest string             `json:"templateDigest,omitempty"`
		OperationID    string             `json:"operationId,omitempty"`
		JobName        string             `json:"jobName,omitempty"`
		JobUID         string             `json:"jobUid,omitempty"`
		Pod            string             `json:"pod,omitempty"`
		State          string             `json:"state"`
		Outcome        string             `json:"outcome,omitempty"`
		ExitCode       *int               `json:"exitCode,omitempty"`
		Code           string             `json:"code,omitempty"`
		Summary        string             `json:"summary,omitempty"`
		Metrics        map[string]float64 `json:"metrics,omitempty"`
		Baseline       map[string]float64 `json:"baseline,omitempty"`
		EvidenceRefs   []string           `json:"evidenceRefs,omitempty"`
		StartedAt      *time.Time         `json:"startedAt,omitempty"`
		EndedAt        *time.Time         `json:"endedAt,omitempty"`
	}
	diagnosis struct {
		Code        string `json:"code"`
		OperationID string `json:"operationId,omitempty"`
		Detail      string `json:"detail,omitempty"`
		Recovery    string `json:"recovery"`
	}
	Summary struct {
		ExternalTaskID string     `json:"externalTaskId,omitempty"`
		RunID          string     `json:"runId"`
		RequestID      string     `json:"requestId,omitempty"`
		Kind           string     `json:"kind,omitempty"`
		Digest         string     `json:"digest,omitempty"`
		OperationID    string     `json:"operationId,omitempty"`
		RunState       string     `json:"runState,omitempty"`
		Target         v.Target   `json:"target"`
		Created        time.Time  `json:"createdAt"`
		Expires        *time.Time `json:"expiresAt,omitempty"`
		State          string     `json:"state"`
		Revision       int        `json:"appliedRevision,omitempty"`
		Cursor         string     `json:"-"`
	}
	Page struct {
		Items []Summary `json:"items"`
		Next  string    `json:"next,omitempty"`
	}
	runWatch struct {
		changed chan struct{}
		count   int
	}
	Delta struct {
		ExternalTaskID string             `json:"externalTaskId,omitempty"`
		Reason         string             `json:"reason"`
		Outcome        *v.DeliveryOutcome `json:"outcome,omitempty"`
		RunID          string             `json:"runId"`
		Cursor         string             `json:"cursor"`
		Changed        bool               `json:"changed"`
		TimedOut       bool               `json:"timedOut"`
		Finished       bool               `json:"finished"`
		Archived       bool               `json:"archived,omitempty"`
		State          string             `json:"runState"`
		Revision       int                `json:"appliedRevision"`
		Epoch          int64              `json:"controlEpoch"`
		Control        *v.Control         `json:"control,omitempty"`
		Events         []v.Record         `json:"events"`
		Attempts       []attemptFact      `json:"attempts"`
		Rollback       *v.Restore         `json:"rollback,omitempty"`
	}
	policyDeliveryKey struct {
		target v.Target
		key    string
	}
	Engine struct {
		Cluster                              string
		EventHook                            EventHook
		NotificationSecrets                  notification.SecretResolver
		NotificationEgress                   notification.EgressPolicy
		NotificationSinks                    map[string]notification.Sink
		CheckLeader                          func(context.Context) error
		eventQueues                          [laneCount]workqueue.TypedDelayingInterface[v.Target]
		policyQueues                         [laneCount]workqueue.TypedDelayingInterface[policyDeliveryKey]
		Registry                             *registry.Poller
		Telemetry                            *telemetry.Signals
		DB                                   store.Store
		Policy                               policy.Access
		Driver                               executor.Driver
		Notice                               func(string)
		MaintenanceInterval, Retention, Poll time.Duration
		RestoreFloor                         time.Time
		Clock                                func() time.Time
		Ready                                atomic.Bool
		nonZeroActive                        atomic.Int32
		globalMu                             sync.RWMutex
		tmu                                  sync.Map
		ndmu                                 sync.Map
		mu, watchMu                          sync.Mutex
		active                               map[string]targetSchedule
		waiting, dirty, running, pending     map[string]bool
		nextProbe                            map[string]time.Time
		cancels                              map[string]context.CancelFunc
		apps                                 boundCache[string, verVal[*appEnt]]
		targets                              boundCache[string, verVal[*targetSnap]]
		runViews                             boundCache[string, verVal[*releaseView]]
		pinPrefixes                          boundCache[[2]string, *pinIndex]
		pinBlocks                            boundCache[string, v.Archive]
		artifactPages                        boundCache[catRev, artifactListing]
		registryChecks                       boundCache[v.Target, registryCheck]
		revisions                            boundCache[string, cachedRev]
		runTargets                           boundCache[string, *targetMeta]
		announced                            boundCache[string, bool]
		projCache                            boundCache[string, *projEntry]
		wake                                 chan struct{}
		workers                              sync.WaitGroup
		watchers                             map[string]*runWatch
	}
)

func tMeta(t v.Target) *targetMeta {
	if m, ok := metaCache.get(t); ok {
		return m
	}
	err := workflow.Target(t)
	m := &targetMeta{t, t.ID(), t.Namespace + "." + t.App, `{"namespace":"` + t.Namespace + `","app":"` + t.App + `"}`, t, err}
	if err == nil {
		metaCache.put(t, m)
	}
	return m
}
func (c *boundCache[K, V]) get(k K) (V, bool) {
	if s := c.hot.Load(); s != nil && s.k == k {
		return s.v, true
	}
	c.mu.RLock()
	val, ok := c.items[k]
	c.mu.RUnlock()
	return val, ok
}
func (c *boundCache[K, V]) put(k K, val V) {
	c.mu.Lock()
	cap := cmp.Or(c.cap, 256)
	if c.items == nil || len(c.items) >= cap {
		c.items = make(map[K]V, cap)
	}
	c.items[k] = val
	c.mu.Unlock()
	c.hot.Store(&kvSlot[K, V]{k, val})
}
func (c *boundCache[K, V]) del(k K) {
	c.mu.Lock()
	delete(c.items, k)
	if s := c.hot.Load(); s != nil && s.k == k {
		c.hot.Store(nil)
	}
	c.mu.Unlock()
}
func getVer[T any](c *boundCache[string, verVal[T]], row store.Record) (z T, ok bool) {
	if s, hit := c.get(row.Name); hit && row.UID != "" && row.Version != "" && s.uid == row.UID && s.ver == row.Version && s.specLen == len(row.Spec) && s.statusLen == len(row.Status) {
		return s.val, true
	}
	return z, false
}
func putVer[T any](c *boundCache[string, verVal[T]], row store.Record, val T) {
	if row.UID != "" && row.Version != "" {
		c.put(row.Name, verVal[T]{row.UID, row.Version, len(row.Spec), len(row.Status), val})
	}
}
func req(bad bool, err error) { ct.Ensure(!bad, err) }
func reqAny(kv ...any) {
	for i := 0; i < len(kv); i += 2 {
		req(kv[i].(bool), ct.As[error](kv[i+1]))
	}
}
func ret[T any](ok bool, dst *T, v T) { retIf(ok, func() { *dst = v }) }
func retIf(ok bool, fns ...func())    { ct.DoIf(ok, append(fns, func() { ct.Ensure(false, nil) })...) }
func fail(b bool, s int, c, f string, a ...any) {
	ct.DoIf(b, func() {
		ct.Ensure(false, v.Err(s, c, ct.Pick(len(a) == 0, "%s", f), ct.Pick(len(a) == 0, []any{f}, a)...))
	})
}
func failAny(kv ...any) {
	for i := 0; i < len(kv); i += 4 {
		fail(kv[i].(bool), kv[i+1].(int), kv[i+2].(string), kv[i+3].(string))
	}
}
func confAny(r *v.Run, kv ...any) {
	for i := 0; i < len(kv); i += 3 {
		conf(kv[i].(bool), r, kv[i+1].(string), kv[i+2].(string))
	}
}
func checkNF(err error, st int, c, f string, args ...any) {
	fail(errors.Is(err, store.NotFound), st, c, f, args...)
	ct.Check(err)
}
func clientFault(err error) *v.Error {
	f := errClient(err)
	req(err != nil && f == nil, err)
	return f
}
func delMap[K comparable, V any](m map[K]V, ok bool, ks ...K) {
	ct.DoIf(ok, func() { ct.Each(ks, func(k K) { delete(m, k) }) })
}
func conf(b bool, r *v.Run, c, m string) { ct.DoIf(b, func() { ct.Ensure(false, conflict(r, c, m)) }) }
func inv(b bool, m string)               { fail(b, 422, "INVALID_PLAN", m) }
func noNF(err error) bool {
	req(err != nil && !errors.Is(err, store.NotFound), err)
	return err == nil
}
func ptr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}
func ptrEq[T comparable](a, b *T) bool { return a == b || a != nil && b != nil && *a == *b }
func sameStr(a, b string) bool {
	return len(a) == len(b) && (unsafe.StringData(a) == unsafe.StringData(b) || a == b)
}
func blank(s string) bool                         { return strings.TrimSpace(s) == "" }
func do(fns ...func())                            { ct.DoIf(true, fns...) }
func ifElse(ok bool, a, b func())                 { ct.Pick(ok, a, b)() }
func put(m M, ok bool, k string, v any)           { ct.PutIf(m, ok, k, v) }
func putStr(m M, k, v string)                     { ct.PutIf(m, v != "", k, any(v)) }
func setStr[V any](m map[string]V, k string, v V) { ct.PutIf(m, k != "", k, v) }
func mark(m map[string]bool, ks ...string)        { ct.Each(ks, func(k string) { setStr(m, k, true) }) }
func logErr(ctx context.Context, err error, msg string, kv ...any) {
	ct.DoIf(err != nil && ctx.Err() == nil, func() { slog.Warn(msg, append(kv, "error", safe(err))...) })
}
func putIf(m M, kv ...any) {
	for i := 0; i < len(kv); i += 3 {
		put(m, kv[i].(bool), kv[i+1].(string), kv[i+2])
	}
}
func putOpt(m M, kv ...any) {
	for i := 0; i < len(kv); i += 2 {
		if val := kv[i+1]; val != nil {
			if s, ok := val.(string); ok {
				putStr(m, kv[i].(string), s)
			} else if rv := reflect.ValueOf(val); !((rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Map) && rv.IsNil() || rv.Kind() == reflect.Slice && rv.Len() == 0) {
				m[kv[i].(string)] = val
			}
		}
	}
}
func addFindings(p *v.Preview, kv ...any) {
	for i := 0; i < len(kv); i += 5 {
		ct.DoIf(kv[i].(bool), func() { p.Add(kv[i+1].(string), kv[i+2].(string), kv[i+3].(string), kv[i+4].(string)) })
	}
}
func firstCode(kv ...any) string {
	for i := 0; i < len(kv); i += 2 {
		if kv[i].(bool) {
			return kv[i+1].(string)
		}
	}
	return ""
}
func decSpec[S any](r store.Record) (s S) {
	ct.Check(r.Decode(&s, nil))
	return
}
func decStat[T any](r store.Record) (t T) {
	ct.Check(r.Decode(nil, &t))
	return
}
func decSpecOK[S any](r store.Record, e error) (s S) {
	ct.Ensure(r.Decode(&s, nil) == nil, e)
	return
}
func dec[S, T any](r store.Record) (s S, t T) {
	ct.Check(r.Decode(&s, &t))
	return
}
func decOK[S, T any](r store.Record, e error) (s S, t T) {
	ct.Ensure(r.Decode(&s, &t) == nil, e)
	return
}
func errClient(err error) *v.Error {
	f, ok := errors.AsType[*v.Error](err)
	return ct.Pick(ok && f.Status < 500 && f.Status != 429, f, nil)
}
func checkPerms(ctx context.Context, auth policy.Access, who string, t v.Target, actions ...string) (g policy.Grant, err error) {
	for _, a := range actions {
		if a != "" {
			if g, err = auth.Check(ctx, who, t, v.Action{Type: a}); err != nil {
				return g, err
			}
		}
	}
	return g, nil
}
func driverAs[T any](d executor.Driver, st int, code, msg string) T {
	typed, ok := d.(T)
	fail(!ok, st, code, msg)
	return typed
}
func lastStep(steps []v.Attempt, match func(*v.Attempt) bool) *v.Attempt {
	for i := len(steps) - 1; i >= 0; i-- {
		if match(&steps[i]) {
			return &steps[i]
		}
	}
	return nil
}
func safe(err error) string {
	p, ok := errors.AsType[*v.Error](err)
	return ct.Pick(ok, ct.Deref(p).Code, cmp.Or(firstCode(errors.Is(err, store.Conflict), "VERSION_CONFLICT", errors.Is(err, store.NotFound), "NOT_FOUND"), fmt.Sprintf("%T", err)))
}

func New(db store.Store, p policy.Access, d executor.Driver) *Engine {
	return &Engine{DB: db, Policy: p, Driver: d, Retention: 30 * 24 * time.Hour, Clock: time.Now, Poll: 400 * time.Millisecond, waiting: map[string]bool{}, active: map[string]targetSchedule{}, dirty: map[string]bool{}, running: map[string]bool{}, pending: map[string]bool{}, nextProbe: map[string]time.Time{}, cancels: map[string]context.CancelFunc{}, wake: make(chan struct{}, 1), watchers: map[string]*runWatch{}}
}
func (e *Engine) setActive(id string, slot targetSchedule, del bool) {
	prev, had := e.active[id]
	delMap(e.active, del, id)
	ct.PutIf(e.active, !del, id, slot)
	ct.DoIf((had && prev != (targetSchedule{})) != (!del && slot != (targetSchedule{})), func() { e.nonZeroActive.Add(ct.Pick[int32](!del && slot != (targetSchedule{}), 1, -1)) })
}
func (e *Engine) now() time.Time { return e.Clock().UTC().Truncate(time.Millisecond) }
func (e *Engine) notify() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}
func (e *Engine) withMu(fns ...func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	do(fns...)
}
func (e *Engine) lockTargetID(id string) *sync.Mutex {
	e.globalMu.RLock()
	m, ok := e.tmu.Load(id)
	if !ok {
		m, _ = e.tmu.LoadOrStore(id, &sync.Mutex{})
	}
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu
}
func (e *Engine) unlockTarget(mu *sync.Mutex) {
	mu.Unlock()
	e.globalMu.RUnlock()
}
func (e *Engine) lockTarget(t v.Target) *sync.Mutex { return e.lockTargetID(tMeta(t).id) }
func (e *Engine) lockDelivery(name string) *sync.Mutex {
	m, ok := e.ndmu.Load(name)
	if !ok {
		m, _ = e.ndmu.LoadOrStore(name, &sync.Mutex{})
	}
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu
}
func (e *Engine) unlockDelivery(mu *sync.Mutex) { mu.Unlock() }
func (e *Engine) queueTarget(id string) {
	e.withMu(func() {
		_, ok := e.active[id]
		ct.PutIf(e.dirty, ok, id, true)
		ct.DoIf(ok, e.notify)
	})
}
func (e *Engine) authorize(c context.Context, w string, t v.Target, a string) (policy.Grant, error) {
	return e.Policy.Check(c, w, t, v.Action{Type: a})
}
func (e *Engine) readable(c context.Context, w string, t v.Target) error {
	return ct.ErrOnly(e.authorize(c, w, t, "read"))
}
func (e *Engine) readAccess(ctx context.Context, who string, t v.Target) (policy.Access, error) {
	auth, err := policy.Snapshot(ctx, e.Policy)
	ct.DoIf(err == nil, func() { _, err = auth.Check(ctx, who, t, v.Action{Type: "read"}) })
	return auth, err
}
func (e *Engine) getOpt(ctx context.Context, kind, name string) (store.Record, bool, error) {
	row, err := e.DB.Get(ctx, kind, name)
	return ct.Pick(errors.Is(err, store.NotFound), store.Record{}, row), err == nil, ct.Pick[error](errors.Is(err, store.NotFound), nil, err)
}
func (e *Engine) spawn(id, targetID string, nextProbe time.Time, run func() (bool, time.Time)) {
	ok := false
	e.withMu(func() { ok = !e.running[id] }, func() { ct.PutIf(e.running, ok, id, true) }, func() { ct.PutIf(e.nextProbe, ok && !nextProbe.IsZero(), id, nextProbe) })
	ct.DoIf(ok, func() {
		e.workers.Go(func() {
			requeue, next := run()
			e.withMu(func() { delete(e.running, id) }, func() { delete(e.cancels, id) }, func() { ct.PutIf(e.nextProbe, !next.IsZero(), id, next) })
			ct.Call1(requeue, e.queueTarget, targetID)
		})
	})
}
func (e *Engine) lockedRun(ctx context.Context, t v.Target, runID string, fn func(store.Record, *v.TargetState, *v.Run)) (err error) {
	defer ct.Catch(&err)
	defer e.unlockTarget(e.lockTarget(t))
	rec, state := ct.Must2(e.target(ctx, t, false))
	fn(rec, &state, ct.Pick(state.Run != nil && state.Run.ID == runID, state.Run, nil))
	return nil
}
func (e *Engine) revEntry(ctx context.Context, name string) cachedRev {
	if r, ok := e.revisions.get(name); ok {
		return r
	}
	r := decSpec[v.Revision](ct.Must(e.DB.Get(ctx, store.Revisions, name)))
	ct.Ensure(v.RevisionName(r.RunID, r.Number, v.Digest(r)) == name, errors.New("revision integrity mismatch"))
	idx := make(map[string]int, len(r.Plan.Steps))
	for i, s := range r.Plan.Steps {
		idx[s.ID] = i
	}
	e.revisions.put(name, cachedRev{r, idx})
	return cachedRev{r, idx}
}
func (e *Engine) setPlan(ctx context.Context, r *v.Run, plan v.Plan, who string) (err error) {
	defer ct.Catch(&err)
	rev := v.Revision{RunID: r.ID, Number: r.Revision + 1, Plan: plan, Author: who}
	name := v.RevisionName(r.ID, rev.Number, v.Digest(rev))
	ct.Must(store.Ensure(ctx, e.DB, store.Revisions, name, rev))
	r.Plan, r.Revision, r.Revisions = plan, rev.Number, append(r.Revisions, name)
	return nil
}
func (e *Engine) step(ctx context.Context, r *v.Run, a *v.Attempt) (s v.Step, err error) {
	defer ct.Catch(&err)
	ret(a.UndoOf != "", &s, v.Step{ID: a.StepID, Action: v.Action{Type: "rollback"}, Timeout: 300})
	retIf(a.RequestName != "", func() {
		info := decSpec[v.Request](ct.Must(e.DB.Get(ctx, store.Requests, a.RequestName)))
		req(info.RunID != r.ID || info.Command.Input.Action == nil, errors.New("manual action reference mismatch"))
		s = v.Step{ID: a.StepID, Action: *info.Command.Input.Action, Timeout: info.Command.Input.Timeout, TemplateDigest: info.TemplateDigest}
	})
	req(a.Revision < 1 || a.Revision > len(r.Revisions), errors.New("missing revision reference"))
	entry := e.revEntry(ctx, r.Revisions[a.Revision-1])
	i, ok := entry.idx[a.StepID]
	ct.Ensure(ok, fmt.Errorf("step %s missing in revision %d", a.StepID, a.Revision))
	return entry.rev.Plan.Steps[i], nil
}
func (e *Engine) Start(ctx context.Context) error {
	// Shut down both sets of queues before waiting for workers blocked in Get.
	defer e.workers.Wait()
	for i := range e.eventQueues {
		e.eventQueues[i] = workqueue.NewTypedDelayingQueue[v.Target]()
		defer e.eventQueues[i].ShutDown()
	}
	for i := range e.policyQueues {
		e.policyQueues[i] = workqueue.NewTypedDelayingQueue[policyDeliveryKey]()
		defer e.policyQueues[i].ShutDown()
	}
	rec, done := e.Telemetry.Recovery(ctx)
	err := e.Recover(rec)
	ct.DoIf(err == nil, func() { err = e.Collect(rec) })
	if done(err); err != nil {
		return err
	}
	e.Ready.Store(true)
	e.Telemetry.Leadership(ctx, true, true)
	defer func() {
		ct.DoIf(e.Ready.Swap(false), func() { e.Telemetry.Leadership(context.Background(), true, false) })
	}()
	goEvery := func(iv time.Duration, fn func()) {
		e.workers.Go(func() {
			t := time.NewTimer(0)
			defer t.Stop()
			for ; ; t.Reset(iv) {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					fn()
				}
			}
		})
	}
	due, pctx := map[[3]string]time.Time{}, store.Polling(ctx)
	for _, l := range [4]deliveryLane{0, 0, 1, 1} {
		e.workers.Go(func() {
			q := e.eventQueues[l]
			for t, closed := q.Get(); !closed; t, closed = q.Get() {
				delay, derr := e.deliverEvent(ctx, t, l)
				logErr(ctx, derr, "event delivery will retry", "target", t)
				ct.SetIf(&delay, ctx.Err() == nil && derr != nil, time.Second)
				ct.Call2(ctx.Err() == nil && delay >= 0, q.AddAfter, t, delay)
				q.Done(t)
			}
		})
	}
	for _, l := range [8]deliveryLane{0, 0, 0, 0, 1, 1, 1, 1} {
		e.workers.Go(func() {
			q := e.policyQueues[l]
			for item, closed := q.Get(); !closed; item, closed = q.Get() {
				delay, derr := e.deliverPolicyEvent(ctx, item.target, item.key, l)
				logErr(ctx, derr, "policy event delivery will retry", "target", item.target, "destination", item.key)
				ct.SetIf(&delay, ctx.Err() == nil && derr != nil, time.Second)
				ct.Call2(ctx.Err() == nil && delay >= 0, q.AddAfter, item, delay)
				q.Done(item)
			}
		})
	}
	goEvery(cmp.Or(e.MaintenanceInterval, time.Hour), func() { logErr(ctx, e.Compact(ctx), "history maintenance deferred") })
	ct.Call1(e.Registry != nil, e.workers.Go, func() { e.Registry.Run(ctx, e, e.Telemetry) })
	if ct.As[patrolDriver](e.Driver) != nil {
		goEvery(5*time.Second, func() {
			now, next, slots, wg := e.now(), map[[3]string]time.Time{}, make(chan struct{}, 4), sync.WaitGroup{}
			werr := store.Walk(pctx, e.DB, store.Applications, func(row store.Record) error {
				var app v.Application
				if row.Decode(&app, nil) != nil || workflow.Target(app.Target) != nil || applicationName(app.Target) != row.Name {
					return nil
				}
				p, fns := workflow.EffectivePatrol(app.Patrol), []func(context.Context, v.Target) error(nil)
				sched := func(ok bool, k string, iv int, fn func(context.Context, v.Target) error) {
					if ok {
						key := [3]string{row.Name, row.Version, k}
						hit := now.Before(due[key])
						next[key] = ct.Pick(hit, due[key], now.Add(seconds(min(86400, max(5, iv)))))
						ct.AddIf(&fns, !hit, fn)
					}
				}
				sched(p.Mode != "ignore", "p", p.IntervalSeconds, e.Patrol)
				sched(app.ArtifactPolicy.Mode != "", "a", cmp.Or(app.ArtifactPolicy.IntervalSeconds, 300), e.monitorReadiness)
				if len(fns) == 0 {
					return nil
				}
				select {
				case slots <- struct{}{}:
				case <-pctx.Done():
					return pctx.Err()
				}
				wg.Go(func() {
					defer func() { <-slots }()
					for _, fn := range fns {
						if pctx.Err() == nil {
							c, cancel := context.WithTimeout(pctx, 20*time.Second)
							logErr(pctx, fn(c, app.Target), "application check deferred", "target", app.Target)
							cancel()
						}
					}
				})
				return nil
			})
			wg.Wait()
			ct.SetIf(&due, werr == nil, next)
			logErr(pctx, werr, "application patrol inventory failed")
		})
	}
	collect, ticker := time.NewTicker(time.Hour), time.NewTicker(e.Poll)
	defer do(collect.Stop, ticker.Stop)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-collect.C:
			e.workers.Go(func() { logErr(ctx, e.Collect(ctx), "retention sweep failed") })
		case <-e.wake:
			ct.Call2(ctx.Err() == nil, e.reconcile, ctx, false)
		case <-ticker.C:
			ct.Call2(ctx.Err() == nil, e.reconcile, ctx, true)
		}
	}
}
func clone[T any](item T) (cp T) {
	ct.Check(json.Unmarshal(ct.Must(json.Marshal(item)), &cp))
	return cp
}
func (s targetSchedule) parked(r store.Record, now time.Time) bool {
	return s.version != "" && s.uid == r.UID && s.version == r.Version && (s.deadline.IsZero() || now.Before(s.deadline))
}
func (e *Engine) Tick(ctx context.Context) { e.reconcile(ctx, true) }
func (e *Engine) reconcile(ctx context.Context, full bool) {
	if e.Telemetry.HasMetrics() {
		defer e.Telemetry.Reconcile(ctx, time.Now(), full)
	}
	now, pending, targets, idle := e.now(), []string(nil), []string(nil), []string(nil)
	e.withMu(func() {
		e.Telemetry.Queues(ctx, len(e.active), len(e.pending), len(e.waiting), len(e.running), len(e.dirty))
		pending, targets = slices.Sorted(maps.Keys(e.pending)), ct.Pick(!full, slices.Sorted(maps.Keys(e.dirty)), nil)
		for _, id := range ct.Pick(full, slices.Sorted(maps.Keys(e.active)), nil) {
			s := e.active[id]
			ct.AddIf(ct.Pick(s.version != "" && !e.dirty[id] && (s.deadline.IsZero() || now.Before(s.deadline)), &idle, &targets), true, id)
		}
		clear(e.dirty)
	})
	recErr := func(kind, msg, k, val string, err error) {
		ct.DoIf(err != nil && ctx.Err() == nil, func() { e.Telemetry.ReconcileError(ctx, kind) }, func() { slog.Warn(msg, k, val, "error", safe(err)) })
	}
	_ = ct.Try(func() {
		ct.Each(pending, func(k string) {
			req(ctx.Err() != nil, nil)
			row, ok, err := e.getOpt(ctx, store.Requests, k)
			ct.DoIf(err == nil && !ok, func() { e.withMu(func() { delete(e.pending, k) }) })
			ct.DoIf(err == nil && ok, func() { _, err = e.process(ctx, row, true) })
			recErr("command", "request reconciliation", "key", k, err)
		})
		req(ctx.Err() != nil, nil)
		if len(idle) > 0 {
			if vs := store.IndexTargets(ctx, e.DB, idle).Versions; len(vs) > 0 {
				now = e.now()
				drop := func(id string) bool { return vs[id].Version != "" && e.active[id].parked(vs[id], now) }
				e.withMu(func() { idle = slices.DeleteFunc(idle, drop) })
			}
			targets = append(targets, idle...)
		}
		ct.Each(targets, func(id string) {
			req(ctx.Err() != nil, nil)
			recErr("target", "target reconciliation", "target", id, e.tick(ctx, id))
		})
	})
}
func (e *Engine) tick(ctx context.Context, id string) (err error) {
	defer e.unlockTarget(e.lockTargetID(id))
	row, gerr := e.DB.Get(ctx, store.Targets, id)
	if gerr != nil {
		return gerr
	}
	now := e.now()
	e.mu.Lock()
	slot := e.active[id]
	e.mu.Unlock()
	if slot.parked(row, now) {
		return nil
	}
	defer ct.Catch(&err)
	state := decStat[v.TargetState](row)
	ctx, r := e.Telemetry.Resume(ctx, state.TraceParent), state.Run
	retIf(r == nil, func() { e.withMu(func() { delete(e.waiting, id) }, func() { e.setActive(id, targetSchedule{}, true) }) })
	ct.DoIf(state.Pending != nil || slot.needsProjection || r.Finished(), func() { row = ct.Must(e.project(ctx, row, &state)) })
	retIf(r.Finished(), func() { e.retire(r, id) })
	retIf(r.Repair != nil, func() { e.scheduleRepair(ctx, r, now) })
	changed, a := expireDelegation(r, now), r.Control.Assignment
	ct.DoIf(a != nil && ct.OneOf(a.Status, "Offered", "Claimed") && !now.Before(a.Until) && canCoordinateFast(r, len(r.Blockers()) == 0), func() { a.Status, a.OfferedTo, changed, r.Control.Epoch = "Expired", "", true, r.Control.Epoch+1 }, func() { r.Event(now, "agentcd", "assignmentExpired", "", a.Owner) })
	for i := range r.Steps {
		if st := &r.Steps[i]; st.State == v.Started && !st.Sent && !canDispatch(r, st, now) {
			var running bool
			e.withMu(func() { running = e.running[st.ID] })
			ct.DoIf(!running, func() { freezeAttempt(r, st, now) }, func() { changed = true })
		}
	}
	c1, c2 := e.checkProtection(r, now), e.guardRelease(r, now)
	changed = changed || c1 || c2
	if r.Control.Mode == v.Draining && len(r.Blockers()) == 0 {
		done, herr := e.runHandoff(ctx, r, now)
		ct.DoIf(clientFault(herr) != nil, func() { suspend(r, now, herr.Error()) })
		changed = changed || done || herr != nil
	}
	if r.Control.Mode == v.Managed && !r.Finished() {
		if x := r.Restore; x != nil && x.State == v.Running {
			_ = ct.Try(func() {
				if a := lastStep(r.Steps, func(a *v.Attempt) bool { return a.UndoOf != "" }); a != nil && x.Cursor < len(x.Operations) && a.UndoOf == x.Operations[x.Cursor] {
					req(a.State == v.Started, nil)
					readyTimeout := 300
					if a.UndoOf == "hook:postRollback" && r.Release != nil && r.Release.Hooks != nil {
						if pr, ok := r.Release.Hooks.Specs["postRollback"]; ok && pr.TimeoutSeconds > 0 {
							readyTimeout = pr.TimeoutSeconds
						}
					}
					retIf(a.State == v.Ready, func() { a.Actor, a.Epoch, a.State, changed = x.Actor, r.Control.Epoch, v.Started, true }, func() { a.StartedAt, a.Deadline = now, new(now.Add(seconds(readyTimeout))) })
					retIf(a.State == v.Unknown, func() { suspend(r, now, "rollback result unknown: "+a.ID) }, func() { changed = true })
					retIf(a.State != v.Succeeded && a.ID != x.RetryOf, func() { x.State, changed = v.Failed, true }, func() { workflow.End(r, v.Failed, now) })
					x.Cursor += ct.Pick(a.State == v.Succeeded, 1, 0)
				}
				retIf(x.Cursor >= len(x.Operations), func() { x.State, changed = v.Completed, true }, func() { workflow.End(r, v.Completed, now) })
				ref := x.Operations[x.Cursor]
				stepDef := v.Step{ID: fmt.Sprintf("__restore_%d_%d", x.Cursor, len(r.Steps)), Action: v.Action{Type: "rollback"}, Timeout: 300}
				if ref == "hook:postRollback" && r.Release != nil && r.Release.Hooks != nil {
					pr := r.Release.Hooks.Specs["postRollback"]
					stepDef.Action, stepDef.Timeout, stepDef.TemplateDigest = v.Action{Type: "job", Template: pr.Template}, cmp.Or(pr.TimeoutSeconds, 60), pr.TemplateDigest
				}
				next := workflow.Start(r, stepDef, 1, 1, r.Revision, x.Actor, now)
				x.RetryOf, next.UndoOf, changed = "", ref, true
				prefix, _, ok := strings.Cut(next.UndoOf, ":")
				ct.SetIf(&next.Type, ok && ct.OneOf(prefix, "endpoints", "ready", "drain"), prefix)
				r.Steps = append(r.Steps, next)
			})
		} else if r.Restore == nil {
			for range workflow.MaxParallel {
				if !workflow.Advance(r, now, func(a *v.Attempt) v.Step { return ct.Must(e.step(ctx, r, a)) }) {
					break
				}
				if changed = true; r.Control.Mode != v.Managed || r.Finished() {
					break
				}
			}
		}
	}
	if r.Release != nil && r.State == v.Completed && r.Finished() {
		rel := r.Release
		if verr := ct.Try(func() {
			app, digest, aerr := e.appSpec(ctx, r.Target)
			checkNF(aerr, 409, "APP_STALE", "application definition changed during release")
			fail(workflow.Topology(app) != rel.TopologyDigest || r.Restore == nil && digest != rel.ApplicationDigest, 409, "APP_STALE", "application definition changed during release")
			ct.Check(e.Driver.Verify(ctx, r))
			if expected := ct.Pick(r.Restore != nil, rel.Stable, &rel.Candidate); expected != nil {
				ct.Check(driverAs[applicationDriver](e.Driver, 503, "EXECUTOR_UNAVAILABLE", "missing lifecycle executor").CheckStable(ctx, app, *expected))
			}
			fail(r.Restore == nil && !approvedRelease(r), 409, "GATE_REQUIRED", "promotion gates are incomplete")
		}); verr != nil {
			ct.Check(ctx.Err())
			clientFault(verr)
			changed = true
			if r.Restore != nil {
				r.Restore.State = v.Failed
				workflow.End(r, v.Failed, now)
				r.Event(now, r.Restore.Actor, "restoreVerificationFailed", "", safe(verr))
			} else {
				r.EndedAt = nil
				e.trip(r, now, "verifyStable", "PROMOTION_BLOCKED", safe(verr))
			}
		}
	}
	if changed {
		row = e.commit(ctx, row, &state)
		retIf(r.Finished(), func() { e.retire(r, id) })
		slog.Info("target advanced", "run", r.ID, "revision", r.Revision, "epoch", r.Control.Epoch, "mode", r.Control.Mode, "state", r.State)
	}
	var next targetSchedule
	if r.State == v.WaitingDecision && r.Control.Mode == v.Managed && r.Control.Handoff == nil && r.Restore == nil {
		ct.SetIf(&next.deadline, r.Control.Assignment != nil && ct.OneOf(r.Control.Assignment.Status, "Claimed", "Offered"), ct.Deref(r.Control.Assignment).Until)
		for i := range r.Steps {
			st := &r.Steps[i]
			if ct.OneOf(st.State, v.Started, v.Unknown, v.Ready) || st.State == v.Waiting && st.Type != "decision" {
				next = targetSchedule{}
				break
			}
			ct.SetIf2(&next.uid, &next.version, st.State == v.Waiting, row.UID, row.Version)
			ct.SetIf(&next.deadline, st.State == v.Waiting && st.Deadline != nil && (next.deadline.IsZero() || st.Deadline.Before(next.deadline)), ct.Deref(st.Deadline))
		}
	}
	e.withMu(func() { e.setActive(id, next, false) })
	for i := range r.Steps {
		a, run, skip, cancel := &r.Steps[i], false, false, context.CancelFunc(nil)
		if recheckable(a) {
			e.withMu(func() { skip = e.running[a.ID] || now.Before(e.nextProbe[a.ID]) })
			if !skip && (a.EndedAt == nil || !now.Before(a.EndedAt.Add(recheckInterval))) {
				w := ct.Must(e.item(ctx, r, a))
				e.spawn(a.ID, tMeta(w.Target).id, now.Add(recheckInterval), func() (bool, time.Time) {
					dl, c := context.WithTimeout(ctx, 8*time.Second)
					defer c()
					op := e.probe(dl, w)
					if dl.Err() != nil {
						return false, time.Time{}
					}
					perr := e.lockedRun(ctx, w.Target, w.RunID, func(rec store.Record, st *v.TargetState, cur *v.Run) {
						req(cur == nil || cur.Finished(), nil)
						att := cur.Find(op.ID)
						req(att == nil || !recheckable(att) || v.Digest(att.Operation) != v.Digest(w.Attempt.Operation), nil)
						ct.DoIf(st.Pending != nil, func() { rec = ct.Must(e.project(ctx, rec, st)) })
						ct.DoIf(recordProbe(cur, att, w.Step, op, e.now()), func() { e.commit(ctx, rec, st) })
					})
					logErr(ctx, perr, "observation checkpoint failed", "operation", op.ID)
					return perr == nil, time.Time{}
				})
			}
			continue
		}
		e.withMu(func() { delete(e.nextProbe, a.ID) }, func() { run, cancel = e.running[a.ID], e.cancels[a.ID] })
		ct.DoIf(a.State == v.Started && run && cancel != nil && r.Control.Handoff != nil && r.Control.Handoff.CancelActive, func() { cancel() })
		if a.State == v.Started && !run {
			w := ct.Must(e.item(ctx, r, a))
			e.spawn(a.ID, tMeta(w.Target).id, time.Time{}, func() (bool, time.Time) { return e.worker(ctx, w), time.Time{} })
		}
	}
	return nil
}
func (e *Engine) retire(r *v.Run, id string) {
	e.withMu(func() { delMap(e.waiting, true, id) }, func() { e.setActive(id, targetSchedule{}, true) }, func() { delMap(e.dirty, true, id) }, func() { delMap(e.nextProbe, true, r.ID) }, func() { ct.Each(r.Steps, func(a v.Attempt) { delete(e.nextProbe, a.ID) }) })
	ct.Each(r.Revisions, e.revisions.del)
}
func (e *Engine) target(ctx context.Context, t v.Target, create bool) (rec store.Record, state v.TargetState, err error) {
	defer ct.Catch(&err)
	id := tMeta(t).id
	rec, err = e.DB.Get(ctx, store.Targets, id)
	ct.DoIf(create && errors.Is(err, store.NotFound), func() { rec, err = store.Ensure(ctx, e.DB, store.Targets, id, t) })
	ct.Check(err)
	ct.Check(decodeTarget(rec, t, &state))
	req(state.Run != nil && state.Run.Target != t, errRunMismatch)
	return rec, state, nil
}
func decodeTarget(rec store.Record, t v.Target, status any) error {
	var actual v.Target
	return cmp.Or(rec.Decode(&actual, status), ct.Pick(actual != t, errTargetMismatch, nil))
}
func (e *Engine) commit(ctx context.Context, rec store.Record, state *v.TargetState) store.Record {
	return ct.Must(e.project(ctx, ct.Must(e.save(ctx, rec, state)), state))
}
func (e *Engine) save(ctx context.Context, rec store.Record, state *v.TargetState) (updated store.Record, err error) {
	defer ct.Catch(&err)
	before, now, r, changed := decStat[v.TargetState](rec), e.now(), state.Run, false
	ct.DoIf(r != nil, func() {
		armProtection(r, now)
		if rel, app := r.Release, state.Application; rel != nil && r.Finished() && (before.Run == nil || before.Run.ID != r.ID || !before.Run.Finished()) {
			req(app == nil || app.LastRelease != r.ID, errors.New("inconsistent release head"))
			switch {
			case ct.OneOf(rel.Result, "Adopted", "Rebaselined"):
				req(r.State != v.Completed || app.Stable == nil || app.Stable.Adopted == nil || app.Stable.RunID != r.ID || rel.PromotedAt != nil || rel.Stable != nil || r.Restore != nil, errors.New("inconsistent adoption"))
			case r.State == v.Completed && r.Restore == nil:
				req(rel.Incident != nil || !approvedRelease(r) || app.Generation != rel.Generation || r.EndedAt == nil, errors.New("incomplete release reached promotion"))
				app.RecoveryRun, app.Previous, app.Stable, app.TopologyDigest, rel.PromotedAt, rel.Result = "", app.Stable, &rel.Candidate, rel.TopologyDigest, r.EndedAt, "Promoted"
				r.Event(*r.EndedAt, r.Subject, "promoted", "", rel.Candidate.Version)
			case r.State == v.Completed && r.Restore != nil && r.Restore.State == v.Completed:
				app.RecoveryRun, rel.Result, rel.RestoredAt = "", "Restored", r.EndedAt
				ct.DoIf(app.Stable != nil && app.Stable.RunID == rel.Candidate.RunID, func() { app.Previous, app.Stable = app.Stable, rel.Stable }, func() { ct.SetIf(&app.TopologyDigest, app.Stable == nil, "") })
				r.Event(*r.EndedAt, r.Restore.Actor, "restored", "", ct.Pick(app.Stable != nil, ct.Deref(app.Stable).Version, "unreleased"))
			default:
				recov := r.Restore != nil || workflow.HasRestorableWrite(r)
				app.RecoveryRun, rel.Result = ct.Pick(recov, r.ID, ""), ct.Pick(recov, "RecoveryRequired", "NotPromoted")
			}
			ct.DoIf(!ct.OneOf(rel.Result, "Adopted", "Rebaselined"), func() { app.Generation, rel.Protection = app.Generation+1, nil })
		}
		ct.EachPtr(r.Steps, func(a *v.Attempt) {
			p := ct.Pick(before.Run != nil && before.Run.ID == r.ID, func() *v.Attempt { return before.Run.Find(a.ID) }, func() *v.Attempt { return nil })()
			chg := a.Job != nil && a.Sent && a.Job.Effect.Type != "" && a.Job.Effect.Type != "none" && (a.State == v.Unknown || operationTerminal(a.State)) && (p == nil || p.State != a.State || !p.Sent || p.Evidence != a.Evidence)
			ct.DoIf(chg, func() { state.RollbackLimits = updateLimit(state.RollbackLimits, r.ID, a) })
			ct.DoIf(chg && r.Release != nil, func() { r.Release.RollbackLimits = slices.Clone(state.RollbackLimits) })
		})
		if rel := r.Release; rel != nil && (!r.Finished() || rel.FinalOutcome == nil) {
			ifElse(!r.Finished(), func() { rel.FinalOutcome = nil }, func() {
				o := deliveryOutcome(r, now)
				ct.SetIf(&o.StableVersion, state.Application != nil, ct.Deref(ct.Deref(state.Application).Stable).Version)
				rel.FinalOutcome = &o
			})
		}
		if old := before.Run; old == nil || old.ID != r.ID {
			r.Sequence, changed = 1, true
			ct.EachPtr(r.Steps, func(a *v.Attempt) { a.ChangedAt = 1 })
		} else {
			changed = len(old.Steps) != len(r.Steps) || old.State != r.State || old.Revision != r.Revision || old.Sequence != r.Sequence || old.Control.Epoch != r.Control.Epoch || old.Control.Mode != r.Control.Mode || old.Control.Holder != r.Control.Holder || len(old.History) != len(r.History) || (old.EndedAt == nil) != (r.EndedAt == nil)
			for i := range r.Steps {
				ct.SetIf2(&changed, &r.Steps[i].ChangedAt, i >= len(old.Steps) || v.Digest(old.Steps[i]) != v.Digest(r.Steps[i]), true, old.Sequence+1)
			}
			ct.DoIf(!changed, func() {
				oa, ob := *old, *r
				oa.Steps, ob.Steps = nil, nil
				changed = !reflect.DeepEqual(&oa, &ob)
			})
			ct.SetIf(&r.Sequence, changed, old.Sequence+1)
		}
	})
	ct.DoIf(changed, func() { ct.Check(e.recordTransitions(ctx, before.Run, state)) })
	ct.DoIf(r != nil, func() { e.withMu(func() { e.setActive(rec.Name, targetSchedule{needsProjection: true}, false) }) })
	updated = ct.Must(e.updateTarget(ctx, rec, *state, before.Feed.Sequence))
	ct.DoIf(e.Telemetry.HasMetrics(), func() {
		wait := r != nil && !r.Finished() && r.State == v.WaitingDecision
		e.withMu(func() { ct.PutIf(e.waiting, wait, rec.Name, true) }, func() { delMap(e.waiting, !wait, rec.Name) })
	})
	e.Telemetry.Committed(ctx, before.Run, r)
	ct.Call1(changed, e.broadcast, ct.Deref(r).ID)
	ct.Call1(changed && before.Run != nil && before.Run.ID != r.ID, e.broadcast, ct.Deref(before.Run).ID)
	return updated, nil
}
func (e *Engine) project(ctx context.Context, rec store.Record, state *v.TargetState) (out store.Record, err error) {
	auxiliary, run := state.Pending != nil && state.Pending.CatalogRun != nil, state.Run
	if auxiliary {
		run = state.Pending.CatalogRun
	}
	if run == nil {
		return rec, nil
	}
	ref := v.RunRef{ID: run.ID, Target: run.Target, Subject: run.Subject}
	row, gerr := e.DB.Get(ctx, store.Runs, run.ID)
	if gerr == nil && state.Pending == nil {
		if c, ok := e.projCache.get(run.ID); ok && sameStr(row.UID, c.uid) && sameStr(row.Version, c.version) && len(row.Spec) == c.specLen && len(row.Status) == c.statusLen && (row.UID != "" && row.Version != "" || bytes.Equal(row.Spec, c.spec) && bytes.Equal(row.Status, c.status)) {
			if !sameStr(c.owner.ID, ref.ID) || !sameStr(c.owner.Subject, ref.Subject) || !sameStr(c.owner.Target.Namespace, ref.Target.Namespace) || !sameStr(c.owner.Target.App, ref.Target.App) {
				return rec, errors.New("run identity mismatch")
			}
			if c.run != nil && runsJSONEqual(run, c) && (run.Release == nil || run.Release.Incident == nil || run.Release.Candidate.RunID != run.ID) && e.nonZeroActive.Load() == 0 {
				return rec, nil
			}
		}
	}
	out = rec
	defer ct.Catch(&err)
	ct.DoIf(state.Pending != nil && run.Release != nil && run.Release.Result == "Adopted", func() {
		orig := run.Release.Candidate.Adopted
		req(orig == nil, errors.New("missing adoption snapshot"))
		i := slices.IndexFunc(orig.Resources, func(b v.Baseline) bool { return b.Resource.Kind == "Deployment" })
		req(i < 0 || orig.Resources[i].UID == "", errors.New("missing deployment identity"))
		ct.Each(orig.Resources, func(b v.Baseline) {
			brow := ct.Must(store.Ensure(ctx, e.DB, store.Bindings, b.Resource.BindingName(run.Target.Namespace), v.Binding{Target: run.Target, Resource: b.Resource}))
			ct.Check(checkClaim(brow, run.Target, b))
			want := v.BindingState{UID: b.UID}
			ct.SetIf(&want.Original, b.Resource.Kind == "Service", &v.OriginalBackend{DeploymentUID: orig.Resources[i].UID, SelectorDigest: orig.SelectorDigestFor(b.Resource.Name)})
			ct.DoIf(v.Digest(want) != v.Digest(decStat[v.BindingState](brow)), func() { ct.Must(e.DB.Update(ctx, store.Bindings, brow, want)) })
		})
	})
	ct.DoIf(errors.Is(gerr, store.NotFound), func() { row, gerr = store.Ensure(ctx, e.DB, store.Runs, run.ID, ref) })
	ct.Check(gerr)
	cached := false
	if c, ok := e.projCache.get(run.ID); ok && row.UID == c.uid && row.Version == c.version && len(row.Spec) == c.specLen && len(row.Status) == c.statusLen && (row.UID != "" && row.Version != "" || bytes.Equal(row.Spec, c.spec) && bytes.Equal(row.Status, c.status)) {
		req(c.owner != ref, errors.New("run identity mismatch"))
		cached = c.run != nil && runsJSONEqual(run, c)
	}
	ct.DoIf(!cached, func() {
		owner := decSpec[v.RunRef](row)
		req(owner != ref, errors.New("run identity mismatch"))
		e.runTargets.put(run.ID, tMeta(run.Target))
		want, recorded := ct.Must(json.Marshal(run)), v.Run{}
		same := bytes.Equal(row.Status, want)
		ct.DoIf(!same && row.Decode(nil, &recorded) == nil && recorded.Sequence == run.Sequence, func() {
			got, merr := json.Marshal(&recorded)
			same = merr == nil && bytes.Equal(got, want)
		})
		ct.DoIf(!same, func() { row = ct.Must(e.DB.Update(ctx, store.Runs, row, json.RawMessage(want))) })
		if ent := snapshotProjEntry(row, owner, run); ent != nil {
			e.projCache.put(run.ID, ent)
		}
	})
	ct.DoIf(run.Release != nil && run.Release.Incident != nil && run.Release.Candidate.RunID == run.ID, func() {
		if _, ok := e.announced.get(run.ID); !ok {
			i := run.Release.Incident
			slog.Warn("release incident recorded", "run", run.ID, "target", run.Target.String(), "step", i.StepID, "code", i.Code, "action", i.Action, "openedAt", i.At)
			ct.Call1(e.Notice != nil, e.Notice, run.ID)
			e.announced.put(run.ID, true)
		}
	})
	ct.DoIf(state.Pending != nil, func() {
		receipt := state.Pending
		reqRow := ct.Must(e.DB.Get(ctx, store.Requests, receipt.Name))
		prior := decStat[v.RequestState](reqRow)
		pend := ct.OneOf(prior.State, "", "Pending")
		req(!pend && (prior.State != "Applied" || prior != receipt.Result), errors.New("inconsistent command receipt"))
		ct.DoIf(pend, func() { ct.Must(e.DB.Update(ctx, store.Requests, reqRow, receipt.Result)) })
		state.Pending = nil
		out = ct.Must(e.DB.Update(ctx, store.Targets, rec, *state))
		e.withMu(func() { delete(e.pending, reqRow.Name) })
	})
	zero := targetSchedule{}
	ct.DoIf(!auxiliary && e.nonZeroActive.Load() != 0, func() {
		e.withMu(func() { ct.DoIf(e.active[out.Name] != zero, func() { e.setActive(out.Name, zero, false) }) })
	})
	return out, nil
}
func snapshotProjEntry(row store.Record, owner v.RunRef, r *v.Run) *projEntry {
	if r == nil || len(r.History) != 0 || r.Approval != nil || r.Repair != nil || r.Restore != nil || len(r.Baselines) != 0 || r.Plan.Protect != nil || r.Control.Handoff != nil || r.Control.Assignment != nil || r.Release != nil && (r.Release.Candidate.Adopted != nil || r.Release.Stable != nil || r.Release.Approval != nil || r.Release.Incident != nil || r.Release.Protection != nil || r.Release.FinalOutcome != nil || r.Release.Hooks != nil || len(r.Release.RollbackLimits) != 0) {
		return nil
	}
	cp := *r
	cp.EndedAt, cp.Control.LeaseUntil, cp.Revisions, cp.Plan.Steps, cp.Steps, cp.Release = ptr(r.EndedAt), ptr(r.Control.LeaseUntil), slices.Clone(r.Revisions), nil, nil, ptr(r.Release)
	if cp.Release != nil {
		cp.Release.PromotedAt, cp.Release.RestoredAt = ptr(cp.Release.PromotedAt), ptr(cp.Release.RestoredAt)
	}
	ps := ct.Pick[[]projPlanStep](r.Plan.Steps == nil, nil, make([]projPlanStep, len(r.Plan.Steps)))
	for i := range r.Plan.Steps {
		s, a := &r.Plan.Steps[i], &r.Plan.Steps[i].Action
		if len(s.TemplateDigest)|len(s.OnFailure)|s.Timeout|s.Retries|s.Backoff|len(s.Needs)|len(s.RetryOn)|len(a.Image)|len(a.Container)|len(a.Track)|len(a.ConfigMap)|len(a.Secret)|len(a.Host)|len(a.Path)|len(a.Service)|len(a.Class)|len(a.Template)|len(a.SourceRunID)|len(a.Data)|len(a.Ports)|len(a.LocalTrafficMode)|a.Port|a.TargetPort|a.Seconds|a.MinReady|a.DrainSeconds != 0 || a.Traffic != nil || a.Replicas != nil {
			return nil
		}
		ps[i] = projPlanStep{s.ID, s.Action.Type, s.Action.Name, s.Needs == nil}
	}
	ss, sKVs, bKVs, iKVs, fKVs := ct.Pick[[]projStep](r.Steps == nil, nil, make([]projStep, len(r.Steps))), []projStrKV(nil), []projNumKV(nil), []projNumKV(nil), []projNumKV(nil)
	for i := range r.Steps {
		a := &r.Steps[i]
		if len(a.RequestName)|len(a.UndoOf)|len(a.OnFailure)|len(a.Decision)|len(a.BusinessVerdict)|len(a.DecidedBy)|len(a.DecisionReason)|len(a.Code)|len(a.Message)|len(a.Evidence)|len(a.PolicyVersion)|len(a.TemplateDigest)|len(a.ObservedUID)|len(a.EvidenceRefs) != 0 || a.Manual || a.Retryable || a.RetryAt != nil || a.Review != nil || a.Change != nil || a.Job != nil {
			return nil
		}
		for k, val := range a.Result {
			switch x := val.(type) {
			case string:
				sKVs = append(sKVs, projStrKV{k, x, uint32(i)})
			case bool:
				bKVs = append(bKVs, projNumKV{k, ct.Pick[uint64](x, 1, 0), uint32(i)})
			case int:
				iKVs = append(iKVs, projNumKV{k, uint64(x), uint32(i)})
			case float64:
				if x != x {
					return nil
				}
				fKVs = append(fKVs, projNumKV{k, math.Float64bits(x), uint32(i)})
			default:
				return nil
			}
		}
		ss[i] = projStep{a.ID, a.Type, a.State, a.StepID, a.Actor, a.Sent, a.EndedAt != nil, a.Deadline != nil, a.Result == nil, a.Iteration, a.Number, a.Revision, len(a.Result), a.Epoch, a.ChangedAt, a.StartedAt, ct.Deref(a.EndedAt), ct.Deref(a.Deadline)}
	}
	return &projEntry{row.UID, row.Version, len(row.Spec), len(row.Status), row.Spec, row.Status, owner, &cp, ps, ss, sKVs, bKVs, iKVs, fKVs}
}
func runsJSONEqual(a *v.Run, c *projEntry) bool {
	b := c.run
	if a == nil || len(a.History) != 0 || !sameStr(a.ID, b.ID) || !sameStr(a.Target.Namespace, b.Target.Namespace) || !sameStr(a.Target.App, b.Target.App) || !sameStr(a.Subject, b.Subject) || !sameStr(a.State, b.State) || a.Sequence != b.Sequence || a.Revision != b.Revision || a.HistoryFloor != b.HistoryFloor || a.Archived != b.Archived || !sameStr(a.ExternalTaskID, b.ExternalTaskID) || !sameStr(a.AppMode, b.AppMode) || a.Created != b.Created || !ptrEq(a.EndedAt, b.EndedAt) || a.Approval != nil || a.Repair != nil || a.Restore != nil || len(a.Baselines) != 0 || a.Plan.Protect != nil || (a.Revisions == nil) != (b.Revisions == nil) || len(a.Revisions) != len(b.Revisions) || (a.Steps == nil) != (c.steps == nil) || len(a.Steps) != len(c.steps) || (a.Plan.Steps == nil) != (c.planSteps == nil) || len(a.Plan.Steps) != len(c.planSteps) {
		return false
	}
	for i := range a.Revisions {
		if !sameStr(a.Revisions[i], b.Revisions[i]) {
			return false
		}
	}
	ca, cb := &a.Control, &b.Control
	if ca.Epoch != cb.Epoch || !sameStr(ca.Mode, cb.Mode) || !sameStr(ca.Holder, cb.Holder) || !sameStr(ca.Reason, cb.Reason) || !sameStr(ca.PolicyVersion, cb.PolicyVersion) || ca.Handoff != nil || ca.Assignment != nil || !ptrEq(ca.LeaseUntil, cb.LeaseUntil) || (a.Release == nil) != (b.Release == nil) {
		return false
	}
	if ra, rb := a.Release, b.Release; ra != nil {
		ac, bc := &ra.Candidate, &rb.Candidate
		if !sameStr(ra.Parent, rb.Parent) || !sameStr(ra.Result, rb.Result) || !sameStr(ra.Strategy, rb.Strategy) || !sameStr(ra.ApplicationDigest, rb.ApplicationDigest) || !sameStr(ra.TopologyDigest, rb.TopologyDigest) || ra.Generation != rb.Generation || ra.Risk != rb.Risk || ra.ApprovalPolicy != rb.ApprovalPolicy || ra.ArtifactPolicy != rb.ArtifactPolicy || !ptrEq(ra.PromotedAt, rb.PromotedAt) || !ptrEq(ra.RestoredAt, rb.RestoredAt) || ac.Adopted != nil || ac.Replicas != bc.Replicas || !sameStr(ac.RunID, bc.RunID) || !sameStr(ac.Version, bc.Version) || !sameStr(ac.Image, bc.Image) || !sameStr(ac.ConfigMap, bc.ConfigMap) || !sameStr(ac.ArtifactDigest, bc.ArtifactDigest) || !sameStr(ac.ConfigDigest, bc.ConfigDigest) || !sameStr(ac.Slot.Deployment, bc.Slot.Deployment) || !sameStr(ac.Slot.Track, bc.Slot.Track) || ra.Stable != nil || ra.Approval != nil || ra.Incident != nil || ra.Protection != nil || ra.FinalOutcome != nil || ra.Hooks != nil || len(ra.RollbackLimits) != 0 {
			return false
		}
	}
	planSteps, bPlanSteps := a.Plan.Steps, c.planSteps[:len(a.Plan.Steps)]
	for i := range planSteps {
		sa, pb := &planSteps[i], &bPlanSteps[i]
		ac := &sa.Action
		if (uintptr(unsafe.Pointer(unsafe.StringData(sa.ID)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.id))))|(uintptr(unsafe.Pointer(unsafe.StringData(ac.Type)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.typ))))|(uintptr(unsafe.Pointer(unsafe.StringData(ac.Name)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.name))))|uintptr(len(sa.ID)^len(pb.id))|uintptr(len(ac.Type)^len(pb.typ))|uintptr(len(ac.Name)^len(pb.name)) != 0 {
			if !sameStr(sa.ID, pb.id) || !sameStr(ac.Type, pb.typ) || !sameStr(ac.Name, pb.name) {
				return false
			}
		}
		if (sa.Needs == nil) != pb.needsNil || len(sa.TemplateDigest)|len(sa.OnFailure)|sa.Timeout|sa.Retries|sa.Backoff|len(sa.Needs)|len(sa.RetryOn)|len(ac.Image)|len(ac.Container)|len(ac.Track)|len(ac.ConfigMap)|len(ac.Secret)|len(ac.Host)|len(ac.Path)|len(ac.Service)|len(ac.Class)|len(ac.Template)|len(ac.SourceRunID)|len(ac.Data)|len(ac.Ports)|len(ac.LocalTrafficMode)|ac.Port|ac.TargetPort|ac.Seconds|ac.MinReady|ac.DrainSeconds != 0 || uintptr(unsafe.Pointer(ac.Traffic))|uintptr(unsafe.Pointer(ac.Replicas)) != 0 {
			return false
		}
	}
	steps, bSteps := a.Steps, c.steps[:len(a.Steps)]
	for i := range steps {
		sa, pb := &steps[i], &bSteps[i]
		if (uintptr(unsafe.Pointer(unsafe.StringData(sa.ID)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.id))))|(uintptr(unsafe.Pointer(unsafe.StringData(sa.Type)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.typ))))|(uintptr(unsafe.Pointer(unsafe.StringData(sa.State)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.state))))|(uintptr(unsafe.Pointer(unsafe.StringData(sa.StepID)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.stepID))))|(uintptr(unsafe.Pointer(unsafe.StringData(sa.Actor)))^uintptr(unsafe.Pointer(unsafe.StringData(pb.actor))))|uintptr(len(sa.ID)^len(pb.id))|uintptr(len(sa.Type)^len(pb.typ))|uintptr(len(sa.State)^len(pb.state))|uintptr(len(sa.StepID)^len(pb.stepID))|uintptr(len(sa.Actor)^len(pb.actor)) != 0 {
			if !sameStr(sa.ID, pb.id) || !sameStr(sa.Type, pb.typ) || !sameStr(sa.State, pb.state) || !sameStr(sa.StepID, pb.stepID) || !sameStr(sa.Actor, pb.actor) {
				return false
			}
		}
		if uint64(sa.Iteration^pb.iter)|uint64(sa.Number^pb.num)|uint64(sa.Revision^pb.rev)|uint64(sa.Epoch^pb.epoch)|uint64(sa.ChangedAt^pb.changedAt)|uint64(len(sa.Result)^pb.resLen)|uint64(len(sa.RequestName)|len(sa.UndoOf)|len(sa.OnFailure)|len(sa.Decision)|len(sa.BusinessVerdict)|len(sa.DecidedBy)|len(sa.DecisionReason)|len(sa.Code)|len(sa.Message)|len(sa.Evidence)|len(sa.PolicyVersion)|len(sa.TemplateDigest)|len(sa.ObservedUID)|len(sa.EvidenceRefs)) != 0 || uintptr(unsafe.Pointer(sa.RetryAt))|uintptr(unsafe.Pointer(sa.Review))|uintptr(unsafe.Pointer(sa.Change))|uintptr(unsafe.Pointer(sa.Job)) != 0 || sa.Sent != pb.sent || sa.Manual || sa.Retryable || (sa.Result == nil) != pb.rNil || sa.StartedAt != pb.startedAt || (sa.EndedAt != nil) != pb.hasEnded || pb.hasEnded && *sa.EndedAt != pb.endedAt || (sa.Deadline != nil) != pb.hasDead || pb.hasDead && *sa.Deadline != pb.deadline {
			return false
		}
	}
	sKVs, bKVs, iKVs, fKVs := c.sKVs, c.bKVs, c.iKVs, c.fKVs
	for j := range sKVs {
		kv := &sKVs[j]
		if x, ok := steps[kv.idx].Result[kv.k].(string); !ok || !sameStr(x, kv.s) {
			return false
		}
	}
	for j := range bKVs {
		kv := &bKVs[j]
		if x, ok := steps[kv.idx].Result[kv.k].(bool); !ok || x != (kv.n != 0) {
			return false
		}
	}
	for j := range iKVs {
		kv := &iKVs[j]
		if x, ok := steps[kv.idx].Result[kv.k].(int); !ok || uint64(x) != kv.n {
			return false
		}
	}
	for j := range fKVs {
		kv := &fKVs[j]
		if x, ok := steps[kv.idx].Result[kv.k].(float64); !ok || math.Float64bits(x) != kv.n {
			return false
		}
	}
	return true
}
func (e *Engine) runTargetEnt(ctx context.Context, id string) (ent *targetMeta, err error) {
	if !workflow.Name(id) {
		return nil, v.Err(400, "INVALID_RUN", "invalid run ID")
	}
	if ent, ok := e.runTargets.get(id); ok {
		return ent, nil
	}
	defer ct.Catch(&err)
	ref := decSpec[v.RunRef](ct.Must(e.DB.Get(ctx, store.Runs, id)))
	req(ref.ID != id || workflow.Target(ref.Target) != nil, errors.New("run reference mismatch"))
	ent = tMeta(ref.Target)
	e.runTargets.put(id, ent)
	return ent, nil
}
func (e *Engine) readRun(ctx context.Context, id string) (r *v.Run, err error) {
	defer ct.Catch(&err)
	return e.runAt(ctx, ct.Must(e.runTargetEnt(ctx, id)).target, id)
}
func (e *Engine) runAt(ctx context.Context, t v.Target, id string) (r *v.Run, err error) {
	defer ct.Catch(&err)
	_, state := ct.Must2(e.target(ctx, t, false))
	ret(state.Run != nil && state.Run.ID == id, &r, state.Run)
	return e.archivedRun(ctx, t, id)
}
func (e *Engine) archivedRun(ctx context.Context, t v.Target, id string) (out *v.Run, err error) {
	defer ct.Catch(&err)
	ref, r := dec[v.RunRef, v.Run](ct.Must(e.DB.Get(ctx, store.Runs, id)))
	reqAny(r.ID != id || !r.Finished(), store.NotFound, ref.ID != id || ref.Target != t || r.Target != t || ref.Subject != r.Subject, errors.New("archived run identity mismatch"))
	r.Archived = true
	return &r, nil
}
func (e *Engine) Recover(ctx context.Context) (err error) {
	defer ct.Catch(&err)
	e.globalMu.Lock()
	defer e.globalMu.Unlock()
	ct.Check(e.walk(ctx, store.Targets, func(row store.Record) {
		s := decStat[v.TargetState](row)
		ct.SetIf(&e.RestoreFloor, row.Name == watermark && s.RestoredAt != nil && s.RestoredAt.After(e.RestoreFloor), ct.Deref(s.RestoredAt))
		req(row.Name == watermark, nil)
		e.trackDelivery(row.Name, &s.Feed)
		if standardLane.due(&s.Feed) || incidentLane.due(&s.Feed) || policyPinsDue(&s.Feed) {
			t := decSpecOK[v.Target](row, errors.New("invalid event target"))
			ct.Ensure(tMeta(t).id == row.Name, errors.New("invalid event target"))
			e.queueDeliveries(t, &s.Feed)
			e.queuePolicyDeliveries(t, &s.Feed)
		}
		ct.DoIf(len(s.AdoptionClaims) > 0, func() { row = e.clearAdoption(ctx, row, &s) })
		ct.DoIf(s.Run != nil || s.Pending != nil, func() { ct.Must(e.project(ctx, row, &s)) })
		req(s.Run == nil || s.Run.Finished(), nil)
		wait := e.Telemetry.HasMetrics() && s.Run.State == v.WaitingDecision
		e.withMu(func() { e.setActive(row.Name, targetSchedule{}, false) }, func() { ct.PutIf(e.waiting, wait, row.Name, true) })
		for i := range s.Run.Steps {
			ct.DoIf(ct.OneOf(s.Run.Steps[i].State, v.Started, v.Waiting, v.Ready), func() { ct.Must(e.step(ctx, s.Run, &s.Run.Steps[i])) })
		}
	}))
	ct.Check(e.walk(ctx, store.Requests, func(row store.Record) {
		req(!ct.OneOf(decStat[v.RequestState](row).State, "", "Pending"), nil)
		e.withMu(func() { e.pending[row.Name] = true })
		_, perr := e.process(ctx, row, false)
		clientFault(perr)
	}))
	var active []string
	e.withMu(func() { active = slices.Collect(maps.Keys(e.active)) })
	for _, name := range active {
		row := ct.Must(e.DB.Get(ctx, store.Targets, name))
		if s := decStat[v.TargetState](row); s.Run != nil && !s.Run.Finished() && s.Run.Repair == nil {
			r, now := s.Run, e.now()
			changed := expireDelegation(r, now)
			for i := range r.Steps {
				if a := &r.Steps[i]; a.State == v.Started && a.Sent || recheckable(a) {
					if w := ct.Must(e.item(ctx, r, a)); !w.Step.Action.ReadOnly() {
						op := e.probe(ctx, w)
						ct.Check(ctx.Err())
						changed = recordProbe(r, a, w.Step, op, now) || changed
						ct.DoIf(recheckable(a), func() { e.withMu(func() { e.nextProbe[a.ID] = now.Add(recheckInterval) }) })
					}
				}
			}
			ct.DoIf(changed, func() { e.commit(ctx, row, &s) })
		}
		e.withMu(func() { e.dirty[name] = true })
	}
	ct.Check(e.walk(ctx, store.Bindings, func(row store.Record) {
		b, grant := dec[v.Binding, v.BindingState](row)
		req(grant.UID != "" || grant.RetiredUID != "" || row.Name != b.Resource.BindingName(b.Target.Namespace), nil)
		_, s, terr := e.target(ctx, b.Target, false)
		req(!noNF(terr) || s.Run == nil || slices.ContainsFunc(s.Run.Steps, func(a v.Attempt) bool {
			return a.Sent && a.Change != nil && a.Change.Resource == b.Resource && ct.OneOf(a.State, v.Started, v.Unknown, v.Succeeded)
		}), nil)
		noNF(e.DB.Delete(ctx, store.Bindings, row))
	}))
	if ndErr := e.walk(ctx, store.NotificationDeliveries, func(row store.Record) {
		spec, nd := dec[v.NotificationDeliverySpec, v.NotificationDeliveryStatus](row)
		req(v.NotificationDeliveryName(spec.Target, spec.Policy, spec.Destination) != row.Name, nil)
		e.trackPolicyDelivery(row.Name, &nd)
		key := spec.Policy + "/" + spec.Destination
		for lane := range laneCount {
			q := lane.policyState(&nd)
			ct.DoIf(e.policyQueues[lane] != nil && (q.Pending > 0 || q.Replay != nil && !q.Replay.Done), func() {
				e.policyQueues[lane].Add(policyDeliveryKey{target: spec.Target, key: key})
			})
		}
	}); ndErr != nil && !errors.Is(ndErr, store.NotFound) {
		ct.Check(ndErr)
	}
	e.notify()
	return nil
}
func (e *Engine) worker(ctx context.Context, w workItem) bool {
	id, task := w.Attempt.ID, &executor.Task{Release: w.Release, Target: w.Target, Actor: w.Attempt.Actor, Action: w.Step.Action, Baselines: w.Baselines, Undo: w.Undo, InRestore: w.InRestore, Hook: w.Hook, Expected: w.Expected, Op: w.Attempt.Operation, Protect: w.Protect, DrainRoutes: w.DrainRoutes, DrainPorts: w.DrainPorts}
	ctx, endOp := e.Telemetry.Operation(ctx, w.RunID, task.Action.Type, task.Op.Sent)
	defer func() { endOp(task.Op.State) }()
	recovering, sentCommitted, needAbandon, workCtx := task.Op.Sent, task.Op.Sent, false, ctx
	task.Checkpoint = func(op v.Operation) (bool, error) {
		cancel, saved, err := e.persist(ctx, w, op, false)
		sentCommitted = sentCommitted || saved
		return cancel, err
	}
	stopExp := func(abandon bool) bool {
		now := e.now()
		reason := ct.Pick(task.Op.Deadline != nil && !now.Before(*task.Op.Deadline), context.DeadlineExceeded, ct.Pick[error](task.Release != nil && task.Undo == nil && !task.InRestore && !task.Action.ReadOnly() && !task.Release.ApprovalPolicy.Open(now), v.Err(409, "WINDOW_CLOSED", "change window closed before dispatch"), nil))
		ct.Call1(reason != nil && abandon, task.Abandon, ctx)
		ct.DoIf(reason != nil, func() { task.Op.Sent, task.Op.Change, task.Op.Job = false, nil, nil }, func() { executor.Fail(&task.Op, reason) }, func() {
			ct.DoIf(task.Hook != nil && errors.Is(reason, context.DeadlineExceeded), func() { task.Op.Code, task.Op.Message = "HOOK_TIMEOUT", "lifecycle hook exceeded its deadline" })
		})
		return reason != nil
	}
	if task.Op.Deadline != nil && task.Action.Type != "job" {
		cctx, cancel := context.WithTimeout(ctx, task.Op.Deadline.Sub(e.now()))
		workCtx = cctx
		defer cancel()
		ct.DoIf(task.Action.ReadOnly(), func() { e.withMu(func() { e.cancels[id] = cancel }) })
	}
	switch {
	case w.PrepareErr != nil && (!recovering || task.Action.ReadOnly()):
		executor.Fail(&task.Op, w.PrepareErr)
	case recovering && task.Action.ReadOnly():
		err := e.authorizeTask(workCtx, task)
		ct.Call2(err != nil, executor.Fail, &task.Op, err)
	case !recovering && !stopExp(true):
		if perr := ct.Try(func() {
			ct.Check(e.authorizeTask(workCtx, task))
			ct.DoIf(task.Expected != nil && task.Expected.Restore != nil, func() { ct.Check(e.Driver.Verify(workCtx, task.Expected)) })
			ct.DoIf(task.InRestore && task.Hook != nil && task.Hook.Stage == "postRollback" && task.Release != nil && task.Release.Stable != nil, func() {
				app, _, aerr := e.appSpec(workCtx, task.Target)
				checkNF(aerr, 409, "APP_STALE", "application definition changed during rollback")
				ct.Check(driverAs[applicationDriver](e.Driver, 503, "EXECUTOR_UNAVAILABLE", "missing lifecycle executor").CheckStable(workCtx, app, *task.Release.Stable))
			})
			ct.Check(e.Driver.Prepare(workCtx, task))
			ct.DoIf(!task.Action.ReadOnly(), func() {
				err := e.authorizeTask(workCtx, task)
				ct.Call1(err != nil, task.Abandon, workCtx)
				ct.SetIf(&task.Op.Change, err != nil, nil)
				ct.Check(err)
			})
		}); perr != nil {
			executor.Fail(&task.Op, perr)
		} else if !stopExp(true) {
			task.Op.Sent = true
			if cancel, err := task.Checkpoint(task.Op); err != nil {
				fault := errClient(err)
				ct.Call1(!sentCommitted && (errors.Is(err, store.Conflict) || errors.Is(err, staleWorker) || fault != nil), task.Abandon, ctx)
				if fault == nil {
					return false
				}
				task.Op.Sent, task.Op.Change = false, ct.Pick(fault.Code == "STATE_LIMIT", nil, task.Op.Change)
				executor.Fail(&task.Op, err)
			} else if cancel {
				needAbandon = sentCommitted
				ct.Call1(!sentCommitted, task.Abandon, ctx)
				cancelUnsent(&task.Op)
			} else {
				needAbandon = stopExp(false)
			}
		}
	}
	ct.DoIf(task.Op.State == v.Started && ctx.Err() == nil, func() {
		slog.Info("operation", "run", w.RunID, "step", w.Attempt.StepID, "operation", id, "revision", w.Attempt.Revision, "epoch", w.Attempt.Epoch, "recovering", recovering)
		e.Driver.Execute(ct.Pick(recovering && task.Op.Change != nil, ctx, workCtx), task, recovering)
	})
	if ctx.Err() != nil || task.Op.State == v.Started {
		return false
	}
	ct.SetIf(&task.Op.Result, v.Size(task.Op.Result) > v.MaxResult, M{"omitted": true, "reason": "result exceeds structured output limit"})
	for ctx.Err() == nil {
		_, _, err := e.persist(ctx, w, task.Op, true)
		if err == nil || errors.Is(err, staleWorker) {
			ct.Call1(err == nil && needAbandon, task.Abandon, ctx)
			ct.DoIf(err == nil, func() {
				slog.Info("operation recorded", "run", w.RunID, "operation", id, "state", task.Op.State, "code", task.Op.Code)
			})
			return err == nil
		}
		slog.Warn("operation checkpoint failed", "operation", id, "error", safe(err))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(350 * time.Millisecond):
		}
	}
	return false
}
func (e *Engine) authorizeTask(ctx context.Context, t *executor.Task) (err error) {
	defer ct.Catch(&err)
	ct.Check(ctx.Err())
	auth := ct.Must(policy.Snapshot(ctx, e.Policy))
	if t.Undo == nil && !t.InRestore && t.Release == nil && requiresManagedPlan(t.Action) {
		_, ok := ct.Must2(e.getOpt(ctx, store.Applications, tMeta(t.Target).appName))
		fail(ok, 409, "MANAGED_APPLICATION", "target now requires a managed release")
	}
	if t.Undo == nil && !t.InRestore && t.Release != nil && !t.Action.ReadOnly() {
		app, digest, aerr := e.appSpec(ctx, t.Target)
		fail(aerr != nil || digest != t.Release.ApplicationDigest, 409, "APP_STALE", "application definition changed during release")
		t.ApplicationContainer = app.Container
		e.forwardApproval(ctx, auth, t.Target, t.Actor, t.Release.ApprovalPolicy, t.Release.Approval)
		ct.Must(auth.Check(ctx, t.Actor, t.Target, v.Action{Type: "release"}))
	}
	if t.InRestore && t.Release != nil && (t.Action.Type == "job" || t.Undo != nil && ct.OneOf(t.Undo.Resource.Kind, "Service", "HTTPRoute") && t.Release.Stable != nil && t.Release.Stable.VersionEnv != "") {
		app, _, aerr := e.appSpec(ctx, t.Target)
		fail(aerr != nil || workflow.Topology(app) != t.Release.TopologyDigest, 409, "APP_STALE", "application topology changed during rollback")
		t.ApplicationContainer = app.Container
	}
	grant := ct.Must(auth.Check(ctx, t.Actor, t.Target, t.Action))
	fail(t.Action.Type == "job" && (grant.Job == nil || v.Digest(grant.Job) != t.Op.TemplateDigest || t.Hook != nil && !policy.HookTemplateEligible(grant.Job)), 409, "TEMPLATE_CHANGED", "registered Job changed since admission; inspect and submit a new request")
	ct.Check(e.trafficGate(ctx, t, grant.TrafficGate))
	ct.DoIf(t.Undo != nil, func() { ct.Check(policy.CheckRestore(ctx, auth, t.Actor, t.Target, t.Undo)) })
	t.Grant, t.Op.PolicyVersion = grant, grant.Version
	ct.DoIf(t.Op.Job != nil, func() { t.Op.Job.RequireEvidence = t.Op.Job.RequireEvidence || grant.RequireEvidence })
	return nil
}
func resolveHookOnFailure(r *v.Run, a *v.Attempt) {
	if r == nil || r.Release == nil || r.Release.Hooks == nil || a.Manual || a.UndoOf != "" || a.State != v.Failed {
		return
	}
	stage, ok := workflow.HookStageOfStep(a.StepID)
	if !ok || stage != "postPromote" {
		return
	}
	if ct.OneOf(a.Code, "TEMPLATE_CHANGED", "FORBIDDEN", "APP_STALE", "WINDOW_CLOSED", "RESOURCE_DRIFT", "APPROVAL_STALE", "STATE_LIMIT") {
		a.OnFailure = "pause"
		return
	}
	spec, ok := r.Release.Hooks.Specs[stage]
	if !ok {
		return
	}
	outcome := "Failed"
	if a.Job != nil && a.Job.Hook != nil && a.Job.Hook.Outcome != "" {
		outcome = a.Job.Hook.Outcome
	} else if a.Code == "TIMEOUT" || a.Code == "HOOK_TIMEOUT" {
		outcome = "Timeout"
	} else if ct.OneOf(a.Code, "HOOK_INCONCLUSIVE", "INVALID_HOOK_OUTPUT", "STALE_HOOK_RESULT") {
		outcome = "Inconclusive"
	}
	switch outcome {
	case "Inconclusive":
		a.OnFailure = cmp.Or(spec.OnInconclusive, "review")
	case "Timeout":
		a.OnFailure = cmp.Or(spec.OnTimeout, spec.OnInconclusive, "review")
	default:
		a.OnFailure = cmp.Or(spec.OnFailure, "review")
	}
}
func (e *Engine) persist(ctx context.Context, w workItem, op v.Operation, final bool) (cancel, saved bool, err error) {
	err = e.lockedRun(ctx, w.Target, w.RunID, func(rec store.Record, state *v.TargetState, r *v.Run) {
		req(r == nil || r.Control.Epoch != w.Attempt.Epoch, staleWorker)
		ct.DoIf(state.Pending != nil, func() { rec = ct.Must(e.project(ctx, rec, state)) })
		a, now := r.Find(op.ID), e.now()
		req(a == nil || a.State != v.Started || a.Epoch != w.Attempt.Epoch, staleWorker)
		cancel = r.Control.Handoff != nil && r.Control.Handoff.CancelActive
		retIf(!a.Sent && !canDispatch(r, a, now), func() { ct.DoIf(final, func() { freezeAttempt(r, a, now) }, func() { e.commit(ctx, rec, state) }) }, func() { cancel = true })
		req(!final && v.Digest(a.Operation) == v.Digest(op), nil)
		ct.DoIf(!final && !a.Sent && !a.Manual && a.UndoOf == "", func() { ct.Check(executor.CheckPreimage(r, op.Change)) })
		initial := !a.Sent
		a.Operation = op
		retIf(final, func() { ct.SetIf(&a.OnFailure, op.Code == "RESOURCE_DRIFT" && !a.Manual && a.UndoOf == "", "pause") }, func() { resolveHookOnFailure(r, a) }, func() { workflow.Finish(a, w.Step, now) }, func() { ct.DoIf(a.State == v.Unknown, func() { r.Event(now, a.Actor, "unknown", "", a.ID) }) }, func() { e.commit(ctx, rec, state) })
		ct.DoIf(initial, func() { e.checkCapacity(ctx, *state) })
		ct.Must(e.save(ctx, rec, state))
		saved, cancel = initial, cancel || initial && a.Manual && !canDispatch(r, a, e.now())
	})
	return cancel, saved, err
}
func canDispatch(r *v.Run, a *v.Attempt, now time.Time) bool {
	return !r.Finished() && r.Control.Epoch == a.Epoch && r.Control.Holder == a.Actor && ct.Pick(!a.Manual, r.Control.Mode == v.Managed, !protectionDue(r, now) && r.Control.Mode == v.Delegated && r.Control.LeaseUntil != nil && now.Before(*r.Control.LeaseUntil) && (r.Control.Assignment == nil || assigned(r.Control, now) && r.Control.Assignment.Owner == a.Actor))
}
func cancelUnsent(op *v.Operation) {
	op.Sent, op.Change, op.Job, op.State, op.Code, op.Message = false, nil, nil, v.Cancelled, "NOT_DISPATCHED", "control changed before dispatch"
}
func freezeAttempt(r *v.Run, a *v.Attempt, now time.Time) {
	c := a.Manual || r.Control.Handoff != nil && (r.Control.Handoff.CancelActive || ct.OneOf(r.Control.Handoff.To, "cancel", "rollback", "recovery"))
	ifElse(c, func() { do(func() { cancelUnsent(&a.Operation) }, func() { a.EndedAt = &now }) }, func() { a.State = v.Ready })
}
func planServicePorts(plan v.Plan) map[string][]v.PortSpec {
	var out map[string][]v.PortSpec
	for i := range plan.Steps {
		if a := plan.Steps[i].Action; a.Type == "service" {
			if ports := a.EffectivePorts(); len(ports) > 0 {
				if out == nil {
					out = map[string][]v.PortSpec{}
				}
				out[a.Name] = ports
			}
		}
	}
	return out
}
func (e *Engine) buildHookContext(r, source *v.Run, a *v.Attempt, stage string) *executor.HookTaskContext {
	rel := r.Release
	if rel == nil {
		return nil
	}
	hc := &executor.HookTaskContext{
		Cluster:          e.Cluster,
		RunID:            r.ID,
		Stage:            stage,
		StepID:           ct.Pick(stage == "postRollback", "hook_postRollback", a.StepID),
		Attempt:          a.Number,
		Strategy:         rel.Strategy,
		Bootstrap:        rel.Stable == nil,
		TargetVersion:    rel.Candidate.Version,
		TargetImage:      rel.Candidate.Image,
		TargetDeployment: rel.Candidate.Slot.Deployment,
		TargetTrack:      rel.Candidate.Slot.Track,
	}
	if rel.Stable != nil {
		hc.StableVersion, hc.StableDeployment, hc.StableTrack = rel.Stable.Version, rel.Stable.Slot.Deployment, rel.Stable.Slot.Track
	}
	if rel.Hooks != nil {
		hc.ProductionService, hc.ProductionServices, hc.PreviewService, hc.ServicePort, hc.Ports = rel.Hooks.Service, slices.Clone(rel.Hooks.Services), rel.Hooks.PreviewService, rel.Hooks.ServicePort, slices.Clone(rel.Hooks.Ports)
	}
	switch stage {
	case "prePromote":
		if be := workflow.Latest(r, "backends"); workflow.Done(be) && be.EndedAt != nil {
			hc.StageReadyAt = be.EndedAt.UTC().Format(time.RFC3339)
		}
	case "postDeploy", "postPromote":
		if hi := workflow.Index(r.Plan, a.StepID); hi > 0 {
			if rd := workflow.Latest(r, r.Plan.Steps[hi-1].ID); workflow.Done(rd) && rd.EndedAt != nil {
				hc.StageReadyAt = rd.EndedAt.UTC().Format(time.RFC3339)
			}
		}
	case "postRollback":
		if last := lastStep(r.Steps, func(p *v.Attempt) bool {
			return p.UndoOf != "" && p.UndoOf != "hook:postRollback" && p.State == v.Succeeded && p.EndedAt != nil && (p.Type == "endpoints" || p.Change != nil && ct.OneOf(p.Change.Resource.Kind, "Service", "HTTPRoute"))
		}); last != nil {
			hc.StageReadyAt = last.EndedAt.UTC().Format(time.RFC3339)
		}
	}
	if stage != "preDeploy" && source != nil {
		if pre := workflow.Latest(source, workflow.HookStepID("preDeploy")); workflow.Done(pre) && pre.Job != nil && pre.Job.Hook != nil {
			base := pre.Job.Hook.Baseline
			if len(base) == 0 {
				base = pre.Job.Hook.Metrics
			}
			if len(base) > 0 {
				if raw, merr := json.Marshal(base); merr == nil && len(raw) <= 1024 {
					hc.BaselineJSON = string(raw)
				}
			}
		}
	}
	return hc
}
func (e *Engine) item(ctx context.Context, r *v.Run, a *v.Attempt) (w workItem, err error) {
	defer ct.Catch(&err)
	step := ct.Must(e.step(ctx, r, a))
	w = workItem{Release: r.Release, Target: r.Target, RunID: r.ID, Attempt: clone(*a), Step: step, InRestore: a.UndoOf != "", Protect: r.Plan.Protect, Baselines: executor.PendingBaselines(r)}
	if a.UndoOf != "" {
		source := r
		ct.DoIf(r.Restore != nil && r.Restore.SourceRunID != "", func() { source = ct.Must(e.archivedRun(ctx, r.Target, r.Restore.SourceRunID)) })
		if a.UndoOf == "hook:postRollback" {
			req(r.Release == nil || r.Release.Hooks == nil, errors.New("missing postRollback hook configuration"))
			pr, ok := r.Release.Hooks.Specs["postRollback"]
			req(!ok || pr.Template == "", errors.New("missing postRollback hook spec"))
			w.Protect, w.Expected = cmp.Or(source.Plan.Protect, w.Protect), &v.Run{Target: r.Target, Restore: &v.Restore{State: v.Running}}
			w.Step = v.Step{ID: a.StepID, Action: v.Action{Type: "job", Template: pr.Template}, Timeout: cmp.Or(pr.TimeoutSeconds, 60), TemplateDigest: pr.TemplateDigest}
			w.Hook = e.buildHookContext(r, source, a, "postRollback")
			ct.Each(r.Steps, func(prev v.Attempt) {
				ct.AddIf(&w.Expected.Steps, prev.UndoOf != "" && prev.UndoOf != "hook:postRollback" && prev.State == v.Succeeded, prev)
			})
			return w, nil
		}
		kind, opID, cut := strings.Cut(w.Attempt.UndoOf, ":")
		ct.SetIf2(&kind, &opID, !cut, "", w.Attempt.UndoOf)
		orig := source.Operation(opID)
		req(orig == nil || orig.Change == nil, errors.New("missing rollback source"))
		w.Protect, w.Expected = cmp.Or(source.Plan.Protect, w.Protect), &v.Run{Target: r.Target, Restore: &v.Restore{State: v.Running}}
		switch {
		case kind == "endpoints" && w.Protect != nil:
			epAct := v.Action{Type: "endpoints", Name: orig.Change.Resource.Name, MinReady: w.Protect.MinReady}
			if sa := source.Find(orig.ID); sa != nil {
				if idx := workflow.Index(source.Plan, sa.StepID); idx >= 0 {
					epAct.Ports = slices.Clone(source.Plan.Steps[idx].Action.Ports)
					epAct.LocalTrafficMode = source.Plan.Steps[idx].Action.LocalTrafficMode
				}
			}
			w.Step.Action = epAct
		case kind == "ready":
			w.Step.Action = v.Action{Type: "ready", Name: orig.Change.Resource.Name}
		case kind == "drain":
			if orig.Change.Resource.Kind == "Service" {
				var routes []*v.Change
				seenRes, maxSec := map[v.Resource]bool{}, 0
				for i := len(r.Steps) - 1; i >= 0; i-- {
					p := &r.Steps[i]
					if p.UndoOf == "" || p.State != v.Succeeded || p.Change == nil || p.Change.Resource.Kind != "Service" || seenRes[p.Change.Resource] {
						continue
					}
					if srcOp := source.Operation(p.UndoOf); srcOp != nil && srcOp.Change != nil && srcOp.Change.Drain != nil {
						seenRes[p.Change.Resource] = true
						routes = append(routes, clone(p.Change))
						maxSec = max(maxSec, srcOp.Change.Drain.Seconds)
					}
				}
				req(orig.Change.Drain == nil || len(routes) == 0, errors.New("missing rollback drain settings or restored route"))
				w.Step.Action, w.DrainRoutes, w.DrainPorts = v.Action{Type: "drain", Seconds: max(maxSec, orig.Change.Drain.Seconds), Track: "candidate"}, routes, planServicePorts(source.Plan)
			} else {
				p := lastStep(r.Steps, func(p *v.Attempt) bool { return p.UndoOf == orig.ID && p.State == v.Succeeded && p.Change != nil })
				req(orig.Change.Drain == nil || p == nil, errors.New("missing rollback drain settings or restored route"))
				w.Step.Action, w.DrainRoutes = v.Action{Type: "drain", Seconds: orig.Change.Drain.Seconds, Track: "candidate"}, []*v.Change{clone(p.Change)}
			}
		default:
			w.Undo = clone(orig.Change)
			ct.DoIf(w.Undo.Resource.Kind == "HTTPRoute", func() { w.Undo, w.PrepareErr = workflow.RouteUndo(source, orig) })
		}
		ct.Each(r.Steps, func(prev v.Attempt) {
			ct.AddIf(&w.Expected.Steps, prev.UndoOf != "" && prev.State == v.Succeeded, prev)
		})
	} else if !a.Manual {
		if stage, ok := workflow.HookStageOfStep(a.StepID); ok {
			w.Hook = e.buildHookContext(r, r, a, stage)
		}
		ct.SetIf(&w.Expected, ct.OneOf(a.Type, "ready", "routeReady"), &v.Run{Target: r.Target, Steps: r.Steps})
		if ct.OneOf(a.Type, "service", "ingress", "traffic") {
			g := workflow.RouteReadiness(r, a.StepID)
			ct.SetIf(&w.Expected, len(g) > 0, &v.Run{Target: r.Target, Steps: g})
			if a.Type == "service" && w.Protect != nil && len(w.Protect.AllServices()) > 1 {
				w.DrainPorts = planServicePorts(r.Plan)
			}
		}
		if step.Action.Type == "drain" {
			seenRes := map[v.Resource]bool{}
			for i := len(r.Steps) - 1; i >= 0; i-- {
				if p := &r.Steps[i]; p.UndoOf == "" && p.State == v.Succeeded && p.Change != nil && p.Change.Drain != nil && !seenRes[p.Change.Resource] {
					seenRes[p.Change.Resource] = true
					w.DrainRoutes = append(w.DrainRoutes, clone(p.Change))
				}
			}
			w.DrainPorts = planServicePorts(r.Plan)
		}
	}
	return w, nil
}
func recheckable(a *v.Attempt) bool {
	return a.State == v.Unknown && a.Sent && a.Code != "EVIDENCE_REQUIRED" && (a.Change != nil || a.Job != nil)
}
func (e *Engine) probe(ctx context.Context, w workItem) v.Operation {
	task := &executor.Task{Release: w.Release, Target: w.Target, Actor: w.Attempt.Actor, Action: w.Step.Action, Undo: w.Undo, InRestore: w.InRestore, Hook: w.Hook, Op: clone(w.Attempt.Operation), ProbeOnly: true}
	task.Op.State, task.Op.EndedAt, task.Op.Code, task.Op.Message = v.Started, nil, "", ""
	e.Driver.Execute(ctx, task, true)
	return task.Op
}
func recordProbe(r *v.Run, a *v.Attempt, step v.Step, op v.Operation, now time.Time) bool {
	ct.SetIf(&op.EndedAt, a.State == v.Unknown && op.State == v.Unknown, a.EndedAt)
	if a.State == v.Unknown && op.State == v.Unknown && v.Digest(op) == v.Digest(a.Operation) {
		return false
	}
	prev := a.State
	a.Operation = op
	ct.DoIf(a.State != v.Started && !(prev == v.Unknown && a.State == v.Unknown), func() { resolveHookOnFailure(r, a) }, func() { workflow.Finish(a, step, now) })
	ct.DoIf(prev != a.State, func() { r.Event(now, a.Actor, "recovered", "", a.ID+" "+a.State) }, func() { slog.Info("recovered dispatch", "run", r.ID, "operation", a.ID, "state", a.State) })
	return true
}
func failedPostRollbackAttempt(r *v.Run) *v.Attempt {
	if r == nil || r.Restore == nil || r.Restore.State != v.Failed || r.Restore.Cursor != len(r.Restore.Operations)-1 || r.Restore.Cursor < 0 || r.Restore.Operations[r.Restore.Cursor] != "hook:postRollback" {
		return nil
	}
	a := lastStep(r.Steps, func(a *v.Attempt) bool { return a.UndoOf == "hook:postRollback" })
	return ct.Pick(a != nil && a.State == v.Failed, a, nil)
}
func (e *Engine) resolve(ctx context.Context, r *v.Run, inp v.Input, actor string) (err error) {
	defer ct.Catch(&err)
	inv(len(strings.TrimSpace(inp.Evidence)) < 4 || len(inp.Evidence) > 512 || !ct.OneOf(inp.Resolution, v.Succeeded, v.Failed), "resolve requires a bounded evidence reference and Succeeded or Failed")
	step := r.Find(inp.OperationID)
	postRollbackEscape := step != nil && step == failedPostRollbackAttempt(r) && inp.Resolution == v.Succeeded
	confAny(r, step == nil || r.Finished() && !postRollbackEscape, "OPERATION_NOT_FOUND", "no such active operation", !postRollbackEscape && step != nil && (step.UndoOf == "" && !step.Manual && (workflow.Index(r.Plan, step.StepID) < 0 || workflow.Latest(r, step.StepID) != step || r.Restore != nil && step.State != v.Unknown) || step.State != v.Unknown), "NOT_RESOLVABLE", "operation is superseded or not awaiting resolution")
	a := &step.Operation
	conf(a.Job != nil && a.Sent && !ct.Must(e.Driver.Stopped(ctx, r.Target, *a)), r, "STILL_RUNNING", "the previous Job has no terminal evidence")
	if postRollbackEscape {
		ct.Check(e.Driver.Verify(ctx, r))
		if r.Release != nil {
			app, _, aerr := e.appSpec(ctx, r.Target)
			checkNF(aerr, 409, "APP_STALE", "application definition changed during recovery")
			fail(workflow.Topology(app) != r.Release.TopologyDigest, 409, "APP_STALE", "application topology changed during recovery")
			if r.Release.Stable != nil {
				ct.Check(driverAs[applicationDriver](e.Driver, 503, "EXECUTOR_UNAVAILABLE", "missing lifecycle executor").CheckStable(ctx, app, *r.Release.Stable))
			}
		}
		now := e.now()
		a.Evidence, a.State, a.Code, a.Message, a.EndedAt, a.Retryable, step.RetryAt = inp.Evidence, v.Succeeded, "", "postRollback failure resolved with verified stable cluster state", &now, false, nil
		r.Restore.State, r.EndedAt, r.State, r.Control.Mode = v.Running, nil, v.Running, v.Managed
		ct.DoIf(r.Release != nil, func() { r.Release.Result = "Restoring" })
		r.Event(now, actor, "resolved", "", a.ID+" "+inp.Resolution)
		return nil
	}
	if a.Change != nil {
		w := ct.Must(e.item(ctx, r, step))
		conf(!a.Sent, r, "UNVERIFIED_RESULT", "no durable dispatch for this write")
		proof := e.probe(ctx, w)
		ct.Check(ctx.Err())
		confAny(r, proof.State == v.Succeeded && inp.Resolution != v.Succeeded, "UNVERIFIED_RESULT", "the original write has been confirmed", proof.State != v.Succeeded && (inp.Resolution == v.Succeeded || a.Change.Remove && inp.Resolution != v.Failed), "UNVERIFIED_RESULT", "operation identity, managed fields or completed removal cannot be verified")
		conf(proof.State != v.Succeeded && a.Change.Remove && !ct.Must(e.Driver.Stopped(ctx, r.Target, *a)), r, "STILL_RUNNING", "removal has not stopped or object identity changed")
		ct.SetIf(a, proof.State == v.Succeeded, proof)
	}
	now := e.now()
	a.Evidence, a.State, a.Code, a.Message, a.EndedAt, a.Retryable, step.RetryAt = inp.Evidence, inp.Resolution, ct.Pick(inp.Resolution == v.Failed, "CONFIRMED_FAILED", ""), ct.Pick(inp.Resolution == v.Failed, "Operation failure confirmed by evidence", ""), &now, false, nil
	r.Event(now, actor, "resolved", "", a.ID+" "+inp.Resolution)
	return nil
}

func validateCommand(c v.Command) error   { return ct.ValidateCommand(c) }
func seconds(n int) time.Duration         { return time.Duration(n) * time.Second }
func lease(n int) time.Duration           { return seconds(ct.Pick(n == 0, 300, n)) }
func ctrlPerm(i v.Input) string           { return ct.Pick(i.Control != "", i.Control, decPermMap[i.Decision]) }
func (e *Engine) markPending(name string) { e.withMu(func() { e.pending[name] = true }, e.notify) }

func (e *Engine) Submit(ctx context.Context, who, id string, c v.Command) (out v.Response, failure error) {
	ctx, finished := e.Telemetry.Command(ctx, c.Kind)
	defer func() { finished(out, failure) }()
	defer ct.Catch(&failure)
	raw, _ := json.Marshal(c)
	failAny(who == "", 401, "UNAUTHENTICATED", "authenticated identity required", !e.Ready.Load(), 503, "RECOVERING", "service is recovering", id == "", 400, "REQUEST_ID_REQUIRED", "Idempotency-Key is required", len(raw) > v.MaxCommand, 413, "COMMAND_TOO_LARGE", fmt.Sprintf("command exceeds %d bytes", v.MaxCommand))
	sum, name, now, inp := sha256.Sum256(raw), v.RequestName(who, id), e.now(), c.Input
	digest := hex.EncodeToString(sum[:])
	if row, ok := ct.Must2(e.getOpt(ctx, store.Requests, name)); ok {
		return e.replay(ctx, who, row, digest)
	}
	req := v.Request{ExternalTaskID: inp.ExternalTaskID, TraceParent: e.Telemetry.Parent(ctx), ID: id, Subject: who, Digest: digest, Command: c, Received: now, Expires: ct.Must(e.validNewID(ctx, id, now)), RunID: inp.RunID}
	ct.Check(validateCommand(c))
	if inp.RunID == "" {
		inv(inp.Target == nil || !ct.OneOf(c.Kind, "register", "propose", "review", "inboxAck", "delivery", "notifyControl", "subscribe", "unsubscribe", "operation", "release", "manage", "adopt", "rebaseline", reconcileTemplate, "repair"), "target or runId required")
		req.Target, req.RunID = *inp.Target, "run-"+name[4:]
		ct.Check(tMeta(req.Target).err)
	} else {
		r := ct.Must(e.readRun(ctx, inp.RunID))
		req.Target, req.ExternalTaskID = r.Target, r.ExternalTaskID
		inv(inp.Target != nil && *inp.Target != r.Target, "target differs from existing run")
	}
	grant, _ := e.authorizeCommand(ctx, req)
	isJob := inp.Action != nil && inp.Action.Type == "job"
	fail(isJob && grant.Job == nil, 403, "FORBIDDEN", "missing Job template")
	ct.DoIf(isJob, func() { req.TemplateDigest = v.Digest(grant.Job) })
	if ct.OneOf(c.Kind, "release", "repair", "adopt", "rebaseline", reconcileTemplate) {
		if spec, _, aerr := e.appSpec(ctx, req.Target); aerr == nil && spec.ArtifactPolicy.Mode == "enforce" {
			a := ct.Must(e.application(ctx, who, req.Target))
			fail(a.busy(), 409, "TARGET_BUSY", "application is busy")
			art := a.artifact(inp.ReleaseVersion)
			if c.Kind == "release" {
				ct.Check(readinessError(ct.Must(e.checkArtifacts(ctx, a, inp.ReleaseVersion))))
			} else {
				img := ct.Pick(c.Kind == "repair", ct.Deref(a.state.Stable).Image, ct.Deref(art).Image)
				fail(img == "", 409, "VERSION_UNAVAILABLE", "no matching version to verify")
				probe, cancel := context.WithTimeout(ctx, 10*time.Second)
				code := e.Registry.CheckImage(probe, req.Target, img)
				cancel()
				fail(code != "", 409, code, "unable to verify the intended image")
			}
			req.ArtifactProof = &v.ArtifactProof{Key: v.Digest([]any{a.appDigest(), art}), CheckedAt: e.now()}
		}
	}
	state, cerr := v.RequestState{}, error(nil)
	func() {
		defer e.unlockTarget(e.lockTarget(req.Target))
		e.markPending(name)
		if row, err := e.DB.Create(ctx, store.Requests, name, req); err == nil {
			slog.Info("request recorded", "request", id, "run", req.RunID, "kind", c.Kind, "target", req.Target.String())
			state = ct.Must(e.process(ctx, row, false))
		} else {
			cerr = err
		}
	}()
	if errors.Is(cerr, store.Conflict) {
		return e.replay(ctx, who, ct.Must(e.DB.Get(ctx, store.Requests, name)), digest)
	}
	ct.Check(cerr)
	auth, _ := policy.Snapshot(ctx, e.Policy)
	return e.requestResult(ctx, auth, req, state, false), nil
}
func (e *Engine) replay(ctx context.Context, who string, row store.Record, digest string) (out v.Response, err error) {
	defer ct.Catch(&err)
	reqRow, state := dec[v.Request, v.RequestState](row)
	req(who != reqRow.Subject, store.NotFound)
	auth := ct.Must(e.readAccess(ctx, who, reqRow.Target))
	fail(digest != "" && reqRow.Digest != digest, 409, "REQUEST_ID_CONFLICT", "the request ID already identifies different input")
	ct.DoIf(ct.OneOf(state.State, "", "Pending"), func() { state.State = "Pending" }, func() { e.markPending(row.Name) })
	req(state.Error != nil, state.Error)
	return e.requestResult(ctx, auth, reqRow, state, true), nil
}
func (e *Engine) Request(ctx context.Context, who, id string) (out v.Response, err error) {
	defer ct.Catch(&err)
	pctx := store.Polling(ctx)
	if row, ok := ct.Must2(e.getOpt(pctx, store.Requests, v.RequestName(who, id))); ok {
		return e.replay(pctx, who, row, "")
	}
	ct.Must(e.validNewID(ctx, id, e.now()))
	return out, store.NotFound
}
func (e *Engine) requestResult(ctx context.Context, auth policy.Access, reqRow v.Request, s v.RequestState, replayed bool) v.Response {
	out := v.Response{ExternalTaskID: reqRow.ExternalTaskID, RequestID: reqRow.ID, Expires: &reqRow.Expires, RunID: reqRow.RunID, Replayed: replayed, CommandState: s.State, OperationID: s.OperationID, Next: []string{"request_get"}}
	if r, err := e.runAt(ctx, reqRow.Target, reqRow.RunID); err == nil {
		e.describe(ctx, auth, reqRow.Subject, r, &out)
	} else {
		req(!errors.Is(err, store.NotFound) || s.State != "Pending", err)
	}
	return out
}
func (e *Engine) authorizeCommand(ctx context.Context, reqRow v.Request) (actionGrant policy.Grant, ver string) {
	auth, inp, act := ct.Must(e.readAccess(ctx, reqRow.Subject, reqRow.Target)), reqRow.Command.Input, v.Action{Type: reqRow.Command.Kind}
	m := cmdActMap[act.Type]
	ct.SetIf2(&act.Type, &act.Image, m != "", ct.Pick(inp.Mode == "withdraw", "propose", m), "")
	ct.SetIf(&act.Image, m == "" && act.Type == "register", inp.Image)
	grant := ct.Must(auth.Check(ctx, reqRow.Subject, reqRow.Target, act))
	ct.DoIf(inp.Action != nil, func() { ct.Check(workflow.Action(*inp.Action)) }, func() { actionGrant = ct.Must(auth.Check(ctx, reqRow.Subject, reqRow.Target, *inp.Action)) })
	ct.Must(checkPerms(ctx, auth, reqRow.Subject, reqRow.Target, ct.Pick(inp.CancelActive, "cancelActive", ""), ctrlPerm(inp)))
	return actionGrant, grant.Version
}
func (e *Engine) process(ctx context.Context, row store.Record, lock bool) (result v.RequestState, err error) {
	defer ct.Catch(&err)
	reqRow, result := dec[v.Request, v.RequestState](row)
	if lock {
		defer e.unlockTarget(e.lockTarget(reqRow.Target))
	}
	retIf(ct.OneOf(result.State, "Applied", "Rejected"), func() {
		if result.State == "Applied" {
			if rec, state := ct.Must2(e.target(ctx, reqRow.Target, false)); state.Pending != nil && state.Pending.Name == row.Name {
				ct.Must(e.project(ctx, rec, &state))
				return
			}
		}
		e.withMu(func() { delete(e.pending, row.Name) })
	})
	req(reqRow.Digest != v.Digest(reqRow.Command) || row.Name != v.RequestName(reqRow.Subject, reqRow.ID), errors.New("request integrity mismatch"))
	rec, state := ct.Must2(e.target(ctx, reqRow.Target, true))
	ct.DoIf(len(state.AdoptionClaims) > 0, func() { rec = e.clearAdoption(ctx, rec, &state) })
	ct.DoIf(state.Pending != nil, func() {
		same, res := state.Pending.Name == row.Name, state.Pending.Result
		rec = ct.Must(e.project(ctx, rec, &state))
		ret(same, &result, res)
	})
	result, ctx, prior, policyVersion, catalogRun, inp := v.RequestState{State: "Applied"}, e.Telemetry.Resume(ctx, reqRow.TraceParent), state.Feed.Sequence, "", (*v.Run)(nil), reqRow.Command.Input
	if applyErr := ct.Try(func() {
		_, policyVersion = e.authorizeCommand(ctx, reqRow)
		kind, aux, needsProj, log, t := reqRow.Command.Kind, ct.OneOf(reqRow.Command.Kind, "register", "propose", "review", "inboxAck", "delivery", "notifyControl", "subscribe", "unsubscribe"), false, &state.Feed, reqRow.Target
		e.withMu(func() { needsProj = e.active[rec.Name].needsProjection })
		ct.DoIf(state.Run != nil && inp.RunID == "" && (state.Run.Finished() || aux && needsProj), func() { rec = ct.Must(e.project(ctx, rec, &state)) })
		switch kind {
		case "register":
			app, digest := ct.Must2(e.appSpec(ctx, reqRow.Target))
			now, first := e.now(), len(state.Catalog)
			ix, reg := e.pinRegistrar(ctx, reqRow.Target, app, &state, now)
			added := reg(inp.ReleaseVersion, inp.Image, "ci", reqRow.RunID)
			e.catalogChanges(ctx, app, digest, &state, ix, first)
			catalogRun = e.auditRun(reqRow, false)
			catalogRun.Event(now, reqRow.Subject, ct.Pick(added, "artifactRegistered", "alreadyRegistered"), reqRow.ID, inp.Image)
			workflow.End(catalogRun, v.Completed, now)
		case "propose", "review":
			catalogRun = ct.Must(e.reviewProposal(ctx, reqRow, &state))
		case "inboxAck":
			sub, ok := getSub(log, reqRow.Subject, inp.Subscription)
			fail(!ok, 404, "SUBSCRIPTION_NOT_FOUND", "no matching subscription")
			if pos := ct.Must(e.eventCursor(ctx, t, log, inp.Cursor)); pos > sub.Ack {
				if sub.Ack < log.Floor {
					_, dig := e.reconcileGap(ctx, t, &state, sub)
					fail(inp.ReconcileDigest != dig, 409, "RECONCILIATION_REQUIRED", "read the current agent_inbox snapshot before confirming this gap")
				}
				fail(pos <= max(log.Floor, sub.Ack), 409, "INBOX_CHANGED", "read the next retained inbox page")
				_, next := e.eventBatch(ctx, t, log, sub, max(sub.Ack, log.Floor), inboxBatch, pageEntries)
				sub.Ack = pos
				i := subIdx(log, reqRow.Subject, sub.Name)
				failAny((inp.Subscription == "" || sub.Ack < log.Floor) && pos > ct.Must(e.eventCursor(ctx, t, log, next)), 409, "INBOX_CHANGED", "acknowledge at most the returned target page", i < 0 && len(log.Subscriptions) >= vMaxTargetSubs, 409, "SUBSCRIPTION_LIMIT", "remove an unused subscription first")
				ifElse(i < 0, func() { log.Subscriptions = append(log.Subscriptions, sub) }, func() { log.Subscriptions[i] = sub })
			}
			catalogRun = e.auditRun(reqRow, true)
		case "delivery":
			lane := ct.Pick(inp.Lane == "incident", incidentLane, standardLane)
			q := lane.state(log)
			if inp.Mode == "isolate" {
				x := e.nextHook(ctx, t, log, q.Delivery.Ack, lane)
				fail(x.ID != inp.EventID, 409, "DELIVERY_CHANGED", "refresh webhook_status before isolating the head")
				ct.Check(e.quarantine(ctx, t, q, v.DeadLetter{Event: x, Error: "OperatorIsolated", Attempts: q.Delivery.Attempts, FailedAt: e.now()}))
				e.advanceDelivery(ctx, t, log, x)
			} else {
				failAny(e.route() != inp.ToRoute, 409, "ROUTE_CHANGED", "toRoute must match the currently configured receiver", q.Replay != nil && !q.Replay.Done, 409, "REDRIVE_BUSY", "wait for the current replay to finish")
				move, live, first, headRoute := v.RouteTransfer{From: inp.FromRoute, To: inp.ToRoute, Through: log.Sequence, AuditRunID: reqRow.RunID}, false, v.DeadLetter{}, ""
				ct.Check(e.visitDead(ctx, t, q, 0, func(x v.DeadLetter) bool {
					ct.SetIf(&first, x.Event.Hook == inp.FromRoute && (inp.EventID == "" || inp.EventID == x.Event.ID), x)
					return first.Event.ID == ""
				}))
				if inp.Mode == "migrate" && q.Pending != 0 {
					fail(q.Transfer != nil, 409, "MIGRATION_BUSY", "a migration still covers pending deliveries")
					ct.Check(e.visitEvents(ctx, t, log, q.Delivery.Ack, func(x v.DeliveryEvent) bool {
						ct.DoIf(x.Hook != "" && eventLane(x) == lane, func() { headRoute, live = cmp.Or(headRoute, x.Hook), x.Hook == move.From })
						return !live
					}))
					ct.SetIf2(&q.Transfer, &q.Delivery, live, &move, ct.Pick(headRoute == move.From, v.EventDelivery{Ack: q.Delivery.Ack}, q.Delivery))
				}
				fail(first.Event.ID == "" && !live, 409, "DELIVERY_CHANGED", "no matching dead or pending deliveries")
				if first.Event.ID != "" {
					replay := move
					replay.Through = q.Delivery.Ack
					q.Replay, q.PreferLive = &v.Redrive{RouteTransfer: replay, EventID: inp.EventID, After: first.Event.Sequence - 1}, false
				}
			}
			catalogRun = e.auditRun(reqRow, true)
		case "notifyControl":
			ct.Check(e.applyNotifyControl(ctx, t, log, reqRow))
			catalogRun = e.auditRun(reqRow, true)
		case "subscribe", "unsubscribe":
			i, subNamed, totalNamed := subIdx(log, reqRow.Subject, inp.Subscription), 0, 0
			if kind != "subscribe" {
				fail(i < 0, 404, "SUBSCRIPTION_NOT_FOUND", "subscription not found for this caller")
				log.Subscriptions = slices.Delete(log.Subscriptions, i, i+1)
			} else {
				ct.Each(log.Subscriptions, func(s v.Subscription) {
					ct.DoIf(s.Name != inboxName, func() { totalNamed, subNamed = totalNamed+1, subNamed+ct.Pick(s.Subject == reqRow.Subject, 1, 0) })
				})
				failAny(i >= 0, 409, "SUBSCRIPTION_EXISTS", "choose another subscription or unsubscribe first", subNamed >= vMaxSubjectSubs, 409, "SUBSCRIPTION_LIMIT", fmt.Sprintf("at most %d named subscriptions per subject", vMaxSubjectSubs), totalNamed >= vMaxNamedSubs || len(log.Subscriptions) >= vMaxTargetSubs, 409, "SUBSCRIPTION_LIMIT", fmt.Sprintf("at most %d subscriptions per target", vMaxTargetSubs))
				pos := ct.Pick(inp.Cursor == "latest", log.Sequence, log.Floor)
				ct.DoIf(!ct.OneOf(inp.Cursor, "", "start", "latest"), func() { pos = ct.Must(e.eventCursor(ctx, t, log, inp.Cursor)) })
				log.Subscriptions = append(log.Subscriptions, v.Subscription{Subject: reqRow.Subject, Name: inp.Subscription, Types: inp.EventTypes, Ack: pos})
			}
			catalogRun = e.auditRun(reqRow, true)
		default:
			ct.Check(e.transition(ctx, &state, reqRow, &result))
		}
		fail(inp.Decision != "" && v.Size(state) > maxState-(8<<10), 422, "STATE_LIMIT", "not enough room for additional recovery records")
		ct.DoIf(inp.Decision == "", func() { e.checkCapacity(ctx, state) })
		if kind == "adopt" {
			prior, res := decStat[v.TargetState](rec), state.Run.Release.Candidate.Adopted.Resources
			ct.Each(res, func(b v.Baseline) { prior.AdoptionClaims = append(prior.AdoptionClaims, b.Resource) })
			rec = ct.Must(e.DB.Update(ctx, store.Targets, rec, prior))
			for _, b := range res {
				row, cerr := store.Ensure(ctx, e.DB, store.Bindings, b.Resource.BindingName(state.Run.Target.Namespace), v.Binding{Target: state.Run.Target, Resource: b.Resource})
				cerr = cmp.Or(cerr, checkClaim(row, state.Run.Target, b))
				ct.DoIf(cerr != nil, func() { ct.Check(cmp.Or(ct.Try(func() { e.clearAdoption(ctx, rec, &prior) }), cerr)) })
			}
		}
	}); applyErr != nil {
		fault := clientFault(applyErr)
		fault.RequestID, result = reqRow.ID, v.RequestState{State: "Rejected", Error: fault}
		ct.Must(e.DB.Update(ctx, store.Requests, row, result))
		e.withMu(func() { delete(e.pending, row.Name) })
		slog.Info("command rejected", "request", reqRow.ID, "code", fault.Code, "run", reqRow.RunID)
		return result, fault
	}
	r := ct.Pick(catalogRun != nil, catalogRun, state.Run)
	result.Revision = r.Revision
	r.Event(e.now(), reqRow.Subject, reqRow.Command.Kind, reqRow.ID, ct.Pick(reqRow.Command.Kind == "coordinate", strings.TrimSpace(inp.Mode+" "+inp.Assignee), ct.Pick(reqRow.Command.Kind == "delivery", strings.Join([]string{inp.Mode, inp.EventID, inp.FromRoute, inp.ToRoute}, " "), ct.Pick(reqRow.Command.Kind == "notifyControl", strings.Join([]string{inp.Policy + "/" + inp.Destination, inp.Mode, inp.EventID, inp.FromRoute, inp.ToRoute}, " "), inp.Control+inp.Decision+inp.Mode+inp.ReleaseVersion+inp.Subscription))))
	ev := &r.History[len(r.History)-1]
	ev.PolicyVersion, ev.Reason, ev.EvidenceRefs, state.Pending = policyVersion, inp.Reason, inp.EvidenceRefs, &v.Receipt{Name: row.Name, Result: result, CatalogRun: catalogRun}
	ifElse(catalogRun != nil, func() { rec = ct.Must(e.updateTarget(ctx, rec, state, prior)) }, func() { rec = ct.Must(e.save(ctx, rec, &state)) })
	ct.DoIf(catalogRun != nil, func() { e.Telemetry.Committed(ctx, nil, catalogRun) })
	ct.Must(e.project(ctx, rec, &state))
	slog.Info("command applied", "request", reqRow.ID, "run", r.ID, "revision", r.Revision, "epoch", r.Control.Epoch, "mode", r.Control.Mode)
	e.queueTarget(rec.Name)
	return result, nil
}
func (e *Engine) auditRun(reqRow v.Request, end bool) *v.Run {
	r := &v.Run{ID: reqRow.RunID, Subject: reqRow.Subject, Target: reqRow.Target, Created: reqRow.Received, Plan: v.Plan{Steps: []v.Step{}}, Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: reqRow.Subject}}
	ct.DoIf(end, func() { workflow.End(r, v.Completed, e.now()) })
	return r
}
func conflict(r *v.Run, code, why string) *v.Error {
	p := v.Err(409, code, "%s", why)
	ct.DoIf(r != nil, func() { p.Revision, p.Epoch = r.Revision, r.Control.Epoch }, func() { ct.SetIf(&p.CurrentPlan, code == "REVISION_CONFLICT", &r.Plan) })
	return p
}
func approvalConflict(r *v.Run, actor string) {
	fail(r.Restore == nil && r.Release != nil && r.Release.Approval != nil && hasVoted(r.Release.Approval.Votes, actor), 403, "SELF_APPROVAL", "a reviewer cannot become the executor of the same release")
}
func (e *Engine) transition(ctx context.Context, state *v.TargetState, reqRow v.Request, result *v.RequestState) (err error) {
	defer ct.Catch(&err)
	c, inp, r, actor, now := reqRow.Command, reqRow.Command.Input, state.Run, reqRow.Subject, e.now()
	fail(inp.Action != nil && inp.Action.Type == "job" && state.Application != nil && state.Application.Mode != "active", 409, "APP_INACTIVE", "template Jobs require an active application")
	if inp.RunID == "" {
		conf(r != nil && !r.Finished(), r, "TARGET_BUSY", "the target already has an active run")
		state.TraceParent, r = reqRow.TraceParent, &v.Run{ID: reqRow.RunID, ExternalTaskID: inp.ExternalTaskID, Subject: actor, Target: reqRow.Target, State: "Queued", Created: now, Control: v.Control{Mode: v.Managed, Epoch: ct.Pick(r != nil, ct.Deref(r).Control.Epoch+1, 1), Holder: actor}}
		switch c.Kind {
		case "repair":
			code := inspectable(state)
			fail(code != "", 409, code, "repair requires an idle application and a confirmed stable release")
			app, digest := ct.Must2(e.appSpec(ctx, reqRow.Target))
			e.checkProof(application{spec: app, digest: digest, state: *state.Application}, reqRow)
			fail(actor == repairActor && app.Patrol.Mode != "auto", 409, "POLICY_READ_ONLY", "automatic restoration is disabled")
			ictx, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			view, authority := ct.Must2(e.inspect(ictx, actor, app, digest, state))
			failAny(!view.Allowed, ct.Pick(view.Blocked == "FORBIDDEN", 403, 409), view.Blocked, "repair not allowed for this observation", view.PreviewDigest != inp.PreviewDigest, 409, "PREVIEW_STALE", "inspect the current stable differences again", actor == repairActor && (state.Inspection == nil || state.Inspection.PreviewDigest != view.PreviewDigest || state.FailedRepair == view.PreviewDigest || e.now().Before(state.Inspection.Since.Add(seconds(workflow.EffectivePatrol(app.Patrol).GraceSeconds)))), 409, "GRACE_PERIOD", "automatic repair needs a persistent, unchanged observation")
			r.Approval, r.Repair, r.State, r.Plan, state.Run = ct.Must(e.consumeApproval(ictx, app.Approval, reqRow, state)), &v.Repair{Preview: view, Actor: actor, ApplicationDigest: digest, PolicyVersion: authority, Deadline: e.now().Add(5 * time.Minute)}, v.Running, v.Plan{Steps: []v.Step{}}, r
		case "release":
			p := e.buildReleasePlan(ctx, actor, reqRow.Target, inp.ReleaseVersion, &reqRow)
			ct.Each(p.Findings, func(f v.Finding) {
				fail(f.Severity == "block", ct.Pick(f.Code == "FORBIDDEN", 403, 409), f.Code, "%s: %s", f.StepID, f.Message)
			})
			ct.SetIf(&state.Application, state.Application == nil, &v.ApplicationState{Mode: "active"})
			failAny(!p.Allowed || inp.PreviewDigest != p.PreviewDigest, 409, "PREVIEW_STALE", "the catalog, stable version, policy or target changed. Request a new release_plan", p.Release.Generation != state.Application.Generation, 409, "PREVIEW_STALE", "release generation changed")
			p.Release.Approval, p.Release.Candidate.RunID, p.Release.Result, r.Baselines, r.Release, state.Application.LastRelease, state.Run = ct.Must(e.consumeApproval(ctx, p.Release.ApprovalPolicy, reqRow, state)), r.ID, "InProgress", p.Baselines, p.Release, r.ID, r
			ct.Check(e.setPlan(ctx, r, p.Plan, actor))
		case "rebaseline", reconcileTemplate:
			e.applyRebaseline(ctx, state, r, reqRow)
		case "adopt":
			p, a := e.buildAdoptionPlan(ctx, actor, reqRow.Target, inp.ReleaseVersion)
			e.checkProof(a, reqRow)
			fail(inp.PreviewDigest != p.PreviewDigest, 409, "PREVIEW_STALE", "application or live resources changed, request another adoption preview")
			p.Stable.RunID = r.ID
			r.Release = &v.ReleaseRecord{ApprovalPolicy: a.spec.Approval, Approval: ct.Must(e.consumeApproval(ctx, a.spec.Approval, reqRow, state)), ArtifactPolicy: a.spec.ArtifactPolicy, Strategy: a.spec.Strategy, ApplicationDigest: a.digest, TopologyDigest: workflow.Topology(a.spec), Generation: a.state.Generation, Risk: a.spec.Risk, Candidate: p.Stable, Result: "Adopted"}
			a.state.Generation, a.state.Stable, a.state.TopologyDigest, a.state.LastRelease, state.Application, r.Plan.Steps, state.Run = a.state.Generation+1, &p.Stable, r.Release.TopologyDigest, r.ID, &a.state, []v.Step{}, r
			r.Event(now, actor, "adopted", reqRow.ID, p.Stable.Version)
			workflow.End(r, v.Completed, now)
		case "manage":
			a := ct.Must(e.application(ctx, actor, reqRow.Target))
			failAny(inp.AppDigest != a.appDigest(), 409, "APP_STALE", "read the current appDigest before changing lifecycle", a.state.RecoveryRun != "", 409, "RECOVERY_REQUIRED", "finish recovery before changing lifecycle", a.state.Mode == inp.Mode, 409, "MODE_UNCHANGED", "application is already "+inp.Mode)
			a.state.Generation, a.state.Mode, state.Application, r.AppMode, r.Plan.Steps, state.Run = a.state.Generation+1, inp.Mode, &a.state, inp.Mode, []v.Step{}, r
			workflow.End(r, v.Completed, now)
		default:
			_, appExists := ct.Must2(e.getOpt(ctx, store.Applications, tMeta(reqRow.Target).appName))
			managed := state.Application != nil || appExists
			inv(inp.Action == nil, "a standalone action is required")
			failAny(managed && requiresManagedPlan(*inp.Action), 409, "MANAGED_APPLICATION", "use release_plan and release_submit for managed writes", state.Application != nil && state.Application.RecoveryRun != "" && inp.Action.SourceRunID == "", 409, "RECOVERY_REQUIRED", "resolve the previous release first")
			if inp.Action.SourceRunID != "" {
				source, rerr := e.readRun(ctx, inp.Action.SourceRunID)
				checkNF(rerr, 404, "NOT_FOUND", "rollback source not found")
				fail(source.Target != r.Target, 403, "FORBIDDEN", "rollback source belongs to a different application")
				conf(!source.Finished() || source.Restore != nil || len(source.Blockers()) > 0, source, "NO_ROLLBACK", "source run has pending effects or has already entered rollback")
				if managed || source.Release != nil {
					ct.Check(prepareHistoricalRestore(state, r, source))
					if ref := source.Release.Stable; ref != nil && state.Application.Stable != nil && state.Application.Stable.RunID == source.ID {
						prev, aerr := e.archivedRun(ctx, r.Target, ref.RunID)
						conf(errors.Is(aerr, store.NotFound), source, "ROLLBACK_EXPIRED", "previous stable run is no longer retained")
						ct.Check(aerr)
						conf(prev.Release == nil || v.Digest(prev.Release.Candidate) != v.Digest(*ref), source, "HISTORY_INCOMPLETE", "previous stable identity is inconsistent")
					}
				}
				ops := workflow.RestoreOrder(source)
				conf(len(ops) == 0, source, "NO_ROLLBACK", "no recorded managed writes to restore")
				ops = appendPostRollbackHook(r, source, r.Subject, now, ops)
				r.Restore, r.State = &v.Restore{StartedAt: r.Created, SourceRunID: source.ID, Operations: ops, Actor: r.Subject, State: v.Running}, v.Running
			}
			state.Run = r
			ct.Check(e.setPlan(ctx, r, v.Plan{Steps: []v.Step{{ID: "operation", Action: *inp.Action, Timeout: inp.Timeout, TemplateDigest: reqRow.TemplateDigest}}}, actor))
		}
		return nil
	}
	conf(r == nil || r.ID != inp.RunID, r, "RUN_INACTIVE", "run is no longer current for this target")
	confAny(r, r.Repair != nil, "MANAGED_REPAIR", "a stable repair cannot be revised or redirected", inp.BaseRevision != r.Revision, "REVISION_CONFLICT", "baseRevision does not match the active plan", inp.Epoch != r.Control.Epoch, "CONTROL_CHANGED", "controlEpoch has changed")
	ct.DoIf(r.Release != nil, func() { ct.Check(releaseCommand(r, inp)) })
	prior := r.Control
	checkLease := func(at time.Time) {
		code := firstCode(protectionDue(r, at) && !ct.OneOf(inp.Control, "resolve", "rollback") && c.Kind != "vote", "DECISION_STALE", prior.Mode == v.Delegated && prior.LeaseUntil != nil && !at.Before(*prior.LeaseUntil), "CONTROL_CHANGED")
		ct.Call1(code != "", e.queueTarget, tMeta(r.Target).id)
		conf(code != "", r, code, "release decision, hold or delegation deadline elapsed")
	}
	checkLease(now)
	retIf(c.Kind == "vote", func() { ct.Check(e.reviewGate(ctx, r, reqRow)) })
	retIf(c.Kind == "coordinate", func() { e.coordinate(ctx, r, reqRow) })
	requireClaim, ctrl, rollback := prior.Assignment != nil && canCoordinateFast(r, len(r.Blockers()) == 0) && !ct.OneOf(inp.Control, "resolve", "takeover", "rollback") && inp.Decision != "rollback" && (inp.Action == nil || inp.Action.Type != "rollback"), &r.Control, inp.Control == "rollback" || inp.Action != nil && inp.Action.Type == "rollback"
	conf(requireClaim && (!assigned(prior, now) || prior.Assignment.Owner != actor), r, "ASSIGNMENT_CHANGED", "claim this run first or request an authorized takeover")
	ct.DoIf(requireClaim, func() { ct.Must(e.authorize(ctx, actor, r.Target, "coordinate")) })
	switch {
	case inp.Control == "resolve":
		conf(!ct.Pick(ctrl.Mode == v.Draining, ctrl.Handoff != nil && ctrl.Handoff.Reason != "delegation expired" && (ctrl.Handoff.Subject == actor || ctrl.Holder == actor), ctrl.Holder == actor), r, "CONTROL_CHANGED", "the caller cannot resolve this operation")
		ct.DoIf(ctrl.Handoff != nil && ctrl.Handoff.To == v.Delegated && ctrl.Handoff.Subject == actor && ctrl.Holder != actor, func() { ct.Must(handoffGrant(ctx, e.Policy, r)) })
		ct.Check(e.resolve(ctx, r, inp, actor))
	case ctrl.Mode == v.Draining:
		extra, ok := expiryTakeover(r, actor)
		conf(inp.Control != "takeover" || !ok, r, "CONTROL_CHANGED", "handoff is in progress")
		approvalConflict(r, actor)
		ct.Must(checkPerms(ctx, e.Policy, actor, r.Target, extra...))
		ctrl.Holder = ""
		beginHandoff(r, reqRow, v.Delegated, "takeover after expiry", extra...)
	default:
		confAny(r, r.Finished() && !rollback, "RUN_FINISHED", "run has ended", ctrl.Holder != actor && inp.Control != "takeover", "CONTROL_CHANGED", "the caller is not the current controller", c.Kind == "operation" && ctrl.Mode != v.Delegated, "CONTROL_REQUIRED", "take over the run before submitting an independent operation", r.Restore != nil && r.Restore.State == v.Running && c.Kind != "operation" && !ct.OneOf(inp.Control, "takeover", "pause", "cancel", "handback", "resume", "renew"), "ROLLBACK_ACTIVE", "rollback is already active")
		switch {
		case rollback:
			prom := r.Release != nil && r.Restore == nil && r.Release.PromotedAt != nil && r.Finished()
			confAny(r, prom && r.Release.Stable == nil, "NO_PREVIOUS_VERSION", "bootstrap has no previous stable version", prom, "RELEASE_PROMOTED", "use release_rollback with target and sourceRunId="+r.ID, r.Restore != nil && r.Restore.State != v.Failed, "ROLLBACK_ACTIVE", "a rollback is already active or complete", r.Restore == nil && !workflow.HasRestorableWrite(r), "NO_ROLLBACK", "there are no recorded application changes to restore")
			r.EndedAt, r.State = nil, v.Running
			beginHandoff(r, reqRow, "rollback", "requested rollback")
		case c.Kind == "operation":
			conf(len(r.Blockers()) != 0, r, "TARGET_BUSY", "a delegated operation is still in flight")
			inv(len(r.Steps) >= workflow.MaxAttemptHistory, "manual operation history limit reached")
			reqName := v.RequestName(actor, reqRow.ID)
			a := workflow.Start(r, v.Step{ID: "__manual_" + reqName[4:24], Action: *inp.Action, Timeout: inp.Timeout, TemplateDigest: reqRow.TemplateDigest}, 1, 1, r.Revision, actor, now)
			a.Manual, a.RequestName = true, reqName
			r.Steps, result.OperationID = append(r.Steps, a), a.ID
		case c.Kind == "decide":
			a := workflow.Latest(r, inp.StepID)
			confAny(r, ctrl.Mode != v.Managed, "CONTROL_CHANGED", "decision requires managed control", a == nil || a.State != v.Waiting || a.Type != "decision" || a.Iteration != inp.Iteration || a.Deadline != nil && !now.Before(*a.Deadline), "DECISION_STALE", "the specified decision is not waiting or deadline elapsed", inp.Decision == "rollback" && !workflow.HasRestorableWrite(r), "NO_ROLLBACK", "there are no recorded application changes to restore")
			step := ct.Must(e.step(ctx, r, a))
			if inp.Decision == "continue" && r.Release != nil {
				p := r.Release.ApprovalPolicy
				conf(!p.Open(e.now()), r, "WINDOW_CLOSED", "forward progress is outside the configured UTC window")
				e.verifyGateSite(ctx, r)
				if p.Required() > 0 {
					auth := ct.Must(policy.Snapshot(ctx, e.Policy))
					e.forwardApproval(ctx, auth, r.Target, ctrl.Holder, p, r.Release.Approval)
					conf(gateRejected(a) || a.Review == nil || a.Review.Status != "Approved", r, "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
					verifyVotes(ctx, auth, r.Target, ctrl.Holder, p.Required(), a.Review.Votes)
					e.checkProtection(r, e.now())
					g := e.gateReview(r, a)
					confAny(r, r.Release.Incident != nil, "CIRCUIT_OPEN", "protection tripped during review", g == nil || g.Status != "Approved", "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
				}
				conf(!p.Open(e.now()), r, "WINDOW_CLOSED", "change window closed during verification")
			}
			now = e.now()
			conf(a.Deadline != nil && !now.Before(*a.Deadline), r, "DECISION_STALE", "decision deadline elapsed")
			a.BusinessVerdict, a.Decision, a.DecidedBy, a.DecisionReason, a.EvidenceRefs, a.State = inp.BusinessVerdict, inp.Decision, actor, inp.Reason, inp.EvidenceRefs, v.Succeeded
			workflow.Finish(a, step, now)
			ct.SetIf2(&ctrl.Assignment, &r.State, inp.Decision == "continue", nil, v.Running)
			ct.DoIf(inp.Decision != "continue" && decHandoffMap[inp.Decision] != "", func() { beginHandoff(r, reqRow, decHandoffMap[inp.Decision], "decision") })
		case inp.Control == "takeover":
			conf(ctrl.Mode == v.Delegated && actor == ctrl.Holder, r, "CONTROL_CHANGED", "already delegated, use renew")
			approvalConflict(r, actor)
			replace := ct.Pick(ctrl.Mode == v.Delegated || assigned(*ctrl, now) && ctrl.Assignment.Owner != actor, "replace", "")
			ct.Must(checkPerms(ctx, e.Policy, actor, r.Target, replace))
			beginHandoff(r, reqRow, v.Delegated, "takeover", replace)
		case inp.Control == "renew":
			conf(ctrl.Mode != v.Delegated, r, "CONTROL_CHANGED", "no live delegation to renew")
			ctrl.LeaseUntil = new(now.Add(lease(inp.LeaseSeconds)))
		case ct.OneOf(inp.Control, "pause", "cancel"):
			beginHandoff(r, reqRow, ct.Pick(inp.Control == "cancel", "cancel", v.Suspended), inp.Control)
		case ct.OneOf(inp.Control, "handback", "resume"):
			conf(inp.Control == "handback" && ctrl.Mode != v.Delegated || inp.Control == "resume" && ctrl.Mode != v.Suspended, r, "CONTROL_CHANGED", "not in the required mode for "+inp.Control)
			approvalConflict(r, actor)
			ct.Check(checkResumePosition(r, inp.ResumeAt))
			e.checkRemaining(ctx, e.Policy, actor, r, nil, nil)
			beginHandoff(r, reqRow, v.Managed, inp.Control)
		default:
			inv(true, "unknown control")
		}
	}
	now = e.now()
	checkLease(now)
	conf(requireClaim && !assigned(prior, now), r, "ASSIGNMENT_CHANGED", "claim expired during command checks")
	return nil
}
func expireDelegation(r *v.Run, now time.Time) bool {
	ok := r.Control.Mode == v.Delegated && r.Control.LeaseUntil != nil && !now.Before(*r.Control.LeaseUntil)
	ct.DoIf(ok, func() { r.Control.Holder = "" }, func() { workflow.Drain(r, v.Suspended, r.Subject, "delegation expired") }, func() { r.Event(now, r.Subject, "leaseExpired", "", v.Suspended) })
	return ok
}
func suspend(r *v.Run, now time.Time, why string) {
	holder := ct.Pick(r.Control.Handoff != nil && r.Control.Handoff.Reason == "delegation expired", "", r.Control.Holder)
	r.Control, r.State = v.Control{Mode: v.Suspended, Epoch: r.Control.Epoch + 1, Holder: holder, Reason: why}, v.Paused
	r.Event(now, holder, "suspended", "", why)
}
func (e *Engine) completeHandoff(ctx context.Context, r *v.Run, now time.Time) error {
	return ct.ErrOnly(e.runHandoff(ctx, r, now))
}
func (e *Engine) runHandoff(ctx context.Context, r *v.Run, now time.Time) (done bool, err error) {
	defer ct.Catch(&err)
	h := r.Control.Handoff
	reqAny(h == nil, errors.New("missing handoff"), h != nil && h.Revision == r.Revision && len(r.Blockers()) > 0, nil)
	retIf(h.Revision != r.Revision, func() { suspend(r, now, "plan changed while draining") }, func() { done = true })
	auth := ct.Must(policy.Snapshot(ctx, e.Policy))
	control := v.Control{Mode: h.To, Epoch: r.Control.Epoch + 1, Holder: h.Subject, PolicyVersion: ct.Must(handoffGrant(ctx, auth, r)).Version}
	switch h.To {
	case v.Managed:
		approvalConflict(r, h.Subject)
		ct.Check(checkResumePosition(r, h.ResumeAt))
		ct.Check(e.Driver.Verify(ctx, r))
		e.checkRemaining(ctx, auth, h.Subject, r, nil, nil)
		ct.DoIf(r.Restore != nil, func() { r.Restore.Actor = h.Subject })
		r.State = v.Running
	case v.Delegated:
		approvalConflict(r, h.Subject)
		now = e.now()
		control.LeaseUntil, r.State = new(now.Add(lease(h.LeaseSeconds))), v.Paused
	case v.Suspended:
		control.Holder, control.Reason, r.State = ct.Pick(h.Reason == "delegation expired", "", control.Holder), h.Reason, v.Paused
	case "cancel":
		ct.DoIf(r.Restore != nil, func() { r.Restore.State = v.Cancelled })
		control.Mode = v.Managed
		workflow.End(r, v.Cancelled, now)
	case "rollback":
		if r.Restore != nil {
			a := ct.Pick(r.Restore.State == v.Failed, lastStep(r.Steps, func(a *v.Attempt) bool { return a.UndoOf != "" }), nil)
			ct.SetIf(&r.Restore.RetryOf, a != nil, ct.Deref(a).ID)
			r.Restore.State, r.Restore.Actor = v.Running, h.Subject
		} else {
			ops := workflow.RestoreOrder(r)
			fail(len(ops) == 0, 409, "NO_ROLLBACK", "no recorded managed writes to restore")
			ops = appendPostRollbackHook(r, r, h.Subject, now, ops)
			r.Restore = &v.Restore{StartedAt: now, Operations: ops, Actor: h.Subject, State: v.Running}
		}
		ct.DoIf(r.Release != nil, func() { r.Release.Result = "Restoring" })
		control.Mode, r.State, r.EndedAt = v.Managed, v.Running, nil
	default:
		req(true, fmt.Errorf("invalid handoff mode %q", h.To))
	}
	r.Control = control
	r.Event(now, h.Subject, "handoff", "", h.Reason+ct.Pick(h.ResumeAt != nil, fmt.Sprintf(" at %s/%d", ct.Deref(h.ResumeAt).StepID, ct.Deref(h.ResumeAt).Iteration), ""))
	return true, nil
}
func beginHandoff(r *v.Run, reqRow v.Request, to, reason string, extra ...string) {
	inp, required := reqRow.Command.Input, []string{reqRow.Command.Kind}
	ct.Each(append([]string{ctrlPerm(inp), ct.Pick(reqRow.Command.Kind == "operation" && to == "rollback", "rollback", ""), ct.Pick(inp.CancelActive, "cancelActive", "")}, extra...), func(p string) { ct.AddIf(&required, p != "", p) })
	workflow.Drain(r, to, reqRow.Subject, reason)
	r.Control.Handoff.Required, r.Control.Handoff.CancelActive, r.Control.Handoff.LeaseSeconds, r.Control.Handoff.ResumeAt = required, inp.CancelActive, inp.LeaseSeconds, ct.Pick(to == v.Managed, inp.ResumeAt, nil)
}
func handoffGrant(ctx context.Context, auth policy.Access, r *v.Run) (policy.Grant, error) {
	h, reqs := r.Control.Handoff, r.Control.Handoff.Required
	ct.SetIf(&reqs, len(reqs) == 0 && h.To == "rollback", []string{"rollback"})
	if len(reqs) == 0 && h.To != v.Suspended {
		return policy.Grant{}, workflow.Invalid("missing handoff authority")
	}
	return checkPerms(ctx, auth, h.Subject, r.Target, append([]string{"read"}, reqs...)...)
}
func expiryTakeover(r *v.Run, actor string) ([]string, bool) {
	h := r.Control.Handoff
	if r.Control.Mode != v.Draining || h == nil {
		return nil, false
	}
	unk := slices.ContainsFunc(r.Steps, func(a v.Attempt) bool { return a.State == v.Unknown })
	if h.Reason == "delegation expired" {
		return ct.Pick(unk, []string{"resolve"}, nil), unk || h.To == v.Suspended
	}
	ok := unk && h.Subject != actor && r.Control.Holder != actor
	return ct.Pick(ok, []string{"resolve", "replace"}, nil), ok
}
func checkResumePosition(r *v.Run, at *v.Position) error {
	if r.Restore == nil {
		return workflow.CheckResume(r, at)
	}
	return ct.Pick[error](at == nil || at.StepID != "rollback" || at.Iteration != r.Restore.Cursor+1, workflow.Invalid("resume the rollback at its recorded next item"), nil)
}
func (e *Engine) checkRemaining(ctx context.Context, auth policy.Access, actor string, r *v.Run, snap *targetSnap, can func(string) bool) {
	if r.Restore != nil {
		fail(can != nil && !can("rollback"), 403, "FORBIDDEN", "rollback denied")
		ct.DoIf(can == nil, func() { ct.Must(auth.Check(ctx, actor, r.Target, v.Action{Type: "rollback"})) })
		return
	}
	if snap != nil && snap.remPlan != nil {
		if can != nil && snap.remPlan.Protect == nil && len(snap.remPlan.Steps) == 1 && snap.remPlan.Steps[0].Action.Type == "decision" {
			fail(!can("decision"), 403, "FORBIDDEN", "decision denied")
			return
		}
		ct.Check(policy.CheckPlan(ctx, auth, actor, r.Target, *snap.remPlan))
		return
	}
	rem := v.Plan{Protect: r.Plan.Protect}
	for _, s := range r.Plan.Steps {
		if a := workflow.Latest(r, s.ID); !workflow.Settled(s, a) {
			ct.DoIf(a != nil && (a.State == v.Ready || a.RetryAt != nil), func() { s = ct.Must(e.step(ctx, r, a)) })
			rem.Steps = append(rem.Steps, s)
		}
	}
	ct.Check(policy.CheckPlan(ctx, auth, actor, r.Target, rem))
}
func canCoordinateFast(r *v.Run, noBlockers bool) bool {
	return !r.Finished() && r.Repair == nil && r.Control.Handoff == nil && noBlockers && (ct.OneOf(r.Control.Mode, v.Suspended, v.Delegated) || r.Control.Mode == v.Managed && r.State == v.WaitingDecision)
}
func assigned(c v.Control, now time.Time) bool {
	return c.Assignment != nil && ct.OneOf(c.Assignment.Status, "Claimed", "Offered") && now.Before(c.Assignment.Until)
}
func coordinationChoicesFast(r *v.Run, who string, now time.Time, noBlockers bool) []string {
	c := r.Control
	if !canCoordinateFast(r, noBlockers) || c.Mode == v.Delegated && (c.LeaseUntil == nil || !now.Before(*c.LeaseUntil)) {
		return nil
	}
	if !assigned(c, now) {
		return ct.Pick(c.Mode != v.Delegated || c.Holder == who, chClaim, nil)
	}
	a := c.Assignment
	return ct.Pick(a.Owner == who, ct.Pick(a.OfferedTo != "", chWithdrawRel, chOfferRenewRel), ct.Pick(a.OfferedTo == who, chAccept, nil))
}
func (e *Engine) coordinatorAccess(ctx context.Context, auth policy.Access, who string, r *v.Run) error {
	return e.coordinatorAccessSnap(ctx, auth, who, r, nil, nil)
}
func (e *Engine) coordinatorAccessSnap(ctx context.Context, auth policy.Access, who string, r *v.Run, snap *targetSnap, can func(string) bool) (err error) {
	defer ct.Catch(&err)
	approvalConflict(r, who)
	if can != nil {
		fail(!can("coordinate") || !can("control") || !can("takeover") || r.Control.Mode == v.Managed && !can("decide") || r.Release != nil && !can("release"), 403, "FORBIDDEN", "coordinator denied")
	} else {
		ct.Must(checkPerms(ctx, auth, who, r.Target, "read", "coordinate", "control", "takeover", ct.Pick(r.Control.Mode == v.Managed, "decide", ""), ct.Pick(r.Release != nil, "release", "")))
	}
	e.checkRemaining(ctx, auth, who, r, snap, can)
	return nil
}
func (e *Engine) coordinate(ctx context.Context, r *v.Run, reqRow v.Request) {
	inp, who, c, a, now := reqRow.Command.Input, reqRow.Subject, &r.Control, r.Control.Assignment, e.now()
	chk := func(at time.Time) {
		conf(!slices.Contains(coordinationChoicesFast(r, who, at, len(r.Blockers()) == 0), inp.Mode), r, "ASSIGNMENT_CHANGED", "run is busy or the assignment, offer or lease has changed")
	}
	chk(now)
	switch inp.Mode {
	case "claim", "accept", "renew":
		auth := ct.Must(policy.Snapshot(ctx, e.Policy))
		ct.Check(e.coordinatorAccess(ctx, auth, who, r))
		grant := ct.Must(auth.Check(ctx, who, r.Target, v.Action{Type: "coordinate"}))
		ct.DoIf(inp.Mode == "accept", func() { ct.Must(auth.Check(ctx, a.Owner, r.Target, v.Action{Type: "coordinate"})) })
		now = e.now()
		chk(now)
		until := now.Add(lease(inp.LeaseSeconds))
		ct.SetIf(&until, c.Mode == v.Delegated && c.LeaseUntil != nil && c.LeaseUntil.Before(until), ct.Deref(c.LeaseUntil))
		c.Holder, c.PolicyVersion, c.Assignment = who, grant.Version, &v.Assignment{Owner: who, Status: "Claimed", Until: until, Reason: inp.Reason}
	case "offer":
		inv(who == inp.Assignee, "offer must name a different recipient")
		fail(e.coordinatorAccess(ctx, ct.Must(policy.Snapshot(ctx, e.Policy)), inp.Assignee, r) != nil, 403, "ASSIGNEE_INELIGIBLE", "recipient cannot operate the remaining plan")
		chk(e.now())
		a.OfferedTo, a.Status, a.Reason = inp.Assignee, "Offered", inp.Reason
	case "withdraw":
		a.OfferedTo, a.Status, a.Reason = "", "Claimed", inp.Reason
	case "release":
		a.OfferedTo, a.Status, a.Reason, a.Until = "", "Released", inp.Reason, now
	}
	c.Epoch++
}
func (e *Engine) checkCapacity(ctx context.Context, state v.TargetState) {
	rem, r := maxState-(64<<10)-v.Size(state), state.Run
	if r != nil && r.Restore == nil {
		seen := map[v.Resource]bool{}
		rem -= ct.Pick(r.Release != nil && r.Release.Strategy == "canary", v.MaxResult+envelope, 0)
		if r.Release != nil && r.Release.Hooks != nil {
			if pr, ok := r.Release.Hooks.Specs["postRollback"]; ok && pr.Skipped == "" {
				rem -= v.MaxResult + envelope
			}
		}
		for i := range r.Steps {
			if s := &r.Steps[i]; s.Change != nil && ct.OneOf(s.State, v.Started, v.Succeeded, v.Unknown) {
				dep := s.Change.Resource.Kind == "Deployment" && !s.Change.Created && !seen[s.Change.Resource]
				ep := s.Change.Resource.Kind == "Service" && !s.Change.Created && r.Plan.Protect.Contains(s.Change.Resource.Name) && !seen[s.Change.Resource]
				ct.PutIf(seen, dep || ep, s.Change.Resource, true)
				rem -= v.Size(s.Change) + envelope + ct.Pick(s.Change.Drain != nil, v.MaxResult+envelope, 0) + ct.Pick(dep || ep, v.MaxResult+envelope, 0)
			}
		}
	} else if r != nil && r.Control.Mode == v.Delegated {
		source, x, done := r, r.Restore, map[string]bool{}
		ct.DoIf(x != nil && x.SourceRunID != "", func() { source = ct.Must(e.archivedRun(ctx, r.Target, x.SourceRunID)) })
		req(x.Cursor < 0 || x.Cursor > len(x.Operations), errors.New("invalid rollback cursor"))
		ct.Each(r.Steps, func(a v.Attempt) { ct.PutIf(done, a.UndoOf != "" && a.State == v.Succeeded, a.UndoOf, true) })
		for _, ref := range x.Operations[x.Cursor:] {
			if done[ref] {
				continue
			}
			if prefix, _, ok := strings.Cut(ref, ":"); ok && ct.OneOf(prefix, "ready", "drain", "endpoints", "hook") {
				rem -= v.MaxResult + envelope
			} else {
				op := source.Operation(ref)
				req(op == nil || op.Change == nil, errors.New("missing rollback source"))
				rem -= v.Size(op.Change) + envelope
			}
		}
	}
	fail(rem < 0, 422, "STATE_LIMIT", "insufficient space for durable operation and rollback evidence")
}
func updateLimit(limits []v.RollbackLimit, run string, a *v.Attempt) []v.RollbackLimit {
	x := a.Job.Effect
	idx := slices.IndexFunc(limits, func(l v.RollbackLimit) bool { return l.Type == x.Type && l.Reversibility == x.Reversibility })
	ct.DoIf(idx < 0, func() { idx = len(limits) }, func() { limits = append(limits, v.RollbackLimit{Type: x.Type, Reversibility: x.Reversibility}) })
	l := &limits[idx]
	l.Count, l.RunID, l.OperationID, l.Template, l.Status, l.ReceiptRecorded = l.Count+ct.Pick[int64](l.OperationID != a.ID, 1, 0), run, a.ID, a.Job.Template, a.State, a.Evidence != ""
	return limits
}
func runLimits(r *v.Run) (limits []v.RollbackLimit) {
	if r.Release != nil {
		return r.Release.RollbackLimits
	}
	ct.EachPtr(r.Steps, func(a *v.Attempt) {
		ct.DoIf(a.Job != nil && a.Sent && a.Job.Effect.Type != "" && a.Job.Effect.Type != "none" && (a.State == v.Unknown || operationTerminal(a.State)), func() { limits = updateLimit(limits, r.ID, a) })
	})
	return limits
}
func approvalStatus(a *v.Approval, now time.Time) string {
	return ct.Pick(a == nil, "None", ct.Pick(a != nil && ct.OneOf(a.Status, "Pending", "Approved") && !now.Before(a.Deadline), "Expired", ct.Deref(a).Status))
}
func hasVoted(votes []v.Vote, who string) bool {
	return slices.ContainsFunc(votes, func(v v.Vote) bool { return v.Reviewer == who })
}
func independentOf(r *v.Run, who string) bool { return who != r.Subject && who != r.Control.Holder }
func gateRejected(a *v.Attempt) bool {
	return a != nil && a.Review != nil && a.Review.Status == "Rejected" && a.Review.StepID == a.StepID && a.Review.Iteration == a.Iteration
}
func (e *Engine) castVote(ctx context.Context, t v.Target, reqRow v.Request, votes *[]v.Vote, status *string, required int, verify, recheck func(time.Time)) {
	inp := reqRow.Command.Input
	ct.DoIf(inp.Mode == "approve", func() { verify(e.now()) })
	grant, now := ct.Must(e.authorize(ctx, reqRow.Subject, t, "approve")), e.now()
	recheck(now)
	*votes, *status = append(*votes, v.Vote{Reviewer: reqRow.Subject, At: now, Mode: inp.Mode, Reason: inp.Reason, EvidenceRefs: ct.Pick(reqRow.Command.Kind == "vote", inp.EvidenceRefs, nil), PolicyVersion: grant.Version}), ct.Pick(inp.Mode == "reject", "Rejected", ct.Pick(len(*votes)+1 == required, "Approved", *status))
}
func (e *Engine) Approval(ctx context.Context, who string, t v.Target) (out M, err error) {
	defer ct.Catch(&err)
	_, s := e.targetRead(ctx, who, t)
	app, _ := ct.Must2(e.appSpec(ctx, t))
	now, p := e.now(), app.Approval
	status := approvalStatus(s.Approval, now)
	out = M{"target": t, "policy": p, "required": p.Required(), "windowOpen": p.Open(now), "status": status}
	ct.DoIf(s.Approval != nil, func() {
		a, aErr, pErr := s.Approval, ct.ErrOnly(e.authorize(ctx, who, t, "approve")), ct.ErrOnly(e.authorize(ctx, who, t, "propose"))
		out["proposal"], out["canReview"], out["canWithdraw"] = a, status == "Pending" && a.Subject != who && !hasVoted(a.Votes, who) && aErr == nil, a.Subject == who && ct.OneOf(status, "Pending", "Approved") && pErr == nil
	})
	return out, nil
}
func (e *Engine) describeProposal(ctx context.Context, p *v.Proposal, s *v.TargetState) {
	fail(s.Run != nil && !s.Run.Finished(), 409, "TARGET_BUSY", "review needs an idle target")
	g, app, digest := ct.Must(ct.Must(e.readAccess(ctx, p.Subject, p.Target)).Check(ctx, p.Subject, p.Target, v.Action{Type: "propose"})), v.Application{}, ""
	app, digest = ct.Must2(e.appSpec(ctx, p.Target))
	p.PolicyVersion, p.Policy, p.Changes = g.Version, app.Approval, []v.ChangeSummary{}
	fail(p.Policy.Required() == 0, 409, "APPROVAL_NOT_REQUIRED", "this target does not require independent review")
	preview := ""
	addC := func(r, ef, u string, f []string) {
		p.Changes = append(p.Changes, v.ChangeSummary{Resource: r, Effect: ef, UID: u, Fields: f})
	}
	switch p.Scope {
	case "release":
		plan := e.buildReleasePlan(ctx, p.Subject, p.Target, p.ReleaseVersion, nil)
		fail(!plan.Allowed, 409, "PREVIEW_STALE", "release preview is blocked")
		preview, p.Image, p.ConfigDigest = plan.PreviewDigest, plan.Release.Candidate.Image, plan.Release.Candidate.ConfigDigest
		ct.Each(plan.Impacts, func(x v.Impact) {
			ef := x.Effect
			if ef == "hook" {
				if stage, ok := workflow.HookStageOfStep(x.StepID); ok {
					ef = "hook:" + stage
				}
			}
			ct.AddIf(&p.Changes, x.Effect != "read" && x.Resource != "", v.ChangeSummary{Resource: x.Resource, Effect: ef, UID: x.UID})
		})
	case "rebaseline", reconcileTemplate:
		plan, _ := e.buildRebaselinePlan(ctx, p.Subject, p.Target, p.ReleaseVersion, p.EvidenceRefs, p.Scope)
		preview, p.Image, p.ConfigDigest, p.Rebaseline = plan.PreviewDigest, plan.Proposed.Image, plan.Proposed.ConfigDigest, &plan
		for _, d := range plan.Differences {
			addC(d.Resource.String(), p.Scope, d.UID, []string{d.Field})
		}
	case "adopt":
		plan, _ := e.buildAdoptionPlan(ctx, p.Subject, p.Target, p.ReleaseVersion)
		preview, p.Image, p.ConfigDigest = plan.PreviewDigest, plan.Stable.Image, plan.Stable.ConfigDigest
		ct.Each(plan.Stable.Adopted.Resources, func(x v.Baseline) { addC(x.Resource.String(), "adopt", x.UID, nil) })
	case "repair":
		view, _ := ct.Must2(e.inspect(ctx, p.Subject, app, digest, s))
		fail(!view.Allowed, 409, "PREVIEW_STALE", "repair preview is no longer actionable")
		preview, p.Image, p.ConfigDigest = view.PreviewDigest, s.Application.Stable.Image, s.Application.Stable.ConfigDigest
		ct.Each(driftFields(view), func(d v.Difference) { addC(d.Resource.String(), "repair", d.UID, []string{d.Field}) })
	}
	fail(preview == "" || preview != p.PreviewDigest, 409, "PREVIEW_STALE", "inspect the current change and submit a new proposal")
}
func (e *Engine) reviewProposal(ctx context.Context, reqRow v.Request, s *v.TargetState) (out *v.Run, err error) {
	defer ct.Catch(&err)
	inp, a, event, status := reqRow.Command.Input, s.Approval, "approval.reviewed", approvalStatus(s.Approval, e.now())
	if reqRow.Command.Kind == "propose" {
		fail(ct.OneOf(status, "Pending", "Approved"), 409, "APPROVAL_PENDING", "withdraw, reject or consume the current proposal first")
		x := v.Proposal{ID: reqRow.RunID, Target: reqRow.Target, Subject: reqRow.Subject, Scope: inp.Mode, ReleaseVersion: inp.ReleaseVersion, PreviewDigest: inp.PreviewDigest, EvidenceRefs: inp.EvidenceRefs, Reason: inp.Reason}
		e.describeProposal(ctx, &x, s)
		x.CreatedAt = e.now()
		x.Deadline = x.CreatedAt.Add(ct.Pick(x.Policy.TTLSeconds == 0, 15*time.Minute, seconds(x.Policy.TTLSeconds)))
		a, event = &v.Approval{Proposal: x, Digest: v.Digest(x), Status: "Pending"}, "approval.requested"
		s.Approval = a
	} else {
		fail(a == nil || !ct.OneOf(status, "Pending", "Approved") || a.Digest != inp.ApprovalDigest || a.Digest != v.Digest(a.Proposal), 409, "APPROVAL_STALE", "refresh approval_get and inspect the current proposal")
		if inp.Mode == "withdraw" {
			fail(reqRow.Subject != a.Subject, 403, "FORBIDDEN", "only the proposer may withdraw")
			a.Status = "Withdrawn"
		} else {
			failAny(reqRow.Subject == a.Subject, 403, "SELF_APPROVAL", "the proposer cannot review this change", a.Status != "Pending" || hasVoted(a.Votes, reqRow.Subject), 409, "ALREADY_REVIEWED", "each reviewer may vote once on a pending proposal")
			e.castVote(ctx, reqRow.Target, reqRow, &a.Votes, &a.Status, a.Policy.Required(), func(time.Time) {
				cur := a.Proposal
				e.describeProposal(ctx, &cur, s)
				fail(v.Digest(cur) != a.Digest || !e.now().Before(a.Deadline), 409, "APPROVAL_STALE", "the authorization, change or expiry has changed")
			}, func(at time.Time) {
				fail(!at.Before(a.Deadline), 409, "APPROVAL_STALE", "proposal expired during review")
			})
		}
	}
	ct.Check(e.emit(ctx, reqRow.Target, &s.Feed, v.DeliveryEvent{Type: event, RunID: reqRow.RunID, Version: a.ReleaseVersion, Digest: a.Digest, Status: a.Status, Deadline: &a.Deadline}))
	r := e.auditRun(reqRow, true)
	r.Approval = a
	return r, nil
}
func verifyVotes(ctx context.Context, auth policy.Access, t v.Target, actor string, required int, votes []v.Vote) {
	fail(len(votes) != required, 409, "APPROVAL_REQUIRED", "missing independent reviews")
	for i, vote := range votes {
		fail(vote.Mode != "approve" || vote.Reviewer == actor || hasVoted(votes[:i], vote.Reviewer), 409, "APPROVAL_REQUIRED", "reviewers must be distinct from the executor")
		g, gerr := checkPerms(ctx, auth, vote.Reviewer, t, "read", "approve")
		fail(gerr != nil || g.Version != vote.PolicyVersion, 409, "APPROVAL_STALE", "reviewer authorization changed")
	}
}
func (e *Engine) consumeApproval(ctx context.Context, p v.ApprovalPolicy, reqRow v.Request, s *v.TargetState) (a *v.Approval, err error) {
	defer ct.Catch(&err)
	inp, now := reqRow.Command.Input, e.now()
	fail(!p.Open(now), 409, "WINDOW_CLOSED", "outside the configured UTC change window")
	retIf(p.Required() == 0, func() {
		failAny(inp.ApprovalDigest != "", 409, "APPROVAL_STALE", "policy no longer requires a signed proposal", p.Mode == "evidence" && (len(inp.EvidenceRefs) == 0 || blank(inp.Reason)), 409, "EVIDENCE_REQUIRED", "attach a reason and evidence references for this change")
	}, func() { checkProofTime(reqRow.ArtifactProof, now) })
	a = s.Approval
	fail(inp.ApprovalDigest == "" || a == nil || a.Status != "Approved", 409, "APPROVAL_REQUIRED", "obtain independent review using approval_request")
	fail(approvalStatus(a, now) != "Approved" || a.Digest != inp.ApprovalDigest || a.Digest != v.Digest(a.Proposal) || a.Subject != reqRow.Subject || a.Target != reqRow.Target || a.Policy != p || a.Scope != reqRow.Command.Kind || a.PreviewDigest != inp.PreviewDigest || a.ReleaseVersion != inp.ReleaseVersion, 409, "APPROVAL_STALE", "approval does not cover this exact live change and identity")
	fail(ct.OneOf(a.Scope, "rebaseline", reconcileTemplate) && (a.Reason != inp.Reason || !slices.Equal(a.EvidenceRefs, inp.EvidenceRefs)), 409, "APPROVAL_STALE", "reason and evidence must match the reviewed rebaseline")
	auth := ct.Must(policy.Snapshot(ctx, e.Policy))
	g, gerr := auth.Check(ctx, a.Subject, a.Target, v.Action{Type: "propose"})
	fail(gerr != nil || g.Version != a.PolicyVersion, 409, "APPROVAL_STALE", "proposer authority changed")
	verifyVotes(ctx, auth, a.Target, a.Subject, p.Required(), a.Votes)
	now = e.now()
	failAny(!now.Before(a.Deadline), 409, "APPROVAL_STALE", "proposal expired while verifying the votes", !p.Open(now), 409, "WINDOW_CLOSED", "change window closed while verifying the votes")
	checkProofTime(reqRow.ArtifactProof, now)
	a.Status, a.ConsumedBy = "Consumed", reqRow.RunID
	return a, nil
}
func (e *Engine) forwardApproval(ctx context.Context, auth policy.Access, t v.Target, who string, p v.ApprovalPolicy, a *v.Approval) {
	failAny(!p.Open(e.now()), 409, "WINDOW_CLOSED", "change window closed before dispatch", p.Required() > 0 && (a == nil || a.Status != "Consumed" || a.Policy != p || a.Target != t || v.Digest(a.Proposal) != a.Digest), 409, "APPROVAL_STALE", "missing or changed approval")
	ct.DoIf(p.Required() > 0, func() { verifyVotes(ctx, auth, t, who, p.Required(), a.Votes) })
}
func (e *Engine) gateReview(r *v.Run, a *v.Attempt) *v.GateReview {
	if a == nil || a.State != v.Waiting || a.Type != "decision" || r.Release == nil || r.Release.ApprovalPolicy.Required() == 0 || r.Restore != nil || r.Finished() || r.Control.Mode != v.Managed {
		return nil
	}
	p, now := r.Release.ApprovalPolicy, e.now()
	g := v.GateReview{StepID: a.StepID, Iteration: a.Iteration, Required: p.Required(), Status: "Pending", Deadline: a.Deadline, Digest: v.Digest([]any{r.Target, r.ID, r.Subject, r.Revision, r.Control.Epoch, r.Control.Holder, r.Release.ApplicationDigest, r.Release.Generation, r.Release.Candidate.ArtifactDigest, a.ID, a.Iteration, a.Deadline})}
	if gateRejected(a) {
		g.Votes, g.Status = a.Review.Votes, "Rejected"
		return &g
	}
	ct.DoIf(a.Review != nil && a.Review.Digest == g.Digest, func() { g.Votes, g.Status = a.Review.Votes, a.Review.Status })
	g.Status = cmp.Or(firstCode(g.Deadline != nil && !now.Before(*g.Deadline) || len(g.Votes) > 0 && !now.Before(g.Votes[0].At.Add(ct.Pick(p.TTLSeconds == 0, 15*time.Minute, seconds(p.TTLSeconds)))), "Expired", r.Release.Incident != nil, "Blocked"), g.Status)
	return &g
}
func (e *Engine) gateReviews(r *v.Run) []v.GateReview {
	if r.Release == nil || r.Release.ApprovalPolicy.Required() == 0 || r.Restore != nil || r.Finished() || r.Control.Mode != v.Managed {
		return emptyGates
	}
	out := []v.GateReview{}
	for i := range r.Steps {
		if g := e.gateReview(r, &r.Steps[i]); g != nil {
			out = append(out, *g)
		}
	}
	return out
}
func (e *Engine) reviewGate(ctx context.Context, r *v.Run, reqRow v.Request) (err error) {
	defer ct.Catch(&err)
	inp, a, now := reqRow.Command.Input, workflow.Latest(r, reqRow.Command.Input.StepID), e.now()
	fail(!independentOf(r, reqRow.Subject), 403, "SELF_APPROVAL", "the proposer and active controller cannot review this gate")
	e.checkProtection(r, now)
	g, canReset := e.gateReview(r, a), func(cur *v.GateReview, at time.Time) bool {
		return cur != nil && cur.Status == "Expired" && (cur.Deadline == nil || at.Before(*cur.Deadline)) && r.Release.Incident == nil && !gateRejected(a)
	}
	reset := canReset(g, now)
	ct.DoIf(reset, func() { g.Votes, g.Status = nil, "Pending" })
	confAny(r, g == nil || g.Status != "Pending" || g.Iteration != inp.Iteration || g.Digest != inp.ApprovalDigest || gateRejected(a), "APPROVAL_STALE", "review the current waiting gate and approval digest", g != nil && hasVoted(g.Votes, reqRow.Subject), "ALREADY_REVIEWED", "each reviewer votes once per gate")
	e.castVote(ctx, r.Target, reqRow, &g.Votes, &g.Status, g.Required, func(time.Time) { e.verifyGateSite(ctx, r) }, func(at time.Time) {
		e.checkProtection(r, at)
		cur := e.gateReview(r, a)
		conf(cur == nil || cur.Digest != g.Digest || gateRejected(a) || cur.Status != "Pending" && !(reset && canReset(cur, at)), r, "APPROVAL_STALE", "gate changed during review")
	})
	a.Review = g
	return nil
}
func (e *Engine) verifyGateSite(ctx context.Context, r *v.Run) {
	_, digest, aerr := e.appSpec(ctx, r.Target)
	conf(aerr != nil || digest != r.Release.ApplicationDigest, r, "APP_STALE", "the application policy or declaration changed")
	ct.Check(e.Driver.Verify(ctx, r))
	ct.Check(driverAs[applicationDriver](e.Driver, 503, "EXECUTOR_UNAVAILABLE", "release verification is unavailable").VerifyGate(ctx, r))
}
func (e *Engine) ReleasePlan(ctx context.Context, who string, t v.Target, version string) (p v.Preview, err error) {
	defer ct.Catch(&err)
	p = e.buildReleasePlan(ctx, who, t, version, nil)
	ct.DoIf(p.Allowed && p.Release != nil && p.Release.ArtifactPolicy.Mode == "enforce", func() {
		if issue := readinessError(ct.Must(e.RollbackReadiness(ctx, who, t, version))); issue != nil {
			p.Add("", "block", "ARTIFACT_UNAVAILABLE", issue.Error())
			p.PreviewDigest = ""
		}
	})
	app, _, _ := e.appSpec(ctx, t)
	cov, hasPolicies := e.notificationCoverage(ctx, t, app.Labels, true)
	p.Notifications = cov
	ct.DoIf(hasPolicies && !cov.Covered, func() {
		p.Findings = append(p.Findings, v.Finding{Severity: "warning", Code: "NO_NOTIFICATION_COVERAGE", Message: "no NotificationPolicy or webhook covers this target; run notification_preview to inspect excluded policies"})
	})
	return p, nil
}
func buildHooksSnapshot(app v.Application, bootstrap bool) *v.ReleaseHooksSnapshot {
	if app.Hooks.Empty() {
		return nil
	}
	snap := &v.ReleaseHooksSnapshot{
		Service:        app.PrimaryService(),
		PreviewService: app.PreviewService,
		ServicePort:    app.PublicPort(),
		Specs:          map[string]v.PinnedHook{},
	}
	if names := app.ServiceNames(); len(names) > 1 {
		snap.Services = names
	}
	if ports := app.EffectivePorts(); len(ports) > 1 {
		snap.Ports = ports
	}
	if app.Route != nil {
		snap.RouteHost, snap.RoutePath = app.Route.Host, app.Route.Path
	}
	for _, stage := range workflow.HookStages {
		hs := app.Hooks.Spec(stage)
		if hs == nil {
			continue
		}
		eff := workflow.EffectiveHook(stage, hs)
		ph := v.PinnedHook{
			Template:       eff.Template,
			TimeoutSeconds: eff.TimeoutSeconds,
			OnFailure:      eff.OnFailure,
			OnInconclusive: eff.OnInconclusive,
			OnTimeout:      eff.OnTimeout,
		}
		if bootstrap && (stage == "prePromote" || stage == "postRollback" || !hs.RunOnBootstrap) {
			ph.Skipped = "bootstrap"
		}
		snap.Order = append(snap.Order, stage)
		snap.Specs[stage] = ph
	}
	return snap
}
func hasProductionRoutingChange(source *v.Run) bool {
	if source == nil {
		return false
	}
	return slices.ContainsFunc(source.Steps, func(a v.Attempt) bool {
		if a.UndoOf != "" || a.State != v.Succeeded || a.Change == nil {
			return false
		}
		res := a.Change.Resource
		if res.Kind == "HTTPRoute" {
			return true
		}
		if res.Kind != "Service" {
			return false
		}
		if source.Plan.Protect.Contains(res.Name) {
			return true
		}
		if source.Release != nil && source.Release.Hooks != nil {
			return res.Name == source.Release.Hooks.Service || slices.Contains(source.Release.Hooks.Services, res.Name)
		}
		return false
	})
}
func appendPostRollbackHook(r, source *v.Run, actor string, now time.Time, ops []string) []string {
	if r == nil || r.Release == nil || r.Release.Hooks == nil {
		return ops
	}
	pr, ok := r.Release.Hooks.Specs["postRollback"]
	if !ok || pr.Skipped != "" {
		return ops
	}
	if hasProductionRoutingChange(source) {
		return append(ops, "hook:postRollback")
	}
	r.Event(now, actor, "postRollbackSkipped", "", "no_traffic_change")
	return ops
}
func (e *Engine) buildReleasePlan(ctx context.Context, who string, t v.Target, version string, reqRow *v.Request) v.Preview {
	a := ct.Must(e.application(ctx, who, t))
	inv(!workflow.Version(version), "a valid releaseVersion is required")
	app, topology, art := a.spec, workflow.Topology(a.spec), a.artifact(version)
	failAny(a.state.Mode != "active", 409, "APP_INACTIVE", "application is "+a.state.Mode, a.state.RecoveryRun != "", 409, "RECOVERY_REQUIRED", "finish recovery of "+a.state.RecoveryRun+" before another release", a.state.TopologyDigest != "" && a.state.TopologyDigest != topology, 409, "TOPOLOGY_CHANGED", "service, route or deployment identity changed", art == nil, 404, "VERSION_NOT_FOUND", "version is not in the application catalog")
	ct.DoIf(reqRow != nil, func() { e.checkProof(a, *reqRow) })
	d, artDigest := driverAs[applicationDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor does not support application releases"), vArtifactDigest(*art)
	failAny(a.state.Stable != nil && a.state.Stable.Version == version, 409, "ALREADY_STABLE", "this version is already stable", a.state.Previous != nil && a.state.Previous.Version == version && a.state.Previous.ArtifactDigest != artDigest, 409, "ARTIFACT_CHANGED", "previous version points to a different artifact")
	ct.DoIf(a.state.Stable != nil && !a.busy(), func() { ct.Check(d.CheckStable(ctx, app, *a.state.Stable)) })
	// A normal release changes the image and managed config, but inherits
	// literal environment variables. Reusing a loader could run the wrong binary.
	fail(a.requiresExternalPin(*art), 409, "EXTERNAL_PIN_REQUIRED", "the release would inherit an external artifact pin. Verify the external change and use app_rebaseline")
	reuse, slot := ct.Must(d.ReuseConfig(ctx, t, *art)), a.idleSlot()
	plan := ct.Must(workflow.ApplicationPlan(app, *art, slot, a.state.Stable == nil, reuse))
	rel := &v.ReleaseRecord{RollbackLimits: a.limits, ApprovalPolicy: app.Approval, ArtifactPolicy: app.ArtifactPolicy, Hooks: buildHooksSnapshot(app, a.state.Stable == nil), Parent: a.state.LastRelease, Strategy: app.Strategy, ApplicationDigest: a.digest, TopologyDigest: topology, Generation: a.state.Generation, Stable: a.state.Stable, Candidate: v.VersionRef{Version: version, Image: art.Image, Replicas: art.Replicas, ConfigMap: art.ConfigMap, ArtifactDigest: artDigest, Slot: slot, ConfigDigest: ct.Pick(art.ConfigMap != "", v.Digest(art.Config), "")}, Risk: app.Risk}
	p := ct.Must(e.preview(ctx, who, t, plan, rel, &a))
	ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: "release"}))
	p.RollbackScope, p.TemplateRisks = v.RollbackScope, ct.Must(policy.TemplateRisks(ctx, a.auth, who, t))
	addFindings(&p, len(a.limits) > 0, "", "warning", "EXTERNAL_EFFECTS", "Rollback restores managed Kubernetes resources only. Check prior external receipts and compatibility with the target version.", slices.ContainsFunc(p.TemplateRisks, func(r v.TemplateRisk) bool { return r.Effect.Reversibility == "irreversible" }), "", "warning", "IRREVERSIBLE_TEMPLATE", "Optional irreversible templates are not scheduled by this plan. Executing one separately or during takeover requires an external receipt. Rollback cannot undo it.")
	checkImpact(&p, app)
	ct.SetIf(&p.PreviewDigest, p.Allowed, v.Digest(p))
	return p
}
func checkImpact(p *v.Preview, app v.Application) {
	rel, risk, changed, prev, stepOver := p.Release, p.Release.Risk, map[string]bool{}, 0, false
	hookAutoRollback := false
	if rel.Hooks != nil {
		if pp, ok := rel.Hooks.Specs["postPromote"]; ok && pp.Skipped == "" {
			hookAutoRollback = pp.OnFailure == "rollback" || pp.OnInconclusive == "rollback" || pp.OnTimeout == "rollback"
		}
	}
	ct.Each(ct.Pick(rel.Stable == nil, nil, ct.Pick(app.Strategy == "blueGreen", []int{100}, app.Percentages)), func(w int) { stepOver, prev = stepOver || w-prev > risk.MaxStepPercent, w })
	addFindings(p, rel.Candidate.Replicas > risk.MaxReplicas, "candidate", "block", "REPLICA_LIMIT", "candidate exceeds the application replica limit", rel.Stable != nil && math.Abs(float64(rel.Candidate.Replicas-ct.Deref(rel.Stable).Replicas)) > float64(risk.MaxScaleDelta), "candidate", "block", "SCALE_DELTA", "replica change from stable exceeds maxScaleDelta", stepOver, "", "block", "TRAFFIC_STEP", "a promotion step exceeds maxStepPercent")
	ct.Each(p.Impacts, func(im v.Impact) {
		mut := ct.OneOf(im.Effect, "update", "create")
		ct.PutIf(changed, mut, im.Resource, true)
		addFindings(p, mut && rel.Stable == nil && im.Effect != "create", im.StepID, "block", "BOOTSTRAP_CONFLICT", "first release cannot overwrite existing resources", mut && im.Recovery == "additionalPermission" && (risk.OnBreach == "rollback" || risk.OnDecisionTimeout == "rollback" || hookAutoRollback), im.StepID, "block", "AUTO_ROLLBACK_DENIED", "automatic rollback requires all restore permissions")
	})
	addFindings(p, len(changed) > risk.MaxChangedResources, "", "block", "BLAST_RADIUS", "too many distinct resources would be changed")
}
func requiresManagedPlan(a v.Action) bool {
	return !a.ReadOnly() && !ct.OneOf(a.Type, "job", "rollback")
}
func releaseCommand(r *v.Run, inp v.Input) (err error) {
	defer ct.Catch(&err)
	confAny(r, inp.Action != nil && requiresManagedPlan(*inp.Action), "MANAGED_APPLICATION", "managed releases preserve the approved plan and every verification gate", inp.Decision == "continue" && (blank(inp.Reason) || len(inp.EvidenceRefs) == 0), "EVIDENCE_REQUIRED", "managed continuation requires an external reason and evidence references", inp.Decision == "takeover", "GATE_REQUIRED", "take over with run_control to keep this gate open for handback", r.Restore != nil && r.Restore.State == v.Running && inp.Control == "cancel", "ROLLBACK_ACTIVE", "pause or take over recovery instead of abandoning the restore cursor", r.Release.Incident != nil && r.Restore == nil && (inp.Decision == "continue" || ct.OneOf(inp.Control, "resume", "handback")), "CIRCUIT_OPEN", "the release was stopped by a risk policy. Restore the previous version")
	return nil
}
func prepareHistoricalRestore(state *v.TargetState, r, source *v.Run) (err error) {
	defer ct.Catch(&err)
	app := state.Application
	conf(app == nil || source.Release == nil, source, "MANAGED_APPLICATION", "restore a release of this registered application")
	confAny(source, app.RecoveryRun != "" && app.RecoveryRun != source.ID, "RECOVERY_REQUIRED", "another recovery is pending", app.RecoveryRun == "" && (app.Stable == nil || app.Stable.RunID != source.ID || source.Release.PromotedAt == nil), "STALE_RELEASE", "only the current stable release can be reversed", app.RecoveryRun == "" && source.Release.Stable == nil, "NO_PREVIOUS_VERSION", "bootstrap has no previous stable version")
	rel := clone(*source.Release)
	rel.Parent, rel.PromotedAt, rel.RestoredAt, rel.Protection, rel.FinalOutcome, rel.RollbackLimits, rel.Generation, rel.Result = app.LastRelease, nil, nil, nil, nil, state.RollbackLimits, app.Generation, "Restoring"
	app.LastRelease, r.Release = r.ID, &rel
	return nil
}
func continued(a *v.Attempt) bool {
	return a != nil && !a.Manual && a.UndoOf == "" && a.Type == "decision" && a.State == v.Succeeded && a.Decision == "continue" && a.DecidedBy != "" && !blank(a.DecisionReason) && len(a.EvidenceRefs) > 0 && (a.BusinessVerdict == "" || a.BusinessVerdict == "Passed")
}
func approvedRelease(r *v.Run) bool {
	return len(r.Plan.Steps) > 0 && continued(workflow.Latest(r, "review100")) && !slices.ContainsFunc(r.Plan.Steps, func(s v.Step) bool {
		a := workflow.Latest(r, s.ID)
		return a == nil || !workflow.Settled(s, a) || s.Action.Type == "decision" && !continued(a)
	})
}
func (e *Engine) preview(ctx context.Context, who string, t v.Target, plan v.Plan, rel *v.ReleaseRecord, app *application) (p v.Preview, err error) {
	defer ct.Catch(&err)
	p, auth := v.Preview{Release: rel, Target: t, Plan: plan, Allowed: true, Impacts: []v.Impact{}, Findings: []v.Finding{}}, app.auth
	issue := func(id string, ierr error) {
		if f := clientFault(ierr); f != nil {
			p.Add(id, "block", f.Code, f.Message)
		}
	}
	issue("", ct.ErrOnly(auth.Check(ctx, who, t, v.Action{Type: "submit"})))
	for i, s := range p.Plan.Steps {
		g, gerr := auth.Check(ctx, who, t, s.Action)
		issue(s.ID, gerr)
		if s.Action.Traffic != nil && g.TrafficGate != nil && *s.Action.Traffic.Percent > g.TrafficGate.AfterPercent {
			prior, approved := false, false
			ct.Each(p.Plan.Steps[:i], func(pr v.Step) {
				ct.SetIf2(&prior, &approved, pr.Action.Type == "traffic" && pr.Action.Name == s.Action.Name, true, false)
				approved = approved || prior && pr.Action.Type == "decision"
			})
			addFindings(&p, !approved, s.ID, "block", "GATE_REQUIRED", "this traffic weight needs a prior stage and an external decision")
		}
		_, dig, pin := strings.Cut(s.Action.Image, "@")
		pinned, needs := pin && policy.PinnedImage(s.Action.Image), workflow.Needs(p.Plan, i)
		im := v.Impact{StepID: s.ID, Type: s.Action.Type, Effect: ct.Pick(ct.OneOf(s.Action.Type, "decision", "wait"), "gate", ct.Pick(s.Action.Type == "rollback", "rollback", "read")), Recovery: ct.Pick(s.Action.Type == "rollback", "recordedFields", "none"), PolicyVersion: g.Version, Resource: ct.Pick(s.Action.Resource().Kind != "", s.Action.Resource().String(), ""), ImageDigest: ct.Pick(s.Action.Image != "" && pinned, dig, "")}
		if stage, isHook := workflow.HookStageOfStep(s.ID); isHook {
			im.Effect, im.Resource, im.Recovery = "hook", "JobTemplate/"+s.Action.Template, "none"
			if gerr == nil {
				if !policy.HookTemplateEligible(g.Job) {
					p.Add(s.ID, "block", "HOOK_TEMPLATE_INELIGIBLE", fmt.Sprintf("hook template %q must be a non-direct check Job with effect.type=none, verification=jobExit, and requireEvidence=false", s.Action.Template))
				} else {
					td := v.Digest(g.Job)
					p.Plan.Steps[i].TemplateDigest = td
					if rel != nil && rel.Hooks != nil {
						if ph, ok := rel.Hooks.Specs[stage]; ok {
							ph.TemplateDigest = td
							rel.Hooks.Specs[stage] = ph
						}
					}
				}
			}
		}
		addFindings(&p, s.Action.Image != "" && !pinned, s.ID, "warning", "MUTABLE_IMAGE", "the registry digest is unknown. Pin the image to reproduce the exact artifact", s.Retries > 0 || i > 0 && (len(needs) != 1 || needs[0] != p.Plan.Steps[i-1].ID), s.ID, "warning", "CONDITIONAL_PROJECTION", "projected in declaration order for one attempt. Decisions, parallel execution and retries can change the outcome")
		p.Impacts = append(p.Impacts, im)
	}
	var postRollbackImpact *v.Impact
	if rel != nil && rel.Hooks != nil {
		for _, stage := range rel.Hooks.Order {
			ph := rel.Hooks.Specs[stage]
			if ph.Skipped == "bootstrap" {
				p.Add(ct.Pick(stage == "postRollback", "hook_postRollback", workflow.HookStepID(stage)), "info", "HOOK_SKIPPED_BOOTSTRAP", fmt.Sprintf("%s hook %q is skipped on bootstrap release", stage, ph.Template))
				continue
			}
			if stage == "postRollback" {
				g, gerr := auth.Check(ctx, who, t, v.Action{Type: "job", Template: ph.Template})
				issue("hook_postRollback", gerr)
				if gerr == nil {
					if !policy.HookTemplateEligible(g.Job) {
						p.Add("hook_postRollback", "block", "HOOK_TEMPLATE_INELIGIBLE", fmt.Sprintf("hook template %q must be a non-direct check Job with effect.type=none, verification=jobExit, and requireEvidence=false", ph.Template))
					} else {
						ph.TemplateDigest = v.Digest(g.Job)
						rel.Hooks.Specs[stage] = ph
					}
				}
				postRollbackImpact = &v.Impact{StepID: "hook_postRollback", Type: "job", Effect: "hook", Resource: "JobTemplate/" + ph.Template, Recovery: "none", PolicyVersion: g.Version}
			}
		}
	}
	addFindings(&p, p.Plan.Protect != nil, "", "info", "GRACE_PERIOD_ONLY", "A fixed grace period does not establish that connections are idle.")
	ct.DoIf(p.Allowed, func() {
		chkPlan := p.Plan
		if rel != nil && rel.Hooks != nil {
			steps := slices.Clone(p.Plan.Steps)
			for i := range steps {
				if steps[i].ID == workflow.HookStepID("postPromote") && steps[i].OnFailure == "rollback" {
					steps[i].OnFailure = "pause"
				}
			}
			chkPlan.Steps = steps
		}
		issue("", policy.CheckPlan(ctx, auth, who, t, chkPlan))
	})
	req(!p.Allowed, nil)
	addFindings(&p, app.busy(), "", "block", "TARGET_BUSY", "an unfinished run owns the target")
	ct.Check(driverAs[interface {
		Preview(context.Context, *v.Preview) error
	}](e.Driver, 422, "PREVIEW_UNSUPPORTED", "executor cannot project managed resources").Preview(ctx, &p))
	ct.DoIf(postRollbackImpact != nil, func() { p.Impacts = append(p.Impacts, *postRollbackImpact) })
	for i := range p.Impacts {
		if im := &p.Impacts[i]; ct.OneOf(im.Effect, "update", "create") {
			j := slices.IndexFunc(p.Plan.Steps, func(s v.Step) bool { return s.ID == im.StepID })
			c := v.Change{Resource: p.Plan.Steps[j].Action.Resource(), Before: im.Before, After: im.After, Created: im.Effect == "create"}
			denied := ct.ErrOnly(auth.Check(ctx, who, t, v.Action{Type: "rollback"}))
			ct.DoIf(denied == nil, func() { denied = policy.CheckRestore(ctx, auth, who, t, &c) })
			if denied != nil {
				req(clientFault(denied).Status != 403, denied)
				im.Recovery = "additionalPermission"
				p.Add(im.StepID, "warning", "ROLLBACK_PERMISSION_REQUIRED", fmt.Sprintf("current actor cannot restore %s with the current grants", im.Resource))
			}
		}
	}
	return p, nil
}
func (a *application) canAdopt() bool {
	return !a.busy() && a.state.Mode == "active" && a.state.Stable == nil && a.state.LastRelease == "" && a.state.RecoveryRun == ""
}
func checkClaim(row store.Record, t v.Target, b v.Baseline) error {
	binding, status := v.Binding{}, v.BindingState{}
	return ct.Pick[error](row.Decode(&binding, &status) != nil || binding.Target != t || binding.Resource != b.Resource || status.RetiredUID != "" || status.UID != "" && status.UID != b.UID, v.Err(409, "OWNERSHIP_CONFLICT", "%s has a different owner or identity", b.Resource), nil)
}
func (e *Engine) AdoptionPlan(ctx context.Context, who string, t v.Target, version string) (p v.AdoptPlan, err error) {
	defer ct.Catch(&err)
	var a application
	p, a = e.buildAdoptionPlan(ctx, who, t, version)
	cov, _ := e.notificationCoverage(ctx, t, a.spec.Labels, true)
	p.Notifications = cov
	return p, nil
}
func (e *Engine) buildAdoptionPlan(ctx context.Context, who string, t v.Target, version string) (v.AdoptPlan, application) {
	a := ct.Must(e.application(ctx, who, t))
	ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: "adopt"}))
	failAny(!a.canAdopt(), 409, "ADOPTION_CONFLICT", "adoption requires an idle active application with no release history or recovery lock", version != "" && !workflow.Version(version), 422, "INVALID_PLAN", "invalid releaseVersion")
	ref := ct.Must(driverAs[interface {
		InspectAdoption(context.Context, v.Application, string) (v.VersionRef, error)
	}](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot inspect existing applications").InspectAdoption(ctx, a.spec, version))
	e.checkBaselineResources(ctx, who, a, ref, false)
	p := v.AdoptPlan{Target: t, Stable: ref, AppDigest: a.appDigest(), Allowed: true}
	p.PreviewDigest = v.Digest(p)
	return p, a
}
func (e *Engine) checkBaselineResources(ctx context.Context, who string, a application, ref v.VersionRef, requireBound bool) (versions []string) {
	t := a.spec.Target
	req(ref.Adopted == nil || len(ref.Adopted.Resources) < 2, errors.New("missing adoption fingerprints"))
	for _, b := range ref.Adopted.Resources {
		k, action := b.Resource.Kind, v.Action{Name: b.Resource.Name}
		switch k {
		case "Deployment":
			action = v.Action{Type: "deploy", Name: b.Resource.Name, Image: ref.Image, Replicas: &ref.Replicas, ConfigMap: ref.ConfigMap, Secret: a.spec.Secret}
		case "Service", "ConfigMap":
			action.Type = ct.Pick(k == "Service", "service", "config")
		case "HTTPRoute":
			action = v.Action{Type: "traffic", Name: b.Resource.Name, Host: a.spec.Route.Host, Traffic: &v.Traffic{StableService: a.spec.PrimaryService(), CandidateService: a.spec.PreviewService, Gateway: a.spec.Route.Gateway, Percent: new(0)}}
		default:
			ct.Check(errors.New("unsupported adoption resource"))
		}
		versions = append(versions, ct.Must(a.auth.Check(ctx, who, t, action)).Version)
		if k == "Service" {
			versions = append(versions, ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: "endpoints", Name: b.Resource.Name})).Version)
		}
		if row, found := ct.Must2(e.getOpt(ctx, store.Bindings, b.Resource.BindingName(t.Namespace))); found {
			ct.Check(checkClaim(row, t, b))
			fail(decStat[v.BindingState](row).UID == "", 409, "OWNERSHIP_CONFLICT", "%s has an unconfirmed owner", b.Resource)
		} else {
			fail(requireBound, 409, "OWNERSHIP_CONFLICT", "%s is no longer bound", b.Resource)
		}
	}
	return versions
}
func (e *Engine) clearAdoption(ctx context.Context, rec store.Record, state *v.TargetState) store.Record {
	t := decSpec[v.Target](rec)
	req(state.Pending != nil || state.Run != nil && !state.Run.Finished() || tMeta(t).id != rec.Name, errors.New("inconsistent adoption intent"))
	ct.Each(state.AdoptionClaims, func(resource v.Resource) {
		if claim, found := ct.Must2(e.getOpt(ctx, store.Bindings, resource.BindingName(t.Namespace))); found {
			b, g := dec[v.Binding, v.BindingState](claim)
			ct.DoIf(b.Target == t && b.Resource == resource && g.UID == "" && g.RetiredUID == "", func() { noNF(e.DB.Delete(ctx, store.Bindings, claim)) })
		}
	})
	state.AdoptionClaims = nil
	return ct.Must(e.DB.Update(ctx, store.Targets, rec, *state))
}
func protecting(r *v.Run) bool {
	return r.Release != nil && r.Release.Incident == nil && r.Restore == nil && !r.Finished() && (r.Control.Handoff == nil || r.Control.Handoff.To != "rollback")
}
func armProtection(r *v.Run, now time.Time) {
	if !protecting(r) {
		return
	}
	rel, routed := r.Release, ""
	arm := func(phase, step, ev string, start, dl time.Time) {
		rel.Protection = &v.Protection{Phase: phase, StepID: step, StartedAt: start, Deadline: dl}
		r.Event(now, "agentcd", ev, "", step+" until "+dl.Format(time.RFC3339Nano))
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" {
			if a.Type == "decision" && a.State == v.Waiting && a.Deadline != nil {
				ct.DoIf(rel.Protection == nil || rel.Protection.Phase != "review" || rel.Protection.StepID != a.StepID, func() { arm("review", a.StepID, "reviewRequired", a.StartedAt, *a.Deadline) })
				return
			}
			ct.SetIf(&routed, routed == "" && a.State == v.Succeeded && (a.Type == "traffic" || a.StepID == "switch" || strings.HasPrefix(a.StepID, "switch-")), a.StepID)
		}
	}
	if t0, cutDL, ok := workflow.CutoverAnchor(r); ok && !workflow.Done(workflow.Latest(r, "review100")) {
		ppID := workflow.HookStepID("postPromote")
		if r.Control.Mode == v.Managed {
			ct.DoIf(rel.Protection == nil || rel.Protection.Phase != "verify" || rel.Protection.StepID != ppID, func() { arm("verify", ppID, "verifyRequired", t0, cutDL) })
		} else {
			ct.DoIf(rel.Protection == nil || rel.Protection.Phase != "hold", func() { arm("hold", ppID, "trafficHeld", t0, cutDL) })
		}
		return
	}
	ct.SetIf(&rel.Protection, r.Control.Mode == v.Managed || routed == "", nil)
	ct.DoIf(r.Control.Mode != v.Managed && routed != "" && (rel.Protection == nil || rel.Protection.Phase != "hold"), func() { arm("hold", routed, "trafficHeld", now, now.Add(seconds(rel.Risk.DecisionTimeoutSeconds))) })
}
func protectionDue(r *v.Run, now time.Time) bool {
	return protecting(r) && r.Release.Protection != nil && !now.Before(r.Release.Protection.Deadline)
}
func (e *Engine) checkProtection(r *v.Run, now time.Time) bool {
	if !protectionDue(r, now) {
		return false
	}
	p := r.Release.Protection
	if p.Phase == "review" {
		a := workflow.Latest(r, p.StepID)
		if a == nil || a.State != v.Waiting {
			return false
		}
		a.State, a.Code, a.EndedAt = v.Failed, "DECISION_TIMEOUT", &now
	}
	return e.trip(r, now, p.StepID, "DECISION_TIMEOUT", "release decision or controlled hold exceeded its deadline")
}
func (e *Engine) trip(r *v.Run, now time.Time, step, code, reason string) bool {
	return e.tripAction(r, now, step, code, reason, "")
}
func (e *Engine) tripAction(r *v.Run, now time.Time, step, code, reason, override string) bool {
	if !protecting(r) {
		return false
	}
	action := ct.Pick(!workflow.HasRestorableWrite(r), "pause", cmp.Or(override, ct.Pick(code == "DECISION_TIMEOUT", r.Release.Risk.OnDecisionTimeout, r.Release.Risk.OnBreach)))
	r.Release.Incident, r.Release.Result, r.State = &v.Incident{Action: action, StepID: step, At: now, Code: code, Reason: reason}, "Blocked", v.Paused
	r.Event(now, "agentcd", "circuitOpened", "", code+" on "+step)
	r.History[len(r.History)-1].Reason = reason
	workflow.Drain(r, ct.Pick(action == "rollback", "rollback", v.Suspended), r.Subject, "circuit opened: "+code)
	if code == "DECISION_TIMEOUT" && len(r.Blockers()) > 0 {
		r.Control.Handoff.CancelActive = true
	}
	return true
}
func (e *Engine) guardRelease(r *v.Run, now time.Time) bool {
	if !protecting(r) {
		return false
	}
	seen := map[string]bool{}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.Manual || a.UndoOf != "" || seen[a.StepID] {
			continue
		}
		seen[a.StepID] = true
		if a.State == v.Failed && a.RetryAt == nil && a.OnFailure != "review" {
			code, override := "STEP_FAILED", ""
			if stage, ok := workflow.HookStageOfStep(a.StepID); ok {
				code = cmp.Or(a.Code, "HOOK_FAILED")
				if stage == "postPromote" && ct.OneOf(a.OnFailure, "rollback", "pause") {
					override = a.OnFailure
				}
			}
			return e.tripAction(r, now, a.StepID, code, strings.TrimSpace(a.Code+" "+a.Message), override)
		}
	}
	return false
}
func (e *Engine) trafficGate(ctx context.Context, t *executor.Task, g *v.TrafficGate) error {
	return ct.Try(func() {
		req(g == nil || t.Action.Traffic == nil || t.Action.Traffic.Percent == nil || *t.Action.Traffic.Percent <= g.AfterPercent || t.Undo != nil, nil)
		_, state := ct.Must2(e.target(ctx, t.Target, false))
		r, approved := state.Run, false
		req(r == nil || r.Operation(t.Op.ID) == nil, staleWorker)
		for i := len(r.Steps) - 1; i >= 0; i-- {
			if a := &r.Steps[i]; a.ID != t.Op.ID && !a.Manual && a.UndoOf == "" && a.State == v.Succeeded {
				ct.SetIf(&approved, a.Type == "decision", continued(a))
				if a.Type == "traffic" && a.Change != nil && a.Change.Resource == t.Action.Resource() {
					confAny(r, !approved || r.Release == nil, "GATE_REQUIRED", "the preceding HTTPRoute stage needs an external decision", t.Op.Change != nil && (a.Change.UID != t.Op.Change.UID || !v.JSONEqual(a.Change.After, t.Op.Change.Before)), "RESOURCE_DRIFT", "route no longer matches the approved stage")
					return
				}
			}
		}
		conf(true, r, "GATE_REQUIRED", "the preceding HTTPRoute stage needs an external decision")
	})
}
func (e *Engine) recordInspection(ctx context.Context, s *v.TargetState, view v.Inspection) bool {
	old := s.Inspection
	same, healthChanged := old != nil && sameObservation(*old, view), old == nil && view.Health != "Healthy" || old != nil && old.Health != view.Health
	ct.SetIf(&view.Since, same && old.PreviewDigest == view.PreviewDigest, ct.Deref(old).Since)
	if same && !healthChanged && view.Blocked == old.Blocked && view.PreviewDigest == old.PreviewDigest && view.CheckedAt.Sub(old.CheckedAt) < 5*time.Minute {
		return false
	}
	open := ct.Pick(view.Status == "Drifted", v.Digest([]any{view.Generation, view.StableRunID, driftFields(view)}), ct.Pick(ct.OneOf(view.Status, "Healthy", "Unhealthy"), "", s.OpenDrift))
	e.emitIf(open != s.OpenDrift, ctx, view.Target, &s.Feed, v.DeliveryEvent{Type: "application.drift", RunID: view.StableRunID, Version: view.StableVersion, Status: ct.Pick(open == "", "Resolved", "Drifted"), Code: view.Blocked, Digest: cmp.Or(open, s.OpenDrift)})
	e.emitIf(healthChanged, ctx, view.Target, &s.Feed, v.DeliveryEvent{Type: "application.health_changed", RunID: view.StableRunID, Version: view.StableVersion, Status: view.Health, Code: view.Blocked, Digest: v.Digest(driftFields(view))})
	s.OpenDrift, s.Inspection = open, &view
	return true
}
func (e *Engine) lockedCAS(ctx context.Context, t v.Target, digest string, fn func(store.Record, *v.TargetState) bool) {
	defer e.unlockTarget(e.lockTarget(t))
	ct.Check(e.stillLeader(ctx))
	row, s := ct.Must2(e.target(ctx, t, false))
	prior, cur := s.Feed.Sequence, ""
	_, cur = ct.Must2(e.appSpec(ctx, t))
	ct.DoIf(cur == digest && fn(row, &s), func() { ct.Must(e.updateTarget(ctx, row, s, prior)) })
}
func (e *Engine) Patrol(ctx context.Context, t v.Target) (err error) {
	defer ct.Catch(&err)
	app, digest := ct.Must2(e.appSpec(ctx, t))
	p, row, s, terr := workflow.EffectivePatrol(app.Patrol), store.Record{}, v.TargetState{}, error(nil)
	row, s, terr = e.target(ctx, t, false)
	reqAny(p.Mode == "ignore" || errors.Is(terr, store.NotFound), nil, terr != nil, terr, inspectable(&s) != "", nil)
	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	view, _, readErr := e.inspect(readCtx, repairActor, app, digest, &s)
	cancel()
	e.Telemetry.Patrol(ctx, p.Mode, view.Status)
	reqAny(ctx.Err() != nil, ctx.Err(), readErr != nil && view.Status != "Unknown", readErr)
	auto := p.Mode == "auto" && s.Inspection != nil && sameObservation(*s.Inspection, view) && s.Inspection.PreviewDigest == view.PreviewDigest && view.Allowed && view.PreviewDigest != "" && s.FailedRepair != view.PreviewDigest && !view.CheckedAt.Before(view.Since.Add(seconds(p.GraceSeconds)))
	e.lockedCAS(ctx, t, digest, func(latest store.Record, st *v.TargetState) bool {
		ok := sameRecord(row, latest) && e.recordInspection(ctx, st, view)
		ct.SetIf(&st.FailedRepair, ok && view.Status == "Healthy", "")
		return ok
	})
	retIf(auto, func() {
		id := fmt.Sprintf("%s-%srepair-%s", view.CheckedAt.Format(v.TimeLayout), e.tagAt(view.CheckedAt.Truncate(time.Second)), v.Hash(view.PreviewDigest + view.Since.String())[:32])
		ct.Check(ct.ErrOnly(e.Submit(ctx, repairActor, id, v.Command{Kind: "repair", Input: v.Input{Target: &t, PreviewDigest: view.PreviewDigest, Reason: "Persistent drift from the confirmed stable release"}})))
	})
	return readErr
}
func inspectable(s *v.TargetState) string {
	return firstCode(s.Pending != nil || len(s.AdoptionClaims) > 0, "COMMAND_PENDING", s.Run != nil && (!s.Run.Finished() || s.Run.Control.Mode == v.Draining || len(s.Run.Blockers()) > 0), "TARGET_BUSY", s.Application == nil || s.Application.Stable == nil, "NO_STABLE_VERSION", s.Application != nil && s.Application.Mode != "active", "APP_INACTIVE", s.Application != nil && s.Application.RecoveryRun != "", "RECOVERY_REQUIRED")
}
func driftFields(view v.Inspection) (out []v.Difference) {
	ct.Each(view.Differences, func(d v.Difference) { ct.AddIf(&out, !d.HealthOnly, d) })
	return out
}
func sameObservation(a, b v.Inspection) bool {
	return a.Generation == b.Generation && a.StableRunID == b.StableRunID && a.Mode == b.Mode && a.Status == b.Status && slices.Equal(driftFields(a), driftFields(b))
}
func (e *Engine) repairAuthority(ctx context.Context, who string, app v.Application, stable v.VersionRef, diffs []v.Difference) (out string, err error) {
	defer ct.Catch(&err)
	auth, changed := ct.Must(e.readAccess(ctx, who, app.Target)), map[v.Resource]bool{}
	versions := []string{ct.Must(auth.Check(ctx, who, app.Target, v.Action{Type: "repair"})).Version}
	ct.Each(diffs, func(d v.Difference) {
		if !d.HealthOnly {
			n, aerr := strconv.Atoi(d.Actual)
			failAny(!d.Repairable, 409, "MANUAL_INTERVENTION", "unsafe or unsupported drift", d.Field == "replicas" && (aerr != nil || n < 0 || n > stable.Replicas+app.Risk.MaxScaleDelta || n < stable.Replicas-app.Risk.MaxScaleDelta), 409, "RISK_LIMIT", "restoring replicas exceeds the current scale limit")
			changed[d.Resource] = true
		}
	})
	fail(len(changed) == 0 || len(changed) > app.Risk.MaxChangedResources || stable.Replicas > app.Risk.MaxReplicas, 409, "RISK_LIMIT", "repair exceeds current application limits")
	addV := func(a v.Action) { versions = append(versions, ct.Must(auth.Check(ctx, who, app.Target, a)).Version) }
	ct.Each(workflow.StableActions(app, stable), func(a v.Action) {
		ct.DoIf(changed[a.Resource()], func() { addV(a) }, func() { delete(changed, a.Resource()) })
	})
	fail(len(changed) != 0, 409, "MANUAL_INTERVENTION", "drift outside stable resources")
	return v.Digest(versions), nil
}
func (e *Engine) Inspect(ctx context.Context, who string, t v.Target) (view v.Inspection, err error) {
	defer ct.Catch(&err)
	_, s := e.targetRead(ctx, who, t)
	app, digest := ct.Must2(e.appSpec(ctx, t))
	view, _ = ct.Must2(e.inspect(ctx, who, app, digest, &s))
	return view, nil
}
func (e *Engine) inspect(ctx context.Context, who string, app v.Application, digest string, s *v.TargetState) (view v.Inspection, policyVersion string, err error) {
	defer ct.Catch(&err)
	now, mode := e.now(), workflow.EffectivePatrol(app.Patrol).Mode
	view = v.Inspection{Target: app.Target, Health: "Unknown", Status: "Skipped", Mode: mode, CheckedAt: now, Since: now, Differences: []v.Difference{}, Blocked: inspectable(s)}
	req(view.Blocked != "", nil)
	ref, top := *s.Application.Stable, workflow.Topology(app)
	view.Generation, view.StableImage, view.StableVersion, view.StableRunID = s.Application.Generation, ref.Image, ref.Version, ref.RunID
	topDiff := v.Difference{Resource: v.Resource{Kind: "DeliveryApplication", Name: applicationName(app.Target)}, Field: "topology", Expected: s.Application.TopologyDigest, Actual: top}
	retIf(top != s.Application.TopologyDigest, func() { view.Blocked, view.Status = "TOPOLOGY_CHANGED", "Drifted" }, func() { view.Differences = append(view.Differences, topDiff) })
	obs, oerr := driverAs[patrolDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot inspect stable resources").ObserveStable(ctx, app, ref)
	retIf(oerr != nil, func() { view.Blocked, view.Status = "OBSERVATION_UNAVAILABLE", "Unknown" }, func() { ct.Check(oerr) })
	obs.Target, obs.CheckedAt, obs.Since, obs.Mode, obs.Generation, obs.StableImage, obs.StableVersion, obs.StableRunID, obs.Differences = app.Target, now, now, mode, view.Generation, ref.Image, ref.Version, ref.RunID, ct.Pick(obs.Differences == nil, []v.Difference{}, obs.Differences)
	view, catalog := obs, map[[2]string]string(nil)
	// A matching loader image doesn't identify the downloaded binary.
	unverifiedPin := ref.Adopted != nil && slices.ContainsFunc(view.Differences, func(d v.Difference) bool {
		return d.Field == "runningVersionPin" || d.Resource.Kind == "Deployment" && d.Field == "adoptedFingerprint"
	})
	match := func(img, cfg string) string {
		if unverifiedPin {
			return ""
		}
		if img == "" || img == ref.Image && cfg == ref.ConfigMap {
			return ct.Pick(img == "", "", ref.Version)
		}
		if catalog == nil {
			catalog = map[[2]string]string{}
			if a := (application{spec: app}); a.attachCatalog(s.Catalog) == nil {
				ct.Each(a.spec.Versions, func(x v.Artifact) {
					k := [2]string{x.Image, x.ConfigMap}
					_, seen := catalog[k]
					catalog[k] = ct.Pick(seen, "", x.Version)
				})
			}
		}
		return catalog[[2]string{img, cfg}]
	}
	view.ObservedVersion = match(view.ObservedImage, view.ObservedConfig)
	ct.EachPtr(view.Running, func(r *v.PodVersion) { r.Version = match(r.Image, r.ConfigMap) })
	fields, old := driftFields(view), s.Inspection
	ct.Each(workflow.StableActions(app, ref), func(a v.Action) {
		step := v.RepairStep{Operation: a.Type, Resource: a.Resource()}
		ct.Each(fields, func(d v.Difference) { ct.AddIf(&step.Fields, d.Resource == step.Resource && d.Repairable, d.Field) })
		ct.AddIf(&view.RepairSteps, len(step.Fields) > 0 && ref.Adopted == nil, step)
	})
	ct.SetIf(&view.Since, old != nil && sameObservation(*old, view), ct.Deref(old).Since)
	view.Blocked = firstCode(view.Status == "Healthy", "NO_DRIFT", view.Status != "Drifted" || len(fields) == 0, "HEALTH_ONLY", who == repairActor && (app.Approval.Required() > 0 || app.Approval.Mode == "evidence"), "APPROVAL_REQUIRED", who == repairActor && !app.Approval.Open(now), "WINDOW_CLOSED", ct.OneOf(mode, "ignore", "notify"), "POLICY_READ_ONLY", ref.Adopted != nil || slices.ContainsFunc(fields, func(d v.Difference) bool { return !d.Repairable }), "MANUAL_INTERVENTION", who == repairActor && mode == "approval", "CONFIRMATION_REQUIRED")
	if view.Blocked == "" {
		policyVersion, err = e.repairAuthority(ctx, who, app, ref, fields)
		ct.SetIf2(&view.Blocked, &err, err != nil, ct.Deref(clientFault(err)).Code, nil)
		ct.SetIf2(&view.Allowed, &view.PreviewDigest, view.Blocked == "", true, v.Digest([]any{app.Target, digest, s.Application, fields, who, policyVersion}))
	}
	ct.SetIf(&view.Since, who == repairActor && old != nil && mode == "auto" && old.PreviewDigest != view.PreviewDigest, now)
	return view, policyVersion, nil
}
func (e *Engine) scheduleRepair(ctx context.Context, r *v.Run, now time.Time) {
	skip := false
	e.withMu(func() { skip = e.running[r.ID] || now.Before(e.nextProbe[r.ID]) })
	if skip {
		return
	}
	e.spawn(r.ID, tMeta(r.Target).id, time.Time{}, func() (bool, time.Time) {
		op, cancel := context.WithTimeout(ctx, 15*time.Second)
		app, stable, job, observed := v.Application{}, v.VersionRef{}, r.Repair, (*v.Inspection)(nil)
		checkFn := func() error {
			return ct.Try(func() {
				fail(!e.now().Before(job.Deadline), 409, "REPAIR_TIMEOUT", "stable verification deadline elapsed")
				ct.Check(e.stillLeader(op))
				_, s := ct.Must2(e.target(op, r.Target, false))
				spec, digest, aerr := e.appSpec(op, r.Target)
				checkNF(aerr, 409, "APP_NOT_FOUND", "application declaration removed")
				failAny(s.Run == nil || s.Run.ID != r.ID || s.Run.Finished() || s.Run.Subject != job.Actor || s.Run.Repair == nil || v.Digest(s.Run.Repair) != v.Digest(job) || s.Application == nil || s.Application.Mode != "active" || s.Application.Stable == nil || s.Application.Generation != job.Preview.Generation || s.Application.Stable.RunID != job.Preview.StableRunID || s.Application.RecoveryRun != "", 409, "PREVIEW_STALE", "the approved stable release changed", digest != job.ApplicationDigest || s.Application != nil && workflow.Topology(spec) != s.Application.TopologyDigest || !ct.OneOf(spec.Patrol.Mode, "approval", "auto") || job.Actor == repairActor && spec.Patrol.Mode != "auto", 409, "POLICY_CHANGED", "application policy or topology changed")
				authority := ct.Must(e.repairAuthority(op, job.Actor, spec, *s.Application.Stable, job.Preview.Differences))
				fail(authority != job.PolicyVersion || v.Digest([]any{r.Target, digest, s.Application, driftFields(job.Preview), job.Actor, authority}) != job.Preview.PreviewDigest, 409, "PREVIEW_STALE", "approved repair scope or authority changed")
				ct.DoIf(spec.Approval.Required() > 0, func() {
					e.forwardApproval(op, ct.Must(policy.Snapshot(op, e.Policy)), r.Target, job.Actor, spec.Approval, r.Approval)
				})
				now := e.now()
				failAny(!now.Before(job.Deadline), 409, "REPAIR_TIMEOUT", "stable verification deadline elapsed", !spec.Approval.Open(now), 409, "WINDOW_CLOSED", "change window closed before repair")
				app, stable = spec, *s.Application.Stable
			})
		}
		err := checkFn()
		ct.DoIf(err == nil, func() {
			err = ct.Try(func() {
				observed = ct.Must(driverAs[patrolDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot repair applications").RepairStable(op, app, stable, job.Preview, r.ID, checkFn))
			})
		})
		cancel()
		code := ct.Pick(errClient(err) != nil, ct.Deref(errClient(err)).Code, ct.Pick(observed == nil && !e.now().Before(job.Deadline), "REPAIR_TIMEOUT", ""))
		done := ctx.Err() == nil && (observed != nil || code != "")
		ct.DoIf(done, func() {
			logErr(ctx, e.lockedRun(ctx, r.Target, r.ID, func(row store.Record, state *v.TargetState, cur *v.Run) {
				req(cur == nil || cur.Finished() || cur.Repair == nil, nil)
				ct.DoIf(state.Pending != nil, func() { row = ct.Must(e.project(ctx, row, state)) })
				now, result := e.now(), v.Completed
				if code != "" {
					result, cur.Repair.Error, state.FailedRepair = v.Failed, code, cur.Repair.Preview.PreviewDigest
				} else {
					state.FailedRepair = ""
					req(observed == nil || observed.Status != "Healthy" || observed.Health != "Healthy" || len(observed.Differences) > 0, errors.New("stable repair not verified"))
					rec, p := *observed, cur.Repair.Preview
					rec.Mode, rec.Target, rec.Generation, rec.StableRunID, rec.StableVersion, rec.StableImage, rec.ObservedVersion, rec.CheckedAt, rec.Since, rec.Blocked, rec.Differences = p.Mode, cur.Target, p.Generation, p.StableRunID, p.StableVersion, p.StableImage, p.StableVersion, now, now, "NO_DRIFT", []v.Difference{}
					ct.EachPtr(rec.Running, func(rv *v.PodVersion) { rv.Version = p.StableVersion })
					e.recordInspection(ctx, state, rec)
				}
				cur.Event(now, cur.Subject, "repair"+result, "", code)
				workflow.End(cur, result, now)
				e.commit(ctx, row, state)
				e.retire(cur, row.Name)
			}), "repair checkpoint deferred", "run", r.ID)
		})
		return done, ct.Pick(ctx.Err() == nil, e.now().Add(time.Second), time.Time{})
	})
}
func (e *Engine) RollbackReadiness(ctx context.Context, who string, t v.Target, version string) (out v.Readiness, err error) {
	defer ct.Catch(&err)
	a := ct.Must(e.application(ctx, who, t))
	inv(version != "" && !workflow.Version(version), "invalid releaseVersion")
	return e.checkArtifacts(ctx, a, version)
}
func (a application) artifact(version string) *v.Artifact {
	i := slices.IndexFunc(a.spec.Versions, func(x v.Artifact) bool { return x.Version == version })
	return ct.Pick(i >= 0, func() *v.Artifact { return &a.spec.Versions[i] }, func() *v.Artifact { return nil })()
}
func (e *Engine) checkArtifacts(ctx context.Context, a application, version string) (report v.Readiness, err error) {
	defer ct.Catch(&err)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	t, inspected := a.spec.Target, map[string]string{}
	report = v.Readiness{RollbackScope: v.RollbackScope, RollbackLimits: a.limits, Target: t, Mode: cmp.Or(a.spec.ArtifactPolicy.Mode, "manual"), CheckedAt: e.now(), Generation: a.state.Generation, Ready: true, Checks: []v.ArtifactCheck{}}
	checkArt := func(role string, ref v.VersionRef, art *v.Artifact) bool {
		x := v.ArtifactCheck{Role: role, Version: ref.Version, Image: ref.Image, SourceRunID: ref.RunID, ConfigMap: ref.ConfigMap, ConfigStatus: "NotRequired"}
		code, ok := inspected[ref.Image]
		ct.DoIf(!ok, func() { code = e.Registry.CheckImage(ctx, t, ref.Image) }, func() { inspected[ref.Image] = code })
		x.ImageStatus = cmp.Or(code, "Available")
		if ref.ConfigMap != "" {
			x.ConfigStatus = "CONFIG_UNVERIFIED"
			if d, ok := e.Driver.(applicationDriver); ok && art != nil {
				reuse, rerr := d.ReuseConfig(ctx, t, *art)
				x.ConfigStatus = ct.Pick(rerr != nil, "CONFIG_CONFLICT", ct.Pick(reuse, "Available", "CreateFromPlan"))
			} else if vfy, ok := e.Driver.(interface {
				VerifyConfig(context.Context, v.Target, v.VersionRef) string
			}); ok && art == nil {
				x.ConfigStatus = vfy.VerifyConfig(ctx, t, ref)
			}
		}
		x.Ready = code == "" && ct.OneOf(x.ConfigStatus, "NotRequired", "Available", "CreateFromPlan")
		report.Ready, report.Checks = report.Ready && x.Ready, append(report.Checks, x)
		return x.Ready
	}
	if version != "" {
		art := a.artifact(version)
		fail(art == nil, 404, "VERSION_NOT_FOUND", "unknown releaseVersion")
		checkArt("candidate", v.VersionRef{Version: art.Version, Image: art.Image, ConfigMap: art.ConfigMap}, art)
	}
	if a.state.Stable == nil {
		report.RollbackReason, report.Ready = "NO_STABLE_VERSION", version != "" && report.Ready
	} else {
		checkArt("stable", *a.state.Stable, nil)
		if source, serr := e.runAt(ctx, t, a.state.Stable.RunID); serr != nil || source.Release == nil || v.Digest(source.Release.Candidate) != v.Digest(*a.state.Stable) {
			report.RollbackReason, report.Ready = "SOURCE_UNAVAILABLE", false
		} else if source.Release.Stable == nil {
			report.RollbackReason = "NO_PREVIOUS_VERSION"
		} else {
			ref := *source.Release.Stable
			past, perr := e.archivedRun(ctx, t, ref.RunID)
			artifacts, badPast, badSnap := checkArt("rollback", ref, nil), perr != nil || past.Release == nil || v.Digest(past.Release.Candidate) != v.Digest(ref), !source.Finished() || source.Restore != nil || source.Release.PromotedAt == nil || !workflow.HasRestorableWrite(source) || len(source.Blockers()) > 0
			report.RollbackReason, report.Ready = firstCode(badPast, "ROLLBACK_EXPIRED", badSnap, "NO_EXECUTABLE_SNAPSHOT", !artifacts, "ROLLBACK_ARTIFACT_UNAVAILABLE"), report.Ready && !badPast && !badSnap
			report.RollbackReady = report.RollbackReason == ""
		}
	}
	ct.SetIf2(&report.RollbackReady, &report.RollbackReason, a.state.RecoveryRun != "" || a.busy(), false, ct.Pick(a.state.RecoveryRun != "", "RECOVERY_REQUIRED", "TARGET_BUSY"))
	return report, nil
}
func readinessError(report v.Readiness) error {
	for _, x := range report.Checks {
		if x.ImageStatus != "Available" || !x.Ready {
			return v.Err(409, ct.Pick(x.ImageStatus != "Available", x.ImageStatus, x.ConfigStatus), "%s %s for %s is not verified", x.Role, ct.Pick(x.ImageStatus != "Available", "image", "config"), x.Version)
		}
	}
	return ct.Pick[error](!report.Ready, v.Err(409, "ROLLBACK_NOT_READY", "verify the rollback chain: %s", report.RollbackReason), nil)
}
func checkProofTime(p *v.ArtifactProof, now time.Time) {
	fail(p != nil && (p.CheckedAt.After(now) || now.Sub(p.CheckedAt) > 30*time.Second), 409, "ARTIFACT_CHECK_STALE", "request a fresh preview and verify availability again")
}
func (e *Engine) checkProof(a application, reqRow v.Request) {
	ct.DoIf(a.spec.ArtifactPolicy.Mode == "enforce", func() {
		p := reqRow.ArtifactProof
		fail(p == nil || p.Key != v.Digest([]any{a.appDigest(), a.artifact(reqRow.Command.Input.ReleaseVersion)}), 409, "ARTIFACT_CHECK_STALE", "request a fresh preview and verify availability again")
		checkProofTime(p, e.now())
	})
}
func (e *Engine) monitorReadiness(ctx context.Context, t v.Target) error {
	return ct.Try(func() {
		ent := ct.Must(e.appSpecEnt(ctx, t))
		req(ent.spec.ArtifactPolicy.Mode == "", nil)
		a := application{spec: ent.spec, digest: ent.digest, ent: ent}
		e.loadAppState(ctx, &a, store.TargetIndex{})
		req(a.state.Stable == nil || a.state.Mode != "active" || a.busy(), nil)
		report := ct.Must(e.checkArtifacts(ctx, a, ""))
		e.lockedCAS(ctx, t, a.digest, func(_ store.Record, s *v.TargetState) bool {
			if s.Application == nil || v.Digest(*s.Application) != v.Digest(a.state) || !slices.Equal(s.RollbackLimits, a.limits) || s.Run != nil && !s.Run.Finished() {
				return false
			}
			old := s.Readiness
			s.Readiness = &report
			e.emitIf(old == nil || old.Generation != report.Generation || old.RollbackReason != report.RollbackReason || old.Ready != report.Ready || v.Digest(old.Checks) != v.Digest(report.Checks), ctx, t, &s.Feed, v.DeliveryEvent{Type: "application.rollback_changed", RunID: a.state.Stable.RunID, Version: a.state.Stable.Version, Status: ct.Pick(report.RollbackReady && report.Ready, "Ready", ct.Pick(report.Ready, "NoPreviousVersion", "Unavailable")), Code: report.RollbackReason})
			return true
		})
	})
}

func pageName(p v.Archive) string         { return p.Kind + "-" + v.Digest(p)[:48] }
func summaryName(id string) string        { return "history-" + id }
func vArtifactDigest(a v.Artifact) string { return v.Digest(a) }
func operationTerminal(s string) bool     { return s == v.Succeeded || s == v.Failed || s == v.Cancelled }
func sameRecord(a, b store.Record) bool {
	return a.UID == b.UID && a.Version == b.Version && a.Name == b.Name
}
func metaRec(r store.Record) store.Record {
	return store.Record{Name: r.Name, Version: r.Version, UID: r.UID}
}
func (e *Engine) seal(ctx context.Context, name string, p v.Archive) store.Record {
	rec := ct.Must(store.Ensure(ctx, e.DB, store.Archives, cmp.Or(name, pageName(p)), p))
	ct.Ensure(v.Digest(decSpecOK[v.Archive](rec, errArchiveVerify)) == v.Digest(p), errArchiveVerify)
	return rec
}
func (e *Engine) page(ctx context.Context, t v.Target, kind, name string) (p v.Archive, err error) {
	defer ct.Catch(&err)
	p = decSpecOK[v.Archive](ct.Must(e.DB.Get(ctx, store.Archives, name)), errArchivePage)
	ct.Ensure(pageName(p) == name && p.Kind == kind && p.Target == t, errArchivePage)
	return p, nil
}
func (e *Engine) emitIf(ok bool, ctx context.Context, t v.Target, l *v.EventLog, ev v.DeliveryEvent) {
	ct.DoIf(ok, func() { ct.Check(e.emit(ctx, t, l, ev)) })
}
func (e *Engine) emit(ctx context.Context, t v.Target, log *v.EventLog, ev v.DeliveryEvent) (err error) {
	defer ct.Catch(&err)
	ev.Sequence, ev.At = log.Sequence+1, ct.Pick(ev.At.IsZero(), e.now(), ev.At)
	ev.ID = fmt.Sprintf("%d.%s", ev.Sequence, v.Digest([]any{e.Cluster, t, ev})[:32])
	ct.DoIf(e.EventHook != nil && e.EventHook.Matches(t, ev.Type), func() { ev.Hook = e.EventHook.Route() })
	for lane := range laneCount {
		q := lane.state(log)
		ifElse(ev.Hook != "" && eventLane(ev) == lane, func() { q.Oldest, q.Pending = ct.Pick(q.Pending == 0, ev.At, q.Oldest), q.Pending+1 }, func() { ct.SetIf(&q.Delivery.Ack, q.Delivery.Ack == log.Sequence, ev.Sequence) })
	}
	var matched []string
	var activeKeys map[string]bool
	if router := e.loadNotificationRouter(ctx); router.PolicyCount() > 0 {
		labels, isManaged := e.targetLabelsAndKind(ctx, t)
		res := router.Resolve(t, labels, isManaged)
		if len(res.Matches) > 0 {
			activeKeys = make(map[string]bool, len(res.Matches))
			for _, m := range res.Matches {
				activeKeys[m.Key] = true
				if m.MatchesEvent(ev.Type) {
					matched = append(matched, m.Key)
				}
			}
		}
	}
	ev.Routes = matched
	if len(matched) > 0 || len(log.PolicyPins) > 0 {
		matchedSet := make(map[string]bool, len(matched))
		for _, k := range matched {
			matchedSet[k] = true
			if i := policyPinIdx(log.PolicyPins, k); i >= 0 {
				log.PolicyPins[i].Pending++
			} else {
				if len(log.PolicyPins) >= vMaxDestinationsPerTarget {
					if drop := slices.IndexFunc(log.PolicyPins, func(p v.PolicyDeliveryPin) bool {
						return !activeKeys[p.Key] && p.Pending == 0 && p.Ack >= log.Sequence
					}); drop >= 0 {
						log.PolicyPins = slices.Delete(log.PolicyPins, drop, drop+1)
					}
				}
				if len(log.PolicyPins) < vMaxDestinationsPerTarget {
					log.PolicyPins = append(log.PolicyPins, v.PolicyDeliveryPin{Key: k, Ack: ev.Sequence - 1, Pending: 1})
				}
			}
		}
		for i := range log.PolicyPins {
			p := &log.PolicyPins[i]
			if !matchedSet[p.Key] && p.Pending == 0 && p.Ack == log.Sequence {
				p.Ack = ev.Sequence
			}
		}
	}
	log.Sequence, log.Tail = ev.Sequence, append(log.Tail, ev)
	ct.DoIf(len(log.Tail) == pageEntries, func() {
		log.Pages, log.Tail = append(log.Pages, v.EventPage{Name: e.seal(ctx, "", v.Archive{Kind: "events", Target: t, Events: log.Tail}).Name, End: ev.ID}), nil
	})
	trimEvents(log)
	return nil
}
func trimEvents(log *v.EventLog) {
	minAck := min(log.Webhook.Delivery.Ack, log.Incidents.Delivery.Ack)
	for _, p := range log.PolicyPins {
		minAck = min(minAck, p.Ack)
	}
	for log.Sequence-log.Floor >= retainedEvents+pageEntries && minAck >= log.Floor+pageEntries && len(log.Pages) > 0 {
		log.FloorID, log.Pages, log.Floor = log.Pages[0].End, log.Pages[1:], log.Floor+pageEntries
	}
}
func stepTrafficPercent(r *v.Run, a *v.Attempt) (*int, string) {
	res := ""
	if a.Change != nil {
		res = a.Change.Resource.String()
	}
	if i := workflow.Index(r.Plan, a.StepID); i >= 0 {
		act := r.Plan.Steps[i].Action
		if res == "" && act.Resource().Kind != "" {
			res = act.Resource().String()
		}
		if act.Type == "traffic" && act.Traffic != nil && act.Traffic.Percent != nil {
			p := *act.Traffic.Percent
			return &p, res
		}
	}
	if a.Type == "service" && (a.StepID == "switch" || strings.HasPrefix(a.StepID, "switch-") || a.StepID == "promote") {
		p := 100
		return &p, res
	}
	return nil, res
}
func decisionTrafficPercent(r *v.Run, stepID string) *int {
	if r.Release == nil {
		return nil
	}
	if suf, ok := strings.CutPrefix(stepID, "review"); ok {
		if n, err := strconv.Atoi(suf); err == nil && n >= 0 && n <= 100 {
			return &n
		}
	}
	return nil
}
func (e *Engine) recordTransitions(ctx context.Context, before *v.Run, state *v.TargetState) (err error) {
	defer ct.Catch(&err)
	r := state.Run
	req(r == nil, nil)
	ct.SetIf(&before, before != nil && before.ID != r.ID, nil)
	push := func(kv ...any) {
		for i := 0; i < len(kv); i += 2 {
			if kv[i].(bool) {
				x := kv[i+1].(v.DeliveryEvent)
				x.RunID, x.ExternalTaskID = r.ID, r.ExternalTaskID
				ct.SetIf(&x.Version, r.Release != nil && x.Version == "", ct.Deref(r.Release).Candidate.Version)
				ct.Check(e.emit(ctx, r.Target, &state.Feed, x))
			}
		}
	}
	a, rel := r.Control.Assignment, r.Release
	kind := ct.Pick(rel != nil, "managed_release", "standalone_operation")
	if before == nil && rel != nil && r.Restore == nil && rel.Result == "InProgress" {
		push(true, v.DeliveryEvent{
			Type: "release.started", Status: rel.Result,
			Summary: &v.EventSummary{Kind: "managed_release", Action: rel.Strategy, Resource: "Deployment/" + rel.Candidate.Slot.Deployment, Image: rel.Candidate.Image},
		})
	}
	if r.Restore != nil && r.Restore.State == v.Running && (before == nil || before.Restore == nil || before.Restore.State != v.Running) {
		auto := rel != nil && rel.Incident != nil && rel.Incident.Action == "rollback"
		push(true, v.DeliveryEvent{
			Type: "release.rollback_started", Status: v.Running, Code: ct.Pick(auto, "AUTOMATIC_ROLLBACK", ""),
			Summary: &v.EventSummary{Kind: kind, Action: "rollback", Automatic: auto, SourceRunID: r.Restore.SourceRunID},
		})
	}
	push(a != nil && (before == nil || !ptrEq(before.Control.Assignment, a)), v.DeliveryEvent{Type: "run.assignment_changed", Status: ct.Deref(a).Status, Deadline: new(ct.Deref(a).Until)}, slices.ContainsFunc(r.History, func(rec v.Record) bool { return rec.Sequence == r.Sequence && rec.Event == "leaseExpired" }), v.DeliveryEvent{Type: "run.lease_expired", Status: r.Control.Mode, Code: "LEASE_EXPIRED"}, !r.Finished() && r.Control.Mode == v.Suspended && (before == nil || before.Control.Mode != v.Suspended || before.Control.Epoch != r.Control.Epoch), v.DeliveryEvent{Type: "run.intervention_required", Status: r.State, Code: "SUSPENDED"})
	ct.EachPtr(r.Steps, func(a *v.Attempt) {
		isHook := workflow.IsHookAttempt(*a)
		hookDone := isHook && (operationTerminal(a.State) || a.State == v.Unknown)
		isTraffic := rel != nil && !a.Manual && a.UndoOf == "" && a.State == v.Succeeded && (a.Type == "traffic" || a.Type == "service" && (a.StepID == "switch" || strings.HasPrefix(a.StepID, "switch-") || a.StepID == "promote"))
		if out, wait := a.State == v.Unknown || a.Manual && operationTerminal(a.State), a.Type == "decision" && a.State == v.Waiting; out || wait || a.Review != nil || hookDone || isTraffic {
			var prev *v.Attempt
			ct.DoIf(before != nil, func() { prev = before.Find(a.ID) })
			chg := out && (prev == nil || prev.State != a.State)
			hookChg := hookDone && (prev == nil || prev.State != a.State)
			trafficChg := isTraffic && (prev == nil || prev.State != v.Succeeded)
			hookStatus := a.State
			if a.Job != nil && a.Job.Hook != nil && a.Job.Hook.Outcome != "" {
				hookStatus = a.Job.Hook.Outcome
			} else if a.State == v.Succeeded {
				hookStatus = "Passed"
			} else if a.Code == "HOOK_TIMEOUT" || a.Code == "TIMEOUT" {
				hookStatus = "Timeout"
			} else if ct.OneOf(a.Code, "HOOK_INCONCLUSIVE", "INVALID_HOOK_OUTPUT", "STALE_HOOK_RESULT") {
				hookStatus = "Inconclusive"
			} else if a.State == v.Failed {
				hookStatus = "Failed"
			}
			var manualSum *v.EventSummary
			if chg {
				ver := false
				ms := &v.EventSummary{Kind: "standalone_operation", Action: a.Type, ResourceVerification: "NotVerified", BusinessVerdict: "NotEvaluated", Verified: &ver}
				if a.Change != nil {
					ms.Resource = a.Change.Resource.String()
				}
				if a.Job != nil {
					ms.Template, ms.Image, ms.ExitCode = a.Job.Template, a.Job.Image, a.Job.ExitCode
				}
				manualSum = ms
			}
			var hookSum *v.EventSummary
			if hookChg {
				stage, _ := workflow.HookStageOfAttempt(*a)
				hs := &v.EventSummary{Kind: "managed_release", Action: "job", HookStage: stage, HookOutcome: hookStatus}
				if a.Job != nil {
					hs.Template, hs.ExitCode = a.Job.Template, a.Job.ExitCode
				}
				hookSum = hs
			}
			var trafficSum *v.EventSummary
			trafficStatus := v.Succeeded
			if trafficChg {
				pct, res := stepTrafficPercent(r, a)
				if pct != nil {
					trafficStatus = fmt.Sprintf("%d%%", *pct)
				}
				trafficSum = &v.EventSummary{Kind: "managed_release", Action: a.Type, Resource: res, Image: rel.Candidate.Image, TrafficPercent: pct}
			}
			var waitSum *v.EventSummary
			if wait && (prev == nil || prev.State != v.Waiting) {
				waitSum = &v.EventSummary{Kind: kind, Action: "decision", TrafficPercent: decisionTrafficPercent(r, a.StepID)}
			}
			push(
				a.Review != nil && (prev == nil || prev.Review == nil || v.Digest(prev.Review) != v.Digest(a.Review)), v.DeliveryEvent{Type: "run.reviewed", StepID: a.StepID, Iteration: a.Iteration, Deadline: a.Deadline, Status: ct.Deref(a.Review).Status, Digest: ct.Deref(a.Review).Digest},
				chg && a.State == v.Unknown && a.UndoOf != "", v.DeliveryEvent{Type: "recovery.failed", Status: a.State, OperationID: a.ID, Code: a.Code, StepID: a.StepID, Iteration: a.Iteration},
				chg, v.DeliveryEvent{Type: ct.Pick(a.State == v.Unknown, "operation.resolution_required", "operation.completed"), Status: a.State, OperationID: a.ID, Code: a.Code, StepID: a.StepID, Iteration: a.Iteration, Summary: manualSum},
				trafficChg, v.DeliveryEvent{Type: "release.traffic_changed", StepID: a.StepID, Iteration: a.Iteration, OperationID: a.ID, Status: trafficStatus, Summary: trafficSum},
				wait && (prev == nil || prev.State != v.Waiting), v.DeliveryEvent{Type: ct.Pick(rel == nil, "operation.waiting_decision", "release.waiting_decision"), StepID: a.StepID, Iteration: a.Iteration, Deadline: a.Deadline, Status: r.State, Summary: waitSum},
				hookChg, v.DeliveryEvent{Type: "release.hook_completed", StepID: ct.Pick(a.UndoOf == "hook:postRollback", "hook_postRollback", a.StepID), Iteration: a.Iteration, OperationID: a.ID, Status: hookStatus, Code: a.Code, Summary: hookSum},
			)
		}
	})
	inc, fin, rbFail := ct.Deref(rel).Incident, r.Finished() && (before == nil || !before.Finished()), r.Restore != nil && r.Restore.State == v.Failed
	finRel, res, finOp, la := fin && r.Repair == nil && rel != nil, ct.Deref(rel).Result, fin && r.Repair == nil && rel == nil && (r.Revision > 0 || r.Restore != nil), ct.Deref(workflow.Latest(r, "operation"))
	var relCompSum, opCompSum, circuitSum *v.EventSummary
	if rel != nil && inc != nil && rel.Candidate.RunID == r.ID && (before == nil || before.Release == nil || before.Release.Incident == nil) {
		circuitSum = &v.EventSummary{Kind: "managed_release", Action: inc.Action, Automatic: inc.Action == "rollback", Image: rel.Candidate.Image}
	}
	if finRel {
		out := deliveryOutcome(r, e.now())
		ver := out.ResourceVerification == "Passed"
		act, srcRun, auto := rel.Strategy, "", false
		if rel.Rebaseline != nil {
			act, srcRun = "rebaseline", rel.Rebaseline.Previous.RunID
			if rel.Approval != nil && rel.Approval.Scope == reconcileTemplate {
				act = reconcileTemplate
			}
		}
		if r.Restore != nil {
			act, srcRun, auto = "rollback", r.Restore.SourceRunID, rel.Incident != nil && rel.Incident.Action == "rollback"
		}
		relCompSum = &v.EventSummary{Kind: "managed_release", Action: act, Resource: "Deployment/" + rel.Candidate.Slot.Deployment, Image: rel.Candidate.Image, ResourceVerification: out.ResourceVerification, BusinessVerdict: out.BusinessVerdict, Verified: &ver, Automatic: auto, SourceRunID: srcRun}
	}
	if finOp {
		out := deliveryOutcome(r, e.now())
		ver := out.ResourceVerification == "Passed"
		s := &v.EventSummary{Kind: "standalone_operation", ResourceVerification: out.ResourceVerification, BusinessVerdict: out.BusinessVerdict, Verified: &ver}
		if r.Restore != nil {
			s.Action, s.SourceRunID = "rollback", r.Restore.SourceRunID
		} else if len(r.Plan.Steps) > 0 {
			sa := r.Plan.Steps[0].Action
			s.Action, s.Image, s.Template = sa.Type, sa.Image, sa.Template
			if la.Change != nil {
				s.Resource = la.Change.Resource.String()
			} else if sa.Resource().Kind != "" {
				s.Resource = sa.Resource().String()
			}
			if la.Job != nil {
				s.Template, s.Image, s.ExitCode = cmp.Or(s.Template, la.Job.Template), cmp.Or(s.Image, la.Job.Image), la.Job.ExitCode
			}
		}
		opCompSum = s
	}
	push(
		rel != nil && inc != nil && rel.Candidate.RunID == r.ID && (before == nil || before.Release == nil || before.Release.Incident == nil), v.DeliveryEvent{Type: "release.circuit_opened", At: ct.Deref(inc).At, StepID: ct.Deref(inc).StepID, Status: ct.Deref(inc).Action, Code: ct.Deref(inc).Code, Summary: circuitSum},
		fin && r.Repair != nil, v.DeliveryEvent{Type: ct.Pick(r.State == v.Completed, "application.repaired", "recovery.failed"), Status: r.State, Code: ct.Deref(r.Repair).Error, Version: ct.Deref(r.Repair).Preview.StableVersion},
		finRel, v.DeliveryEvent{Type: "release.completed", Status: res, Code: r.State, Summary: relCompSum},
		finRel && res == "RecoveryRequired", v.DeliveryEvent{Type: "release.recovery_required", Status: res, Code: r.State},
		finRel && (res == "RecoveryRequired" || rbFail), v.DeliveryEvent{Type: "recovery.failed", Status: res, Code: r.State},
		finOp, v.DeliveryEvent{Type: "operation.completed", Status: r.State, OperationID: la.ID, StepID: la.StepID, Code: la.Code, Summary: opCompSum},
		finOp && rbFail, v.DeliveryEvent{Type: "recovery.failed", Status: r.State},
	)
	return nil
}
func (e *Engine) visitEvents(ctx context.Context, t v.Target, log *v.EventLog, after int64, fn func(v.DeliveryEvent) bool) error {
	return ct.Try(func() {
		failAny(after < log.Floor, 410, "EVENT_CURSOR_EXPIRED", "events before this retention boundary are gone. Use agent_inbox with the same subscription to reconcile the gap", after > log.Sequence || log.Floor+int64(len(log.Pages)*pageEntries+len(log.Tail)) != log.Sequence, 409, "EVENT_LOG_INCOMPLETE", "event log sequence mismatch")
		for after < log.Sequence {
			n, items := int(after-log.Floor), log.Tail
			if p := n / pageEntries; p < len(log.Pages) {
				pg, perr := e.page(ctx, t, "events", log.Pages[p].Name)
				fail(perr != nil || len(pg.Events) != pageEntries || pg.Events[pageEntries-1].ID != log.Pages[p].End, 503, "EVENT_LOG_INCOMPLETE", "cannot read a committed event page")
				items = pg.Events
			}
			ct.Each(items[n%pageEntries:], func(x v.DeliveryEvent) {
				fail(x.Sequence != after+1, 409, "EVENT_LOG_INCOMPLETE", "event sequence gap")
				after = x.Sequence
				req(!fn(x), nil)
			})
		}
	})
}
func (e *Engine) eventCursor(ctx context.Context, t v.Target, log *v.EventLog, cur string) (pos int64, err error) {
	defer ct.Catch(&err)
	part, _, ok := strings.Cut(cur, ".")
	n, perr := strconv.ParseInt(part, 10, 64)
	fail(!ok || perr != nil || n < 1 || n > log.Sequence, 400, "INVALID_CURSOR", "expected an event ID from the same target")
	ret(n == log.Floor && log.FloorID == cur, &pos, n)
	fail(n <= log.Floor, 410, "EVENT_CURSOR_EXPIRED", "refresh the application state and replay from start")
	valid := false
	ct.Check(e.visitEvents(ctx, t, log, n-1, func(x v.DeliveryEvent) bool {
		valid = x.ID == cur
		return false
	}))
	fail(!valid, 400, "INVALID_CURSOR", "expected an event ID from the same target")
	return n, nil
}
func subIdx(l *v.EventLog, w, n string) int {
	return slices.IndexFunc(l.Subscriptions, func(s v.Subscription) bool { return s.Subject == w && s.Name == n })
}
func getSub(log *v.EventLog, who, name string) (v.Subscription, bool) {
	name = cmp.Or(name, inboxName)
	i := subIdx(log, who, name)
	return ct.Pick(i >= 0, func() v.Subscription { return log.Subscriptions[i] }, func() v.Subscription { return v.Subscription{Subject: who, Name: name} })(), i >= 0 || name == inboxName
}
func eventLane(x v.DeliveryEvent) deliveryLane {
	return ct.Pick(ct.OneOf(x.Type, "release.circuit_opened", "recovery.failed", "release.recovery_required"), incidentLane, standardLane)
}
func (l deliveryLane) state(log *v.EventLog) *v.WebhookState {
	return ct.Pick(l == incidentLane, &log.Incidents, &log.Webhook)
}
func (l deliveryLane) due(log *v.EventLog) bool {
	q := l.state(log)
	return q.Delivery.Ack < log.Sequence || q.Replay != nil && !q.Replay.Done
}
func (e *Engine) queueDeliveries(t v.Target, log *v.EventLog) {
	for lane, q := range e.eventQueues {
		ct.DoIf(q != nil && deliveryLane(lane).due(log), func() { q.Add(t) })
	}
}
func (e *Engine) updateTarget(ctx context.Context, rec store.Record, s v.TargetState, prior int64) (updated store.Record, err error) {
	defer ct.Catch(&err)
	t := decSpecOK[v.Target](rec, errTargetMismatch)
	ct.Ensure(tMeta(t).id == rec.Name, errTargetMismatch)
	if len(s.Feed.PolicyPins) > 0 && v.Size(s) > maxState-(96<<10) {
		if relievePolicyPinLag(&s.Feed) {
			s.CapacityWarning = true
		}
	}
	fail(v.Size(s) > maxState, 422, "STATE_LIMIT", "target state exceeds capacity")
	updated, err = e.DB.Update(ctx, store.Targets, rec, s)
	ct.Call2(err == nil, e.trackDelivery, rec.Name, &s.Feed)
	ct.Call2(s.Feed.Sequence > prior || s.Pending != nil, e.queueDeliveries, t, &s.Feed)
	ct.Call2(s.Feed.Sequence > prior || s.Pending != nil, e.queuePolicyDeliveries, t, &s.Feed)
	ct.Call2(s.Feed.Sequence > prior && err == nil, e.Telemetry.Published, ctx, s.Feed.Sequence-prior)
	ct.DoIf(s.Feed.Sequence > prior, func() { e.broadcast(rec.Name) }, func() { e.broadcast(inboxWatch) })
	return updated, err
}
func (e *Engine) trackDelivery(name string, log *v.EventLog) {
	e.Telemetry.EventBacklog(name, log.Webhook.Pending, log.Webhook.DeadCount, log.Webhook.Oldest)
	e.Telemetry.EventBacklog(name+"/incident", log.Incidents.Pending, log.Incidents.DeadCount, log.Incidents.Oldest)
}
func (e *Engine) deliverEvent(ctx context.Context, t v.Target, lane deliveryLane) (delay time.Duration, err error) {
	defer ct.Catch(&err)
	_, s, terr := e.target(ctx, t, false)
	ret(!noNF(terr), &delay, -1)
	log, q := &s.Feed, lane.state(&s.Feed)
	retIf(!lane.due(log), func() { e.trackDelivery(tMeta(t).id, log) }, func() { delay = -1 })
	current, wait := q.Delivery, q.Delivery.RetryAt.Sub(e.now())
	replay, item, dead, to, failure := q.Replay != nil && !q.Replay.Done && (!q.PreferLive || current.Ack >= log.Sequence || wait > 0), v.DeliveryEvent{}, v.DeadLetter{}, "", ""
	if replay {
		r := q.Replay
		ct.Check(e.visitDead(ctx, t, q, r.After, func(x v.DeadLetter) bool {
			ct.DoIf(x.Event.Sequence <= r.Through && x.Event.Hook == r.From && (r.EventID == "" || r.EventID == x.Event.ID), func() { dead, item, to = x, x.Event, r.To })
			return dead.Event.ID == "" && x.Event.Sequence <= r.Through
		}))
	} else {
		ret(wait > 0, &delay, wait)
		item = e.nextHook(ctx, t, log, current.Ack, lane)
		to = ct.Pick(q.Transfer != nil && q.Transfer.From == item.Hook && item.Sequence <= q.Transfer.Through, ct.Deref(q.Transfer).To, item.Hook)
	}
	ct.DoIf(item.ID != "", func() {
		ct.Check(e.stillLeader(ctx))
		tracing, finished := e.Telemetry.Delivery(ctx, "event_webhook", item.RunID)
		failure = "RouteUnavailable"
		if e.EventHook != nil && e.EventHook.Route() == to && e.EventHook.Matches(t, item.Type) {
			send := item
			send.Hook = to
			failure = e.EventHook.DeliverEvent(tracing, e.Cluster, t, send)
		}
		finished(failure == "")
		ct.Call2(failure == "", e.Telemetry.EventLag, ctx, e.now().Sub(item.At))
		ct.Check(ctx.Err())
	})
	defer e.unlockTarget(e.lockTarget(t))
	ct.Check(e.stillLeader(ctx))
	row, state := ct.Must2(e.target(ctx, t, false))
	f, w, now := &state.Feed, lane.state(&state.Feed), e.now()
	req(!replay && w.Delivery != current || f.Sequence < log.Sequence || !ptrEq(q.Transfer, w.Transfer) || !ptrEq(q.Replay, w.Replay), nil)
	switch {
	case replay:
		r := w.Replay
		w.PreferLive = true
		if dead.Event.ID == "" {
			r.Done = true
		} else {
			i, _ := slices.BinarySearchFunc(w.Pages, dead.Event.Sequence, func(p v.DeadPage, n int64) int { return cmp.Compare(p.End, n) })
			items := e.deadPage(ctx, t, w, i)
			j := slices.IndexFunc(items, func(d v.DeadLetter) bool { return d.Event.ID == dead.Event.ID })
			ct.Ensure(j >= 0, errors.New("redrive lost its original event"))
			ifElse(failure == "", func() { w.DeadCount, items = w.DeadCount-1, slices.Delete(items, j, j+1) }, func() { items[j].Attempts, items[j].Error, items[j].FailedAt = items[j].Attempts+1, failure, now })
			ifElse(i == len(w.Pages), func() { w.Tail = items }, func() {
				ifElse(len(items) == 0, func() { w.Pages = slices.Delete(w.Pages, i, i+1) }, func() {
					w.Pages[i] = v.DeadPage{Name: e.seal(ctx, "", v.Archive{Kind: "dead", Target: t, Dead: items}).Name, End: items[len(items)-1].Event.Sequence}
				})
			})
			r.After, r.LastError, r.Delivered, r.Failed, r.Done = dead.Event.Sequence, cmp.Or(failure, r.LastError), r.Delivered+ct.Pick(failure == "", 1, 0), r.Failed+ct.Pick(failure != "", 1, 0), r.EventID != "" || dead.Event.Sequence >= r.Through || w.DeadCount == 0
		}
	case item.ID == "":
		ct.Ensure(q.Pending == 0, errors.New("webhook queue is incomplete"))
		w.Delivery = v.EventDelivery{Ack: log.Sequence}
		trimEvents(f)
	default:
		lw := eventLane(item).state(f)
		lw.PreferLive = false
		if failure == "" {
			e.advanceDelivery(ctx, t, f, item)
		} else if attempts, rem := lw.Delivery.Attempts+1, item.At.Add(seconds(e.deliveryAgeLimit())).Sub(now); failure != "RouteUnavailable" && attempts < e.deliveryLimit() && rem > 0 {
			lw.Delivery = v.EventDelivery{Ack: item.Sequence - 1, Attempts: attempts, LastError: failure, RetryAt: now.Add(min(rem, 5*time.Minute, time.Second<<min(attempts, 9)))}
		} else {
			ct.Check(e.quarantine(ctx, t, lw, v.DeadLetter{Event: item, Attempts: attempts, Error: failure, FailedAt: now}))
			e.advanceDelivery(ctx, t, f, item)
		}
	}
	ct.Must(e.updateTarget(ctx, row, state, f.Sequence))
	return ct.Pick(!lane.due(f), time.Duration(-1), ct.Pick(w.Replay != nil && !w.Replay.Done, 0, max(0, w.Delivery.RetryAt.Sub(now)))), nil
}
func (e *Engine) quarantine(ctx context.Context, t v.Target, q *v.WebhookState, dead v.DeadLetter) error {
	return ct.Try(func() {
		q.Tail, q.DeadCount = append(q.Tail, dead), q.DeadCount+1
		if len(q.Tail) == pageEntries {
			q.Pages, q.Tail = append(q.Pages, v.DeadPage{Name: e.seal(ctx, "", v.Archive{Kind: "dead", Target: t, Dead: q.Tail}).Name, End: dead.Event.Sequence}), nil
			for len(q.Pages) > vMaxDeadPages {
				q.Pages, q.DeadCount = q.Pages[1:], q.DeadCount-int64(len(e.deadPage(ctx, t, q, 0)))
			}
		}
	})
}
func (e *Engine) deadPage(ctx context.Context, t v.Target, q *v.WebhookState, i int) []v.DeadLetter {
	if i == len(q.Pages) {
		return q.Tail
	}
	ref := q.Pages[i]
	a, perr := e.page(ctx, t, "dead", ref.Name)
	fail(perr != nil || len(a.Dead) == 0 || a.Dead[len(a.Dead)-1].Event.Sequence != ref.End, 503, "DEAD_LOG_INCOMPLETE", "restore the missing or invalid dead letter page")
	return a.Dead
}
func (e *Engine) visitDead(ctx context.Context, t v.Target, q *v.WebhookState, after int64, fn func(v.DeadLetter) bool) error {
	return ct.Try(func() {
		i, _ := slices.BinarySearchFunc(q.Pages, after+1, func(p v.DeadPage, n int64) int { return cmp.Compare(p.End, n) })
		for ; i <= len(q.Pages); i++ {
			ct.Each(e.deadPage(ctx, t, q, i), func(x v.DeadLetter) { req(x.Event.Sequence > after && !fn(x), nil) })
		}
	})
}
func (e *Engine) route() string {
	return ct.Pick(e.EventHook != nil, func() string { return e.EventHook.Route() }, func() string { return "" })()
}
func (e *Engine) deliveryLimit() int {
	h := ct.As[interface{ MaxAttempts() int }](e.EventHook)
	return ct.Pick(h != nil && h.MaxAttempts() > 0, func() int { return h.MaxAttempts() }, func() int { return 6 })()
}
func (e *Engine) deliveryAgeLimit() int {
	h := ct.As[interface{ MaxPendingSeconds() int }](e.EventHook)
	return ct.Pick(h != nil && h.MaxPendingSeconds() > 0, func() int { return h.MaxPendingSeconds() }, func() int { return 600 })()
}
func (e *Engine) nextHook(ctx context.Context, t v.Target, log *v.EventLog, after int64, lane deliveryLane) (item v.DeliveryEvent) {
	ct.Check(e.visitEvents(ctx, t, log, after, func(x v.DeliveryEvent) bool {
		ct.SetIf(&item, x.Hook != "" && eventLane(x) == lane, x)
		return item.ID == ""
	}))
	return item
}
func (e *Engine) advanceDelivery(ctx context.Context, t v.Target, log *v.EventLog, x v.DeliveryEvent) {
	lane := eventLane(x)
	q, ack, oldest := lane.state(log), log.Sequence, time.Time{}
	q.Pending--
	ct.Ensure(q.Pending >= 0, errors.New("invalid event backlog"))
	ct.DoIf(q.Pending != 0, func() {
		next := e.nextHook(ctx, t, log, x.Sequence, lane)
		ct.Ensure(next.ID != "", errors.New("missing pending webhook event"))
		ack, oldest = next.Sequence-1, next.At
	})
	q.Oldest, q.Delivery = oldest, v.EventDelivery{Ack: ack}
	ct.SetIf(&q.Transfer, q.Transfer != nil && q.Transfer.Through <= ack, nil)
	trimEvents(log)
}
func (e *Engine) WebhookStatus(ctx context.Context, who string, t v.Target, after string, limit int, laneName string) (out M, err error) {
	defer ct.Catch(&err)
	_, s := e.targetRead(ctx, who, t, "delivery")
	pos, perr := int64(0), error(nil)
	ct.DoIf(after != "", func() { pos, perr = strconv.ParseInt(after, 10, 64) })
	limit = pageArgs(limit, 30, 0, perr == nil && pos >= 0 && pos <= s.Feed.Sequence, "supply a webhook_status cursor and valid page size")
	fail(!ct.OneOf(laneName, "", "standard", "incident"), 400, "INVALID_ARGUMENT", "lane must be standard or incident")
	lane := ct.Pick(laneName == "incident", incidentLane, standardLane)
	q, items, next := lane.state(&s.Feed), make([]v.DeadLetter, 0, limit), ""
	out = M{"target": t, "route": e.route(), "maxAttempts": e.deliveryLimit(), "maxPendingSeconds": e.deliveryAgeLimit(), "pending": q.Pending, "deadCount": q.DeadCount, "delivery": q.Delivery, "lane": ct.Pick(lane == incidentLane, "incident", "standard"), "incidentPending": s.Feed.Incidents.Pending, "incidentDeadCount": s.Feed.Incidents.DeadCount}
	putOpt(out, "migration", q.Transfer, "replay", q.Replay)
	ct.DoIf(q.Pending > 0, func() { out["head"] = e.nextHook(ctx, t, &s.Feed, q.Delivery.Ack, lane) }, func() { out["oldestSeconds"] = max(0, int64(e.now().Sub(q.Oldest).Seconds())) })
	ct.Check(e.visitDead(ctx, t, q, pos, func(x v.DeadLetter) bool {
		if len(items) == limit {
			next = strconv.FormatInt(items[len(items)-1].Event.Sequence, 10)
			return false
		}
		items = append(items, x)
		return true
	}))
	return pageOut(out, items, next), nil
}
func (e *Engine) eventBatch(ctx context.Context, t v.Target, log *v.EventLog, sub v.Subscription, pos int64, limit int, scan int64) ([]v.DeliveryEvent, string) {
	page, next := make([]v.DeliveryEvent, 0, limit), ""
	ct.Check(e.visitEvents(ctx, t, log, pos, func(x v.DeliveryEvent) bool {
		next = x.ID
		ct.DoIf(len(sub.Types) == 0 || slices.Contains(sub.Types, x.Type), func() { x.Hook, x.Routes = "", nil }, func() { page = append(page, x) })
		return len(page) < limit && x.Sequence-pos < scan
	}))
	return page, next
}

// ---------- NotificationPolicy Multi-Destination Delivery & APIs ----------

func (l deliveryLane) policyState(nd *v.NotificationDeliveryStatus) *v.WebhookState {
	return ct.Pick(l == incidentLane, &nd.Incidents, &nd.Standard)
}
func policyPinIdx(pins []v.PolicyDeliveryPin, key string) int {
	return slices.IndexFunc(pins, func(p v.PolicyDeliveryPin) bool { return p.Key == key })
}
func policyPinsDue(log *v.EventLog) bool {
	return slices.ContainsFunc(log.PolicyPins, func(p v.PolicyDeliveryPin) bool { return p.Ack < log.Sequence || p.Pending > 0 })
}
func relievePolicyPinLag(log *v.EventLog) bool {
	relieved := false
	for i := range log.PolicyPins {
		if log.Sequence-log.PolicyPins[i].Ack > vMaxPolicyPinLag {
			targetAck := max(log.PolicyPins[i].Ack, log.Sequence-retainedEvents)
			log.PolicyPins[i].Ack = targetAck
			relieved = true
		}
	}
	if relieved {
		trimEvents(log)
	}
	return relieved
}
func (e *Engine) loadNotificationRouter(ctx context.Context) *notification.Router {
	if e.DB == nil {
		return nil
	}
	rows, err := e.DB.List(ctx, store.NotificationPolicies)
	if err != nil {
		if !errors.Is(err, store.NotFound) {
			logErr(ctx, err, "notification policy list deferred")
		}
		return nil
	}
	return notification.CompilePolicies(rows)
}
func (e *Engine) targetLabelsAndKind(ctx context.Context, t v.Target) (map[string]string, bool) {
	if ent, err := e.appSpecEnt(ctx, t); err == nil {
		return ent.spec.Labels, true
	}
	return nil, false
}
func (e *Engine) sinkFor(providerType string) notification.Sink {
	if e.NotificationSinks != nil {
		if s := e.NotificationSinks[providerType]; s != nil {
			return s
		}
	}
	switch providerType {
	case "feishu":
		return &notification.FeishuSink{Egress: e.NotificationEgress, Now: e.now}
	case "webhook":
		return &notification.WebhookSink{Egress: e.NotificationEgress, Now: e.now}
	default:
		return nil
	}
}
func (e *Engine) resolveDestCreds(ctx context.Context, secretRef string, forceRefresh bool) (notification.ResolvedCreds, string, error) {
	if e.NotificationSecrets == nil {
		return notification.ResolvedCreds{}, "unconfigured", notification.ErrSecretUnavailable
	}
	creds, err := e.NotificationSecrets.Resolve(ctx, secretRef, forceRefresh)
	if err != nil {
		return notification.ResolvedCreds{}, "secret_unavailable", err
	}
	return creds, "ready", nil
}
func (e *Engine) trackPolicyDelivery(name string, nd *v.NotificationDeliveryStatus) {
	e.Telemetry.PolicyEventBacklog(name, nd.Standard.Pending, nd.Standard.DeadCount, nd.Standard.Oldest)
	e.Telemetry.PolicyEventBacklog(name+"/incident", nd.Incidents.Pending, nd.Incidents.DeadCount, nd.Incidents.Oldest)
}
func (e *Engine) queuePolicyDeliveries(t v.Target, log *v.EventLog) {
	for _, pin := range log.PolicyPins {
		if pin.Ack < log.Sequence || pin.Pending > 0 {
			for lane, q := range e.policyQueues {
				ct.DoIf(q != nil, func() { q.Add(policyDeliveryKey{target: t, key: pin.Key}) })
				_ = lane
			}
		}
	}
}
func (e *Engine) nextPolicyEvent(ctx context.Context, t v.Target, log *v.EventLog, after int64, key string, lane deliveryLane) (item v.DeliveryEvent) {
	start := max(after, log.Floor)
	ct.Check(e.visitEvents(ctx, t, log, start, func(x v.DeliveryEvent) bool {
		if slices.Contains(x.Routes, key) && eventLane(x) == lane {
			item = x
			return false
		}
		return true
	}))
	return item
}
func (e *Engine) scanPolicyPending(ctx context.Context, t v.Target, log *v.EventLog, after int64, key string, lane deliveryLane) (pending int64, nextSeq int64, oldest time.Time) {
	start := max(after, log.Floor)
	ct.Check(e.visitEvents(ctx, t, log, start, func(x v.DeliveryEvent) bool {
		if slices.Contains(x.Routes, key) && eventLane(x) == lane {
			if pending == 0 {
				nextSeq, oldest = x.Sequence, x.At
			}
			pending++
		}
		return true
	}))
	return pending, nextSeq, oldest
}
func (e *Engine) advancePolicyDelivery(ctx context.Context, t v.Target, log *v.EventLog, key string, lane deliveryLane, afterSeq int64, q *v.WebhookState) {
	next := e.nextPolicyEvent(ctx, t, log, afterSeq, key, lane)
	if next.ID == "" {
		q.Pending, q.Oldest, q.Delivery = 0, time.Time{}, v.EventDelivery{Ack: log.Sequence}
		ct.SetIf(&q.Transfer, q.Transfer != nil && q.Transfer.Through <= log.Sequence, nil)
		return
	}
	if q.Pending > 1 {
		q.Pending--
	} else {
		q.Pending, _, _ = e.scanPolicyPending(ctx, t, log, next.Sequence-1, key, lane)
	}
	q.Oldest, q.Delivery = next.At, v.EventDelivery{Ack: next.Sequence - 1}
	ct.SetIf(&q.Transfer, q.Transfer != nil && q.Transfer.Through <= q.Delivery.Ack, nil)
}
func (e *Engine) refreshOtherPolicyLane(ctx context.Context, t v.Target, log *v.EventLog, key string, otherLane deliveryLane, oq *v.WebhookState, nd *v.NotificationDeliveryStatus) {
	if oq.Delivery.Ack == log.Sequence {
		oq.Pending, oq.Oldest = 0, time.Time{}
		return
	}
	if oq.Delivery.Ack < log.Floor {
		nd.DroppedEvents += log.Floor - oq.Delivery.Ack
		oq.Delivery = v.EventDelivery{Ack: log.Floor}
	}
	next := e.nextPolicyEvent(ctx, t, log, oq.Delivery.Ack, key, otherLane)
	if next.ID == "" {
		oq.Pending, oq.Oldest = 0, time.Time{}
		if oq.Delivery.Attempts == 0 {
			oq.Delivery.Ack = log.Sequence
			ct.SetIf(&oq.Transfer, oq.Transfer != nil && oq.Transfer.Through <= oq.Delivery.Ack, nil)
		}
		return
	}
	oq.Oldest = next.At
	if oq.Pending == 0 {
		oq.Pending = 1
	}
	if oq.Delivery.Attempts == 0 {
		oq.Delivery.Ack = next.Sequence - 1
		ct.SetIf(&oq.Transfer, oq.Transfer != nil && oq.Transfer.Through <= oq.Delivery.Ack, nil)
	}
}
func (e *Engine) syncPolicyPin(ctx context.Context, t v.Target, key string, newMinAck int64) error {
	return ct.Try(func() {
		defer e.unlockTarget(e.lockTarget(t))
		ct.Check(e.stillLeader(ctx))
		row, state, terr := e.target(ctx, t, false)
		req(!noNF(terr), nil)
		f := &state.Feed
		i := policyPinIdx(f.PolicyPins, key)
		req(i < 0, nil)
		ack := min(f.Sequence, max(f.PolicyPins[i].Ack, newMinAck))
		start := max(ack, f.Floor)
		var pending int64
		ct.Check(e.visitEvents(ctx, t, f, start, func(x v.DeliveryEvent) bool {
			if slices.Contains(x.Routes, key) {
				pending++
			}
			return true
		}))
		if f.PolicyPins[i].Ack == ack && f.PolicyPins[i].Pending == pending {
			return
		}
		f.PolicyPins[i].Ack, f.PolicyPins[i].Pending = ack, pending
		trimEvents(f)
		ct.Must(e.updateTarget(ctx, row, state, f.Sequence))
	})
}
func (e *Engine) ensurePolicyDelivery(ctx context.Context, t v.Target, policyName, destName string, initAck int64) (store.Record, v.NotificationDeliveryStatus, error) {
	ndName := v.NotificationDeliveryName(t, policyName, destName)
	spec := v.NotificationDeliverySpec{Target: t, Policy: policyName, Destination: destName}
	ndRow, err := e.DB.Get(ctx, store.NotificationDeliveries, ndName)
	if errors.Is(err, store.NotFound) {
		ndRow, err = store.Ensure(ctx, e.DB, store.NotificationDeliveries, ndName, spec)
	}
	if err != nil {
		return store.Record{}, v.NotificationDeliveryStatus{}, err
	}
	var nd v.NotificationDeliveryStatus
	if len(ndRow.Status) > 0 {
		if derr := ndRow.Decode(nil, &nd); derr != nil {
			return store.Record{}, v.NotificationDeliveryStatus{}, derr
		}
		return ndRow, nd, nil
	}
	// Initialize freshly created NotificationDelivery under per-delivery lock so lanes never race.
	mu := e.lockDelivery(ndName)
	defer e.unlockDelivery(mu)
	ndRow, err = e.DB.Get(ctx, store.NotificationDeliveries, ndName)
	if err != nil {
		return store.Record{}, v.NotificationDeliveryStatus{}, err
	}
	if len(ndRow.Status) > 0 {
		return ndRow, decStat[v.NotificationDeliveryStatus](ndRow), nil
	}
	nd = v.NotificationDeliveryStatus{
		Standard:  v.WebhookState{Delivery: v.EventDelivery{Ack: initAck}},
		Incidents: v.WebhookState{Delivery: v.EventDelivery{Ack: initAck}},
		UpdatedAt: e.now(),
	}
	ndRow, err = e.DB.Update(ctx, store.NotificationDeliveries, ndRow, nd)
	return ndRow, nd, err
}
func matchesPolicyDeadLetter(d v.DeadLetter, move v.RouteTransfer, eventID string) bool {
	if eventID != "" && d.Event.ID != eventID {
		return false
	}
	if d.Event.Hook != "" {
		return d.Event.Hook == move.From
	}
	// A missing Secret on first delivery leaves no original route. Only an explicit
	// single-event replay can bind it to the operator-confirmed current receiver.
	return ct.OneOf(d.Error, "RouteUnavailable", "OperatorIsolated") && eventID != "" && move.From != "" && move.From == move.To
}
func (e *Engine) deliverPolicyEvent(ctx context.Context, t v.Target, key string, lane deliveryLane) (delay time.Duration, err error) {
	defer ct.Catch(&err)
	policyName, destName, ok := strings.Cut(key, "/")
	ret(!ok, &delay, -1)
	_, s, terr := e.target(ctx, t, false)
	ret(!noNF(terr), &delay, -1)
	log := &s.Feed
	pinIdx := policyPinIdx(log.PolicyPins, key)
	hasPin := pinIdx >= 0
	var pin v.PolicyDeliveryPin
	if hasPin {
		pin = log.PolicyPins[pinIdx]
	}
	ndName := v.NotificationDeliveryName(t, policyName, destName)
	ndRow, ndErr := e.DB.Get(ctx, store.NotificationDeliveries, ndName)
	var nd v.NotificationDeliveryStatus
	if errors.Is(ndErr, store.NotFound) {
		ret(!hasPin || (pin.Pending == 0 && pin.Ack >= log.Sequence), &delay, -1)
		initAck := max(log.Floor, pin.Ack)
		ndRow, nd = ct.Must2(e.ensurePolicyDelivery(ctx, t, policyName, destName, initAck))
	} else {
		ct.Check(ndErr)
		if len(ndRow.Status) == 0 {
			initAck := log.Floor
			if hasPin {
				initAck = max(log.Floor, pin.Ack)
			}
			ndRow, nd = ct.Must2(e.ensurePolicyDelivery(ctx, t, policyName, destName, initAck))
		} else {
			nd = decStat[v.NotificationDeliveryStatus](ndRow)
		}
	}
	q := lane.policyState(&nd)
	due := q.Delivery.Ack < log.Sequence || q.Replay != nil && !q.Replay.Done
	if !due {
		e.trackPolicyDelivery(ndName, &nd)
		if hasPin && pin.Ack < min(nd.Standard.Delivery.Ack, nd.Incidents.Delivery.Ack) {
			_ = e.syncPolicyPin(ctx, t, key, min(nd.Standard.Delivery.Ack, nd.Incidents.Delivery.Ack))
		}
		return -1, nil
	}
	current, wait := q.Delivery, q.Delivery.RetryAt.Sub(e.now())
	replay := q.Replay != nil && !q.Replay.Done && (!q.PreferLive || current.Ack >= log.Sequence || wait > 0)
	var item v.DeliveryEvent
	var dead v.DeadLetter
	if replay {
		r := q.Replay
		ct.Check(e.visitDead(ctx, t, q, r.After, func(x v.DeadLetter) bool {
			if x.Event.Sequence <= r.Through && matchesPolicyDeadLetter(x, r.RouteTransfer, r.EventID) {
				dead, item = x, x.Event
			}
			return dead.Event.ID == "" && x.Event.Sequence <= r.Through
		}))
	} else {
		ret(wait > 0, &delay, wait)
		item = e.nextPolicyEvent(ctx, t, log, current.Ack, key, lane)
	}
	router := e.loadNotificationRouter(ctx)
	dest, destFound := router.LookupDestination(policyName, destName)
	maxAttempts, maxPendingSec := 6, 600
	providerType := nd.Provider
	liveRoute := ""
	failure := ""
	if destFound {
		maxAttempts, maxPendingSec, providerType = dest.MaxAttempts, dest.MaxPendingSeconds, dest.Spec.Type
	}
	if item.ID != "" {
		ct.Check(e.stillLeader(ctx))
		sinkLabel := cmp.Or(providerType, "policy")
		tracing, finished := e.Telemetry.Delivery(ctx, sinkLabel, item.RunID)
		failure = "RouteUnavailable"
		if destFound {
			creds, _, cerr := e.resolveDestCreds(tracing, dest.Spec.SecretRef, replay || current.Attempts > 0)
			if cerr == nil {
				liveRoute = creds.RouteFor(dest.Spec.Type)
				routeOK := true
				if replay && q.Replay.To != liveRoute {
					routeOK = false
				}
				if sink := e.sinkFor(dest.Spec.Type); routeOK && sink != nil {
					sendEv := item
					sendEv.Hook, sendEv.Routes = "", nil
					res := sink.Deliver(tracing, creds, notification.RenderContext{
						Cluster:        e.Cluster,
						Target:         t,
						Event:          sendEv,
						Policy:         policyName,
						Destination:    destName,
						Template:       dest.Template,
						TitlePrefix:    dest.Spec.TitlePrefix,
						TimeoutSeconds: dest.TimeoutSeconds,
					})
					failure = res.FailureCode
				}
			}
		}
		finished(failure == "")
		ct.Call2(failure == "", e.Telemetry.EventLag, ctx, e.now().Sub(item.At))
		ct.Check(ctx.Err())
	}
	var updatedND v.NotificationDeliveryStatus
	var nextDelay time.Duration
	func() {
		mu := e.lockDelivery(ndName)
		defer e.unlockDelivery(mu)
		ct.Check(e.stillLeader(ctx))
		curRow := ct.Must(e.DB.Get(ctx, store.NotificationDeliveries, ndName))
		curND := decStat[v.NotificationDeliveryStatus](curRow)
		w := lane.policyState(&curND)
		now := e.now()
		req(!replay && w.Delivery != current || !ptrEq(q.Transfer, w.Transfer) || !ptrEq(q.Replay, w.Replay), nil)
		curND.Provider = cmp.Or(providerType, curND.Provider)
		curND.Route = cmp.Or(liveRoute, curND.Route)
		curND.UpdatedAt = now
		switch {
		case replay:
			r := w.Replay
			w.PreferLive = true
			if dead.Event.ID == "" {
				r.Done = true
			} else {
				i, _ := slices.BinarySearchFunc(w.Pages, dead.Event.Sequence, func(p v.DeadPage, n int64) int { return cmp.Compare(p.End, n) })
				items := e.deadPage(ctx, t, w, i)
				j := slices.IndexFunc(items, func(d v.DeadLetter) bool { return d.Event.ID == dead.Event.ID })
				ct.Ensure(j >= 0, errors.New("redrive lost its original event"))
				if failure == "" {
					w.DeadCount, items = w.DeadCount-1, slices.Delete(items, j, j+1)
				} else {
					items[j].Event.Hook = cmp.Or(items[j].Event.Hook, r.To)
					items[j].Attempts, items[j].Error, items[j].FailedAt = items[j].Attempts+1, failure, now
				}
				ifElse(i == len(w.Pages), func() { w.Tail = items }, func() {
					ifElse(len(items) == 0, func() { w.Pages = slices.Delete(w.Pages, i, i+1) }, func() {
						w.Pages[i] = v.DeadPage{Name: e.seal(ctx, "", v.Archive{Kind: "dead", Target: t, Dead: items}).Name, End: items[len(items)-1].Event.Sequence}
					})
				})
				r.After, r.LastError, r.Delivered, r.Failed, r.Done = dead.Event.Sequence, cmp.Or(failure, r.LastError), r.Delivered+ct.Pick(failure == "", 1, 0), r.Failed+ct.Pick(failure != "", 1, 0), r.EventID != "" || dead.Event.Sequence >= r.Through || w.DeadCount == 0
			}
		case item.ID == "":
			if w.Delivery.Ack < log.Floor {
				curND.DroppedEvents += log.Floor - w.Delivery.Ack
			}
			w.Pending, w.Oldest, w.Delivery = 0, time.Time{}, v.EventDelivery{Ack: log.Sequence}
			ct.SetIf(&w.Transfer, w.Transfer != nil && w.Transfer.Through <= log.Sequence, nil)
		default:
			if w.Delivery.Ack < log.Floor {
				curND.DroppedEvents += log.Floor - w.Delivery.Ack
			}
			w.PreferLive = false
			if failure == "" {
				e.advancePolicyDelivery(ctx, t, log, key, lane, item.Sequence, w)
			} else if attempts, rem := w.Delivery.Attempts+1, item.At.Add(seconds(maxPendingSec)).Sub(now); failure != "RouteUnavailable" && attempts < maxAttempts && rem > 0 {
				if w.Pending == 0 {
					w.Pending, _, _ = e.scanPolicyPending(ctx, t, log, item.Sequence-1, key, lane)
				}
				w.Oldest = item.At
				w.Delivery = v.EventDelivery{Ack: item.Sequence - 1, Attempts: attempts, LastError: failure, RetryAt: now.Add(min(rem, 5*time.Minute, time.Second<<min(attempts, 9)))}
			} else {
				deadEv := item
				deadEv.Hook, deadEv.Routes = cmp.Or(liveRoute, curND.Route), nil
				ct.Check(e.quarantine(ctx, t, w, v.DeadLetter{Event: deadEv, Attempts: attempts, Error: failure, FailedAt: now}))
				e.advancePolicyDelivery(ctx, t, log, key, lane, item.Sequence, w)
			}
		}
		otherLane := ct.Pick(lane == standardLane, incidentLane, standardLane)
		e.refreshOtherPolicyLane(ctx, t, log, key, otherLane, otherLane.policyState(&curND), &curND)
		ct.Must(e.DB.Update(ctx, store.NotificationDeliveries, curRow, curND))
		e.trackPolicyDelivery(ndName, &curND)
		updatedND = curND
		laneDue := w.Delivery.Ack < log.Sequence || w.Replay != nil && !w.Replay.Done
		nextDelay = ct.Pick(!laneDue, time.Duration(-1), ct.Pick(w.Replay != nil && !w.Replay.Done, 0, max(0, w.Delivery.RetryAt.Sub(now))))
	}()
	// Lazy PolicyPins sync back to ReleaseTarget (OUTSIDE ndmu lock!).
	newMinAck := min(updatedND.Standard.Delivery.Ack, updatedND.Incidents.Delivery.Ack)
	totalPending := updatedND.Standard.Pending + updatedND.Incidents.Pending
	if hasPin && (totalPending == 0 && (pin.Pending != 0 || pin.Ack < newMinAck) || newMinAck >= pin.Ack+pageEntries) {
		_ = e.syncPolicyPin(ctx, t, key, newMinAck)
	}
	return nextDelay, nil
}
func (e *Engine) applyNotifyControl(ctx context.Context, t v.Target, log *v.EventLog, reqRow v.Request) (err error) {
	defer ct.Catch(&err)
	inp := reqRow.Command.Input
	lane := ct.Pick(inp.Lane == "incident", incidentLane, standardLane)
	key := inp.Policy + "/" + inp.Destination
	ndName := v.NotificationDeliveryName(t, inp.Policy, inp.Destination)
	router := e.loadNotificationRouter(ctx)
	dest, destFound := router.LookupDestination(inp.Policy, inp.Destination)
	liveRoute := ""
	if destFound {
		if creds, _, cerr := e.resolveDestCreds(ctx, dest.Spec.SecretRef, true); cerr == nil {
			liveRoute = creds.RouteFor(dest.Spec.Type)
		}
	}
	mu := e.lockDelivery(ndName)
	defer e.unlockDelivery(mu)
	ndRow, gerr := e.DB.Get(ctx, store.NotificationDeliveries, ndName)
	fail(errors.Is(gerr, store.NotFound), 409, "DELIVERY_CHANGED", "no delivery state exists for %s", key)
	ct.Check(gerr)
	nd := decStat[v.NotificationDeliveryStatus](ndRow)
	q := lane.policyState(&nd)
	// Crash-idempotency guard if the prior ChangeRequest updated NotificationDelivery before failing to write ChangeRequest receipt.
	if q.Replay != nil && q.Replay.AuditRunID == reqRow.RunID || q.Transfer != nil && q.Transfer.AuditRunID == reqRow.RunID {
		return nil
	}
	if inp.Mode == "isolate" {
		x := e.nextPolicyEvent(ctx, t, log, q.Delivery.Ack, key, lane)
		fail(x.ID != inp.EventID, 409, "DELIVERY_CHANGED", "refresh notification_status before isolating the head")
		deadEv := x
		deadEv.Hook, deadEv.Routes = cmp.Or(nd.Route, liveRoute), nil
		ct.Check(e.quarantine(ctx, t, q, v.DeadLetter{Event: deadEv, Error: "OperatorIsolated", Attempts: q.Delivery.Attempts, FailedAt: e.now()}))
		e.advancePolicyDelivery(ctx, t, log, key, lane, x.Sequence, q)
	} else {
		failAny(!destFound || liveRoute == "" || liveRoute != inp.ToRoute, 409, "ROUTE_CHANGED", "toRoute must match the currently configured destination receiver", q.Replay != nil && !q.Replay.Done, 409, "REDRIVE_BUSY", "wait for the current replay to finish")
		move, live, first := v.RouteTransfer{From: inp.FromRoute, To: inp.ToRoute, Through: log.Sequence, AuditRunID: reqRow.RunID}, false, v.DeadLetter{}
		ct.Check(e.visitDead(ctx, t, q, 0, func(x v.DeadLetter) bool {
			if matchesPolicyDeadLetter(x, move, inp.EventID) {
				first = x
			}
			return first.Event.ID == ""
		}))
		if inp.Mode == "migrate" {
			pending, _, _ := e.scanPolicyPending(ctx, t, log, q.Delivery.Ack, key, lane)
			if pending > 0 && nd.Route == inp.FromRoute {
				fail(q.Transfer != nil, 409, "MIGRATION_BUSY", "a migration still covers pending deliveries")
				live = true
				q.Transfer = &move
				q.Delivery = v.EventDelivery{Ack: q.Delivery.Ack}
				nd.Route = liveRoute
			}
		}
		fail(first.Event.ID == "" && !live, 409, "DELIVERY_CHANGED", "no matching dead or pending deliveries")
		if first.Event.ID != "" {
			replay := move
			replay.Through = max(q.Delivery.Ack, first.Event.Sequence)
			q.Replay, q.PreferLive = &v.Redrive{RouteTransfer: replay, EventID: inp.EventID, After: first.Event.Sequence - 1}, false
		}
	}
	nd.UpdatedAt = e.now()
	ct.Must(e.DB.Update(ctx, store.NotificationDeliveries, ndRow, nd))
	e.trackPolicyDelivery(ndName, &nd)
	if i := policyPinIdx(log.PolicyPins, key); i >= 0 && inp.Mode == "isolate" {
		newMinAck := min(nd.Standard.Delivery.Ack, nd.Incidents.Delivery.Ack)
		log.PolicyPins[i].Ack = min(log.Sequence, max(log.PolicyPins[i].Ack, newMinAck))
		var pend int64
		_ = e.visitEvents(ctx, t, log, max(log.PolicyPins[i].Ack, log.Floor), func(x v.DeliveryEvent) bool {
			if slices.Contains(x.Routes, key) {
				pend++
			}
			return true
		})
		log.PolicyPins[i].Pending = pend
		trimEvents(log)
	}
	ct.DoIf(e.policyQueues[lane] != nil, func() { e.policyQueues[lane].Add(policyDeliveryKey{target: t, key: key}) })
	return nil
}
func (e *Engine) notificationCoverage(ctx context.Context, t v.Target, labels map[string]string, isManaged bool) (*v.NotificationCoverage, bool) {
	router := e.loadNotificationRouter(ctx)
	hasPolicies := router.PolicyCount() > 0
	res := router.Resolve(t, labels, isManaged)
	legacy := e.EventHook != nil && slices.ContainsFunc(v.EventTypes, func(et string) bool { return e.EventHook.Matches(t, et) })
	polSet := map[string]bool{}
	for _, m := range res.Matches {
		polSet[m.Policy] = true
	}
	coreEvents := []string{"release.started", "release.traffic_changed", "release.waiting_decision", "release.completed", "release.circuit_opened", "release.rollback_started", "recovery.failed", "operation.completed"}
	var uncovered []string
	for _, et := range coreEvents {
		ok := e.EventHook != nil && e.EventHook.Matches(t, et)
		for _, m := range res.Matches {
			if m.MatchesEvent(et) {
				ok = true
				break
			}
		}
		if !ok {
			uncovered = append(uncovered, et)
		}
	}
	return &v.NotificationCoverage{
		Covered:             len(res.Matches) > 0 || legacy,
		MatchedPolicies:     slices.Sorted(maps.Keys(polSet)),
		MatchedDestinations: len(res.Matches),
		LegacyWebhook:       legacy,
		UncoveredEvents:     uncovered,
	}, hasPolicies
}
func (e *Engine) NotificationPreview(ctx context.Context, who string, t v.Target, eventType string) (out M, err error) {
	defer ct.Catch(&err)
	ct.Check(workflow.Target(t))
	ct.Must(e.readAccess(ctx, who, t))
	fail(eventType != "" && !slices.Contains(v.EventTypes, eventType), 400, "INVALID_ARGUMENT", "unknown eventType")
	labels, isManaged := e.targetLabelsAndKind(ctx, t)
	router := e.loadNotificationRouter(ctx)
	res := router.Resolve(t, labels, isManaged)
	legacyMatched := false
	if e.EventHook != nil {
		if eventType != "" {
			legacyMatched = e.EventHook.Matches(t, eventType)
		} else {
			legacyMatched = slices.ContainsFunc(v.EventTypes, func(et string) bool { return e.EventHook.Matches(t, et) })
		}
	}
	matches, excluded, warnings := []M{}, []M{}, []M{}
	for _, ex := range res.Excluded {
		m := M{"policy": ex.Policy, "status": ex.Status, "reason": ex.Reason}
		putStr(m, "destination", ex.Destination)
		excluded = append(excluded, m)
	}
	for _, w := range res.Warnings {
		warnings = append(warnings, M{"code": w.Code, "message": w.Message})
	}
	for _, m := range res.Matches {
		if eventType != "" && !m.MatchesEvent(eventType) {
			excluded = append(excluded, M{"policy": m.Policy, "destination": m.Destination, "status": "filtered", "reason": "event_type_filtered"})
			continue
		}
		creds, secStatus, cerr := e.resolveDestCreds(ctx, m.Spec.SecretRef, false)
		route := ""
		if cerr == nil {
			route = creds.RouteFor(m.Spec.Type)
		} else if secStatus == "secret_unavailable" {
			warnings = append(warnings, M{"code": "SECRET_UNAVAILABLE", "message": fmt.Sprintf("destination %s secret is unavailable or missing required notification guard", m.Key)})
		}
		entry := M{
			"policy":            m.Policy,
			"destination":       m.Destination,
			"type":              m.Spec.Type,
			"template":          m.Template,
			"matchTier":         m.MatchTier,
			"secretStatus":      secStatus,
			"maxAttempts":       m.MaxAttempts,
			"maxPendingSeconds": m.MaxPendingSeconds,
			"timeoutSeconds":    m.TimeoutSeconds,
		}
		putStr(entry, "route", route)
		putStr(entry, "titlePrefix", m.Spec.TitlePrefix)
		put(entry, len(m.EventTypes) > 0, "eventTypes", m.EventTypes)
		matches = append(matches, entry)
	}
	out = M{
		"target":               t,
		"covered":              len(matches) > 0 || legacyMatched,
		"targetKind":           ct.Pick(isManaged, "managed", "standalone"),
		"legacyWebhookMatched": legacyMatched,
		"matches":              matches,
		"excluded":             excluded,
		"warnings":             warnings,
	}
	putStr(out, "legacyWebhookRoute", ct.Pick(legacyMatched, e.route(), ""))
	return out, nil
}
func (e *Engine) findDeadByEventID(ctx context.Context, t v.Target, q *v.WebhookState, evID string) (v.DeadLetter, bool) {
	var found v.DeadLetter
	_ = e.visitDead(ctx, t, q, 0, func(d v.DeadLetter) bool {
		if d.Event.ID == evID {
			found = d
			return false
		}
		return true
	})
	return found, found.Event.ID != ""
}
func (e *Engine) NotificationStatus(ctx context.Context, who string, t v.Target, policyFilter, destFilter, laneName, runID, eventID, after string, limit int) (out M, err error) {
	defer ct.Catch(&err)
	_, s := e.targetRead(ctx, who, t, "delivery")
	pos, perr := int64(0), error(nil)
	ct.DoIf(after != "", func() { pos, perr = strconv.ParseInt(after, 10, 64) })
	limit = pageArgs(limit, 30, 0, perr == nil && pos >= 0 && pos <= s.Feed.Sequence, "supply a notification_status cursor and valid page size")
	fail(!ct.OneOf(laneName, "", "standard", "incident"), 400, "INVALID_ARGUMENT", "lane must be standard or incident")
	fail(policyFilter != "" && !workflow.Name(policyFilter) || destFilter != "" && !workflow.Name(destFilter), 400, "INVALID_ARGUMENT", "invalid policy or destination filter")
	lane := ct.Pick(laneName == "incident", incidentLane, standardLane)

	labels, isManaged := e.targetLabelsAndKind(ctx, t)
	router := e.loadNotificationRouter(ctx)
	res := router.Resolve(t, labels, isManaged)

	// Gather existing NotificationDelivery CRDs for this target.
	ndByKey := map[string]v.NotificationDeliveryStatus{}
	ndSpecByKey := map[string]v.NotificationDeliverySpec{}
	if werr := e.walk(ctx, store.NotificationDeliveries, func(row store.Record) {
		spec, nd := dec[v.NotificationDeliverySpec, v.NotificationDeliveryStatus](row)
		req(spec.Target != t, nil)
		k := spec.Policy + "/" + spec.Destination
		ndByKey[k], ndSpecByKey[k] = nd, spec
	}); werr != nil && !errors.Is(werr, store.NotFound) {
		ct.Check(werr)
	}
	matchByKey := map[string]notification.ResolvedDestination{}
	for _, m := range res.Matches {
		matchByKey[m.Key] = m
	}
	keySet := map[string]bool{}
	for k := range ndByKey {
		keySet[k] = true
	}
	for k := range matchByKey {
		keySet[k] = true
	}
	destinations := []M{}
	for _, k := range slices.Sorted(maps.Keys(keySet)) {
		polName, dstName, _ := strings.Cut(k, "/")
		if policyFilter != "" && polName != policyFilter || destFilter != "" && dstName != destFilter {
			continue
		}
		nd, hasND := ndByKey[k]
		match, hasMatch := matchByKey[k]
		q := lane.policyState(&nd)
		provider, route, secStatus := nd.Provider, nd.Route, "unconfigured"
		if hasMatch {
			provider = cmp.Or(provider, match.Spec.Type)
			if creds, st, cerr := e.resolveDestCreds(ctx, match.Spec.SecretRef, false); cerr == nil {
				route, secStatus = creds.RouteFor(match.Spec.Type), st
			} else {
				secStatus = st
			}
		} else if !hasND {
			continue
		}
		// Compute live pending from ReleaseTarget.Feed if ahead of NotificationDelivery.
		ack := q.Delivery.Ack
		if !hasND {
			if pi := policyPinIdx(s.Feed.PolicyPins, k); pi >= 0 {
				ack = max(s.Feed.Floor, s.Feed.PolicyPins[pi].Ack)
			} else {
				ack = s.Feed.Sequence
			}
		}
		pending, _, oldest := e.scanPolicyPending(ctx, t, &s.Feed, ack, k, lane)
		items, next := make([]v.DeadLetter, 0, limit), ""
		ct.Check(e.visitDead(ctx, t, q, pos, func(x v.DeadLetter) bool {
			if len(items) == limit {
				next = strconv.FormatInt(items[len(items)-1].Event.Sequence, 10)
				return false
			}
			x.Event.Routes = nil
			items = append(items, x)
			return true
		}))
		entry := M{
			"policy":       polName,
			"destination":  dstName,
			"provider":     provider,
			"secretStatus": secStatus,
			"pending":      pending,
			"deadCount":    q.DeadCount,
			"delivery":     q.Delivery,
			"items":        items,
		}
		putStr(entry, "route", route)
		putStr(entry, "next", next)
		put(entry, nd.DroppedEvents > 0, "droppedEvents", nd.DroppedEvents)
		putOpt(entry, "migration", q.Transfer, "replay", q.Replay)
		if pending > 0 {
			head := e.nextPolicyEvent(ctx, t, &s.Feed, ack, k, lane)
			head.Hook, head.Routes = "", nil
			entry["head"] = head
			entry["oldestSeconds"] = max(0, int64(e.now().Sub(oldest).Seconds()))
		}
		destinations = append(destinations, entry)
	}

	out = M{
		"target":       t,
		"lane":         ct.Pick(lane == incidentLane, "incident", "standard"),
		"destinations": destinations,
	}

	// Optional runId / eventId 6-state explain!
	if runID != "" || eventID != "" {
		var matchedEvents []v.DeliveryEvent
		ct.Check(e.visitEvents(ctx, t, &s.Feed, s.Feed.Floor, func(x v.DeliveryEvent) bool {
			if (runID == "" || x.RunID == runID) && (eventID == "" || x.ID == eventID) {
				matchedEvents = append(matchedEvents, x)
			}
			return true
		}))
		var warnings []string
		if len(matchedEvents) == 0 && s.Feed.Floor > 0 {
			out["trimmed"] = true
			warnings = append(warnings, "EVENT_LOG_TRIMMED")
		}
		explainEvents := make([]M, 0, len(matchedEvents))
		for _, ev := range matchedEvents {
			evLane := eventLane(ev)
			candKeys := map[string]bool{}
			for _, rk := range ev.Routes {
				candKeys[rk] = true
			}
			for k := range matchByKey {
				candKeys[k] = true
			}
			if policyFilter != "" || destFilter != "" {
				for k := range candKeys {
					p, d, _ := strings.Cut(k, "/")
					if policyFilter != "" && p != policyFilter || destFilter != "" && d != destFilter {
						delete(candKeys, k)
					}
				}
			}
			deliveries := []M{}
			if len(candKeys) == 0 {
				reason := fmt.Sprintf("no NotificationPolicy matched target %s", t)
				if len(res.Excluded) > 0 {
					reason = fmt.Sprintf("%s: %s", res.Excluded[0].Policy, res.Excluded[0].Reason)
				}
				deliveries = append(deliveries, M{"state": "no_matching_policy", "reason": reason})
			} else {
				for _, k := range slices.Sorted(maps.Keys(candKeys)) {
					polName, dstName, _ := strings.Cut(k, "/")
					m, hasMatch := matchByKey[k]
					nd, hasND := ndByKey[k]
					dEntry := M{"policy": polName, "destination": dstName}
					prov := cmp.Or(nd.Provider, m.Spec.Type)
					putStr(dEntry, "provider", prov)
					route := nd.Route
					if route == "" && hasMatch {
						if creds, _, cerr := e.resolveDestCreds(ctx, m.Spec.SecretRef, false); cerr == nil {
							route = creds.RouteFor(m.Spec.Type)
						}
					}
					putStr(dEntry, "route", route)
					if !slices.Contains(ev.Routes, k) {
						if hasMatch && !m.MatchesEvent(ev.Type) {
							dEntry["state"], dEntry["reason"] = "filtered", "event_type_filtered"
						} else if hasMatch {
							dEntry["state"], dEntry["reason"] = "filtered", "policy_not_active_at_emit"
						} else {
							dEntry["state"], dEntry["reason"] = "no_matching_policy", "target_not_matched"
						}
					} else {
						q := evLane.policyState(&nd)
						if dl, isDead := e.findDeadByEventID(ctx, t, q, ev.ID); isDead {
							putStr(dEntry, "route", dl.Event.Hook)
							dEntry["state"], dEntry["attempts"], dEntry["lastError"], dEntry["failedAt"] = "dead_lettered", dl.Attempts, dl.Error, dl.FailedAt
						} else if !hasND || ev.Sequence > q.Delivery.Ack {
							head := e.nextPolicyEvent(ctx, t, &s.Feed, ct.Pick(hasND, q.Delivery.Ack, s.Feed.Floor), k, evLane)
							if hasND && head.ID == ev.ID && q.Delivery.Attempts > 0 && q.Delivery.LastError != "" {
								dEntry["state"], dEntry["attempts"], dEntry["lastError"] = "failed", q.Delivery.Attempts, q.Delivery.LastError
								put(dEntry, !q.Delivery.RetryAt.IsZero(), "retryAt", q.Delivery.RetryAt)
							} else {
								dEntry["state"] = "pending"
							}
						} else {
							dEntry["state"] = "delivered"
						}
					}
					deliveries = append(deliveries, dEntry)
				}
			}
			evM := M{
				"eventId":    ev.ID,
				"sequence":   ev.Sequence,
				"type":       ev.Type,
				"at":         ev.At,
				"deliveries": deliveries,
			}
			putStr(evM, "runId", ev.RunID)
			putStr(evM, "status", ev.Status)
			putStr(evM, "code", ev.Code)
			putOpt(evM, "summary", ev.Summary)
			explainEvents = append(explainEvents, evM)
		}
		out["events"] = explainEvents
		put(out, len(warnings) > 0, "warnings", warnings)
	}
	return out, nil
}
func (e *Engine) inboxItem(ctx context.Context, t v.Target, s *v.TargetState, sub v.Subscription, after string, limit int) M {
	log, item := &s.Feed, M{"target": t, "acknowledged": sub.Ack, "latestSequence": s.Feed.Sequence, "floor": s.Feed.Floor}
	putIf(item, sub.Name != inboxName, "subscription", sub.Name, len(sub.Types) > 0, "eventTypes", sub.Types)
	pos, scan := ct.Pick(after == "start", log.Floor, max(sub.Ack, log.Floor)), log.Sequence
	ct.DoIf(after != "" && after != "start", func() { pos = ct.Must(e.eventCursor(ctx, t, log, after)) })
	ct.SetIf2(&limit, &scan, after == "", min(limit, inboxBatch), pageEntries)
	ct.DoIf(after == "" && sub.Ack < log.Floor, func() { item["reconciliation"], item["reconcileDigest"] = e.reconcileGap(ctx, t, s, sub) })
	item["events"], item["cursor"] = e.eventBatch(ctx, t, log, sub, pos, limit, scan)
	return item
}
func (e *Engine) reconcileGap(ctx context.Context, t v.Target, s *v.TargetState, sub v.Subscription) (M, string) {
	app, dig := ct.Must2(e.maintenanceApp(ctx, t))
	head, ap := M{"target": t, "missed": s.Feed.Floor - sub.Ack, "through": s.Feed.FloorID, "availableVersions": len(app.Versions) + len(s.Catalog), "catalogDigest": v.Digest([]any{dig, s.Catalog}), "recentRegistrations": s.Catalog[max(0, len(s.Catalog)-5):], "archivedIdentities": s.PinHistory.Count, "nextActions": []string{"artifact_list", "release_history", "app_inspect"}}, ct.Deref(s.Approval)
	put(head, s.Approval != nil, "approval", M{"status": approvalStatus(s.Approval, e.now()), "digest": ap.Digest, "deadline": ap.Deadline, "votes": ap.Votes})
	if as := s.Application; as != nil {
		head["application"] = as
		if id := as.LastRelease; id != "" {
			a := application{spec: app}
			ct.SetIf(&a.current, s.Run != nil, &releaseView{RunRef: v.RunRef{ID: ct.Deref(s.Run).ID, Target: ct.Deref(s.Run).Target}, State: ct.Deref(s.Run).State, Release: ct.Deref(s.Run).Release})
			h, herr := e.historyEntry(ctx, &a, id)
			fail(herr != nil, 409, "HISTORY_INCOMPLETE", "cannot reconcile the last release")
			head["lastRelease"] = M{"runId": id, "runState": h.State, "result": h.Release.Result, "version": h.Release.Candidate.Version}
		}
		putIf(head, s.Inspection != nil && as.Generation == s.Inspection.Generation, "inspection", M{"health": ct.Deref(s.Inspection).Health, "status": ct.Deref(s.Inspection).Status, "generation": ct.Deref(s.Inspection).Generation, "differences": ct.Deref(s.Inspection).Differences}, s.Readiness != nil && as.Generation == s.Readiness.Generation, "rollback", M{"ready": ct.Deref(s.Readiness).RollbackReady, "reason": ct.Deref(s.Readiness).RollbackReason})
	}
	ct.DoIf(s.Run != nil && !s.Run.Finished(), func() {
		head["activeRun"] = M{"runId": s.Run.ID, "runState": s.Run.State, "epoch": s.Run.Control.Epoch, "holder": s.Run.Control.Holder, "revision": s.Run.Revision, "blockingOperations": s.Run.Blockers(), "waiting": waitingSteps(s.Run)}
	})
	return head, v.Digest([]any{sub, head})
}
func (e *Engine) targetBatch(ctx context.Context, who string, t v.Target, name, after string, limit int, wait time.Duration) (out M, err error) {
	defer ct.Catch(&err)
	ct.Check(workflow.Target(t))
	limit = pageArgs(limit, 30, wait, name == "" || workflow.Name(name), "invalid subscription, page size or wait")
	ct.Check(e.pollWait(ctx, tMeta(t).id, wait, 2*time.Second, func(ctx context.Context, final bool) (bool, error) {
		out, err = e.eventPage(ctx, who, t, name, after, limit)
		return err == nil && (final || out["cursor"] != ""), err
	}))
	return out, nil
}
func (e *Engine) eventPage(ctx context.Context, who string, t v.Target, name, after string, limit int) (out M, err error) {
	defer ct.Catch(&err)
	_, s := e.targetRead(ctx, who, t, ct.Pick(name != "" || after == "", []string{"subscribe"}, nil)...)
	sub, ok := getSub(&s.Feed, who, name)
	fail(!ok, 404, "SUBSCRIPTION_NOT_FOUND", "subscription not found for this caller")
	return e.inboxItem(ctx, t, &s, sub, after, limit), nil
}
func (e *Engine) TargetInbox(ctx context.Context, who string, t v.Target, name, after string, limit int, wait time.Duration) (M, error) {
	item, err := e.targetBatch(ctx, who, t, name, after, limit, wait)
	return ct.Pick[M](err == nil, M{"items": []M{item}}, nil), err
}
func (e *Engine) Inbox(ctx context.Context, who, name, after string, limit int, wait time.Duration) (out M, err error) {
	defer ct.Catch(&err)
	limit = pageArgs(limit, 20, wait, (name == "" || workflow.Name(name)) && (after == "" || validTargetCursor(after)), "invalid inbox page size, wait, subscription or target cursor")
	return e.waitInbox(ctx, after, wait, func(ctx context.Context) (M, error) { return e.inboxPage(ctx, who, name, after, limit, "events") })
}
func (e *Engine) waitInbox(ctx context.Context, after string, wait time.Duration, read func(context.Context) (M, error)) (page M, err error) {
	return page, e.pollWait(ctx, inboxWatch, wait, 5*time.Second, func(ctx context.Context, final bool) (bool, error) {
		page, err = read(ctx)
		return err == nil && (final || after != "" || len(page["items"].([]M)) > 0), err
	})
}
func (e *Engine) inboxPage(ctx context.Context, who, name, after string, limit int, view string) (out M, err error) {
	defer ct.Catch(&err)
	pendingOnly, auth := view != "events", ct.Must(policy.Snapshot(ctx, e.Policy))
	type entry struct {
		key     string
		target  v.Target
		snap    *targetSnap
		pending []v.PendingWork
	}
	selected, next := walkPage(e, ctx, store.Targets, after, limit, func(x entry) string { return x.key }, func(row store.Record, p *orderedPage[entry]) {
		req(row.Name == watermark, nil)
		bad := errors.New("invalid inbox target")
		t := decSpecOK[v.Target](row, bad)
		ct.Ensure(tMeta(t).id == row.Name && workflow.Target(t) == nil, bad)
		key := applicationName(t)
		req(view != "actionable" && key <= after || !ct.Must(canTargetErr(ctx, auth, who, t, "read")) || !ct.Must(canTargetErr(ctx, auth, who, t, "subscribe")), nil)
		snap, pending := e.targetSnap(row, t), []v.PendingWork(nil)
		if pendingOnly {
			pending = ct.Pick(view == "actionable", func() []v.PendingWork { return e.actionable(ctx, auth, who, t, &snap.state) }, func() []v.PendingWork { return e.pendingWork(&snap.state) })()
			ct.DoIf(view == "actionable" && len(pending) > 0, func() { key = workKey(pending[0], t) })
			req(len(pending) == 0 || view == "actionable" && key <= after, nil)
		} else if sub, ok := getSub(&snap.state.Feed, who, name); !ok || sub.Ack >= snap.state.Feed.Sequence {
			return
		}
		p.add(entry{key, t, snap, pending})
	})
	items := make([]M, 0, len(selected))
	ct.Each(selected, func(x entry) {
		if pendingOnly {
			items = append(items, M{"target": x.target, "pending": x.pending})
			return
		}
		sub, _ := getSub(&x.snap.state.Feed, who, name)
		item := M{"target": x.target, "error": v.Err(409, "INBOX_INCOMPLETE", "inspect the target and its retained history before acknowledging")}
		_ = ct.Try(func() { item = e.inboxItem(ctx, x.target, &x.snap.state, sub, "", inboxBatch) })
		items = append(items, item)
	})
	return pageOut(M{}, items, next), nil
}
func sameSource(a, b v.ArtifactSource) bool {
	return a.Repository == b.Repository && a.TagPattern == b.TagPattern && a.Replicas == b.Replicas && a.ConfigMap == b.ConfigMap && maps.Equal(a.Config, b.Config)
}
func (a *application) attachCatalog(records []v.Registration) error {
	a.catalog = records
	if len(records) == 0 {
		return nil
	}
	return ct.Try(func() {
		tmpl, n := workflow.ArtifactTemplate{}, len(a.spec.Versions)+len(records)
		ct.DoIf(a.spec.ArtifactSource != nil, func() { tmpl = ct.Must(workflow.Template(a.spec.ArtifactSource)) })
		seen, configs, added := make(map[string]string, n), make(map[string]bool, n), 0
		ct.Each(a.spec.Versions, func(x v.Artifact) {
			do(func() { seen[x.Version] = vArtifactDigest(x) }, func() { mark(configs, x.ConfigMap) })
		})
		ct.Each(records, func(item v.Registration) {
			if id, ok := seen[item.Version]; ok {
				failAny(id == "", 422, "INVALID_PLAN", fmt.Sprintf("invalid or duplicate artifact %q", item.Version), id != item.ArtifactDigest, 409, "ARTIFACT_CONFLICT", fmt.Sprintf("version %s has conflicting definitions", item.Version))
			} else if a.spec.ArtifactSource != nil {
				if art, eerr := tmpl.Expand(item.Version, item.Digest); eerr == nil && vArtifactDigest(art) == item.ArtifactDigest {
					inv(art.ConfigMap != "" && configs[art.ConfigMap], "use a distinct immutable ConfigMap per version")
					seen[art.Version], a.spec.Versions, added = "", append(a.spec.Versions, art), added+1
					mark(configs, art.ConfigMap)
				}
			}
		})
		retIf(a.digest == "", func() { ct.Check(workflow.Application(a.spec)) })
		inv(len(a.spec.Versions) > 2*workflow.MaxVersions, "supply authorized versions or an artifact source within the catalog limits")
		ct.Each(a.spec.Versions[len(a.spec.Versions)-added:], func(art v.Artifact) {
			failAny(art.Replicas < a.spec.MinReady, 422, "INVALID_PLAN", fmt.Sprintf("invalid or duplicate artifact %q", art.Version), (art.ConfigMap != "") != (a.spec.Versions[0].ConfigMap != ""), 422, "INVALID_PLAN", "use versioned configuration for all artifacts or for none")
		})
	})
}
func (e *Engine) pinRegistrar(ctx context.Context, t v.Target, app v.Application, state *v.TargetState, now time.Time) (*pinIndex, func(version, image, origin, run string) bool) {
	tmpl, ix := ct.Must(workflow.Template(app.ArtifactSource)), e.pinIndex(ctx, t, state.PinHistory)
	ix.validate(app)
	cfg, ver := make(map[string]string, len(ix.configs)+len(app.Versions)+len(state.Catalog)+8), make(map[string][2]string, len(app.Versions)+len(state.Catalog)+8)
	maps.Copy(cfg, ix.configs)
	ct.Each(app.Versions, func(x v.Artifact) {
		do(func() { ver[x.Version] = [2]string{vArtifactDigest(x)} }, func() { setStr(cfg, x.ConfigMap, x.Version) })
	})
	ct.Each(state.Catalog, func(x v.Registration) {
		do(func() { ver[x.Version] = [2]string{x.ArtifactDigest, x.Digest} }, func() { setStr(cfg, x.ConfigMap, x.Version) })
	})
	return ix, func(version, image, origin, run string) bool {
		fail(state.Application != nil && state.Application.Mode != "active", 409, "APP_INACTIVE", "registration is disabled while the application is inactive")
		digest, ok := strings.CutPrefix(image, app.ArtifactSource.Repository+"@")
		fail(!ok, 422, "ARTIFACT_REJECTED", "image must be pinned to the configured repository")
		art := ct.Must(tmpl.Expand(version, digest))
		id := vArtifactDigest(art)
		if old, exists := ix.pins[version]; exists {
			fail(old.ArtifactDigest != id || old.Digest != digest, 409, "ARTIFACT_CONFLICT", "version %s differs from its archived pin", version)
			if origin == "registry" {
				return false
			}
		}
		fail(art.ConfigMap != "" && cfg[art.ConfigMap] != "" && cfg[art.ConfigMap] != version, 409, "ARTIFACT_CONFLICT", "ConfigMap is already assigned to %s", cfg[art.ConfigMap])
		if old, exists := ver[version]; exists {
			fail(old[0] != id || old[1] != "" && old[1] != digest, 409, "ARTIFACT_CONFLICT", "version %s is already pinned to another artifact", version)
			return false
		}
		state.Catalog, ver[version] = append(state.Catalog, v.Registration{Version: version, ConfigMap: art.ConfigMap, Digest: digest, Origin: origin, At: now, RunID: run, ArtifactDigest: id}), [2]string{id, digest}
		setStr(cfg, art.ConfigMap, version)
		return true
	}
}
func (e *Engine) SyncArtifacts(ctx context.Context, t v.Target, src v.ArtifactSource, pins map[string]string) (added, rejected int, err error) {
	if len(pins) == 0 {
		return 0, 0, nil
	}
	if chk, ok := e.registryChecks.get(t); ok && sameSource(chk.src, src) && maps.Equal(chk.pins, pins) {
		ent, aerr := e.appSpecEnt(ctx, t)
		if aerr != nil {
			return 0, 0, aerr
		}
		rec, gerr := e.DB.Get(ctx, store.Targets, ent.meta.id)
		if gerr == nil && chk.rev == (catRev{ent.digest, rec.UID, rec.Version}) {
			return 0, 0, ctx.Err()
		}
		if gerr != nil && !errors.Is(gerr, store.NotFound) {
			return 0, 0, gerr
		}
		e.registryChecks.del(t)
	}
	defer ct.Catch(&err)
	defer e.unlockTarget(e.lockTarget(t))
	ct.Check(ctx.Err())
	app, appDigest := ct.Must2(e.appSpec(ctx, t))
	fail(app.ArtifactSource == nil || !sameSource(*app.ArtifactSource, src), 409, "SOURCE_CHANGED", "registry configuration changed")
	rec, state := ct.Must2(e.target(ctx, t, true))
	fail(state.Pending != nil || len(state.AdoptionClaims) > 0, 409, "COMMAND_PENDING", "wait for command projection")
	first, prior := len(state.Catalog), state.Feed.Sequence
	ix, reg := e.pinRegistrar(ctx, t, app, &state, e.now())
	ct.Each(slices.Sorted(maps.Keys(pins)), func(tag string) {
		ok := false
		ifElse(ct.Try(func() { ok = reg(tag, src.Repository+"@"+pins[tag], "registry", "") }) != nil, func() { rejected++ }, func() { added += ct.Pick(ok, 1, 0) })
	})
	retIf(added == 0, func() {
		if rev := (catRev{appDigest, rec.UID, rec.Version}); rejected == 0 && rev[0] != "" && rev[1] != "" && rev[2] != "" && (state.Run == nil || state.Run.EndedAt != nil) {
			cp := src
			cp.Config = maps.Clone(src.Config)
			e.registryChecks.put(t, registryCheck{rev, cp, maps.Clone(pins)})
		}
	})
	e.catalogChanges(ctx, app, appDigest, &state, ix, first)
	fail(v.Size(state) > maxState-(8<<10), 422, "STATE_LIMIT", "not enough room for artifact pins")
	e.checkCapacity(ctx, state)
	ct.Must(e.updateTarget(ctx, rec, state, prior))
	return added, rejected, nil
}
func (e *Engine) Source(ctx context.Context, t v.Target) (*v.ArtifactSource, error) {
	app, _, err := e.appSpec(ctx, t)
	return app.ArtifactSource, err
}
func (e *Engine) Artifacts(ctx context.Context, who string, t v.Target, after string, limit int) (out M, err error) {
	meta := tMeta(t)
	if meta.err != nil {
		return nil, meta.err
	}
	if _, err = e.readAccess(ctx, who, t); err != nil {
		return nil, err
	}
	ent, aerr := e.appSpecEnt(ctx, t)
	if errors.Is(aerr, store.NotFound) {
		return nil, v.Err(404, "APP_NOT_FOUND", "no application is registered for %s", t)
	}
	if aerr != nil {
		return nil, aerr
	}
	rec, terr := e.DB.Get(ctx, store.Targets, meta.id)
	hasTarget := terr == nil
	if terr != nil && !errors.Is(terr, store.NotFound) {
		return nil, terr
	}
	rev, list, hit := ct.Pick(hasTarget, catRev{ent.digest, rec.UID, rec.Version}, catRev{}), artifactListing{}, false
	if rev[0] != "" && rev[1] != "" && rev[2] != "" {
		if cached, ok := e.artifactPages.get(rev); ok {
			if string(rec.Spec) != meta.specJSON {
				var actual v.Target
				if rec.Decode(&actual, nil) != nil || actual != t {
					return nil, errTargetMismatch
				}
			}
			list, hit = cached, true
		}
	}
	if !hit {
		if err = ct.Try(func() {
			a := application{spec: ent.spec, digest: ent.digest, ent: ent, state: v.ApplicationState{Mode: "active"}}
			ct.DoIf(hasTarget, func() { e.applyTargetRec(ctx, &a, rec) })
			ct.Check(a.attachCatalog(a.catalog))
			byName, rows := make(map[string]v.Registration, len(a.catalog)), make([]artifactRow, 0, len(a.spec.Versions))
			ct.Each(a.catalog, func(item v.Registration) { byName[item.Version] = item })
			inactive := len(byName)
			ct.Each(a.spec.Versions, func(art v.Artifact) {
				m := M{"version": art.Version, "image": art.Image, "replicas": art.Replicas, "origin": "declaration"}
				if item, ok := byName[art.Version]; ok {
					inactive, m["artifactDigest"] = inactive-1, item.ArtifactDigest
					ct.DoIf(item.Origin != "", func() { m["origin"], m["registeredAt"] = item.Origin, item.At }, func() { putStr(m, "runId", item.RunID) })
				} else {
					m["artifactDigest"] = vArtifactDigest(art)
				}
				rows = append(rows, artifactRow{art.Version, art.Version, m})
			})
			slices.SortFunc(rows, func(l, r artifactRow) int { return strings.Compare(l.version, r.version) })
			list = artifactListing{inactive, inactive, len(rows), rows}
			ct.DoIf(rev[0] != "" && rev[1] != "" && rev[2] != "", func() { e.artifactPages.put(rev, list) })
		}); err != nil {
			return nil, err
		}
	}
	if limit = cmp.Or(limit, 30); (after != "" && !workflow.Version(after)) || limit < 1 || limit > ct.MaxPageSize {
		return nil, v.Err(400, "INVALID_PAGE", "invalid artifact cursor or page size")
	}
	out = make(M, 6)
	out["target"], out["inactivePins"], out["total"] = meta.val, list.inactiveAny, list.totalAny
	if e.Registry != nil {
		if status, ok := e.Registry.Status(t); ok {
			out["sync"] = status
		}
	}
	start := 0
	if after != "" {
		start = sort.Search(len(list.rows), func(i int) bool { return list.rows[i].version > after })
	}
	slice := list.rows[start:min(start+limit, len(list.rows))]
	items := make([]M, len(slice))
	for i := range slice {
		items[i] = maps.Clone(slice[i].tmpl)
	}
	out["items"] = items
	if start+len(slice) < len(list.rows) {
		out["next"] = slice[len(slice)-1].verAny
	}
	return out, nil
}

func (e *Engine) pinIndex(ctx context.Context, t v.Target, h v.PinHistory) *pinIndex {
	add := func(ix *pinIndex, list []v.Registration) {
		ct.Each(list, func(r v.Registration) {
			_, dup := ix.pins[r.Version]
			reqAny(dup || !workflow.Version(r.Version) || !workflow.SHA256Digest(r.Digest) || !ct.IsHex64(r.ArtifactDigest), errors.New("invalid archived artifact identity"), r.ConfigMap != "" && ix.configs[r.ConfigMap] != "", errors.New("duplicate archived config identity"))
			setStr(ix.configs, r.ConfigMap, r.Version)
			ix.pins[r.Version] = r
		})
	}
	ix := &pinIndex{map[string]v.Registration{}, map[string]string{}, map[string]bool{}}
	if h.Head != "" {
		pk := [2]string{tMeta(t).id, h.Head}
		prefix, ok := e.pinPrefixes.get(pk)
		if !ok {
			prefix = &pinIndex{map[string]v.Registration{}, map[string]string{}, map[string]bool{}}
			for key := h.Head; key != ""; {
				ct.Ensure(!prefix.pages[key] && len(prefix.pins)+pageEntries <= h.Count, errors.New("inconsistent pin ledger"))
				prefix.pages[key] = true
				pg, hit := e.pinBlocks.get(key)
				ct.DoIf(!hit, func() { pg = ct.Must(e.page(ctx, t, "pins", key)) }, func() { e.pinBlocks.put(key, pg) })
				ct.Ensure(pg.Target == t && len(pg.Pins) == pageEntries, errors.New("inconsistent pin page"))
				add(prefix, pg.Pins)
				key = pg.Previous
			}
			e.pinPrefixes.put(pk, prefix)
		}
		ix.pins, ix.configs, ix.pages = maps.Clone(prefix.pins), maps.Clone(prefix.configs), maps.Clone(prefix.pages)
	}
	add(ix, h.Tail)
	ct.Ensure(len(ix.pins) == h.Count, errors.New("incomplete pin ledger"))
	return ix
}
func (ix *pinIndex) validate(app v.Application) {
	ct.Each(app.Versions, func(a v.Artifact) {
		x, ok := ix.pins[a.Version]
		failAny(ok && x.ArtifactDigest != vArtifactDigest(a), 409, "ARTIFACT_CONFLICT", fmt.Sprintf("version %s differs from its archived pin", a.Version), ix.configs[a.ConfigMap] != "" && ix.configs[a.ConfigMap] != a.Version, 409, "ARTIFACT_CONFLICT", fmt.Sprintf("configuration belongs to archived version %s", ix.configs[a.ConfigMap]))
	})
}
func (e *Engine) refs(ctx context.Context, t v.Target, s *v.TargetState) refSet {
	p, seen := refSet{map[string]bool{}, map[string]bool{}, map[string]bool{}}, map[string]bool{"": true}
	addVer := func(x *v.VersionRef) {
		ct.DoIf(x != nil, func() { p.versions[x.Version] = true }, func() { mark(p.runs, x.RunID) }, func() { mark(p.configs, x.ConfigMap) })
	}
	addRun := func(r *v.Run) {
		ct.DoIf(r != nil, func() { p.runs[r.ID] = true }, func() {
			ct.DoIf(r.Release != nil, func() { addVer(&r.Release.Candidate) }, func() { addVer(r.Release.Stable) })
		}, func() { ct.DoIf(r.Restore != nil, func() { mark(p.runs, r.Restore.SourceRunID) }) })
	}
	load := func(id string) {
		ct.DoIf(!seen[id], func() { seen[id] = true }, func() {
			ifElse(s.Run != nil && s.Run.ID == id, func() { addRun(s.Run) }, func() { addRun(ct.Must(e.archivedRun(ctx, t, id))) })
		})
	}
	ct.DoIf(s.Approval != nil && ct.OneOf(s.Approval.Status, "Pending", "Approved") && e.now().Before(s.Approval.Deadline), func() { p.runs[s.Approval.ID] = true }, func() { mark(p.versions, s.Approval.ReleaseVersion) })
	ct.DoIf(s.Run != nil, func() { p.runs[s.Run.ID] = true }, func() {
		ct.DoIf(!s.Run.Finished() || s.Run.Control.Mode == v.Draining || len(s.Run.Blockers()) != 0, func() { addRun(s.Run) })
	})
	ct.DoIf(s.Pending != nil, func() { addRun(s.Pending.CatalogRun) })
	ct.DoIf(s.Application != nil, func() { mark(p.runs, s.Application.LastRelease) }, func() { load(s.Application.RecoveryRun) }, func() {
		ct.Each([]*v.VersionRef{s.Application.Stable, s.Application.Previous}, func(x *v.VersionRef) { ct.DoIf(x != nil, func() { addVer(x) }, func() { load(x.RunID) }) })
	})
	return p
}
func (e *Engine) trimReferenced(ctx context.Context, app v.Application, state *v.TargetState, ix *pinIndex, protected refSet) bool {
	p, tmpl := workflow.EffectiveRetention(app.Retention), workflow.ArtifactTemplate{}
	ct.DoIf(app.ArtifactSource != nil, func() { tmpl = ct.Must(workflow.Template(app.ArtifactSource)) })
	budget, now := p.KeepVersions, e.now()
	ct.Each(state.Catalog, func(item v.Registration) { budget -= ct.Pick(protected.versions[item.Version], 1, 0) })
	budget, keep := max(1, budget), make([]v.Registration, 0, min(len(state.Catalog), p.KeepVersions+8))
	for i := len(state.Catalog) - 1; i >= 0; i-- {
		item, ok := state.Catalog[i], protected.versions[state.Catalog[i].Version]
		if !ok && (p.VersionDays == 0 || item.At.AddDate(0, 0, p.VersionDays).After(now)) && budget > 0 {
			a, eerr := tmpl.Expand(item.Version, item.Digest)
			ok = eerr == nil && vArtifactDigest(a) == item.ArtifactDigest
			budget -= ct.Pick(ok, 1, 0)
		}
		if ok {
			keep = append(keep, item)
		} else if old, seen := ix.pins[item.Version]; seen {
			ct.Ensure(old.ArtifactDigest == item.ArtifactDigest && old.Digest == item.Digest, errors.New("archived version mismatch"))
		} else {
			h := &state.PinHistory
			ix.pins[item.Version], h.Tail, h.Count = item, append(h.Tail, item), h.Count+1
			if len(h.Tail) == pageEntries {
				head := e.seal(ctx, "", v.Archive{Kind: "pins", Target: app.Target, Pins: h.Tail, Previous: h.Head}).Name
				ix.pages[head], h.Head, h.Tail = true, head, nil
			}
		}
	}
	fail(len(keep) > workflow.MaxVersions, 409, "CATALOG_FULL", "all slots needed by protected versions")
	slices.Reverse(keep)
	warning := len(keep)*100 >= p.KeepVersions*p.WarnPercent || len(app.Versions)*100 >= workflow.MaxVersions*p.WarnPercent
	changed := len(keep) != len(state.Catalog) || state.CapacityWarning != warning
	e.emitIf(warning && !state.CapacityWarning, ctx, app.Target, &state.Feed, v.DeliveryEvent{Type: "application.capacity_warning", Status: "ArtifactCatalog"})
	state.Catalog, state.CapacityWarning = keep, warning
	return changed
}
func (e *Engine) catalogChanges(ctx context.Context, app v.Application, digest string, s *v.TargetState, ix *pinIndex, first int) {
	ct.Each(s.Catalog[first:], func(x v.Registration) {
		ct.Check(e.emit(ctx, app.Target, &s.Feed, v.DeliveryEvent{Type: "artifact.registered", At: x.At, RunID: x.RunID, Version: x.Version, Digest: x.Digest, Status: x.Origin}))
	})
	protected, pending := e.refs(ctx, app.Target, s), []string(nil)
	e.withMu(func() { pending = slices.Collect(maps.Keys(e.pending)) })
	ct.Each(pending, func(name string) {
		if row, gerr := e.DB.Get(ctx, store.Requests, name); noNF(gerr) {
			if reqRow := decSpec[v.Request](row); reqRow.Target == app.Target {
				protected.runs[reqRow.RunID] = true
				mark(protected.versions, ct.Pick(reqRow.Command.Kind != "register", reqRow.Command.Input.ReleaseVersion, ""))
			}
		}
	})
	e.trimReferenced(ctx, app, s, ix, protected)
	ct.Check((&application{spec: app, digest: digest}).attachCatalog(s.Catalog))
}

func (c configConsumers) reserve(t v.Target, name string) {
	ct.DoIf(name != "", func() {
		k := t.Namespace + "/" + name
		old, ok := c[k]
		c[k] = ct.Pick(ok && old != t, v.Target{}, t)
	})
}
func runResources(r *v.Run) []v.Resource {
	used := map[v.Resource]bool{}
	cfg := func(name string) { ct.PutIf(used, name != "", v.Resource{Kind: "ConfigMap", Name: name}, true) }
	ct.DoIf(r.Release != nil, func() { cfg(r.Release.Candidate.ConfigMap) }, func() { cfg(ct.Deref(r.Release.Stable).ConfigMap) })
	ct.Each(r.Plan.Steps, func(s v.Step) {
		do(func() { cfg(s.Action.ConfigMap) }, func() { ct.PutIf(used, s.Action.Resource().Kind != "", s.Action.Resource(), true) })
	})
	ct.EachPtr(r.Steps, func(st *v.Attempt) {
		if ch := st.Change; ch != nil {
			used[ch.Resource] = true
			ct.Each([]v.Patch{ch.Before, ch.After}, func(f v.Patch) {
				ct.Each(ct.As[[]any](f["envFrom"]), func(x any) { cfg(ct.As[string](ct.As[M](ct.As[M](x)["configMapRef"])["name"])) })
			})
		}
	})
	return slices.Collect(maps.Keys(used))
}
func (e *Engine) Compact(ctx context.Context) (result error) {
	started := time.Now()
	defer func() { e.Telemetry.Sweep(ctx, started, result == nil) }()
	defer ct.Catch(&result)
	targets, revisions, owners, configUsers, first := map[v.Target]*targetInventory{}, map[string][]store.Record{}, map[string]bool{}, configConsumers{}, error(nil)
	targetOf := func(t v.Target) *targetInventory {
		ct.DoIf(targets[t] == nil, func() {
			targets[t] = &targetInventory{runs: map[string]historyItem{}, summaries: map[string]historyItem{}, requests: map[string]bool{}, notices: map[string]store.Record{}, parents: map[string]string{}}
		})
		return targets[t]
	}
	reserveRes := func(t v.Target, res []v.Resource) {
		ct.Each(res, func(r v.Resource) { ct.Call2(r.Kind == "ConfigMap", configUsers.reserve, t, r.Name) })
	}
	for _, kind := range []string{store.Applications, store.Revisions, store.Archives, store.Targets, store.Requests, store.Runs, store.Notices, store.Bindings, store.NotificationDeliveries} {
		werr := e.walk(ctx, kind, func(row store.Record) {
			bad := fmt.Errorf("cannot validate %s %s for retention", kind, row.Name)
			switch kind {
			case store.Applications:
				app := decSpecOK[v.Application](row, bad)
				ct.Ensure(applicationName(app.Target) == row.Name, bad)
				ct.Each(app.Versions, func(item v.Artifact) { configUsers.reserve(app.Target, item.ConfigMap) })
			case store.Revisions:
				rev := decSpecOK[v.Revision](row, bad)
				ct.Ensure(v.RevisionName(rev.RunID, rev.Number, v.Digest(rev)) == row.Name, bad)
				revisions[rev.RunID] = append(revisions[rev.RunID], metaRec(row))
			case store.Archives:
				a := decSpecOK[v.Archive](row, bad)
				x := targetOf(a.Target)
				retIf(ct.OneOf(a.Kind, "pins", "events", "dead"), func() { ct.Ensure(pageName(a) == row.Name, bad) }, func() { x.pages = append(x.pages, metaRec(row)) })
				ct.Ensure(a.Kind == "run" && a.Run != nil && summaryName(a.Run.ID) == row.Name && !a.Run.Ended.IsZero() && ct.IsHex64(a.Run.Digest), bad)
				ct.PutIf(x.parents, a.Run.Release != nil, a.Run.ID, ct.Deref(a.Run.Release).Parent)
				x.summaries[a.Run.ID] = historyItem{row: metaRec(row), ended: a.Run.Ended}
			case store.Targets:
				req(row.Name == watermark, nil)
				t, s := decOK[v.Target, v.TargetState](row, bad)
				ct.Ensure(tMeta(t).id == row.Name, bad)
				ct.DoIf(s.Run != nil, func() { owners[s.Run.ID] = true }, func() { reserveRes(t, runResources(s.Run)) })
				ct.DoIf(s.Application != nil, func() { configUsers.reserve(t, ct.Deref(s.Application.Stable).ConfigMap) }, func() { configUsers.reserve(t, ct.Deref(s.Application.Previous).ConfigMap) })
				ct.Each(s.Catalog, func(pin v.Registration) { configUsers.reserve(t, pin.ConfigMap) })
				targetOf(t).snapshot = metaRec(row)
			case store.Requests:
				reqRow, status := decOK[v.Request, v.RequestState](row, bad)
				req(status.State == "Rejected", nil)
				x, a := targetOf(reqRow.Target), reqRow.Command.Input.Action
				x.requests[reqRow.RunID], owners[reqRow.RunID], x.pending = true, true, x.pending || status.State != "Applied"
				ct.DoIf(status.State != "Applied" && a != nil, func() { configUsers.reserve(reqRow.Target, a.ConfigMap) }, func() {
					configUsers.reserve(reqRow.Target, ct.Pick(a.Resource().Kind == "ConfigMap", a.Resource().Name, ""))
				}, func() { mark(x.requests, a.SourceRunID) })
			case store.Runs:
				ref, run := decOK[v.RunRef, v.Run](row, bad)
				ct.Ensure(ref.ID == row.Name && (run.ID == "" || run.ID == ref.ID && run.Target == ref.Target && run.Subject == ref.Subject), bad)
				x, item := targetOf(ref.Target), historyItem{row: metaRec(row), held: true, resources: runResources(&run)}
				owners[ref.ID] = true
				ct.SetIf2(&item.ended, &item.held, run.EndedAt != nil, ct.Deref(run.EndedAt), run.Control.Mode == v.Draining || len(run.Blockers()) > 0 || run.Restore != nil && run.Restore.State == v.Running)
				ct.DoIf(run.Release != nil, func() { x.parents[ref.ID] = run.Release.Parent }, func() { item.incident = run.Release.Incident != nil && run.Release.Candidate.RunID == ref.ID })
				ct.PutIf(x.requests, item.held && run.Restore != nil, ct.Deref(run.Restore).SourceRunID, true)
				reserveRes(ref.Target, item.resources)
				x.runs[ref.ID] = item
			case store.Notices:
				n, s := decOK[notification.Notice, notification.Status](row, bad)
				ct.Ensure(n.RunID == row.Name, bad)
				ifElse(s.Phase == "Delivered" && s.Event.Delivered != nil, func() { targetOf(n.Target).notices[n.RunID] = metaRec(row) }, func() { targetOf(n.Target).requests[n.RunID] = true })
			case store.Bindings:
				spec, st := decOK[v.Binding, v.BindingState](row, bad)
				ct.Ensure(spec.Resource.BindingName(spec.Target.Namespace) == row.Name, bad)
				targetOf(spec.Target).bindings = append(targetOf(spec.Target).bindings, bindingItem{row, spec, st})
			case store.NotificationDeliveries:
				spec := decSpecOK[v.NotificationDeliverySpec](row, bad)
				ct.Ensure(v.NotificationDeliveryName(spec.Target, spec.Policy, spec.Destination) == row.Name, bad)
				targetOf(spec.Target).deliveries = append(targetOf(spec.Target).deliveries, metaRec(row))
			}
		})
		ct.DoIf(werr != nil && !(kind == store.NotificationDeliveries && errors.Is(werr, store.NotFound)), func() { ct.Check(werr) })
	}
	for t, x := range targets {
		ct.Check(ctx.Err())
		if err := ct.Try(func() {
			req(x.snapshot.Name == "" || x.pending, nil)
			snapshot, rec, state := x.snapshot, store.Record{}, v.TargetState{}
			rec, state = ct.Must2(e.target(ctx, t, false))
			ct.Ensure(sameRecord(rec, snapshot) && state.Pending == nil && len(state.AdoptionClaims) == 0, errRescan)
			app, digest := ct.Must2(e.maintenanceApp(ctx, t))
			ct.Ensure(digest != "" || state.Application == nil && len(state.Catalog) == 0, errRescan)
			pol, protected, used, ix := workflow.EffectiveRetention(app.Retention), e.refs(ctx, t, &state), map[v.Resource]bool{}, e.pinIndex(ctx, t, state.PinHistory)
			maps.Copy(protected.runs, x.requests)
			ix.validate(app)
			mutate := func(fns ...func()) {
				defer e.unlockTarget(e.lockTarget(t))
				ct.Check(e.stillLeader(ctx))
				ct.Ensure(sameRecord(ct.Must(e.DB.Get(ctx, store.Targets, snapshot.Name)), snapshot), errRescan)
				_, dig := ct.Must2(e.maintenanceApp(ctx, app.Target))
				ct.Ensure(dig == digest, errRescan)
				var pending []string
				e.withMu(func() { pending = slices.Collect(maps.Keys(e.pending)) })
				ct.Each(pending, func(name string) {
					row, gerr := e.DB.Get(ctx, store.Requests, name)
					ct.Ensure(gerr == nil && decSpecOK[v.Request](row, errRescan).Target != app.Target, errRescan)
				})
				do(fns...)
			}
			rm, now, expire, floor := func(kind string, row store.Record) { mutate(func() { e.rm(ctx, kind, row) }) }, e.now(), map[string]bool{}, state.HistoryFloor
			keepRun := func(id string) bool { return x.runs[id].row.Name != "" || protected.runs[id] }
			ct.EachMap(x.summaries, func(id string, h historyItem) {
				ct.PutIf(expire, !keepRun(id) && !h.ended.AddDate(0, 0, pol.ArchiveDays).After(now), id, true)
			})
			if state.Application != nil && len(expire) > 0 {
				for seen, id := map[string]bool{}, state.Application.LastRelease; id != "" && id != floor; {
					if expire[id] {
						floor = id
						break
					}
					parent, ok := x.parents[id]
					ct.Ensure(ok && !seen[id], errors.New("incomplete or cyclic release history"))
					seen[id], id = true, parent
				}
			}
			// Evict expired dead-letter pages on NotificationDelivery CRDs, register live dead pages into ix.pages,
			// and prune empty retired NotificationDelivery CRDs & retired PolicyPins.
			activePolicyKeys, liveDeliveryKeys := map[string]bool{}, map[string]bool{}
			if len(x.deliveries) > 0 || len(state.Feed.PolicyPins) > 0 {
				res := e.loadNotificationRouter(ctx).Resolve(t, app.Labels, digest != "" || state.Application != nil)
				for _, m := range res.Matches {
					activePolicyKeys[m.Key] = true
				}
			}
			for _, ndMeta := range x.deliveries {
				func() {
					mu := e.lockDelivery(ndMeta.Name)
					defer e.unlockDelivery(mu)
					ndRow, gerr := e.DB.Get(ctx, store.NotificationDeliveries, ndMeta.Name)
					if errors.Is(gerr, store.NotFound) {
						return
					}
					ct.Check(gerr)
					spec, nd := dec[v.NotificationDeliverySpec, v.NotificationDeliveryStatus](ndRow)
					key := spec.Policy + "/" + spec.Destination
					ndChanged := false
					for lane := range laneCount {
						if q := lane.policyState(&nd); q.Replay == nil || q.Replay.Done {
							var dropPages, dropItems int64
							for i := range q.Pages {
								items := e.deadPage(ctx, t, q, i)
								if slices.ContainsFunc(items, func(d v.DeadLetter) bool { return d.FailedAt.AddDate(0, 0, pol.ArchiveDays).After(now) }) {
									break
								}
								dropPages, dropItems = dropPages+1, dropItems+int64(len(items))
							}
							if dropPages > 0 {
								q.Pages, q.DeadCount, ndChanged = q.Pages[dropPages:], q.DeadCount-dropItems, true
							}
						}
					}
					if ndChanged {
						nd.UpdatedAt = now
						ndRow = ct.Must(e.DB.Update(ctx, store.NotificationDeliveries, ndRow, nd))
						e.trackPolicyDelivery(ndRow.Name, &nd)
					}
					retiredEmpty := !activePolicyKeys[key] && nd.Standard.Pending == 0 && nd.Incidents.Pending == 0 && nd.Standard.DeadCount == 0 && nd.Incidents.DeadCount == 0 && min(nd.Standard.Delivery.Ack, nd.Incidents.Delivery.Ack) >= state.Feed.Sequence
					if retiredEmpty {
						e.rm(ctx, store.NotificationDeliveries, ndRow)
						e.Telemetry.PolicyEventBacklog(ndRow.Name, 0, 0, time.Time{})
						e.Telemetry.PolicyEventBacklog(ndRow.Name+"/incident", 0, 0, time.Time{})
						return
					}
					liveDeliveryKeys[key] = true
					for lane := range laneCount {
						ct.Each(lane.policyState(&nd).Pages, func(k v.DeadPage) { ix.pages[k.Name] = true })
					}
				}()
			}
			pinsPruned := slices.ContainsFunc(state.Feed.PolicyPins, func(p v.PolicyDeliveryPin) bool {
				return !activePolicyKeys[p.Key] && !liveDeliveryKeys[p.Key] && p.Pending == 0 && p.Ack >= state.Feed.Sequence
			})
			pinsLagValve := len(state.Feed.PolicyPins) > 0 && v.Size(state) > maxState-(96<<10) && slices.ContainsFunc(state.Feed.PolicyPins, func(p v.PolicyDeliveryPin) bool {
				return state.Feed.Sequence-p.Ack > vMaxPolicyPinLag
			})
			// BUG-22 (STAB-06): evict dead-letter pages older than ArchiveDays when no replay is active.
			drop, deadEvicted := [laneCount][2]int64{}, false
			for lane := range laneCount {
				if q := lane.state(&state.Feed); q.Replay == nil || q.Replay.Done {
					for i := range q.Pages {
						items := e.deadPage(ctx, t, q, i)
						if slices.ContainsFunc(items, func(d v.DeadLetter) bool { return d.FailedAt.AddDate(0, 0, pol.ArchiveDays).After(now) }) {
							break
						}
						drop[lane][0], drop[lane][1], deadEvicted = drop[lane][0]+1, drop[lane][1]+int64(len(items)), true
					}
				}
			}
			ct.DoIf(digest != "" && (len(state.Catalog) > 0 || state.CapacityWarning != (len(app.Versions)*100 >= workflow.MaxVersions*pol.WarnPercent)) || floor != state.HistoryFloor || deadEvicted || pinsPruned || pinsLagValve, func() {
				mutate(func() {
					prior, changed := state.Feed.Sequence, false
					ct.DoIf(digest != "", func() { changed = e.trimReferenced(ctx, app, &state, ix, protected) })
					for lane := range laneCount {
						if drop[lane][0] > 0 {
							q := lane.state(&state.Feed)
							q.Pages, q.DeadCount, changed = q.Pages[drop[lane][0]:], q.DeadCount-drop[lane][1], true
						}
					}
					if pinsPruned {
						beforeN := len(state.Feed.PolicyPins)
						state.Feed.PolicyPins = slices.DeleteFunc(state.Feed.PolicyPins, func(p v.PolicyDeliveryPin) bool {
							return !activePolicyKeys[p.Key] && !liveDeliveryKeys[p.Key] && p.Pending == 0 && p.Ack >= state.Feed.Sequence
						})
						if len(state.Feed.PolicyPins) != beforeN {
							trimEvents(&state.Feed)
							changed = true
						}
					}
					if pinsLagValve && relievePolicyPinLag(&state.Feed) {
						e.emitIf(!state.CapacityWarning, ctx, t, &state.Feed, v.DeliveryEvent{Type: "application.capacity_warning", Status: "NotificationLag"})
						state.CapacityWarning, changed = true, true
					}
					ct.DoIf(changed || floor != state.HistoryFloor, func() { state.HistoryFloor = floor }, func() { snapshot = ct.Must(e.updateTarget(ctx, rec, state, prior)) })
				})
			})
			ct.Each(state.Feed.Pages, func(k v.EventPage) { ix.pages[k.Name] = true })
			for lane := range laneCount {
				ct.Each(lane.state(&state.Feed).Pages, func(k v.DeadPage) { ix.pages[k.Name] = true })
			}
			ct.Each(x.pages, func(pg store.Record) { ct.DoIf(!ix.pages[pg.Name], func() { rm(store.Archives, pg) }) })
			for i, id := range slices.SortedFunc(maps.Keys(x.runs), func(a, b string) int { return cmp.Or(x.runs[b].ended.Compare(x.runs[a].ended), strings.Compare(b, a)) }) {
				item := x.runs[id]
				if i < pol.KeepRuns || protected.runs[id] || item.held || item.ended.IsZero() || item.ended.AddDate(0, 0, pol.HistoryDays).After(now) || item.incident && x.notices[id].Name == "" {
					ct.Each(item.resources, func(res v.Resource) { used[res] = true })
					continue
				}
				row := ct.Must(e.DB.Get(ctx, store.Runs, id))
				ct.Ensure(sameRecord(row, item.row), errRescan)
				r := decStat[v.Run](row)
				ct.Ensure(r.Finished() && r.ID == id && r.Target == app.Target && len(r.Blockers()) == 0 && r.Control.Mode != v.Draining, errRescan)
				sum := v.RunSummary{ID: r.ID, ExternalTaskID: r.ExternalTaskID, Subject: r.Subject, Kind: ct.Pick(r.Repair != nil, "repair", ct.Pick(r.Restore != nil, "rollback", ct.Pick(r.Release != nil, "release", ct.Pick(r.Revision == 0 && len(r.History) > 0, func() string { return r.History[len(r.History)-1].Event }, func() string { return "workflow" })()))), State: r.State, Created: r.Created, Ended: *r.EndedAt, Digest: v.Digest(&r), Revision: r.Revision, Revisions: r.Revisions, Release: ptr(r.Release), Restore: slimRestore(r.Restore)}
				ct.DoIf(sum.Release != nil, func() { sum.Release.Protection = nil })
				ct.Each(runResources(&r), func(res v.Resource) { ct.AddIf(&sum.Configs, res.Kind == "ConfigMap", res.Name) })
				slices.Sort(sum.Configs)
				archived := e.seal(ctx, summaryName(id), v.Archive{Kind: "run", Target: r.Target, Run: &sum})
				mutate(func() {
					ct.Ensure(sameRecord(ct.Must(e.DB.Get(ctx, store.Archives, archived.Name)), archived), errRescan)
				}, func() { e.rm(ctx, store.Runs, row) })
				e.runTargets.del(id)
				ct.Each(revisions[id], func(rev store.Record) { rm(store.Revisions, rev) })
				delete(x.runs, id)
			}
			ct.EachMap(x.notices, func(id string, row store.Record) { ct.Call2(!keepRun(id), rm, store.Notices, row) })
			ct.EachMap(expire, func(id string, _ bool) { rm(store.Archives, x.summaries[id].row) })
			driver := ct.As[interface {
				ConfigUsers(context.Context, v.Target) (map[string]bool, error)
				RetireBinding(context.Context, v.Binding, v.BindingState) (bool, error)
			}](e.Driver)
			req(driver == nil || state.Run != nil && (!state.Run.Finished() || len(state.Run.Blockers()) > 0 || state.Run.Control.Mode == v.Draining) || state.Application != nil && state.Application.RecoveryRun != "", nil)
			ct.Each(app.Slots, func(slot v.Slot) { used[v.Resource{Kind: "Deployment", Name: slot.Deployment}] = true })
			ct.Each(app.EffectiveServices(), func(svc v.ServiceSpec) { used[v.Resource{Kind: "Service", Name: svc.Name}] = true })
			used[v.Resource{Kind: "Service", Name: app.PreviewService}] = true
			ct.PutIf(used, app.Route != nil, v.Resource{Kind: "HTTPRoute", Name: ct.Deref(app.Route).Name}, true)
			ct.Each(app.Versions, func(a v.Artifact) { protected.configs[a.ConfigMap] = true })
			ct.Each(state.Catalog, func(a v.Registration) { protected.configs[a.ConfigMap] = true })
			ct.DoIf(state.Run != nil, func() { ct.Each(runResources(state.Run), func(res v.Resource) { used[res] = true }) })
			users := map[string]bool(nil)
			ct.Each(x.bindings, func(b bindingItem) {
				bs, res := b.state, b.spec.Resource
				u, hasOwner := configUsers[app.Target.Namespace+"/"+res.Name]
				retired, prot := bs.RetiredUID != "" && bs.UID == "", used[res] || res.Kind == "ConfigMap" && (protected.configs[res.Name] || hasOwner && u != app.Target)
				if bs.Original != nil || retired && prot || !retired && (res.Kind != "ConfigMap" || bs.Config == nil || bs.UID == "" || bs.RetiredUID != "") {
					return
				}
				if !retired {
					p := bs.Config
					prot = prot || !pol.CleanConfigs || p.Created.IsZero() || p.Created.AddDate(0, 0, pol.HistoryDays).After(now) || protected.runs[p.RunID]
					ct.DoIf(!prot && users == nil, func() { users = ct.Must(driver.ConfigUsers(ctx, app.Target)) })
					if prot = prot || users[res.Name]; prot || p.CleanupAfter.IsZero() || p.CleanupAfter.After(now) {
						ct.DoIf(prot != p.CleanupAfter.IsZero(), func() { p.CleanupAfter = ct.Pick(prot, time.Time{}, now.Add(time.Hour)) }, func() { mutate(func() { ct.Must(e.DB.Update(ctx, store.Bindings, b.row, bs)) }) })
						return
					}
				}
				mutate(func() { ct.Ensure(sameRecord(b.row, ct.Must(e.DB.Get(ctx, store.Bindings, b.row.Name))), errRescan) }, func() {
					ct.DoIf(ct.Must(driver.RetireBinding(ctx, b.spec, bs)), func() { e.rm(ctx, store.Bindings, b.row) })
				})
			})
		}); err != nil && !errors.Is(err, errRescan) {
			slog.Warn("target maintenance deferred", "target", t, "error", safe(err))
			first = cmp.Or(first, err)
		}
	}
	for id, rows := range revisions {
		if !owners[id] {
			first = cmp.Or(first, ct.Try(func() {
				e.globalMu.Lock()
				defer e.globalMu.Unlock()
				hasPending := false
				e.withMu(func() { hasPending = len(e.pending) > 0 })
				req(hasPending, nil)
				ct.Check(e.stillLeader(ctx))
				ct.DoIf(!noNF(ct.ErrOnly(e.DB.Get(ctx, store.Runs, id))), func() { ct.Each(rows, func(row store.Record) { e.rm(ctx, store.Revisions, row) }) })
			}))
		}
	}
	return first
}
func (e *Engine) stillLeader(ctx context.Context) error {
	return ct.Pick(ctx.Err() != nil || e.CheckLeader == nil, func() error { return ctx.Err() }, func() error { return e.CheckLeader(ctx) })()
}
func (e *Engine) rm(ctx context.Context, kind string, row store.Record) {
	ct.DoIf(noNF(e.DB.Delete(ctx, kind, row)), func() { e.Telemetry.Removed(ctx, kind) })
}
func (e *Engine) maintenanceApp(ctx context.Context, t v.Target) (v.Application, string, error) {
	a, digest, err := e.appSpec(ctx, t)
	nf := errors.Is(err, store.NotFound)
	return ct.Pick(nf, v.Application{Target: t}, a), ct.Pick(nf, "", digest), ct.Pick[error](nf, nil, err)
}
func (e *Engine) RetentionStatus(ctx context.Context, who string, t v.Target) (out M, err error) {
	defer ct.Catch(&err)
	_, s := e.targetRead(ctx, who, t)
	app, _ := ct.Must2(e.maintenanceApp(ctx, t))
	p, refs, occ, size, runs, summaries := workflow.EffectiveRetention(app.Retention), e.refs(ctx, t, &s), len(s.Catalog), v.Size(s), 0, 0
	warning := occ*100 >= p.KeepVersions*p.WarnPercent || len(app.Versions)*100 >= workflow.MaxVersions*p.WarnPercent || size*100 >= maxState*p.WarnPercent
	ct.Check(e.walk(ctx, store.Runs, func(row store.Record) { runs += ct.Pick(decSpec[v.RunRef](row).Target == t, 1, 0) }))
	ct.Check(e.walk(ctx, store.Archives, func(row store.Record) {
		req(!strings.HasPrefix(row.Name, "history-"), nil)
		a := decSpec[v.Archive](row)
		summaries += ct.Pick(a.Target == t && a.Run != nil, 1, 0)
	}))
	return M{"target": t, "policy": p, "warning": warning, "stateBytes": size, "stateLimit": maxState, "versions": M{"declared": len(app.Versions), "registered": occ, "archivedIdentities": s.PinHistory.Count, "protected": slices.Sorted(maps.Keys(refs.versions)), "remaining": max(0, p.KeepVersions-occ), "limit": workflow.MaxVersions}, "events": M{"floor": s.Feed.Floor, "latestSequence": s.Feed.Sequence, "retained": s.Feed.Sequence - s.Feed.Floor, "subscriptions": len(s.Feed.Subscriptions), "webhookPending": s.Feed.Webhook.Pending + s.Feed.Incidents.Pending, "deadLetters": s.Feed.Webhook.DeadCount + s.Feed.Incidents.DeadCount, "incidentDelivery": s.Feed.Incidents.Delivery, "delivery": s.Feed.Webhook.Delivery}, "history": M{"runs": runs, "archived": summaries, "truncated": s.HistoryFloor != ""}}, nil
}
func (e *Engine) Archives(ctx context.Context, who string, t v.Target, category, after string, limit int) (out M, err error) {
	defer ct.Catch(&err)
	_, s := e.targetRead(ctx, who, t)
	limit = pageArgs(limit, 30, 0, ct.OneOf(category, "runs", "pins") && (after == "" || category == "runs" && workflow.Name(after) || category == "pins" && workflow.Version(after)), "expected a runs or pins category with a valid cursor and page size")
	out = M{"target": t, "category": category}
	if category == "pins" {
		ix := e.pinIndex(ctx, t, s.PinHistory)
		ct.Each(s.Catalog, func(r v.Registration) { delete(ix.pins, r.Version) })
		keys := slices.DeleteFunc(slices.Sorted(maps.Keys(ix.pins)), func(k string) bool { return k <= after })
		items, next := make([]v.Registration, 0, min(len(keys), limit)), ""
		ct.DoIf(len(keys) > limit, func() { next = keys[limit-1] })
		ct.Each(keys[:min(len(keys), limit)], func(k string) { items = append(items, ix.pins[k]) })
		return pageOut(out, items, next), nil
	}
	items, next := walkPage(e, ctx, store.Archives, after, limit, func(x v.RunSummary) string { return x.ID }, func(row store.Record, p *orderedPage[v.RunSummary]) {
		req(!strings.HasPrefix(row.Name, "history-") || row.Name <= summaryName(after), nil)
		if a := decSpec[v.Archive](row); a.Target == t {
			ct.Ensure(a.Kind == "run" && a.Run != nil && summaryName(a.Run.ID) == row.Name, errors.New("invalid run archive"))
			p.add(*a.Run)
		}
	})
	return pageOut(out, items, next), nil
}
func (e *Engine) tagAt(ts time.Time) string {
	return ct.Pick(e.RestoreFloor.IsZero() || ts.After(e.RestoreFloor.Add(maxIDSkew)), "", "dr"+v.Hash(e.RestoreFloor.UTC().Format(time.RFC3339Nano))[:24]+"-")
}
func (e *Engine) RequestIDTag() string {
	return ct.Pick(e.RestoreFloor.IsZero(), "", e.tagAt(e.now().Truncate(time.Second)))
}
func reqTime(id string, now time.Time) time.Time {
	failAny(id == "", 400, "REQUEST_ID_REQUIRED", "Idempotency-Key is required", !keyPattern.MatchString(id), 400, "REQUEST_ID_INVALID", "expected UTC timestamp and unique suffix, e.g. 20261226T073000Z-orders-01")
	ts, err := time.Parse(v.TimeLayout, id[:len(v.TimeLayout)])
	fail(err != nil || ts.After(now.Add(maxIDSkew)), 400, "REQUEST_ID_INVALID", "invalid timestamp or more than five minutes in the future")
	return ts
}
func (e *Engine) cutoff(ctx context.Context) (t time.Time, err error) {
	defer ct.Catch(&err)
	if rec, gerr := e.DB.Get(ctx, store.Targets, watermark); noNF(gerr) {
		t = ct.Deref(decStat[v.TargetState](rec).Cutoff)
	}
	return t, nil
}
func (e *Engine) validNewID(ctx context.Context, id string, now time.Time) (expires time.Time, err error) {
	defer ct.Catch(&err)
	ts, cut := reqTime(id, now), ct.Must(e.cutoff(ctx))
	expires = ts.Add(e.Retention)
	fail(!expires.After(now) || !ts.After(cut) || !strings.HasPrefix(id[len(v.TimeLayout)+1:], e.tagAt(ts)), 410, "REQUEST_ID_EXPIRED", "request ID expired, inspect existing runs and do not issue a replacement automatically")
	return expires, nil
}
func (e *Engine) Collect(ctx context.Context) (err error) {
	defer ct.Catch(&err)
	now, cutoff := e.now(), time.Time{}
	func() {
		defer e.unlockTarget(e.lockTargetID(watermark))
		cutoff = ct.Pick(e.RestoreFloor.After(now.Add(-e.Retention)), e.RestoreFloor, now.Add(-e.Retention))
		markRow := ct.Must(store.Ensure(ctx, e.DB, store.Targets, watermark, v.Target{Namespace: "agentcd", App: "retention"}))
		cur := decStat[v.TargetState](markRow)
		adv := !e.RestoreFloor.IsZero() && (cur.RestoredAt == nil || cur.RestoredAt.Before(e.RestoreFloor))
		if cur.Cutoff != nil && !cur.Cutoff.Before(cutoff) {
			if cutoff = *cur.Cutoff; !adv {
				return
			}
		}
		ct.SetIf(&cur.RestoredAt, adv, new(e.RestoreFloor))
		cur.Cutoff = &cutoff
		ct.Must(e.DB.Update(ctx, store.Targets, markRow, cur))
	}()
	return e.walk(ctx, store.Requests, func(row store.Record) {
		reqRow, status := dec[v.Request, v.RequestState](row)
		req(!ct.OneOf(status.State, "Applied", "Rejected") || reqRow.Expires.After(now) || reqTime(reqRow.ID, reqRow.Received).After(cutoff), nil)
		defer e.unlockTarget(e.lockTarget(reqRow.Target))
		// BUG-20 (STAB-05): treat a deleted/absent target as idle instead of aborting Collect.
		_, state, terr := e.target(ctx, reqRow.Target, false)
		noNF(terr)
		r := state.Run
		req(state.Pending != nil && state.Pending.Name == row.Name || r != nil && r.ID == reqRow.RunID && (!r.Finished() || len(r.Blockers()) != 0 || r.Control.Mode == v.Draining), nil)
		noNF(e.DB.Delete(ctx, store.Requests, row))
	})
}

func validTargetCursor(s string) bool {
	ns, app, ok := strings.Cut(s, ".")
	return ok && tMeta(v.Target{Namespace: ns, App: app}).err == nil
}
func pageArgs(limit, def int, wait time.Duration, ok bool, msg string) int {
	limit = cmp.Or(limit, def)
	fail(!ok || limit < 1 || limit > ct.MaxPageSize || wait < 0 || wait > 30*time.Second, 400, "INVALID_PAGE", msg)
	return limit
}
func pageOut(out M, items any, next string) M {
	out["items"] = items
	putStr(out, "next", next)
	return out
}
func slimRestore(rb *v.Restore) *v.Restore {
	cp := ptr(rb)
	ct.DoIf(cp != nil, func() { cp.Operations = nil })
	return cp
}
func canAct(ctx context.Context, a policy.Access, who string, t v.Target, act string) bool {
	return ct.ErrOnly(a.Check(ctx, who, t, v.Action{Type: act})) == nil
}
func canTargetErr(ctx context.Context, auth policy.Access, who string, t v.Target, act string) (bool, error) {
	_, err := auth.Check(ctx, who, t, v.Action{Type: act})
	f, ok := errors.AsType[*v.Error](err)
	return err == nil, ct.Pick[error](err != nil && !(ok && f.Status == 403), err, nil)
}
func makeInv(tool string, args M, req, choices []string) invocation {
	role := ct.ToolRole(tool)
	return invocation{RequiresRole: ct.Pick(role != "core", role, ""), Tool: tool, Arguments: args, Required: req, Choices: choices}
}
func (p *orderedPage[T]) accepts(k string) bool {
	return k > p.after && (len(p.items) <= p.limit || k < p.key(p.items[p.limit]))
}
func (p *orderedPage[T]) add(item T) {
	if k := p.key(item); p.accepts(k) {
		p.items = p.items[:min(len(p.items), p.limit)]
		i, _ := slices.BinarySearchFunc(p.items, k, func(x T, s string) int { return strings.Compare(p.key(x), s) })
		p.items = slices.Insert(p.items, i, item)
	}
}
func (e *Engine) walk(ctx context.Context, kind string, fn func(store.Record)) error {
	return store.Walk(ctx, e.DB, kind, func(row store.Record) error { return ct.Try(func() { fn(row) }) })
}
func walkPage[T any](e *Engine, ctx context.Context, kind, after string, limit int, key func(T) string, fn func(store.Record, *orderedPage[T])) ([]T, string) {
	p := orderedPage[T]{after, limit, key, make([]T, 0, limit+1)}
	ct.Check(e.walk(ctx, kind, func(row store.Record) { fn(row, &p) }))
	if len(p.items) <= p.limit {
		return p.items, ""
	}
	return p.items[:p.limit], p.key(p.items[p.limit-1])
}
func (e *Engine) pollWait(ctx context.Context, key string, wait, step time.Duration, probe func(context.Context, bool) (bool, error)) error {
	if ctx = store.Polling(ctx); wait == 0 {
		return ct.ErrOnly(probe(ctx, true))
	}
	for deadline := time.Now().Add(wait); ; {
		ch, done := e.watch(key)
		left := time.Until(deadline)
		stop, err := probe(ctx, left <= 0)
		if err != nil || stop || left <= 0 {
			done()
			return err
		}
		t := time.NewTimer(min(left, step))
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-t.C:
		case <-ch:
		}
		do(func() { t.Stop() }, done)
		if err != nil {
			return err
		}
	}
}

func applicationName(t v.Target) string { return tMeta(t).appName }
func (e *Engine) appSpecEnt(ctx context.Context, t v.Target) (*appEnt, error) {
	row, err := e.DB.Get(ctx, store.Applications, tMeta(t).appName)
	if err != nil {
		return nil, err
	}
	return e.decodeAppEnt(row, t)
}
func (e *Engine) appSpec(ctx context.Context, t v.Target) (v.Application, string, error) {
	ent, err := e.appSpecEnt(ctx, t)
	if err != nil {
		return v.Application{}, "", err
	}
	return ent.spec, ent.digest, nil
}
func (e *Engine) decodeAppEnt(row store.Record, t v.Target) (ent *appEnt, err error) {
	if c, ok := getVer(&e.apps, row); ok && c.spec.Target == t {
		return c, nil
	}
	err = ct.Try(func() {
		var app v.Application
		failAny(ct.Strict(row.Spec, &app) != nil || app.Target != t, 422, "INVALID_APPLICATION", fmt.Sprintf("invalid application declaration for %s", t), len(app.Versions) > workflow.MaxVersions, 422, "INVALID_PLAN", "too many static versions")
		ct.Check(workflow.Application(app))
		app.Risk, app.Versions, app.Slots, app.Percentages = workflow.EffectiveRisk(app), slices.Clip(app.Versions), slices.Clip(app.Slots), slices.Clip(app.Percentages)
		dig, st, meta := v.Digest([]any{row.UID, app}), v.ApplicationState{Mode: "active"}, tMeta(t)
		adig := v.Digest([]any{dig, st})
		ent = &appEnt{app, dig, adig, meta, M{"target": meta.val, "state": st, "appDigest": adig, "strategy": app.Strategy, "nextSlot": app.Slots[0]}}
		putVer(&e.apps, row, ent)
	})
	return ent, err
}
func (r *releaseView) buildHist() {
	if rel := r.Release; rel != nil {
		m := M{"runId": r.ID, "runState": r.State, "createdAt": r.Created, "endedAt": r.EndedAt, "result": rel.Result, "candidate": rel.Candidate, "from": rel.Stable, "promotedAt": rel.PromotedAt, "restoredAt": rel.RestoredAt}
		putOpt(m, "externalTaskId", r.ExternalTaskID, "outcome", rel.FinalOutcome, "rollbackLimits", rel.RollbackLimits, "incident", rel.Incident, "protection", rel.Protection, "rollback", r.Restore)
		putIf(m, len(rel.RollbackLimits) > 0, "rollbackScope", v.RollbackScope, ct.OneOf(rel.Result, "Adopted", "Rebaselined", "Promoted"), "effectiveVersion", rel.Candidate.Version, rel.Result == "Restored" && rel.Stable != nil, "effectiveVersion", ct.Deref(rel.Stable).Version, r.Restore != nil && r.Restore.SourceRunID != "", "from", rel.Candidate, r.Restore != nil && r.Restore.SourceRunID != "", "restoredTarget", rel.Stable)
		if rel.Rebaseline != nil {
			m["from"], m["rollbackAvailable"] = rel.Rebaseline.Previous, false
		}
		r.histTmpl = m
	}
}
func (e *Engine) targetSnap(rec store.Record, t v.Target) *targetSnap {
	if c, ok := getVer(&e.targets, rec); ok {
		ct.Ensure(c.target == t, errTargetMismatch)
		return c
	}
	var st v.TargetState
	ct.Check(decodeTarget(rec, t, &st))
	st.RollbackLimits, st.Catalog = slices.Clip(st.RollbackLimits), slices.Clip(st.Catalog)
	snap := &targetSnap{target: t, meta: tMeta(t), state: st, cluster: e.Cluster}
	ct.DoIf(st.Application != nil, func() { snap.stateAny = *st.Application })
	if r := st.Run; r != nil {
		ct.Ensure(r.Target == t, errRunMismatch)
		snap.runView = &releaseView{ExternalTaskID: r.ExternalTaskID, RunRef: v.RunRef{ID: r.ID, Target: r.Target, Subject: r.Subject}, State: r.State, Revision: r.Revision, Created: r.Created, EndedAt: r.EndedAt, Release: r.Release, Restore: r.Restore}
		snap.runView.buildHist()
		base := func(k string) M {
			m := M{"runId": r.ID, "baseRevision": r.Revision, "controlEpoch": r.Control.Epoch}
			putStr(m, "control", k)
			return m
		}
		snap.cursor, snap.blockers, snap.baseArg, snap.takeoverArg, snap.cancelArg, snap.pauseArg = cursor(r), r.Blockers(), base(""), base("takeover"), base("cancel"), base("pause")
		latest, hasDecDeadline, sumAttempts, remIDs := make(map[string]int, len(r.Steps)), false, []attemptFact(nil), []string(nil)
		for i := range r.Steps {
			s := &r.Steps[i]
			dec := s.State == v.Waiting && s.Type == "decision"
			latest[s.StepID], hasDecDeadline = i, hasDecDeadline || dec && s.Deadline != nil
			ct.AddIf(&snap.active, ct.OneOf(s.State, v.Started, v.Waiting), s.StepID)
			ct.AddIf(&snap.decIndices, dec, i)
			ct.AddIf(&snap.unknownIDs, s.State == v.Unknown, s.ID)
			ct.AddIf(&sumAttempts, ct.OneOf(s.State, v.Unknown, v.Started, v.Waiting) || (s.Manual || s.Job != nil) && i == len(r.Steps)-1, makeFact(*s))
			snap.hasRestore = snap.hasRestore || s.UndoOf == "" && s.State == v.Succeeded && s.Change != nil && ct.OneOf(s.Change.Resource.Kind, "ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress")
		}
		if len(snap.decIndices) == 1 {
			a := &r.Steps[snap.decIndices[0]]
			snap.singleDecArg = M{"runId": r.ID, "baseRevision": r.Revision, "controlEpoch": r.Control.Epoch, "stepId": a.StepID, "iteration": a.Iteration}
		}
		if !r.Finished() && r.Restore == nil {
			remSteps, staticPlan := make([]v.Step, 0, 4), true
			for _, s := range r.Plan.Steps {
				if idx, ok := latest[s.ID]; !ok || !workflow.Settled(s, &r.Steps[idx]) {
					remIDs, remSteps, staticPlan = append(remIDs, s.ID), append(remSteps, s), staticPlan && (!ok || r.Steps[idx].State != v.Ready && r.Steps[idx].RetryAt == nil)
				}
			}
			ct.SetIf(&snap.remPlan, staticPlan, &v.Plan{Protect: r.Plan.Protect, Steps: remSteps})
		}
		snap.hasGateReviews, snap.issuesStatic, snap.outcomeStatic = r.Release != nil && r.Release.ApprovalPolicy.Required() > 0 && r.Restore == nil && !r.Finished() && r.Control.Mode == v.Managed, len(snap.decIndices) == 0 || r.Restore != nil || r.Release == nil || r.Release.Incident != nil || r.Release.ApprovalPolicy.StartUTC == "" && r.Release.ApprovalPolicy.EndUTC == "" && r.Release.ApprovalPolicy.Required() == 0, r.Finished() || !hasDecDeadline && (r.Control.Mode != v.Delegated || r.Control.LeaseUntil == nil)
		snap.ctxTmpl = e.buildBaseCtx(r, snap.blockers, remIDs, sumAttempts, latest, snap.cursor, snap.hasGateReviews, snap.issuesStatic, snap.outcomeStatic)
	}
	putVer(&e.targets, rec, snap)
	return snap
}
func buildHookSummaries(r *v.Run) []hookSummary {
	if r == nil || r.Release == nil || r.Release.Hooks == nil || len(r.Release.Hooks.Order) == 0 {
		return nil
	}
	histRestore := r.Restore != nil && r.Restore.SourceRunID != ""
	out := make([]hookSummary, 0, len(r.Release.Hooks.Order))
	for _, stage := range r.Release.Hooks.Order {
		if histRestore && stage != "postRollback" {
			continue
		}
		spec := r.Release.Hooks.Specs[stage]
		stepID := ct.Pick(stage == "postRollback", "hook_postRollback", workflow.HookStepID(stage))
		hs := hookSummary{Stage: stage, StepID: stepID, Template: spec.Template, TemplateDigest: spec.TemplateDigest, State: "Pending"}
		if spec.Skipped != "" {
			hs.State, hs.Code = "Skipped", "HOOK_SKIPPED_BOOTSTRAP"
			out = append(out, hs)
			continue
		}
		var a *v.Attempt
		if stage == "postRollback" {
			a = lastStep(r.Steps, func(x *v.Attempt) bool { return x.UndoOf == "hook:postRollback" })
		} else {
			a = workflow.Latest(r, stepID)
		}
		if a == nil && stage == "postRollback" && slices.ContainsFunc(r.History, func(rec v.Record) bool { return rec.Event == "postRollbackSkipped" }) {
			hs.State, hs.Code = "Skipped", "HOOK_SKIPPED_NO_TRAFFIC_CHANGE"
		}
		if a != nil {
			started := a.StartedAt
			hs.OperationID, hs.State, hs.Code, hs.StartedAt, hs.EndedAt = a.ID, a.State, a.Code, &started, a.EndedAt
			if a.Job != nil {
				hs.JobName, hs.JobUID, hs.Pod, hs.ExitCode = a.Job.Name, a.Job.UID, a.Job.Pod, a.Job.ExitCode
				if a.Job.Hook != nil {
					hs.Outcome, hs.Code, hs.Summary, hs.Metrics, hs.Baseline, hs.EvidenceRefs = a.Job.Hook.Outcome, cmp.Or(a.Job.Hook.Code, a.Code), a.Job.Hook.Summary, a.Job.Hook.Metrics, a.Job.Hook.Baseline, a.Job.Hook.EvidenceRefs
				}
			}
			if hs.Outcome == "" {
				switch {
				case a.State == v.Succeeded:
					hs.Outcome = "Passed"
				case a.Code == "HOOK_TIMEOUT" || a.Code == "TIMEOUT":
					hs.Outcome = "Timeout"
				case ct.OneOf(a.Code, "HOOK_INCONCLUSIVE", "INVALID_HOOK_OUTPUT", "STALE_HOOK_RESULT"):
					hs.Outcome = "Inconclusive"
				case a.State == v.Failed:
					hs.Outcome = "Failed"
				case a.State == v.Unknown:
					hs.Outcome = "Unknown"
				}
			}
		}
		out = append(out, hs)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
func (e *Engine) buildBaseCtx(r *v.Run, blockers, remIDs []string, attempts []attemptFact, latest map[string]int, cur string, hasGates, staticIssues, staticOutcome bool) M {
	ctx := M{"cluster": e.Cluster, "runId": r.ID, "target": tMeta(r.Target).val, "runState": r.State, "appliedRevision": r.Revision, "controlEpoch": r.Control.Epoch, "control": r.Control, "cursor": cur, "finished": r.Finished(), "archived": r.Archived, "submittedBy": r.Subject, "blockingOperations": ct.Pick(len(blockers) > 0, blockers, emptyStrings), "remainingSteps": ct.Pick(len(remIDs) > 0, remIDs, emptyStrings), "issues": emptyDiags}
	putOpt(ctx, "externalTaskId", r.ExternalTaskID, "rollback", slimRestore(r.Restore), "attempts", attempts, "hooks", buildHookSummaries(r))
	if rel := r.Release; rel != nil {
		vref := func(x v.VersionRef) M {
			return M{"version": x.Version, "artifactDigest": x.ArtifactDigest, "deployment": x.Slot.Deployment, "track": x.Slot.Track}
		}
		rs := M{"result": rel.Result, "strategy": rel.Strategy, "candidate": vref(rel.Candidate)}
		putOpt(rs, "protection", rel.Protection, "incident", rel.Incident, "rollbackLimits", rel.RollbackLimits, "hooks", rel.Hooks)
		putIf(rs, rel.Stable != nil, "stable", vref(ct.Deref(rel.Stable)), rel.FinalOutcome == nil, "risk", rel.Risk)
		ctx["release"] = rs
		put(ctx, !hasGates, "reviews", emptyGates)
		if r.Restore == nil && !r.Finished() && rel.Incident == nil {
			for i := range r.Steps {
				if gate := &r.Steps[i]; gate.Type == "decision" && gate.State == v.Waiting && !gate.Manual {
					if idx := workflow.Index(r.Plan, gate.StepID); idx >= 1 {
						readyIdx := -1
						for k := idx - 1; k >= 0; k-- {
							if r.Plan.Steps[k].Action.Type == "decision" {
								break
							}
							if ct.OneOf(r.Plan.Steps[k].Action.Type, "endpoints", "routeReady") {
								readyIdx = k
								break
							}
						}
						if readyIdx >= 0 {
							var ready *v.Attempt
							if latest == nil {
								ready = workflow.Latest(r, r.Plan.Steps[readyIdx].ID)
							} else if li, ok := latest[r.Plan.Steps[readyIdx].ID]; ok {
								ready = &r.Steps[li]
							}
							stage, trIdx := ct.Pick(rel.Stable == nil, "bootstrap", rel.Strategy), -1
							if stage == "canary" {
								for k := readyIdx - 1; k >= 0; k-- {
									if r.Plan.Steps[k].Action.Type == "decision" {
										break
									}
									if r.Plan.Steps[k].Action.Type == "traffic" && r.Plan.Steps[k].Action.Traffic != nil && r.Plan.Steps[k].Action.Traffic.Percent != nil {
										trIdx = k
										break
									}
								}
							}
							if workflow.Done(ready) && ready.EndedAt != nil && (stage != "canary" || trIdx >= 0) {
								pct := 100
								if stage == "canary" {
									pct = *r.Plan.Steps[trIdx].Action.Traffic.Percent
								}
								ctx["stage"], ctx["configuredTrafficPercent"], ctx["decisionDeadline"], ctx["stageReadyAt"] = stage, pct, gate.Deadline, ready.EndedAt
								put(ctx, ready.Type == "routeReady", "routeAcceptedAt", ready.EndedAt)
							}
						}
					}
					break
				}
			}
		}
	} else {
		putOpt(ctx, "rollbackLimits", runLimits(r))
	}
	ct.DoIf(staticIssues, func() { putOpt(ctx, "issues", e.explainWithLatest(r, latest)) })
	ct.DoIf(staticOutcome, func() { ctx["outcome"] = deliveryOutcome(r, time.Time{}) })
	return ctx
}
func (e *Engine) application(ctx context.Context, who string, t v.Target) (a application, err error) {
	defer ct.Catch(&err)
	ct.Check(tMeta(t).err)
	a.auth = ct.Must(e.readAccess(ctx, who, t))
	ent, aerr := e.appSpecEnt(ctx, t)
	checkNF(aerr, 404, "APP_NOT_FOUND", "no application is registered for %s", t)
	a.ent, a.spec, a.digest, a.cachedDigest, a.sumTmpl = ent, ent.spec, ent.digest, ent.activeDigest, ent.activeSum
	e.loadAppState(ctx, &a, store.TargetIndex{})
	return a, a.attachCatalog(a.catalog)
}
func (e *Engine) applyTargetRec(ctx context.Context, a *application, rec store.Record) {
	snap := e.targetSnap(rec, a.spec.Target)
	st := &snap.state
	ct.SetIf(&a.state, st.Application != nil, ct.Deref(st.Application))
	ct.DoIf(st.PinHistory.Count != 0 && len(a.spec.Versions) > 0, func() { e.pinIndex(ctx, a.spec.Target, st.PinHistory).validate(a.spec) })
	a.limits, a.historyFloor, a.catalog, a.targetRecord, a.current, a.snap = st.RollbackLimits, st.HistoryFloor, st.Catalog, rec, snap.runView, snap
	if a.digest != "" {
		if p := snap.sumCache.Load(); p != nil && p.appDig == a.digest {
			a.cachedDigest, a.sumTmpl = p.out, p.tmpl
		} else {
			d := v.Digest([]any{a.digest, a.state})
			a.cachedDigest, a.sumTmpl = d, a.buildSummary(d)
			snap.sumCache.Store(&snapSum{a.digest, d, a.sumTmpl})
		}
	}
}
func (e *Engine) loadAppState(ctx context.Context, a *application, index store.TargetIndex) {
	id := a.ent.meta.id
	a.state.Mode = "active"
	if _, ok := index.Versions[id]; !index.Complete || ok {
		if rec, gerr := e.DB.Get(ctx, store.Targets, id); noNF(gerr) {
			e.applyTargetRec(ctx, a, rec)
		}
	}
}
func (a *application) busy() bool       { return a.current != nil && a.current.EndedAt == nil }
func (a application) appDigest() string { return v.Digest([]any{a.digest, a.state}) }
func (a application) idleSlot() v.Slot {
	return ct.Pick(a.state.Stable != nil && a.state.Stable.Slot == a.spec.Slots[0], a.spec.Slots[1], a.spec.Slots[0])
}
func (a *application) buildSummary(dig string) M {
	out := M{"target": tMeta(a.spec.Target).val, "state": a.state, "appDigest": dig, "strategy": a.spec.Strategy, "nextSlot": a.idleSlot()}
	put(out, len(a.limits) > 0, "rollbackScope", v.RollbackScope)
	putOpt(out, "rollbackLimits", a.limits)
	ct.DoIf(a.busy(), func() { out["activeRunId"], out["runState"] = a.current.ID, a.current.State }, func() { putOpt(out, "protection", ct.Deref(a.current.Release).Protection) })
	return out
}
func (a *application) summary() M {
	if a.sumTmpl != nil {
		return maps.Clone(a.sumTmpl)
	}
	return a.buildSummary(cmp.Or(a.cachedDigest, a.appDigest()))
}
func (e *Engine) targetRead(ctx context.Context, who string, t v.Target, extra ...string) (policy.Access, v.TargetState) {
	ct.Check(workflow.Target(t))
	auth := ct.Must(e.readAccess(ctx, who, t))
	ct.Each(extra, func(act string) { ct.Must(auth.Check(ctx, who, t, v.Action{Type: act})) })
	_, s, terr := e.target(ctx, t, false)
	noNF(terr)
	return auth, s
}
func (e *Engine) Applications(ctx context.Context, who, after string, limit int) (out M, err error) {
	defer ct.Catch(&err)
	limit, auth, rows, next := pageArgs(limit, 30, 0, true, "invalid page size"), ct.Must(policy.Snapshot(ctx, e.Policy)), make([]store.Record, 0, min(limit+1, 32)), ""
	ct.Check(store.Walk(ctx, e.DB, store.Applications, func(row store.Record) error {
		ns, app, ok := strings.Cut(row.Name, ".")
		t := v.Target{Namespace: ns, App: app}
		if row.Name <= after || !ok || tMeta(t).err != nil {
			return nil
		}
		ok, cerr := canTargetErr(ctx, auth, who, t, "read")
		ct.AddIf(&rows, cerr == nil && ok, row)
		return cerr
	}))
	slices.SortFunc(rows, func(a, b store.Record) int { return strings.Compare(a.Name, b.Name) })
	if len(rows) > limit {
		rows, next = rows[:limit], rows[limit-1].Name
	}
	var index store.TargetIndex
	if _, ok := e.DB.(interface {
		TargetVersions(context.Context, []string) (store.TargetIndex, error)
	}); ok && len(rows) >= 16 {
		names := make([]string, len(rows))
		for i, r := range rows {
			ns, app, _ := strings.Cut(r.Name, ".")
			names[i] = tMeta(v.Target{Namespace: ns, App: app}).id
		}
		index = store.IndexTargets(ctx, e.DB, names)
	}
	items := make([]M, len(rows))
	for i, row := range rows {
		ns, app, _ := strings.Cut(row.Name, ".")
		t := v.Target{Namespace: ns, App: app}
		ent, derr := e.decodeAppEnt(row, t)
		if derr != nil {
			var f *v.Error
			ct.Ensure(errors.As(derr, &f) && f.Status == 422, derr)
			items[i] = M{"target": tMeta(t).val, "error": f}
			continue
		}
		a := application{spec: ent.spec, digest: ent.digest, ent: ent, cachedDigest: ent.activeDigest, sumTmpl: ent.activeSum}
		e.loadAppState(ctx, &a, index)
		items[i] = a.summary()
	}
	return pageOut(make(M, 2), items, next), nil
}
func (e *Engine) ApplicationView(ctx context.Context, who string, t v.Target, view string) (out M, err error) {
	defer ct.Catch(&err)
	retIf(view == "diagnosis", func() { out, err = e.Diagnose(ctx, who, t) })
	a, all := ct.Must(e.application(ctx, who, t)), view == "" || view == "all"
	fail(!all && !ct.OneOf(view, "summary", "permissions", "live"), 400, "INVALID_ARGUMENT", "unknown application view")
	out, app := a.summary(), a.spec
	out["artifactPolicy"], out["approval"], out["windowOpen"] = app.ArtifactPolicy, app.Approval, app.Approval.Open(e.now())
	if all || view == "summary" {
		app.Versions, app.ArtifactSource = slices.Clone(app.Versions), ptr(app.ArtifactSource)
		ct.EachPtr(app.Versions, func(ver *v.Artifact) { ver.Config = nil })
		ct.DoIf(app.ArtifactSource != nil, func() { app.ArtifactSource.Config = nil })
		out["application"] = app
		cov, _ := e.notificationCoverage(ctx, t, app.Labels, true)
		out["notifications"] = cov
		req(!all, nil)
	}
	out["risk"] = app.Risk
	if all || view == "permissions" {
		allowed := make([]string, 0, len(allPermActions))
		ct.Each(allPermActions, func(k string) { ct.AddIf(&allowed, canAct(ctx, a.auth, who, t, k), k) })
		has := func(k string) bool { return slices.Contains(allowed, k) }
		out["grants"], out["managedPlan"], out["canSubscribe"] = allowed, true, has("subscribe")
		out["rules"], out["patrol"], out["retention"] = ct.Must(policy.Describe(a.auth, who, t)), workflow.EffectivePatrol(app.Patrol), workflow.EffectiveRetention(app.Retention)
		out["canRegister"] = a.state.Mode == "active" && app.ArtifactSource != nil && has("register")
		out["canAdoptPlan"] = a.canAdopt() && has("adopt")
		canRebaseline := has("rebaseline") && a.rebaselineBlock() == "" && app.Rebaseline.PreservesBinding(*a.state.Stable)
		out["canRebaselinePlan"] = canRebaseline
		out["canReconcileTemplatePlan"] = canRebaseline && has(reconcileTemplate) && a.state.Stable.TemplateReview == nil && app.Rebaseline != nil && app.Rebaseline.TemplateReview != nil && app.Approval.Required() > 0
		shared := a.usesSharedPin()
		out["canPlan"] = !shared && a.state.Mode == "active" && a.state.RecoveryRun == "" && !a.busy() && has("submit") && has("release")
		out["constraints"] = ct.Pick(shared,
			"Keep the confirmed init container binding. Verify both pins on every backend and use app_rebaseline. Normal releases would inherit the loader.",
			"Use release_plan and release_submit. No direct workload writes, gate skipping or plan replacement. Exact resource and restore permissions are checked by release_plan.")
		req(!all, nil)
	}
	st := ct.Deref(a.snap).state
	live, insp := e.liveTarget(ctx, t, st.Run)
	cands, d := []v.AdoptionCandidate(nil), driverAs[applicationDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "application inspection requires a lifecycle executor")
	if ad := ct.As[interface {
		AdoptionCandidate(context.Context, v.Application, v.Slot) (*v.AdoptionCandidate, error)
	}](e.Driver); ad != nil && a.canAdopt() && canAct(ctx, a.auth, who, t, "adopt") {
		cands = []v.AdoptionCandidate{}
		for _, slot := range a.spec.Slots {
			if ct.ErrOnly(a.auth.Check(ctx, who, t, v.Action{Type: "deploy", Name: slot.Deployment})) != nil {
				continue
			}
			item, r := ct.Must(ad.AdoptionCandidate(ctx, a.spec, slot)), v.Resource{Kind: "Deployment", Name: slot.Deployment}
			if row, found := ct.Must2(e.getOpt(ctx, store.Bindings, r.BindingName(t.Namespace))); item != nil && (!found || checkClaim(row, t, v.Baseline{Resource: r, UID: item.UID}) == nil) {
				item.MatchingVersions = []string{}
				ct.Each(a.spec.Versions, func(x v.Artifact) {
					ct.AddIf(&item.MatchingVersions, x.Image == item.Image && x.Replicas == item.Replicas, x.Version)
				})
				cands = append(cands, *item)
			}
		}
	}
	out["live"], out["slots"], out["service"], out["services"], out["previewService"] = live["live"], app.Slots, app.PrimaryService(), app.ServiceNames(), app.PreviewService
	putIf(out, st.Readiness != nil && st.Readiness.Generation == a.state.Generation, "lastReadiness", st.Readiness, st.Inspection != nil && st.Application != nil && st.Inspection.Generation == st.Application.Generation, "lastInspection", st.Inspection, cands != nil, "adoptionCandidates", cands)
	putOpt(out, "drift", live["drift"])
	chk := func(k, issue string, cerr error) { putIf(out, true, k, cerr == nil, cerr != nil, issue, safe(cerr)) }
	ct.DoIf(app.Route != nil, func() { out["route"] = app.Route }, func() { chk("gatewayReady", "gatewayIssue", d.GatewayStatus(ctx, t, app.Route.Gateway)) })
	ct.DoIf(a.state.Stable != nil && !a.busy(), func() { chk("stableVerified", "stableIssue", insp.CheckStable(ctx, app, *a.state.Stable)) })
	ct.DoIf(all, func() { out["diagnosis"] = ct.Must(e.diagnose(ctx, who, t, a.auth, st, a.spec, a.digest, nil)) })
	return out, nil
}
func (e *Engine) Run(ctx context.Context, who, id string) (out v.Response, err error) {
	defer ct.Catch(&err)
	r, _ := e.readRunSnap(store.Polling(ctx), who, id, false)
	e.describe(ctx, ct.Must(e.readAccess(ctx, who, r.Target)), who, r, &out)
	return out, nil
}
func (e *Engine) runReadError(ctx context.Context, who, id string, err error) error {
	if !errors.Is(err, store.NotFound) {
		return err
	}
	return ct.Try(func() {
		a := decSpecOK[v.Archive](ct.Must(e.DB.Get(ctx, store.Archives, summaryName(id))), store.NotFound)
		ct.Ensure(a.Kind == "run" && a.Run != nil && a.Run.ID == id && workflow.Target(a.Target) == nil, store.NotFound)
		ct.Check(e.readable(ctx, who, a.Target))
		fail(true, 410, "RUN_ARCHIVED", "full run expired, read the summary with archive_list for %s/%s", a.Target.Namespace, a.Target.App)
	})
}
func (e *Engine) readRunSnap(ctx context.Context, who, id string, readOnly bool) (r *v.Run, snap *targetSnap) {
	var err error
	if !readOnly {
		r, err = e.readRun(ctx, id)
	} else if ent, terr := e.runTargetEnt(ctx, id); terr != nil {
		err = terr
	} else if row, gerr := e.DB.Get(ctx, store.Targets, ent.id); gerr != nil {
		err = gerr
	} else if snap = e.targetSnap(row, ent.target); snap.state.Run != nil && snap.state.Run.ID == id {
		return snap.state.Run, snap
	} else {
		r, err = e.archivedRun(ctx, ent.target, id)
	}
	ct.Check(e.runReadError(ctx, who, id, err))
	return r, nil
}
func (e *Engine) Revision(ctx context.Context, who, id string, n int) (rev v.Revision, err error) {
	defer ct.Catch(&err)
	r, _ := e.readRunSnap(ctx, who, id, false)
	ct.Check(e.readable(ctx, who, r.Target))
	ct.Ensure(n > 0 && n <= len(r.Revisions), store.NotFound)
	return e.revEntry(ctx, r.Revisions[n-1]).rev, nil
}
func (e *Engine) Target(ctx context.Context, who string, t v.Target) (out M, err error) {
	defer ct.Catch(&err)
	auth, st := e.targetRead(ctx, who, t)
	out, _ = e.liveTarget(ctx, t, st.Run)
	if st.Run != nil {
		var desc v.Response
		e.describe(ctx, auth, who, st.Run, &desc)
		desc.Run, out["current"] = nil, desc
	}
	allowed := make([]string, 0, len(targetPermActions))
	ct.Each(targetPermActions, func(k string) { ct.AddIf(&allowed, canAct(ctx, auth, who, t, k), k) })
	out["allowedActions"] = allowed
	labels, isManaged := e.targetLabelsAndKind(ctx, t)
	cov, _ := e.notificationCoverage(ctx, t, labels, isManaged)
	out["notifications"] = cov
	return out, nil
}
func (e *Engine) liveTarget(ctx context.Context, t v.Target, run *v.Run) (M, executor.Inspection) {
	var bindings []executor.BoundResource
	ct.Check(e.walk(ctx, store.Bindings, func(row store.Record) {
		b := decSpec[v.Binding](row)
		reqAny(b.Target != t, nil, row.Name != b.Resource.BindingName(t.Namespace), errors.New("binding identity mismatch"))
		bindings = append(bindings, executor.BoundResource{Binding: b, UID: decStat[v.BindingState](row).UID})
	}))
	insp := ct.Must(e.Driver.Observe(ctx, t, bindings))
	out := M{"target": t, "live": insp.Live()}
	if run != nil {
		if verr := insp.Verify(ctx, run); verr != nil {
			f, ok := errors.AsType[*v.Error](verr)
			ct.Ensure(ok, verr)
			out["drift"] = f
		}
	}
	return out, insp
}
func (e *Engine) historyEntry(ctx context.Context, a *application, id string) (res *releaseView, err error) {
	t := a.spec.Target
	if a.current != nil && a.current.ID == id {
		ok := a.current.Target == t && a.current.Release != nil
		return ct.Pick(ok, a.current, nil), ct.Pick[error](ok, nil, store.NotFound)
	}
	s, hit := e.runViews.get(id)
	if !hit && !workflow.Name(id) {
		return nil, store.NotFound
	}
	row, gerr := e.DB.Get(ctx, store.Runs, id)
	if gerr == nil && hit && row.UID != "" && row.Version != "" && s.uid == row.UID && s.ver == row.Version && s.specLen == len(row.Spec) && s.statusLen == len(row.Status) {
		ok := s.val.ID == id && s.val.Target == t && s.val.Release != nil
		return ct.Pick(ok, s.val, nil), ct.Pick[error](ok, nil, store.NotFound)
	}
	err = ct.Try(func() {
		if errors.Is(gerr, store.NotFound) {
			ar := decSpec[v.Archive](ct.Must(e.DB.Get(ctx, store.Archives, summaryName(id))))
			r := ar.Run
			ct.Ensure(ar.Kind == "run" && ar.Target == t && r != nil && r.ID == id && r.Release != nil && !r.Ended.IsZero(), store.NotFound)
			res = &releaseView{ExternalTaskID: r.ExternalTaskID, RunRef: v.RunRef{ID: id, Subject: r.Subject, Target: t}, Created: r.Created, EndedAt: &r.Ended, State: r.State, Release: r.Release, Restore: r.Restore}
			res.buildHist()
			return
		}
		ct.Check(gerr)
		ref, r := dec[v.RunRef, releaseView](row)
		ct.Ensure(ref.Target == t && ref.ID == id, store.NotFound)
		fail(r.RunRef != ref || r.EndedAt == nil, 409, "HISTORY_INCOMPLETE", "inconsistent archived release")
		res = &r
		res.buildHist()
		putVer(&e.runViews, row, res)
		ct.Ensure(res.Release != nil, store.NotFound)
	})
	return res, err
}
func (e *Engine) ReleaseHistory(ctx context.Context, who string, t v.Target, after string, limit int) (out M, err error) {
	defer ct.Catch(&err)
	a, limit := ct.Must(e.application(ctx, who, t)), pageArgs(limit, 30, 0, true, "invalid page size")
	var seenBuf [16]string
	var seenMap map[string]bool
	if limit > 15 {
		seenMap = make(map[string]bool, limit+1)
	}
	id, seenN, items, next := a.state.LastRelease, 0, make([]M, 0, min(limit, 16)), ""
	if after != "" {
		r, herr := e.historyEntry(ctx, &a, after)
		checkNF(herr, 400, "INVALID_PAGE", "invalid release cursor")
		if seenMap != nil {
			seenMap[after] = true
		} else {
			seenBuf[0], seenN = after, 1
		}
		id = r.Release.Parent
	}
	for id != "" && id != a.historyFloor && len(items) < limit {
		r, herr := e.historyEntry(ctx, &a, id)
		checkNF(herr, 409, "HISTORY_INCOMPLETE", "inconsistent application release reference")
		rel := r.Release
		if seenMap != nil {
			seenMap[id] = true
			fail(seenMap[rel.Parent], 409, "HISTORY_INCOMPLETE", "cyclic application release reference")
		} else {
			seenBuf[seenN], seenN = id, seenN+1
			fail(slices.Contains(seenBuf[:seenN], rel.Parent), 409, "HISTORY_INCOMPLETE", "cyclic application release reference")
		}
		items = append(items, maps.Clone(r.histTmpl))
		if len(items) == limit && rel.Parent != "" && rel.Parent != a.historyFloor {
			next = id
		}
		id = rel.Parent
	}
	out = make(M, 5)
	out["target"] = a.ent.meta.val
	if a.snap != nil && a.snap.stateAny != nil {
		out["state"] = a.snap.stateAny
	} else {
		out["state"] = a.state
	}
	pageOut(out, items, next)
	put(out, id != "" && id == a.historyFloor, "truncated", true)
	return out, nil
}
func (e *Engine) describe(ctx context.Context, auth policy.Access, who string, r *v.Run, out *v.Response) {
	e.runActions(ctx, auth, who, r, nil, out, false)
}
func (e *Engine) actions(ctx context.Context, auth policy.Access, who string, r *v.Run, _ []string) []invocation {
	return e.runActions(ctx, auth, who, r, nil, nil, true)
}
func (e *Engine) runActions(ctx context.Context, auth policy.Access, who string, r *v.Run, snap *targetSnap, out *v.Response, wantInv bool) (inv []invocation) {
	if out != nil {
		if r.Steps == nil {
			cp := *r
			cp.Steps, r = []v.Attempt{}, &cp
		}
		out.RunID, out.ExternalTaskID, out.Revision, out.Epoch, out.RunState, out.Run, out.Next = r.ID, r.ExternalTaskID, r.Revision, r.Control.Epoch, r.State, r, []string{"run_context", "app_inspect"}
	}
	inv = make([]invocation, 0, ct.Pick(wantInv, 6, 0))
	if r.Repair != nil {
		ct.AddIf(&inv, wantInv, makeInv("app_repair", M{"target": tMeta(r.Target).val, "mode": "preview"}, nil, nil))
		ct.DoIf(out != nil, func() { out.Next = append(out.Next, "app_repair") })
		return inv
	}
	now, blockers, unknownIDs, restorable := e.now(), []string(nil), []string(nil), false
	var decBuf [4]*v.Attempt
	openDec := decBuf[:0]
	if snap != nil {
		blockers, unknownIDs, restorable = snap.blockers, snap.unknownIDs, snap.hasRestore
		if out != nil {
			out.Blockers, out.Active = snap.blockers, snap.active
		}
		for _, idx := range snap.decIndices {
			if s := &r.Steps[idx]; s.Deadline == nil || now.Before(*s.Deadline) {
				openDec = append(openDec, s)
			}
		}
	} else {
		blockers = r.Blockers()
		ct.DoIf(out != nil, func() { out.Blockers = blockers })
		for i := range r.Steps {
			s := &r.Steps[i]
			ct.DoIf(out != nil && ct.OneOf(s.State, v.Started, v.Waiting), func() { out.Active = append(out.Active, s.StepID) })
			ct.AddIf(&openDec, s.State == v.Waiting && s.Type == "decision" && (s.Deadline == nil || now.Before(*s.Deadline)), s)
			ct.AddIf(&unknownIDs, s.State == v.Unknown, s.ID)
			restorable = restorable || s.UndoOf == "" && s.State == v.Succeeded && s.Change != nil && ct.OneOf(s.Change.Resource.Kind, "ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress")
		}
	}
	waiting, unresolved := len(openDec) > 0, len(unknownIDs) > 0
	if auth == nil || protectionDue(r, now) && !unresolved {
		return inv
	}
	argM := func(kv ...any) M {
		m := M{"runId": r.ID, "baseRevision": r.Revision, "controlEpoch": r.Control.Epoch}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i].(string)] = kv[i+1]
		}
		return m
	}
	decArg := func(a *v.Attempt) M {
		if snap != nil && snap.singleDecArg != nil && len(openDec) == 1 {
			return snap.singleDecArg
		}
		return argM("stepId", a.StepID, "iteration", a.Iteration)
	}
	permK, permV, actBuf, permN := [12]string{}, [12]bool{}, v.Action{}, 0
	can := func(act string) bool {
		for i := range permN {
			if permK[i] == act {
				return permV[i]
			}
		}
		actBuf.Type = act
		_, err := auth.Check(ctx, who, r.Target, actBuf)
		ok := err == nil
		if permN < len(permK) {
			permK[permN], permV[permN], permN = act, ok, permN+1
		}
		return ok
	}
	add := func(ok bool, name string, perms ...string) bool {
		for _, p := range perms {
			ok = ok && (p == "" || can(p))
		}
		if ok && out != nil {
			out.Next = append(out.Next, name)
		}
		return ok
	}
	ctrl := func(ok bool, name string, extra ...string) {
		if !ok || !can("control") || !can(name) || !add(true, name, extra...) || !wantInv {
			return
		}
		if name != "resume" && name != "handback" {
			var m M
			if snap != nil {
				m = ct.Pick(name == "takeover", snap.takeoverArg, ct.Pick(name == "cancel", snap.cancelArg, ct.Pick(name == "pause", snap.pauseArg, M(nil))))
			}
			if m == nil {
				m = argM("control", name)
			}
			inv = append(inv, makeInv("run_control", m, nil, nil))
			return
		}
		addPos := func(id string, iter int) {
			p := v.Position{StepID: id, Iteration: iter}
			ct.AddIf(&inv, checkResumePosition(r, &p) == nil, makeInv("run_control", argM("control", name, "resumeAt", p), nil, nil))
		}
		if r.Restore != nil {
			addPos("rollback", r.Restore.Cursor+1)
			return
		}
		ct.Each(r.Plan.Steps, func(s v.Step) { addPos(s.ID, 1) })
		addPos("$end", 1)
	}
	addRB := func(ok bool, perm string, arg M) {
		ct.AddIf(&inv, add(ok, "release_rollback", perm, "rollback") && wantInv, makeInv("release_rollback", arg, nil, nil))
	}
	if r.Finished() {
		if r.Release != nil && r.Release.PromotedAt != nil && r.Restore == nil {
			ok := r.Release.Stable != nil
			if ok && r.Archived {
				_, st, err := e.target(ctx, r.Target, false)
				ok = err == nil && (st.Run == nil || st.Run.Finished()) && st.Application != nil && (st.Application.RecoveryRun == r.ID || st.Application.RecoveryRun == "" && st.Application.Stable != nil && st.Application.Stable.RunID == r.ID && r.Release.Stable != nil)
			}
			addRB(ok, "operation", M{"target": tMeta(r.Target).val, "sourceRunId": r.ID})
		} else {
			addRB(!r.Archived && r.Control.Holder == who && (r.Restore == nil && restorable || r.Restore != nil && r.Restore.State == v.Failed), "control", argM())
			if fp := failedPostRollbackAttempt(r); !r.Archived && r.Control.Holder == who && fp != nil && add(true, "resolve", "control", "resolve") && wantInv {
				inv = append(inv, makeInv("run_control", argM("control", "resolve", "operationId", fp.ID), reqResolve, []string{v.Succeeded}))
			}
		}
		return inv
	}
	mode := r.Control.Mode
	if mode == v.Delegated && r.Control.LeaseUntil != nil && !now.Before(*r.Control.LeaseUntil) {
		return inv
	}
	if waiting && r.Release != nil && independentOf(r, who) && r.Release.ApprovalPolicy.Required() > 0 && can("approve") {
		added := false
		for _, g := range e.gateReviews(r) {
			if g.Status == "Pending" && !hasVoted(g.Votes, who) || g.Status == "Expired" && (g.Deadline == nil || now.Before(*g.Deadline)) && r.Release.Incident == nil {
				ct.DoIf(!added, func() { added = add(true, "run_review") })
				ct.AddIf(&inv, wantInv, makeInv("run_review", argM("stepId", g.StepID, "iteration", g.Iteration, "approvalDigest", g.Digest), reqReview, chReview))
			}
		}
	}
	if choices := coordinationChoicesFast(r, who, now, len(blockers) == 0); len(choices) > 0 && add(slices.Contains(choices, "release") || e.coordinatorAccessSnap(ctx, auth, who, r, snap, can) == nil, "run_coordinate", "coordinate") && wantInv {
		var arg M
		if snap != nil {
			arg = snap.baseArg
		} else {
			arg = argM()
		}
		it := makeInv("run_coordinate", arg, reqModeReason, choices)
		ct.SetIf(&it.Inputs, slices.Contains(choices, "offer"), offerInputs)
		inv = append(inv, it)
	}
	if add(unresolved && ct.Pick(r.Control.Mode == v.Draining, r.Control.Handoff != nil && r.Control.Handoff.Reason != "delegation expired" && (r.Control.Handoff.Subject == who || r.Control.Holder == who), r.Control.Holder == who), "resolve", "control", "resolve") && wantInv {
		for _, id := range unknownIDs {
			inv = append(inv, makeInv("run_control", argM("control", "resolve", "operationId", id), reqResolve, chResolve))
		}
	}
	if mode == v.Draining {
		extra, ok := expiryTakeover(r, who)
		ctrl(ok, "takeover", extra...)
		return inv
	}
	if a := r.Control.Assignment; a != nil {
		if live := assigned(r.Control, now); !live || a.Owner != who || !can("coordinate") {
			rep := live && a.Owner != who || mode == v.Delegated && r.Control.Holder != who
			ctrl(rep || mode != v.Delegated, "takeover", ct.Pick(rep, "replace", ""))
			addRB(r.Control.Holder == who && r.Restore == nil && restorable, "control", argM())
			return inv
		}
	}
	ctrl(mode != v.Delegated, "takeover")
	if r.Control.Holder != who {
		ctrl(mode == v.Delegated, "takeover", "replace")
		return inv
	}
	ctrl(r.Release == nil || r.Restore == nil || r.Restore.State != v.Running, "cancel")
	blocked, hasDecide := r.Release != nil && r.Release.Incident != nil && r.Restore == nil, false
	switch mode {
	case v.Managed:
		if hasDecide = add(waiting && r.Restore == nil && !blocked, "run_decide", "decide"); hasDecide && wantInv {
			canTake, canStop := r.Release == nil && can("takeover"), can("cancel")
			for _, a := range openDec {
				canCont := r.Release == nil || r.Release.Incident == nil && r.Release.ApprovalPolicy.Open(now)
				if canCont && (snap == nil || snap.hasGateReviews) {
					g := e.gateReview(r, a)
					canCont = g == nil || g.Status == "Approved"
				}
				if ent := decideTbl[ct.Pick(r.Release != nil, 1, 0)][ct.Pick(canCont, 1, 0)+ct.Pick(canTake, 2, 0)+ct.Pick(canStop, 4, 0)]; len(ent.ch) > 0 {
					it := makeInv("run_decide", decArg(a), reqDecision, ent.ch)
					it.Inputs = ent.in
					inv = append(inv, it)
				}
			}
		}
		ctrl(true, "pause")
	case v.Delegated:
		ct.AddIf(&inv, add(len(blockers) == 0 && len(r.Steps) < workflow.MaxAttemptHistory, "operation_submit", "operation") && wantInv, makeInv("operation_submit", argM(), reqAction, nil))
		ctrl(true, "renew")
		ctrl(!blocked, "handback")
		ctrl(true, "pause")
	case v.Suspended:
		ctrl(!blocked, "resume")
	}
	if r.Restore == nil && restorable && add(true, "release_rollback", ct.Pick(hasDecide, "decide", "control"), "rollback") && wantInv {
		ct.AddIf(&inv, !hasDecide, makeInv("release_rollback", argM(), nil, nil))
		for _, a := range ct.Pick(hasDecide, openDec, nil) {
			inv = append(inv, makeInv("release_rollback", decArg(a), nil, nil))
		}
	}
	return inv
}
func makeFact(a v.Attempt) attemptFact {
	f := attemptFact{BusinessVerdict: a.BusinessVerdict, PolicyVersion: a.PolicyVersion, ID: a.ID, Step: a.StepID, Action: a.Type, Actor: a.Actor, State: a.State, Iteration: a.Iteration, Attempt: a.Number, Revision: a.Revision, Epoch: a.Epoch, Manual: a.Manual, Dispatched: a.Sent, Code: a.Code, Message: a.Message, RetryAt: a.RetryAt, Deadline: a.Deadline, UndoOf: a.UndoOf, Evidence: a.Evidence, Decision: a.Decision, DecidedBy: a.DecidedBy, Reason: a.DecisionReason, EvidenceRefs: a.EvidenceRefs}
	if a.Job != nil {
		f.Effect, f.Template = &a.Job.Effect, a.Job.Template
		if a.Job.Hook != nil || workflow.IsHookAttempt(a) {
			f.JobName, f.JobUID, f.ExitCode = a.Job.Name, a.Job.UID, a.Job.ExitCode
			if a.Job.Hook != nil {
				f.HookStage, f.HookOutcome, f.HookSummary, f.HookMetrics = a.Job.Hook.Stage, a.Job.Hook.Outcome, a.Job.Hook.Summary, a.Job.Hook.Metrics
			}
		}
	}
	if f.HookStage == "" {
		if stage, ok := workflow.HookStageOfAttempt(a); ok {
			f.HookStage = stage
		}
	}
	ct.SetIf(&f.Resource, a.Change != nil, ct.Deref(a.Change).Resource.String())
	return f
}
func (e *Engine) explainWithLatest(r *v.Run, latest map[string]int) []diagnosis {
	issues := []diagnosis{}
	ct.AddIf(&issues, r.Repair != nil && r.Repair.Error != "", diagnosis{Code: ct.Deref(r.Repair).Error, Detail: "Stable verification did not complete.", Recovery: "Use app_repair with mode=preview. Check current ownership and authorization before approving another repair."})
	ct.AddIf(&issues, r.Release != nil && r.Release.Incident != nil, diagnosis{Code: ct.Deref(ct.Deref(r.Release).Incident).Code, Detail: ct.Deref(ct.Deref(r.Release).Incident).Reason, Recovery: "Inspect release.incident and rollback progress, then verify the stable version with app_inspect (view=live)."})
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.UndoOf == "" && !a.Manual && (latest != nil && latest[a.StepID] != i || latest == nil && workflow.Latest(r, a.StepID) != a) {
			continue
		}
		d := diagnosis{OperationID: a.ID, Code: a.Code, Detail: a.Message}
		switch {
		case a.State == v.Unknown:
			d.Recovery = "Verify the original operation before resolving. Do not resend a possibly applied write."
		case a.State == v.Waiting && a.Type == "decision" && r.Restore == nil && (r.Release == nil || r.Release.Incident == nil):
			d.Code, d.Recovery = "DECISION_REQUIRED", "Check external evidence for this stage and answer the current decision before its deadline."
			if r.Release != nil && !r.Release.ApprovalPolicy.Open(e.now()) {
				d.Code, d.Recovery = "WINDOW_CLOSED", "Check the UTC window and original deadline. Use an authorized rollback if the release cannot wait."
			} else if g := e.gateReview(r, a); g != nil && g.Status != "Approved" {
				p := gateDiagMap[g.Status]
				d.Code, d.Recovery = cmp.Or(p[0], "APPROVAL_STALE"), cmp.Or(p[1], "Refresh the review. The original deadline still applies.")
			}
		case a.State != v.Waiting && a.RetryAt != nil && !r.Finished():
			d.Recovery = "A retry is already scheduled. Wait for its outcome."
		case a.State == v.Failed || a.State == v.Cancelled && a.Sent:
			isHook := workflow.IsHookAttempt(*a) || a.Job != nil && a.Job.Hook != nil
			if isHook && a.Job != nil && a.Job.Hook != nil && a.Job.Hook.Summary != "" {
				d.Detail = a.Job.Hook.Summary
			}
			d.Code, d.Recovery = cmp.Or(d.Code, a.State), firstCode(
				a.Code == "RESOURCE_DRIFT", "Compare app_inspect with the saved fields, reconcile the conflict and resume or retry rollback.",
				isHook && a.UndoOf == "hook:postRollback", "Inspect run_context.hooks for postRollback failure details. Verify stable health, fix the issue and retry release_rollback, or resolve with evidence after confirming stability.",
				isHook && a.OnFailure == "review", "Inspect run_context.hooks for postPromote hook details before answering review100. Roll back with release_rollback on regression, or continue only with verified external evidence before decisionDeadline.",
				isHook, "Inspect run_context.hooks for lifecycle hook evidence and address the failure before retrying.",
				a.UndoOf != "", "Correct the failed rollback item and retry rollback. Its completed prefix is retained.",
				a.Job != nil, "Check external logs and the effect receipt. A Job exit alone may not confirm completion.",
				a.Code == "FORBIDDEN", "Review the current actor's effective grant for this action and resource.",
				true, "Inspect the operation and target before continuing.",
			)
		default:
			continue
		}
		issues = append(issues, d)
	}
	rec := firstCode(!r.Finished() && r.Control.Mode == v.Draining, "Wait for in-flight operations or resolve unknown outcomes before the next writer takes over.", !r.Finished() && r.Control.Mode == v.Delegated, "The holder can operate, renew or hand back using this control epoch.", !r.Finished() && r.Control.Mode == v.Suspended, ct.Pick(r.Release != nil && r.Release.Incident != nil && r.Restore == nil, "The circuit is open. Roll back recorded changes, or cancel if no changes were made.", "Resolve blockers, then select a permitted resume position or request takeover."))
	ct.AddIf(&issues, rec != "", diagnosis{Code: strings.ToUpper(r.Control.Mode), Detail: ct.Pick(r.Control.Mode == v.Delegated, r.Control.Holder, r.Control.Reason), Recovery: rec})
	return issues
}
func (e *Engine) Context(ctx context.Context, who, id, view string) (out M, err error) {
	defer ct.Catch(&err)
	fail(!ct.OneOf(view, "", "summary", "full"), 400, "INVALID_ARGUMENT", "unknown context view")
	r, snap := e.readRunSnap(store.Polling(ctx), who, id, view != "full")
	return e.contextView(ctx, ct.Must(e.readAccess(ctx, who, r.Target)), who, view, r, snap), nil
}
func (e *Engine) WaitContext(ctx context.Context, who, id, view, after string, wait time.Duration, until string) (out M, err error) {
	if after == "" && wait == 0 && until == "" {
		return e.Context(ctx, who, id, view)
	}
	defer ct.Catch(&err)
	fail(!ct.OneOf(view, "", "summary", "full"), 400, "INVALID_ARGUMENT", "unknown context view")
	r, wake := ct.Must2(e.awaitSnapshot(ctx, who, id, after, wait, until, true))
	out = e.contextView(ctx, ct.Must(e.readAccess(ctx, who, r.Target)), who, view, r, nil)
	out["reason"], out["timedOut"], out["changed"] = wake.Reason, wake.TimedOut, wake.Changed
	return out, nil
}
func (e *Engine) contextView(ctx context.Context, auth policy.Access, who, view string, r *v.Run, snap *targetSnap) M {
	full := view == "full"
	if !full && snap != nil {
		inv, out := e.runActions(ctx, auth, who, r, snap, nil, true), maps.Clone(snap.ctxTmpl)
		put(out, snap.cluster != e.Cluster, "cluster", e.Cluster)
		out["caller"], out["actions"] = who, inv
		if !snap.issuesStatic {
			out["issues"] = e.explainWithLatest(r, nil)
		}
		if !snap.outcomeStatic {
			out["outcome"] = deliveryOutcome(r, e.now())
		}
		if snap.hasGateReviews {
			out["reviews"] = e.gateReviews(r)
		}
		return out
	}
	var d v.Response
	inv, facts, applied, assessments, remIDs, pending := e.runActions(ctx, auth, who, r, snap, &d, true), ct.Pick[[]attemptFact](full, []attemptFact{}, nil), []M{}, []M{}, []string{}, []M{}
	r = d.Run
	for i, a := range r.Steps {
		keep := ct.OneOf(a.State, v.Unknown, v.Started, v.Waiting)
		ct.AddIf(&facts, ct.Pick(full, keep || i >= len(r.Steps)-8 || a.RetryAt != nil, keep || (a.Manual || a.Job != nil) && i == len(r.Steps)-1), makeFact(a))
		ct.AddIf(&applied, full && a.Change != nil && a.State == v.Succeeded, M{"operationId": a.ID, "stepId": a.StepID, "type": a.Type, "resource": ct.Deref(a.Change).Resource.String(), "uid": ct.Deref(a.Change).UID, "removed": ct.Deref(a.Change).Remove, "undoOf": a.UndoOf})
		ct.AddIf(&assessments, full && a.BusinessVerdict != "", M{"stepId": a.StepID, "iteration": a.Iteration, "reportedBy": a.DecidedBy, "at": a.EndedAt, "verdict": a.BusinessVerdict, "reason": a.DecisionReason, "evidenceRefs": a.EvidenceRefs})
	}
	if !r.Finished() && r.Restore == nil {
		for i, s := range r.Plan.Steps {
			if a := workflow.Latest(r, s.ID); !workflow.Settled(s, a) {
				ct.AddIf(&remIDs, !full, s.ID)
				if full {
					p := M{"stepId": s.ID, "type": s.Action.Type, "needs": workflow.Needs(r.Plan, i)}
					putIf(p, s.Action.Resource().Kind != "", "resource", s.Action.Resource().String(), a != nil, "iteration", ct.Deref(a).Iteration, a != nil, "state", ct.Deref(a).State, a != nil && a.Deadline != nil, "deadline", ct.Deref(a).Deadline)
					pending = append(pending, p)
				}
			}
		}
	}
	out := e.buildBaseCtx(r, d.Blockers, remIDs, facts, nil, cursor(r), false, false, false)
	out["caller"], out["actions"], out["issues"], out["outcome"] = who, inv, e.explainWithLatest(r, nil), deliveryOutcome(r, e.now())
	put(out, r.Release != nil, "reviews", e.gateReviews(r))
	if full {
		delete(out, "remainingSteps")
		out["run"], out["nextActions"], out["activeSteps"], out["createdAt"], out["remaining"], out["recentEvents"], out["attempts"], out["appliedChanges"], out["assessmentHistory"] = r, d.Next, d.Active, r.Created, pending, append([]v.Record{}, r.History[max(0, len(r.History)-8):]...), facts, applied, assessments
		putOpt(out, "release", r.Release, "rollback", r.Restore, "repair", r.Repair, "protect", r.Plan.Protect)
	}
	return out
}
func waitingSteps(r *v.Run) []attemptFact {
	steps := []attemptFact{}
	ct.Each(r.Steps, func(a v.Attempt) { ct.AddIf(&steps, a.State == v.Waiting && a.Type == "decision", makeFact(a)) })
	return steps
}
func (e *Engine) Diagnose(ctx context.Context, who string, t v.Target) (out M, err error) {
	defer ct.Catch(&err)
	auth, s := e.targetRead(ctx, who, t)
	spec, dig, aerr := e.appSpec(ctx, t)
	return e.diagnose(ctx, who, t, auth, s, spec, dig, aerr)
}
func (e *Engine) diagnose(ctx context.Context, who string, t v.Target, auth policy.Access, s v.TargetState, spec v.Application, digest string, err error) (M, error) {
	out, tArgs, issues, acts := M{"target": t, "checkedAt": e.now(), "latestSequence": s.Feed.Sequence}, M{"namespace": t.Namespace, "app": t.App}, []diagnosis{}, []invocation{}
	add := func(kv ...any) {
		for i := 0; i < len(kv); i += 5 {
			ok, tool, args := kv[i].(bool), kv[i+3].(string), kv[i+4]
			ct.AddIf(&issues, ok, diagnosis{Code: kv[i+1].(string), Recovery: kv[i+2].(string)})
			ct.AddIf(&acts, ok && tool != "", makeInv(tool, ct.Pick(args != nil, func() M { return args.(M) }, func() M { return tArgs })(), nil, nil))
		}
	}
	if r := s.Run; r != nil {
		run := M{"runId": r.ID, "runState": r.State, "finished": r.Finished(), "revision": r.Revision, "control": r.Control, "submittedBy": r.Subject, "outcome": deliveryOutcome(r, e.now()), "cursor": cursor(r), "waiting": waitingSteps(r), "blockingOperations": r.Blockers(), "recentEvents": r.History[max(0, len(r.History)-5):], "reviews": e.gateReviews(r)}
		putOpt(run, "externalTaskId", r.ExternalTaskID, "rollback", r.Restore)
		putIf(run, r.Release != nil, "version", ct.Deref(r.Release).Candidate.Version, r.Release != nil, "result", ct.Deref(r.Release).Result, r.Release != nil && r.Release.Incident != nil, "incident", ct.Deref(ct.Deref(r.Release).Incident), r.Release != nil && r.Release.Protection != nil, "protection", ct.Deref(r.Release).Protection)
		out["run"], issues, acts = run, append(issues, e.explainWithLatest(r, nil)...), append(acts, e.runActions(ctx, auth, who, r, nil, nil, true)...)
	}
	if a := s.Approval; a != nil {
		st := approvalStatus(a, e.now())
		out["approvalStatus"] = M{"status": st, "proposal": a}
		add(st == "Pending", "APPROVAL_PENDING", "Check independent votes and expiry before issuing a managed change.", "approval_get", nil)
	}
	put(out, s.Application != nil, "application", s.Application)
	add(s.Application != nil && s.Application.RecoveryRun != "", "RECOVERY_REQUIRED", "Inspect the recovery run and outstanding effects. Do not submit a new version.", "run_context", M{"runId": ct.Deref(s.Application).RecoveryRun}, s.CapacityWarning, "CAPACITY_WARNING", "Review protected versions and storage capacity.", "retention_status", nil)
	if canAct(ctx, auth, who, t, "delivery") {
		q, p := &s.Feed.Webhook, &s.Feed.Incidents
		out["delivery"] = M{"pending": q.Pending + p.Pending, "deadCount": q.DeadCount + p.DeadCount, "lastError": q.Delivery.LastError, "incidentLastError": p.Delivery.LastError}
		add(p.DeadCount != 0 || p.Delivery.LastError != "", "DELIVERY_DEGRADED", "Check incident delivery and confirm receiver deduplication before retrying.", "webhook_status", M{"namespace": t.Namespace, "app": t.App, "lane": "incident"}, q.DeadCount != 0 || q.Delivery.LastError != "", "DELIVERY_DEGRADED", "Check standard delivery and confirm receiver deduplication before retrying.", "webhook_status", M{"namespace": t.Namespace, "app": t.App, "lane": "standard"})
		policyDegraded := false
		if werr := e.walk(ctx, store.NotificationDeliveries, func(row store.Record) {
			spec, nd := dec[v.NotificationDeliverySpec, v.NotificationDeliveryStatus](row)
			if spec.Target == t && (nd.Standard.DeadCount != 0 || nd.Standard.Delivery.LastError != "" || nd.Incidents.DeadCount != 0 || nd.Incidents.Delivery.LastError != "") {
				policyDegraded = true
			}
		}); werr == nil && policyDegraded {
			add(true, "POLICY_DELIVERY_DEGRADED", "Inspect notification_status for failing or dead-lettered policy destinations and replay by eventId after fixing the receiver.", "notification_status", nil)
		}
	}
	isManaged := !(errors.Is(err, store.NotFound) && s.Application == nil)
	cov, hasPolicies := e.notificationCoverage(ctx, t, spec.Labels, isManaged)
	out["notifications"] = cov
	add(hasPolicies && !cov.Covered, "NO_NOTIFICATION_COVERAGE", "Configure a NotificationPolicy covering this target or run notification_preview to inspect excluded policies.", "notification_preview", nil)
	if errors.Is(err, store.NotFound) && s.Application == nil {
		out["managed"] = false
	} else if err != nil {
		add(true, "DECLARATION_UNAVAILABLE", "Check the application declaration and authorization.", "app_inspect", nil)
	} else {
		view, _, ierr := e.inspect(ctx, who, spec, digest, &s)
		out["managed"], out["inspection"] = true, view
		drifted := ierr == nil && ct.OneOf(view.Status, "Drifted", "Unhealthy")
		add(ierr != nil, "OBSERVATION_UNAVAILABLE", "Refresh the live deployment, service and routing evidence.", "app_inspect", nil, drifted, "STABLE_DRIFT", "Inspect the current repair preview and the blocked reason. Recheck health after any repair.", "app_repair", M{"mode": "preview", "target": t}, ierr == nil && !drifted && view.Blocked == "NO_STABLE_VERSION", "NO_STABLE_VERSION", "Check the catalog or inspect an adoption baseline.", "app_inspect", nil)
		if s.Application != nil && s.Application.Stable != nil {
			if inspectable(&s) == "" {
				report, rerr := e.checkArtifacts(ctx, application{spec: spec, digest: digest, state: *s.Application}, "")
				put(out, rerr == nil, "readiness", report)
				add(rerr != nil, "READINESS_UNKNOWN", "Recheck registry access, versioned configuration and rollback snapshots.", "rollback_readiness", nil, rerr == nil && !report.Ready, "ARTIFACT_UNAVAILABLE", "Check each image and config status before relying on a fresh pull.", "rollback_readiness", nil)
			} else {
				put(out, s.Readiness != nil && s.Readiness.Generation == s.Application.Generation, "lastReadiness", s.Readiness)
			}
		}
	}
	out["issues"], out["actions"] = issues, acts
	_, err = e.readAccess(ctx, who, t)
	return ct.Pick(err == nil, out, nil), err
}
func deliveryOutcome(r *v.Run, now time.Time) v.DeliveryOutcome {
	if r.Finished() && r.Release != nil && r.Release.FinalOutcome != nil {
		return *r.Release.FinalOutcome
	}
	out := v.DeliveryOutcome{DeliveryOutcome: ct.Pick(r.Finished(), r.State, "InProgress"), BusinessVerdict: "NotEvaluated", ExternalTaskID: r.ExternalTaskID, Recovery: "NotRequired", ResourceVerification: "NotVerified", RequiresAction: len(runWork(r, now)) > 0}
	ct.SetIf(&out.DurationSeconds, r.Finished(), max(0, int64(ct.Deref(r.EndedAt).Sub(r.Created)/time.Second)))
	ct.SetIf2(&out.RollbackScope, &out.Recovery, r.Restore != nil, v.RollbackScope, ct.Pick(ct.Deref(r.Restore).State == v.Completed, ct.Pick(r.Finished() && r.State == v.Completed, v.Succeeded, v.Running), ct.Deref(r.Restore).State))
	ct.SetIf(&out.DeliveryOutcome, r.Restore != nil && r.Restore.State == v.Completed && out.Recovery == v.Succeeded, "Restored")
	ct.SetIf(&out.RequestedVersion, r.Repair != nil, ct.Deref(r.Repair).Preview.StableVersion)
	ct.DoIf(r.Repair != nil && r.State == v.Completed && r.Finished(), func() {
		out.ResourceVerification, out.DeliveryOutcome, out.StableVersion = "Passed", "Repaired", out.RequestedVersion
	})
	ct.Each(runLimits(r), func(l v.RollbackLimit) {
		out.RollbackScope, out.ExternalReviewRequired = v.RollbackScope, out.ExternalReviewRequired || !l.ReceiptRecorded || r.Restore != nil
	})
	if rel := r.Release; rel != nil {
		out.RollbackScope, out.RequestedVersion, out.DeliveryOutcome = v.RollbackScope, rel.Candidate.Version, cmp.Or(rel.Result, out.DeliveryOutcome)
		ct.SetIf2(&out.PreviousVersion, &out.StableVersion, rel.Stable != nil, ct.Deref(rel.Stable).Version, ct.Deref(rel.Stable).Version)
		ct.SetIf(&out.StableVersion, rel.PromotedAt != nil && rel.Result != "Restored" || ct.OneOf(rel.Result, "Adopted", "Rebaselined"), rel.Candidate.Version)
		ct.DoIf(r.Restore != nil && r.Restore.SourceRunID != "", func() { out.PreviousVersion, out.RequestedVersion = rel.Candidate.Version, out.StableVersion }, func() { ct.SetIf(&out.StableVersion, rel.Result != "Restored", rel.Candidate.Version) })
		if rel.Rebaseline != nil {
			out.PreviousVersion, out.DriftStatus = rel.Rebaseline.Previous.Version, "Healthy"
		}
		ct.SetIf(&out.Circuit, rel.Incident != nil, ct.Deref(rel.Incident).Code)
		ct.Each(r.Steps, func(a v.Attempt) {
			ct.SetIf2(&out.BusinessVerdict, &out.VerdictSource, a.Type == "decision" && a.State == v.Succeeded && a.BusinessVerdict != "" && (a.BusinessVerdict != "Passed" || a.StepID == "review100" && a.Decision == "continue"), a.BusinessVerdict, "ExternalAgent")
		})
		ct.SetIf(&out.ResourceVerification, rel.Result == "Promoted" && r.Finished() && r.State == v.Completed && r.Restore == nil && rel.Incident == nil || ct.OneOf(rel.Result, "Adopted", "Rebaselined") && r.Finished() || rel.Result == "Restored" && out.Recovery == v.Succeeded, "Passed")
		ct.SetIf2(&out.RequiresAction, &out.Recovery, rel.Result == "RecoveryRequired", true, ct.Pick(r.Restore == nil, "Required", out.Recovery))
	}
	return out
}
func (e *Engine) CompactReceipt(reply v.Response) v.Response {
	if r := reply.Run; r != nil {
		finished, outcome := r.Finished(), deliveryOutcome(r, e.now())
		reply.Cursor, reply.ExternalTaskID, reply.Archived, reply.Mode, reply.LeaseUntil, reply.Finished, reply.Outcome, reply.RollbackLimits = cursor(r), r.ExternalTaskID, r.Archived, r.Control.Mode, r.Control.LeaseUntil, &finished, &outcome, runLimits(r)
	}
	reply.Run, reply.Next, reply.Active, reply.Blockers = nil, nil, nil, nil
	return reply
}
func (e *Engine) Pending(ctx context.Context, who string, t *v.Target, after string, limit int) (M, error) {
	return e.workQuery(ctx, who, t, after, limit, 0, "pending")
}
func (e *Engine) Actionable(ctx context.Context, who string, t *v.Target, after string, limit int, wait time.Duration) (M, error) {
	return e.workQuery(ctx, who, t, after, limit, wait, "actionable")
}
func (e *Engine) workQuery(ctx context.Context, who string, t *v.Target, after string, limit int, wait time.Duration, view string) (out M, err error) {
	defer ct.Catch(&err)
	curOK := after == "" || t == nil && view == "pending" && validTargetCursor(after)
	if p := strings.SplitN(after, "-", 4); !curOK && t == nil && view == "actionable" && len(p) == 4 && p[0] == "act" && len(p[1]) == 1 && p[1] >= "0" && p[1] <= "3" && len(p[2]) == 19 {
		stamp, serr := strconv.ParseInt(p[2], 10, 64)
		curOK = serr == nil && stamp >= 0 && validTargetCursor(p[3])
	}
	limit = pageArgs(limit, 20, wait, curOK, ct.Pick(view == "actionable", "use an actionable fleet cursor, a valid page size and at most 30 seconds", "pending work uses a fleet target cursor only"))
	ct.DoIf(t != nil, func() { ct.Check(workflow.Target(*t)) })
	read := func(ctx context.Context) (M, error) {
		if t == nil {
			return e.inboxPage(ctx, who, "", after, limit, view)
		}
		items := []M{}
		rerr := ct.Try(func() {
			auth, s := e.targetRead(ctx, who, *t, "subscribe")
			work := ct.Pick(view == "actionable", func() []v.PendingWork { return e.actionable(ctx, auth, who, *t, &s) }, func() []v.PendingWork { return e.pendingWork(&s) })()
			ct.AddIf(&items, len(work) > 0, M{"target": *t, "pending": work})
		})
		return ct.Pick[M](rerr == nil, M{"items": items}, nil), rerr
	}
	return ct.Pick(view == "actionable", func() (M, error) { return e.waitInbox(ctx, after, wait, read) }, func() (M, error) { return read(ctx) })()
}
func (e *Engine) pendingWork(s *v.TargetState) (out []v.PendingWork) {
	now := e.now()
	ct.DoIf(s.Run == nil || s.Run.Repair == nil || !s.Run.Finished() || s.FailedRepair != "", func() { out = runWork(s.Run, now) }, func() { ct.EachPtr(out, func(w *v.PendingWork) { w.ExternalTaskID = s.Run.ExternalTaskID }) })
	if a := s.Approval; a != nil {
		st := approvalStatus(a, now)
		ct.AddIf(&out, ct.OneOf(st, "Pending", "Approved"), v.PendingWork{Type: "approval", Status: st, Digest: a.Digest, Deadline: &a.Deadline})
	}
	if app := s.Application; app != nil {
		ct.AddIf(&out, app.RecoveryRun != "" && (s.Run == nil || app.RecoveryRun != s.Run.ID), v.PendingWork{Type: "recovery", RunID: app.RecoveryRun, Status: "RecoveryRequired"})
		if x := s.Inspection; x != nil && app.Generation == x.Generation && app.Mode == "active" && x.Mode != "ignore" && (s.Run == nil || s.Run.Finished()) {
			ct.AddIf(&out, s.OpenDrift != "" || x.Status == "Drifted", v.PendingWork{Type: "drift", Digest: s.OpenDrift, Status: x.Status, RunID: x.StableRunID, Code: x.Blocked})
			ct.AddIf(&out, s.OpenDrift == "" && ct.OneOf(x.Status, "Unhealthy", "Unknown"), v.PendingWork{Type: "health", Status: x.Status, RunID: x.StableRunID, Code: x.Blocked})
		}
	}
	return out
}
func runWork(r *v.Run, now time.Time) (out []v.PendingWork) {
	if r == nil {
		return nil
	}
	if r.Finished() {
		ct.AddIf(&out, r.Release != nil && r.Release.Result == "RecoveryRequired" || r.Restore != nil && r.Restore.State == v.Failed || r.Repair != nil && r.State != v.Completed, v.PendingWork{Type: "recovery", RunID: r.ID, Status: "RecoveryRequired"})
		return out
	}
	ct.Each(r.Steps, func(a v.Attempt) {
		ct.AddIf(&out, a.State == v.Unknown, v.PendingWork{Type: "resolution", RunID: r.ID, OperationID: a.ID, StepID: a.StepID, Iteration: a.Iteration, Status: a.State, Code: a.Code})
	})
	if len(out) > 0 || r.Control.Mode == v.Delegated && len(r.Blockers()) > 0 {
		return out
	}
	if ct.OneOf(r.Control.Mode, v.Suspended, v.Delegated) {
		work := v.PendingWork{Type: "intervention", RunID: r.ID, Status: r.Control.Mode, Deadline: r.Control.LeaseUntil, Code: ct.Pick(r.Control.Reason == "delegation expired" || r.Control.LeaseUntil != nil && !now.Before(*r.Control.LeaseUntil), "LEASE_EXPIRED", "")}
		ct.SetIf(&work.Deadline, r.Release != nil && r.Release.Protection != nil && r.Release.Incident == nil && (work.Deadline == nil || r.Release.Protection.Deadline.Before(*work.Deadline)), new(ct.Deref(ct.Deref(r.Release).Protection).Deadline))
		return append(out, work)
	}
	if r.Control.Mode != v.Draining && r.Restore == nil && (r.Release == nil || r.Release.Incident == nil) {
		for i := range r.Steps {
			s := &r.Steps[i]
			ct.AddIf(&out, s.State == v.Waiting && s.Type == "decision" && (s.Deadline == nil || now.Before(*s.Deadline)), v.PendingWork{Type: "decision", RunID: r.ID, StepID: s.StepID, Iteration: s.Iteration, Status: s.State, Deadline: s.Deadline})
		}
	}
	return out
}
func workKey(w v.PendingWork, t v.Target) string {
	pri, ok := workPri[w.Type]
	return fmt.Sprintf("act-%d-%019d-%s", ct.Pick(ok, pri, 2), ct.Pick(w.Deadline != nil, ct.Deref(w.Deadline).UnixNano(), int64(1<<63-1)), applicationName(t))
}
func (e *Engine) actionable(ctx context.Context, auth policy.Access, who string, t v.Target, s *v.TargetState) (out []v.PendingWork) {
	can, r, now, choices := func(k string) bool { return canAct(ctx, auth, who, t, k) }, s.Run, e.now(), []invocation(nil)
	add := func(ok bool, w v.PendingWork, tool, act string) {
		if ok {
			role := ct.ToolRole(tool)
			w.Tool, w.Action, w.RequiresRole = tool, act, ct.Pick(role != "core", role, "")
			out = append(out, w)
		}
	}
	ct.Each(e.pendingWork(s), func(w v.PendingWork) {
		if w.Type == "approval" {
			a, tool := s.Approval, scopeTool[s.Approval.Scope]
			add(w.Status == "Pending" && a.Subject != who && !hasVoted(a.Votes, who) && can("approve"), w, "approval_review", "review")
			add(tool != "" && w.Status == "Approved" && a.Subject == who && can(a.Scope) && (a.Scope != "release" || can("submit")) && a.Policy.Open(now), w, tool, "apply")
			return
		}
		if w.Type == "drift" || w.Type != "health" && r != nil && r.ID == w.RunID && r.Repair != nil {
			add((w.Type != "drift" || s.Inspection != nil && ct.OneOf(s.Inspection.Mode, "approval", "auto")) && can("repair"), w, "app_repair", "preview")
			return
		}
		if w.Type == "health" || r == nil || r.ID != w.RunID {
			return
		}
		ct.DoIf(choices == nil, func() { choices = e.runActions(ctx, auth, who, r, nil, nil, true) })
		choose := func(tool, mode, act string) bool {
			ok := slices.ContainsFunc(choices, func(a invocation) bool {
				return a.Tool == tool && (mode == "" || a.Arguments["control"] == mode || slices.Contains(a.Choices, mode))
			})
			add(ok && act != "", w, tool, act)
			return ok
		}
		switch {
		case w.Type == "resolution":
			choose("run_control", "resolve", "resolve")
		case w.Type == "decision" && choose("run_review", "", ""):
			w.Type = "review"
			add(true, w, "run_review", "review")
		case assigned(r.Control, now) && r.Control.Assignment.Owner != who:
			if a := r.Control.Assignment; a.OfferedTo == who && choose("run_coordinate", "accept", "") {
				w.Type, w.Deadline = "offer", ct.Pick(w.Deadline == nil || a.Until.Before(*w.Deadline), &a.Until, w.Deadline)
				add(true, w, "run_coordinate", "accept")
			}
		case r.Control.Holder != who || r.Control.Assignment != nil && !assigned(r.Control, now):
			choose("run_coordinate", "claim", "claim")
		case w.Type == "decision" && choose("run_decide", "continue", "decide"):
		case w.Type == "decision" && choose("release_rollback", "", ""):
			g := e.gateReview(r, workflow.Latest(r, w.StepID))
			add(g == nil || g.Status != "Pending", w, "release_rollback", "rollback")
		default:
			_ = choose("run_control", "handback", "handback") || choose("run_control", "resume", "resume") || choose("release_rollback", "", "rollback")
		}
	})
	slices.SortStableFunc(out, func(a, b v.PendingWork) int { return strings.Compare(workKey(a, t), workKey(b, t)) })
	return out
}
func (e *Engine) List(ctx context.Context, who, kind, after string, limit int, t *v.Target) (Page, error) {
	return e.ListByTask(ctx, who, kind, after, limit, t, "", "")
}
func (e *Engine) ListView(ctx context.Context, who, kind, after string, limit int, t *v.Target, view string) (Page, error) {
	return e.ListByTask(ctx, who, kind, after, limit, t, view, "")
}
func (e *Engine) ListByTask(ctx context.Context, who, kind, after string, limit int, t *v.Target, view, external string) (res Page, err error) {
	defer ct.Catch(&err)
	failAny(external != "" && !externalTaskPattern.MatchString(external), 400, "INVALID_ARGUMENT", "invalid externalTaskId", view != "" && (kind != store.Requests || !ct.OneOf(view, "unresolved", "recent")), 400, "INVALID_ARGUMENT", "unknown request view", view != "" && after != "" && (len(after) != 63 || after[18:23] != ".req-" || ct.ErrOnly(strconv.ParseUint(after[:18], 10, 64)) != nil || ct.ErrOnly(hex.DecodeString(after[23:])) != nil), 400, "INVALID_PAGE", "use the returned request cursor")
	ct.Ensure(ct.OneOf(kind, store.Runs, store.Requests), store.NotFound)
	limit, auth, allowed, active, res := pageArgs(limit, 30, 0, true, "limit must be in 1..100"), ct.Must(policy.Snapshot(ctx, e.Policy)), map[v.Target]bool{}, map[v.Target]*targetSnap(nil), Page{Items: []Summary{}}
	res.Items, res.Next = walkPage(e, ctx, kind, after, limit, func(s Summary) string { return s.Cursor }, func(row store.Record, p *orderedPage[Summary]) {
		req(view == "" && !p.accepts(row.Name), nil)
		var item Summary
		if kind == store.Requests {
			reqRow, st := dec[v.Request, v.RequestState](row)
			req(reqRow.Subject != who, nil)
			cur := ct.Pick(view != "", strconv.FormatInt(999999999999999999-reqRow.Received.UnixMicro(), 10)+"."+row.Name, row.Name)
			item = Summary{ExternalTaskID: reqRow.ExternalTaskID, RunID: reqRow.RunID, RequestID: reqRow.ID, Kind: reqRow.Command.Kind, Digest: reqRow.Digest, OperationID: st.OperationID, Target: reqRow.Target, Created: reqRow.Received, Expires: &reqRow.Expires, State: cmp.Or(st.State, "Pending"), Cursor: cur}
		} else {
			run := decStat[releaseView](row)
			req(run.ID == "", nil)
			item = Summary{ExternalTaskID: run.ExternalTaskID, RunID: run.ID, Target: run.Target, Created: run.Created, State: run.State, Revision: run.Revision, Cursor: row.Name}
		}
		req(view != "" && !p.accepts(item.Cursor) || external != "" && item.ExternalTaskID != external || t != nil && item.Target != *t, nil)
		_, seen := allowed[item.Target]
		ct.DoIf(!seen, func() { allowed[item.Target] = ct.Must(canTargetErr(ctx, auth, who, item.Target, "read")) })
		req(!allowed[item.Target], nil)
		if view == "unresolved" && item.State != "Pending" {
			req(item.State != "Applied" || item.RunID == "", nil)
			if active == nil {
				active = map[v.Target]*targetSnap{}
				visit := func(r store.Record) {
					req(r.Name == watermark, nil)
					rt := decSpec[v.Target](r)
					ct.Ensure(r.Name == tMeta(rt).id && (t == nil || rt == *t), errTargetMismatch)
					active[rt] = e.targetSnap(r, rt)
				}
				if t == nil {
					ct.Check(e.walk(ctx, store.Targets, visit))
				} else if r, gerr := e.DB.Get(ctx, store.Targets, tMeta(*t).id); noNF(gerr) {
					visit(r)
				}
			}
			snap := active[item.Target]
			req(snap == nil, nil)
			r := snap.state.Run
			open := r != nil && r.ID == item.RunID && (!r.Finished() || r.Restore != nil && r.Restore.State == v.Failed || r.Repair != nil && snap.state.FailedRepair != "")
			req(!open && (snap.state.Application == nil || snap.state.Application.RecoveryRun != item.RunID), nil)
			item.RunState = ct.Pick(open, ct.Deref(r).State, "RecoveryRequired")
		}
		p.add(item)
	})
	return res, nil
}
func (e *Engine) watch(id string) (<-chan struct{}, func()) {
	e.watchMu.Lock()
	ct.SetIf(&e.watchers, e.watchers == nil, map[string]*runWatch{})
	w := e.watchers[id]
	ct.DoIf(w == nil, func() { w = &runWatch{changed: make(chan struct{})} }, func() { e.watchers[id] = w })
	w.count++
	e.watchMu.Unlock()
	return w.changed, func() {
		e.watchMu.Lock()
		w.count--
		delMap(e.watchers, w.count == 0 && e.watchers[id] == w, id)
		e.watchMu.Unlock()
	}
}
func (e *Engine) broadcast(id string) {
	e.watchMu.Lock()
	ct.DoIf(e.watchers[id] != nil, func() { close(e.watchers[id].changed) }, func() { delete(e.watchers, id) })
	e.watchMu.Unlock()
}
func cursor(r *v.Run) string {
	var buf [96]byte
	return string(strconv.AppendBool(append(strconv.AppendInt(append(append(buf[:0], r.ID...), '.'), r.Sequence, 10), '.'), r.Archived))
}
func (e *Engine) Changes(ctx context.Context, who, id, after string, wait time.Duration) (Delta, error) {
	return e.Watch(ctx, who, id, after, wait, "")
}
func (e *Engine) Watch(ctx context.Context, who, id, after string, wait time.Duration, until string) (Delta, error) {
	_, d, err := e.awaitSnapshot(ctx, who, id, after, wait, until, false)
	return d, err
}
func (e *Engine) snapshotStep(pctx context.Context, ent *targetMeta, who, id string, after *string, wait time.Duration, until string, filtered, readOnly, full, final bool) (*v.Run, Delta, bool, error) {
	r, cur := (*v.Run)(nil), ""
	if readOnly {
		row, gerr := e.DB.Get(pctx, store.Targets, ent.id)
		if gerr != nil {
			return nil, Delta{}, false, e.runReadError(pctx, who, id, gerr)
		}
		if c, ok := getVer(&e.targets, row); ok && c.target == ent.target {
			if c.state.Run != nil && c.state.Run.ID == id {
				r, cur = c.state.Run, c.cursor
			}
		} else if perr := ct.Try(func() {
			if snap := e.targetSnap(row, ent.target); snap.state.Run != nil && snap.state.Run.ID == id {
				r, cur = snap.state.Run, snap.cursor
			}
		}); perr != nil {
			return nil, Delta{}, false, perr
		}
	}
	if r == nil {
		var perr error
		if r, perr = ct.Pick(readOnly, e.archivedRun, e.runAt)(pctx, ent.target, id); perr != nil {
			return nil, Delta{}, false, e.runReadError(pctx, who, id, perr)
		}
	}
	if err := e.readable(pctx, who, r.Target); err != nil {
		return nil, Delta{}, false, err
	}
	cur = cmp.Or(cur, cursor(r))
	ct.SetIf(after, *after == "" && wait > 0, cur)
	seq := int64(-1)
	if *after != "" {
		seq = r.Sequence
		if *after != cur {
			rid, rest, ok1 := strings.Cut(*after, ".")
			seqStr, arch, ok2 := strings.Cut(rest, ".")
			var perr error
			if seq, perr = strconv.ParseInt(seqStr, 10, 64); !ok1 || !ok2 || strings.IndexByte(arch, '.') >= 0 || rid != r.ID || arch != "false" && !(arch == "true" && r.Archived) || perr != nil || seq < 0 || seq > r.Sequence || strconv.FormatInt(seq, 10) != seqStr {
				return nil, Delta{}, false, v.Err(400, "INVALID_CURSOR", "cursor must come from the same run")
			}
		}
		if seq < r.HistoryFloor {
			return nil, Delta{}, false, v.Err(410, "CURSOR_EXPIRED", "control history rotated, reload run_context before continuing")
		}
	}
	changed, finished := cur != *after, r.Finished()
	out := Delta{RunID: id, ExternalTaskID: r.ExternalTaskID, Cursor: cur, Changed: changed, Finished: finished, Archived: r.Archived, State: r.State, Revision: r.Revision, Epoch: r.Control.Epoch, Reason: ct.Pick(finished, "finished", ct.Pick(!filtered && changed, "change", "unchanged")), Events: emptyRecords, Attempts: emptyFacts}
	if !finished && filtered {
		for _, work := range runWork(r, e.now()) {
			if kind := ct.Pick(work.Type == "decision", "decision", "intervention"); until == "action" || until == kind {
				out.Reason = kind
				break
			}
		}
	}
	if out.Reason == "unchanged" && !final {
		return nil, Delta{}, false, nil
	}
	ct.SetIf2(&out.TimedOut, &out.Reason, wait > 0 && out.Reason == "unchanged", true, "timeout")
	if !full {
		if filtered || changed || finished {
			out.Outcome = new(deliveryOutcome(r, e.now()))
		}
		ct.DoIf(changed, func() { out.Control, out.Rollback = &r.Control, slimRestore(r.Restore) }, func() {
			ct.Each(r.Steps, func(s v.Attempt) { ct.AddIf(&out.Attempts, s.ChangedAt > seq, makeFact(s)) })
		}, func() { ct.Each(r.History, func(ev v.Record) { ct.AddIf(&out.Events, ev.Sequence > seq, ev) }) })
	}
	return r, out, true, nil
}
func (e *Engine) awaitSnapshot(ctx context.Context, who, id, after string, wait time.Duration, until string, full bool) (finalRun *v.Run, finalOut Delta, err error) {
	if !ct.ValidUntil(until) || wait < 0 || wait > 30*time.Second {
		return nil, Delta{}, ct.Pick(!ct.ValidUntil(until), v.Err(400, "INVALID_ARGUMENT", "unknown watch condition"), v.Err(400, "INVALID_WAIT", "wait must be at most 30 seconds"))
	}
	filtered, ctx := until != "" && until != "change", store.Polling(ctx)
	ent, terr := e.runTargetEnt(ctx, id)
	if terr != nil {
		return nil, Delta{}, e.runReadError(ctx, who, id, terr)
	}
	readOnly := !full && !filtered && (after != "" || wait > 0)
	if wait == 0 {
		finalRun, finalOut, _, err = e.snapshotStep(ctx, ent, who, id, &after, 0, until, filtered, readOnly, full, true)
		return
	}
	err = e.pollWait(ctx, id, wait, 3*time.Second, func(pctx context.Context, final bool) (stop bool, serr error) {
		finalRun, finalOut, stop, serr = e.snapshotStep(pctx, ent, who, id, &after, wait, until, filtered, readOnly, full, final)
		return
	})
	return
}
