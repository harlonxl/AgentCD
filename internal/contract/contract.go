// Package contract defines transport-neutral tool names, typed inputs and
// discovery schemas. Business validation remains authoritative on the server.
package contract

import (
	"bytes"
	"cmp"
	"encoding/json"
	"encoding/json/jsontext"
	j2 "encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"math/bits"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	v "agentcd/api/v1alpha1"
	"github.com/google/jsonschema-go/jsonschema"
)

const MaxPageSize, ExternalTaskPattern, untils, nestedKinds, receiptJS, cmdProps = 100, `^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$`, "  change decision intervention action finished ", " register adopt rebaseline reconcileTemplate repair inboxAck propose review delivery notifyControl subscribe unsubscribe rollback manage ", `{"required":["requestId","runId","expiresAt","replayed","commandState"],"allOf":[{"if":{"properties":{"commandState":{"const":"Applied"}},"required":["commandState"]},"then":{"required":["cursor","controlEpoch","runState","finished","outcome"]}}]}`, "archived:b leaseUntil:t replayed:b finished:b outcome:out rollbackLimits:rl runId:t externalTaskId:t requestId:t expiresAt:t operationId:t cursor:t runState:t appliedRevision:i controlEpoch:i controlMode:e(Managed|Delegated|Draining|Suspended) commandState:e(Pending|Applied)"

type (
	failErr  struct{ err error }
	schema   = map[string]any
	Identity struct {
		Extensions   []string `json:"extensions,omitempty"`
		Subject      string   `json:"subject"`
		Cluster      string   `json:"cluster"`
		RequestIDTag string   `json:"requestIdTag,omitempty"`
	}
	Args struct {
		Until string `json:"until,omitempty"`
		v.Input
		View        string `json:"view,omitempty"`
		SourceRunID string `json:"sourceRunId,omitempty"`
		Category    string `json:"category,omitempty"`
		WaitSeconds int    `json:"waitSeconds,omitempty"`
		RequestID   string `json:"requestId,omitempty"`
		Namespace   string `json:"namespace,omitempty"`
		App         string `json:"app,omitempty"`
		Limit       int    `json:"limit,omitempty"`
		After       string `json:"after,omitempty"`
		Revision    int    `json:"revision,omitempty"`
		EventType   string `json:"eventType,omitempty"`
	}
	Operation struct{ Name, Method, Path, Kind, Description string }
	opSpec    struct {
		Operation
		role, grant, req, opt, inP, inX, outR, outP, outX string
		names                                             []string
		allowed, required                                 uint64
	}
	pooledDec struct {
		br  bytes.Reader
		dec *jsontext.Decoder
	}
)

var (
	catalog = []opSpec{
		{Operation: Operation{"app_inspect", "GET", "/v1/apps/{namespace}/{app}", "", "Inspect a registered app, versions, caller grants, live resources, drift and diagnosis. Use view=summary, permissions, live or diagnosis for a smaller result."}, role: "core", req: "namespace app", opt: "view", inP: "view:e(all|summary|permissions|live|diagnosis)", outR: "target", outP: "target:Target state:o appDigest:s windowOpen:b canSubscribe:b rollbackLimits:rl canAdoptPlan:b canRebaselinePlan:b canReconcileTemplatePlan:b canRegister:b application:o live:o services:as notifications:NotificationCoverage stableVerified:b canPlan:b grants:as actions:act protection:Protection artifactPolicy:ArtifactPolicy approval:ApprovalPolicy adoptionCandidates:[]AdoptionCandidate patrol:PatrolPolicy retention:Retention lastReadiness:o(target,checkedAt,ready,rollbackReady) lastInspection:o(target,status,health,checkedAt,mode,differences,allowed) approvalStatus:o(;status:s proposal:o) issues:[code,recovery] rules:[;jobTemplates:[name,purpose,requireEvidence,effect;effect:JobEffect]] diagnosis:o(target,checkedAt,actions,issues;actions:[tool,arguments] issues:[code,recovery]) rollbackScope:e(ManagedKubernetesOnly)", outX: `{"oneOf":[{"required":["state","appDigest","strategy","nextSlot","windowOpen"]},{"required":["checkedAt","latestSequence","actions","issues"]}]}`},
		{Operation: Operation{"app_adopt", "POST", "/v1/apps/adopt", "adopt", "Preview a live application baseline with mode=preview. Confirm it with mode=apply, releaseVersion, previewDigest and reason. Never writes during preview."}, role: "onboarding", grant: "adopt", req: "target mode", opt: "releaseVersion previewDigest reason requestId approvalDigest evidenceRefs", inP: "mode:e(preview|apply) releaseVersion:ver", inX: `{"allOf":[{"if":{"properties":{"mode":{"const":"apply"}},"required":["mode"]},"then":{"required":["previewDigest","reason","releaseVersion"]}},{"if":{"properties":{"mode":{"const":"preview"}}},"then":{"propertyNames":{"type":"string","enum":["target","mode","releaseVersion"]}}}]}`, outP: "target:Target appDigest:s allowed:b previewDigest:s notifications:NotificationCoverage stable:o(version,image,replicas,artifactDigest,slot,runId)", outX: "target stable appDigest allowed"},
		baselineOperation(Operation{"app_rebaseline", "POST", "/v1/apps/rebaseline", "rebaseline", "Preview a new baseline for an adopted application after independent verification. Include releaseVersion and evidenceRefs in both modes. Review the exact differences and rollback implications. Apply with the previewDigest, reason and any required approval. Does not roll out workloads or switch traffic."}),
		baselineOperation(Operation{"app_reconcile_template", "POST", "/v1/apps/reconcile-template", "reconcileTemplate", "Preview independently reviewed template changes for an adopted application. Requires both rebaseline and reconcileTemplate grants. Include releaseVersion and evidenceRefs in both modes. Verify the differences before applying with the previewDigest, reason and independent approvalDigest. Leaves workloads and traffic unchanged."}),
		{Operation: Operation{"app_repair", "POST", "/v1/apps/repair", "repair", "Use mode=preview to check drift and see a repair. To apply the exact diff send mode=apply with previewDigest, reason and required approvals. Verify health afterwards."}, role: "governance", grant: "repair", req: "target mode", opt: "previewDigest reason requestId approvalDigest evidenceRefs", inP: "mode:e(preview|apply)", inX: `{"allOf":[{"if":{"properties":{"mode":{"const":"apply"}},"required":["mode"]},"then":{"required":["previewDigest","reason"]}},{"if":{"properties":{"mode":{"const":"preview"}}},"then":{"propertyNames":{"type":"string","enum":["target","mode"]}}}]}`, outP: "@Inspection", outX: "target status health checkedAt mode differences allowed"},
		{Operation: Operation{"release_rollback", "POST", "/v1/releases/rollback", "rollback", "Reverse the current promotion with target and sourceRunId, or recover a run with runId, baseRevision and controlEpoch. Include stepId and iteration to answer a waiting decision by rolling back."}, role: "core", opt: "target sourceRunId externalTaskId runId baseRevision controlEpoch stepId iteration requestId reason evidenceRefs businessVerdict cancelActive", inP: "businessVerdict:e(Failed|Inconclusive)", inX: `{"dependentRequired":{"businessVerdict":["reason","evidenceRefs"]},"oneOf":[{"required":["target","sourceRunId"],"propertyNames":{"type":"string","enum":["target","sourceRunId","externalTaskId","requestId","reason","evidenceRefs"]}},{"required":["runId","baseRevision","controlEpoch"],"propertyNames":{"type":"string","enum":["runId","baseRevision","controlEpoch","requestId","reason","evidenceRefs","cancelActive"]}},{"required":["runId","baseRevision","controlEpoch","stepId","iteration"],"propertyNames":{"type":"string","enum":["runId","baseRevision","controlEpoch","stepId","iteration","requestId","reason","evidenceRefs","businessVerdict"]}}]}`},
		{Operation: Operation{"run_watch", "GET", "/v1/runs/{runId}/watch", "", "Wait for until=action (decision or intervention), decision, intervention, finished or change (default). Always wakes on completion. Set waitSeconds (1-30) to long poll, otherwise return immediately. Keep the returned cursor. Reload run_context on CURSOR_EXPIRED."}, role: "diagnostics", grant: "read", req: "runId", opt: "cursor waitSeconds until", inP: "until:e(change|action|decision|intervention|finished)", outR: "runId runState cursor controlEpoch appliedRevision finished reason timedOut changed attempts events", outP: "appliedRevision:i controlEpoch:i finished:b archived:b changed:b timedOut:b runId:t runState:t cursor:t outcome:out externalTaskId:t reason:e(unchanged|timeout|change|decision|intervention|finished) control:o(mode,epoch;holder:t epoch:i leaseUntil:t reason:t mode:e(Managed|Draining|Delegated|Suspended) assignment:o(owner,until,status,reason)) attempts:[operationId,stepId,type,state,iteration,attempt;effect:JobEffect hookStage:s hookOutcome:s jobName:s jobUid:s exitCode:i hookSummary:s hookMetrics:o] events:[event,at,subject]", outX: `{"allOf":[{"if":{"properties":{"changed":{"const":true}}},"then":{"required":["outcome","control"]}},{"if":{"properties":{"finished":{"const":true}}},"then":{"required":["outcome"]}}]}`},
		{Operation: Operation{"run_context", "GET", "/v1/runs/{runId}/context", "", "Read current state or wait 1-30 seconds for until=action, decision, intervention, finished or change. Keep the cursor. Use stageReadyAt, configured weight and versions to check external telemetry. Only act on current actions. Use view=full for audit history."}, role: "core", req: "runId", opt: "view cursor waitSeconds until", inP: "until:e(change|action|decision|intervention|finished) view:e(summary|full)", outR: "runId target runState cursor controlEpoch appliedRevision control finished archived issues actions blockingOperations outcome caller submittedBy", outP: "appliedRevision:i controlEpoch:i finished:b archived:b changed:b timedOut:b runId:t runState:t cursor:t outcome:out externalTaskId:t reason:e(unchanged|timeout|change|decision|intervention|finished) control:o(mode,epoch;holder:t epoch:i leaseUntil:t reason:t mode:e(Managed|Draining|Delegated|Suspended) assignment:o(owner,until,status,reason)) attempts:[operationId,stepId,type,state,iteration,attempt;effect:JobEffect hookStage:s hookOutcome:s jobName:s jobUid:s exitCode:i hookSummary:s hookMetrics:o] hooks:[stage,stepId,template,state;templateDigest:s operationId:s jobName:s jobUid:s pod:s outcome:s exitCode:i code:s summary:s metrics:o baseline:o evidenceRefs:as startedAt:d endedAt:d] target:Target rollbackLimits:rl blockingOperations:at remainingSteps:at actions:act cluster:s stageReadyAt:d routeAcceptedAt:d decisionDeadline:d reviews:[]GateReview stage:e(bootstrap|canary|blueGreen) repair:o(preview,policyVersion,actor,deadline) recentEvents:[event,at,subject] remaining:[stepId,type] issues:[code,recovery] assessmentHistory:[stepId,iteration,reportedBy,at,verdict,reason,evidenceRefs;verdict:e(Passed|Failed|Inconclusive)] run:o(runId,target,runState,control,steps,plan;plan:o(steps) control:o(mode,epoch) release:o(candidate,result,strategy;rebaseline:o) steps:[stepId,operationId,type,state,iteration,attempt;state:e(Ready|Started|Waiting|Succeeded|Failed|Unknown|Cancelled) job:o(name,template,interpreter,scriptDigest,image,identity)]) release:relC configuredTrafficPercent:pct", outX: `{"oneOf":[{"required":["remainingSteps"]},{"required":["run","remaining","recentEvents","appliedChanges","attempts","assessmentHistory"]}],"allOf":[{"if":{"type":"object","required":["release"],"properties":{"actions":{"contains":{"type":"object","required":["choices"],"properties":{"choices":{"contains":{"const":"continue"}}}}}}},"then":{"type":"object","required":["actions"],"properties":{"actions":{"type":"array","items":{"if":{"type":"object","required":["choices"],"properties":{"choices":{"contains":{"const":"continue"}}}},"then":{"type":"object","required":["choiceInputs"],"properties":{"choiceInputs":{"type":"object","required":["continue"],"properties":{"continue":{"type":"object","required":["required"],"properties":{"required":{"const":["reason","evidenceRefs"]}}}}}}}}}}}}]}`},
		{Operation: Operation{"agent_inbox", "GET", "/v1/inbox", "", "Use view=actionable for your tasks ordered by urgency, optionally waitSeconds. Pending shows open work independent of acknowledgments. Filter by namespace and app together. Use after for fleet pages. In events, omit after for a target checkpoint page. Explicit target after replays history."}, role: "core", opt: "namespace app after limit waitSeconds subscription view", inP: "view:e(events|pending|actionable)", inX: `{"dependentRequired":{"namespace":["app"],"app":["namespace"]},"allOf":[{"if":{"required":["view"],"properties":{"view":{"const":"pending"}}},"then":{"propertyNames":{"type":"string","enum":["namespace","app","after","limit","view"]},"not":{"required":["namespace","after"]}}},{"if":{"type":"object","required":["view"],"properties":{"view":{"const":"actionable"}}},"then":{"not":{"anyOf":[{"required":["subscription"]},{"required":["namespace","after"]}]}}}]}`, outR: "items", outP: "next:s items:ib"},
		{Operation: Operation{"operation_submit", "POST", "/v1/operations", "operation", "Submit one typed operation on a target or with runId, baseRevision and controlEpoch during takeover. Jobs take only a registered template name."}, role: "core", req: "action", opt: "target runId baseRevision controlEpoch timeoutSeconds requestId externalTaskId reason evidenceRefs", inX: `{"oneOf":[{"required":["target"],"not":{"anyOf":[{"required":["runId"]},{"required":["baseRevision"]},{"required":["controlEpoch"]}]}},{"required":["runId","baseRevision","controlEpoch"],"not":{"required":["externalTaskId"]}}]}`},
		{Operation: Operation{"app_list", "GET", "/v1/apps", "", "Start here. Discover registered applications visible to this identity, their lifecycle and current stable versions."}, role: "core", opt: "after limit", outR: "items", outP: "next:s items:al"},
		{Operation: Operation{"approval_get", "GET", "/v1/apps/{namespace}/{app}/approval", "", "Inspect the current policy, UTC window, exact proposed change, requester, review votes, expiry and approvalDigest. A review does not execute this change."}, role: "approval", grant: "approve propose", req: "namespace app", outR: "target status required policy windowOpen", outP: "target:Target required:i windowOpen:b canReview:b canWithdraw:b policy:ApprovalPolicy proposal:Approval status:e(None|Pending|Approved|Rejected|Withdrawn|Consumed|Expired)"},
		{Operation: Operation{"approval_request", "POST", "/v1/approvals", "propose", "Request independent review of a release, repair, adoption, rebaseline or template reconciliation. Bind the previewDigest, reason and evidenceRefs. Supply releaseVersion unless requesting repair. Use approval_get to check status."}, role: "approval", grant: "propose", req: "target mode previewDigest reason evidenceRefs", opt: "releaseVersion requestId", inP: "mode:e(release|repair|adopt|rebaseline|reconcileTemplate) releaseVersion:ver", inX: `{"allOf":[{"if":{"properties":{"mode":{"enum":["release","adopt","rebaseline","reconcileTemplate"]}}},"then":{"required":["releaseVersion"]}},{"properties":{"evidenceRefs":{"minItems":1}}}]}`},
		{Operation: Operation{"approval_review", "POST", "/v1/approvals/reviews", "review", "Approve or reject the exact proposal with a reason. Must be a distinct reviewer. Only the requester can withdraw. Recheck approval_get before submitting the approved operation."}, role: "approval", grant: "approve propose", req: "target mode approvalDigest reason", opt: "requestId", inP: "mode:e(approve|reject|withdraw)"},
		{Operation: Operation{"run_review", "POST", "/v1/runs/{runId}/reviews", "vote", "Independently approve or reject a waiting gate with its current approvalDigest and your external evidenceRefs. Does not advance the gate or extend its deadline."}, role: "approval", grant: "approve", req: "runId baseRevision controlEpoch stepId iteration approvalDigest mode reason evidenceRefs", opt: "requestId", inP: "mode:e(approve|reject)"},
		{Operation: Operation{"inbox_ack", "POST", "/v1/inbox/ack", "inboxAck", "Acknowledge the processed checkpoint page cursor from agent_inbox events. Never advance from a history replay. Include its subscription and reconcileDigest if present. Never acknowledge incomplete snapshots."}, role: "core", req: "target cursor", opt: "requestId subscription reconcileDigest", inX: `{"properties":{"cursor":{"type":"string","description":"Per-target cursor returned by agent_inbox."}}}`},
		{Operation: Operation{"webhook_status", "GET", "/v1/apps/{namespace}/{app}/webhook", "", "Select lane=standard (default) or incident. Inspect pending deliveries, oldest age, current route fingerprint, dead letters and replay progress. Page with after=next. Requires delivery."}, role: "operations", grant: "delivery", req: "namespace app", opt: "lane after limit", inP: "lane:e(standard|incident)", outR: "target lane route items pending deadCount delivery", outP: "target:Target route:s next:s maxAttempts:i maxPendingSeconds:i oldestSeconds:i pending:i deadCount:i incidentPending:i incidentDeadCount:i lane:e(standard|incident) items:[]DeadLetter head:DeliveryEvent delivery:EventDelivery replay:Redrive migration:RouteTransfer"},
		{Operation: Operation{"webhook_control", "POST", "/v1/webhooks/control", "delivery", "Choose the same lane as webhook_status. Isolate the exact pending eventId, replay dead letters to the same route (optionally one eventId), or migrate matching backlog to the configured route. Supply reason and exact fromRoute and toRoute fingerprints for replay or migrate. Check webhook_status for completion."}, role: "operations", grant: "delivery", req: "target mode reason", opt: "lane eventId fromRoute toRoute requestId", inP: "lane:e(standard|incident) mode:e(replay|isolate|migrate) fromRoute:hex toRoute:hex", inX: `{"properties":{"eventId":{"type":"string","minLength":1,"maxLength":80}},"allOf":[{"if":{"properties":{"mode":{"const":"isolate"}},"required":["mode"]},"then":{"required":["eventId"]}},{"if":{"properties":{"mode":{"const":"migrate"}},"required":["mode"]},"then":{"required":["fromRoute","toRoute"]}},{"if":{"properties":{"mode":{"const":"replay"}},"required":["mode"]},"then":{"required":["fromRoute","toRoute"]}}]}`},
		{Operation: Operation{"notification_preview", "GET", "/v1/targets/{namespace}/{app}/notifications/preview", "", "Dry-run NotificationPolicy route matching and coverage for a managed or standalone target, including optional eventType filtering, match tiers, secret availability status, excluded policies and warnings."}, role: "operations", grant: "read", req: "namespace app", opt: "eventType", outR: "target covered targetKind legacyWebhookMatched matches excluded warnings", outP: "target:Target covered:b targetKind:e(managed|standalone) legacyWebhookMatched:b legacyWebhookRoute:s matches:[policy,destination,type,template,matchTier,secretStatus;policy:s destination:s type:s template:s matchTier:e(exact|label|wildcard) eventTypes:as route:s secretStatus:e(ready|secret_unavailable|unconfigured) titlePrefix:s maxAttempts:i maxPendingSeconds:i timeoutSeconds:i] excluded:[policy,status,reason;policy:s destination:s status:e(no_matching_policy|filtered) reason:s] warnings:[code,message;code:s message:s]"},
		{Operation: Operation{"notification_status", "GET", "/v1/targets/{namespace}/{app}/notifications", "", "Inspect per-destination notification delivery state and dead letters, or supply runId or eventId to explain exact per-destination outcomes across no_matching_policy, filtered, pending, delivered, failed and dead_lettered. Never exposes credentials. Requires delivery."}, role: "operations", grant: "delivery", req: "namespace app", opt: "policy destination lane runId eventId after limit", inP: "lane:e(standard|incident)", outR: "target lane destinations", outP: "target:Target lane:e(standard|incident) trimmed:b warnings:as destinations:[policy,destination,provider,pending,deadCount,delivery,items;policy:s destination:s provider:s route:s secretStatus:e(ready|secret_unavailable|unconfigured) pending:i deadCount:i droppedEvents:i oldestSeconds:i delivery:EventDelivery replay:Redrive migration:RouteTransfer head:DeliveryEvent items:[]DeadLetter next:s] events:[eventId,sequence,type,at,deliveries;eventId:s sequence:i type:s at:d runId:s status:s code:s summary:EventSummary deliveries:[state;policy:s destination:s provider:s route:s state:e(no_matching_policy|filtered|pending|delivered|failed|dead_lettered) reason:s attempts:i lastError:s retryAt:d failedAt:d]]"},
		{Operation: Operation{"notification_control", "POST", "/v1/notifications/control", "notifyControl", "Idempotently isolate, replay or migrate delivery state for a single (target, policy, destination, lane) without affecting or replaying any other destination. Supply reason and exact fromRoute and toRoute fingerprints for replay or migrate."}, role: "operations", grant: "delivery", req: "target policy destination mode reason", opt: "lane eventId fromRoute toRoute requestId", inP: "lane:e(standard|incident) mode:e(replay|isolate|migrate) fromRoute:hex toRoute:hex", inX: `{"properties":{"eventId":{"type":"string","minLength":1,"maxLength":80},"policy":{"type":"string","minLength":1,"maxLength":63},"destination":{"type":"string","minLength":1,"maxLength":63}},"allOf":[{"if":{"properties":{"mode":{"const":"isolate"}},"required":["mode"]},"then":{"required":["eventId"]}},{"if":{"properties":{"mode":{"const":"migrate"}},"required":["mode"]},"then":{"required":["fromRoute","toRoute"]}},{"if":{"properties":{"mode":{"const":"replay"}},"required":["mode"]},"then":{"required":["fromRoute","toRoute"]}}]}`},
		{Operation: Operation{"event_subscribe", "POST", "/v1/events/subscribe", "subscribe", "Create a named, caller-owned subscription for one target. Optional eventTypes filters. cursor defaults to start (earliest retained), or use latest or a prior event ID."}, role: "operations", grant: "subscribe", req: "target subscription", opt: "eventTypes cursor requestId", inX: `{"properties":{"cursor":{"type":"string","description":"start, latest or an event ID from this target."},"subscription":{"type":"string","maxLength":63,"description":"Caller-owned DNS label within this application."}}}`},
		{Operation: Operation{"event_unsubscribe", "POST", "/v1/events/unsubscribe", "unsubscribe", "Delete your subscription and checkpoint. Use _inbox to retire the default inbox checkpoint. The shared event history is unchanged."}, role: "operations", grant: "subscribe", req: "target subscription", opt: "requestId", inX: `{"properties":{"subscription":{"type":"string","maxLength":63,"description":"Caller-owned name, or _inbox to retire this identity's default inbox checkpoint."}}}`},
		{Operation: Operation{"retention_status", "GET", "/v1/apps/{namespace}/{app}/retention", "", "Inspect effective retention limits, active versions, protected references, capacity warnings, archive counts and event delivery backlog."}, role: "operations", grant: "read", req: "namespace app", outR: "target policy warning stateBytes stateLimit versions events history", outP: "target:Target warning:b stateBytes:n stateLimit:n policy:Retention events:o(;floor:n latestSequence:n retained:n subscriptions:n webhookPending:n deadLetters:n delivery:EventDelivery incidentDelivery:EventDelivery) history:o(;runs:n archived:n truncated:b) versions:vers"},
		{Operation: Operation{"archive_list", "GET", "/v1/apps/{namespace}/{app}/archives", "", "Page through compact run summaries (category=runs) or archived immutable pins (category=pins). An archived pin requires explicit registration to reactivate."}, role: "operations", grant: "read", req: "namespace app category", opt: "after limit", inP: "category:e(pins|runs)", outR: "target category items", outP: "target:Target next:s category:e(pins|runs) items:arch"},
		{Operation: Operation{"rollback_readiness", "GET", "/v1/apps/{namespace}/{app}/rollback-readiness", "", "Verify the current stable image, executable rollback source, versioned configuration and optionally a proposed releaseVersion by digest. Inspect checks, rollbackReady and rollbackReason. This does not execute a rollback."}, role: "operations", grant: "read", req: "namespace app", opt: "releaseVersion", outR: "target mode checkedAt generation checks ready rollbackReady rollbackScope", outP: "@Readiness"},
		{Operation: Operation{"artifact_list", "GET", "/v1/apps/{namespace}/{app}/artifacts", "", "Read the immutable image catalog, origin, registration time and latest sync status. A registered artifact is not an approved deployment."}, role: "core", req: "namespace app", opt: "after limit", outR: "target total inactivePins items", outP: "target:Target total:i inactivePins:i next:s items:[version,image,replicas,artifactDigest,origin;version:s image:s artifactDigest:s replicas:i runId:s registeredAt:s origin:e(declaration|registry|ci)] sync:o(;checkedAt:s matched:i scanned:i more:b added:i rejected:i error:s)"},
		{Operation: Operation{"artifact_register", "POST", "/v1/artifacts", "register", "Register a CI artifact using target, releaseVersion and an authorized repository@sha256:digest. This only records a pin, never deploys it. Existing versions cannot be overwritten."}, role: "artifacts", grant: "register", req: "target releaseVersion image", opt: "requestId", inP: "releaseVersion:ver", inX: `{"properties":{"image":{"type":"string","pattern":"^[A-Za-z0-9./_:-]+@sha256:[0-9a-f]{64}$","maxLength":326}}}`},
		{Operation: Operation{"app_control", "POST", "/v1/apps/control", "manage", "Set an idle application to active, suspended or archived with the current appDigest and reason. Does not delete workloads."}, role: "management", grant: "manage", req: "target mode appDigest reason", opt: "requestId", inP: "mode:e(active|suspended|archived) appDigest:hex"},
		{Operation: Operation{"release_history", "GET", "/v1/apps/{namespace}/{app}/releases", "", "List releases newest first, including rebaselines, promotion, rollback, incidents and recovery. Pass next as after."}, role: "core", req: "namespace app", opt: "after limit", outR: "target state items", outP: "truncated:b next:s target:Target items:[runId,runState,candidate,result,createdAt;outcome:out from:nullableObject rollbackAvailable:b]"},
		{Operation: Operation{"release_plan", "GET", "/v1/apps/{namespace}/{app}/plan", "", "Read-only. Give a releaseVersion from app_inspect. Review allowed, findings, slot, steps and release.risk including decision deadlines and failure actions. Submit with the returned previewDigest."}, role: "core", req: "namespace app releaseVersion", inP: "releaseVersion:ver", outR: "target plan release allowed impacts findings rollbackScope", outP: "target:Target allowed:b previewDigest:s baselines:ao optionalTemplateRisks:[]TemplateRisk notifications:NotificationCoverage findings:[]Finding impacts:[stepId,type,effect,recovery] plan:o(steps;steps:[stepId,action;action:o(type)]) rollbackScope:e(ManagedKubernetesOnly) release:relP", outX: `{"if":{"properties":{"allowed":{"const":true}}},"then":{"required":["previewDigest"]}}`},
		{Operation: Operation{"release_submit", "POST", "/v1/releases", "release", "Start a registered version with target, releaseVersion and previewDigest. For evidence mode include reason and evidenceRefs. Supply the consumed-once approvalDigest for independent or dual review. Answer each gate before its deadline. Query business data externally. Wait for finished, then verify the outcome."}, role: "core", req: "target releaseVersion previewDigest", opt: "requestId externalTaskId approvalDigest evidenceRefs reason", inP: "releaseVersion:ver"},
		{Operation: Operation{"run_decide", "POST", "/v1/runs/{runId}/decisions", "decide", "Answer one waiting stepId and iteration. Managed continuation requires reason and evidenceRefs. Only supply businessVerdict=Passed if explicitly declaring a pass. Omission leaves the business result unevaluated. Wait via run_context or use release_rollback. Use the choices in run_context."}, role: "core", req: "runId baseRevision controlEpoch stepId iteration decision", opt: "leaseSeconds requestId reason evidenceRefs businessVerdict", inX: `{"dependentRequired":{"businessVerdict":["reason","evidenceRefs"]},"allOf":[{"if":{"properties":{"decision":{"const":"continue"}}},"then":{"properties":{"businessVerdict":{"const":"Passed"}}},"else":{"properties":{"businessVerdict":{"type":"string","enum":["Failed","Inconclusive"]}}}},{"if":{"properties":{"decision":{"const":"takeover"}}},"then":{"not":{"required":["businessVerdict"]}}}]}`},
		{Operation: Operation{"run_coordinate", "POST", "/v1/runs/{runId}/coordination", "coordinate", "Claim an idle decision or suspended run, renew, offer it to an exact assignee, accept, withdraw the offer or release your claim. Requires the latest controlEpoch, baseRevision and reason. The recipient must independently qualify. Claim leases never extend gate deadlines."}, role: "collaboration", grant: "coordinate", req: "runId baseRevision controlEpoch mode reason", opt: "assignee leaseSeconds requestId", inP: "mode:e(claim|renew|offer|accept|withdraw|release)", inX: `{"properties":{"leaseSeconds":{"type":"integer","minimum":5,"maximum":3600}},"allOf":[{"if":{"properties":{"mode":{"const":"offer"}},"required":["mode"]},"then":{"required":["assignee"]}}]}`},
		{Operation: Operation{"run_control", "POST", "/v1/runs/{runId}/control", "control", "Pause, resume, take over, renew, hand back, cancel or resolve an unknown result with explicit evidence."}, role: "core", req: "runId baseRevision controlEpoch control", opt: "requestId leaseSeconds resumeAt cancelActive operationId resolution evidence reason evidenceRefs", inX: `{"allOf":[{"if":{"properties":{"control":{"const":"resolve"}},"required":["control"]},"then":{"required":["operationId","resolution","evidence"]}},{"if":{"properties":{"control":{"const":"handback"}},"required":["control"]},"then":{"required":["resumeAt"]}},{"if":{"properties":{"control":{"const":"resume"}},"required":["control"]},"then":{"required":["resumeAt"]}}]}`},
		{Operation: Operation{"run_revision", "GET", "/v1/runs/{runId}/revisions/{revision}", "", "Read an immutable version of a plan."}, role: "diagnostics", grant: "read", req: "runId revision", outR: "runId revision author plan", outP: "plan:o"},
		{Operation: Operation{"request_get", "GET", "/v1/requests/{requestId}", "", "Use requestId for its receipt. Without it, search your own view=unresolved or recent by externalTaskId, namespace and app, newest first. Match digest before replay. Never retry with a new ID."}, role: "core", opt: "requestId view namespace app limit after externalTaskId", inP: "view:e(unresolved|recent)", inX: `{"dependentRequired":{"namespace":["app"],"app":["namespace"]},"oneOf":[{"required":["requestId"],"propertyNames":{"type":"string","enum":["requestId"]}},{"required":["view"],"not":{"required":["requestId"]}}]}`, outP: "items:req next:t"},
		{Operation: Operation{"target_get", "GET", "/v1/targets/{namespace}/{app}", "", "Inspect live Kubernetes resources, endpoints, Pods and drift."}, role: "diagnostics", grant: "read", req: "namespace app", outR: "target live", outP: "target:o live:o drift:err allowedActions:as notifications:NotificationCoverage"},
		{Operation: Operation{"run_list", "GET", "/v1/runs", "", "List readable runs. Supply namespace and app together, optionally after and limit."}, role: "diagnostics", grant: "read", opt: "namespace app limit after externalTaskId", inX: `{"dependentRequired":{"namespace":["app"],"app":["namespace"]}}`, outR: "items", outP: "next:s items:[runId,target,state,createdAt]"},
		{Operation: Operation{"request_list", "GET", "/v1/requests", "", "List this identity's eligible requests for manual recovery. No implicit replay."}, role: "diagnostics", grant: "read", opt: "namespace app limit after view externalTaskId", inP: "view:e(unresolved|recent)", inX: `{"dependentRequired":{"namespace":["app"],"app":["namespace"]}}`, outR: "items", outP: "items:req next:t"},
		{Operation: Operation{"request_local", "LOCAL", "", "", "List local request IDs and digests for this verified identity and cluster. Contains no credentials or command bodies."}, role: "diagnostics", grant: "read", opt: "limit after", outR: "items skipped", outP: "next:s skipped:n items:[requestId,operation,digest,subjectFingerprint,cluster,server,createdAt]"},
		{Operation: Operation{"identity_get", "GET", "/v1/whoami", "", "Read the authenticated subject and cluster. Use view=permissions to discover eligible role extensions."}, role: "core", opt: "view", inP: "view:e(permissions)", outR: "subject cluster", outP: "extensions:as cluster:s subject:s requestIdTag:s"},
	}
	Operations, opIndex, kindInfo      = make([]Operation, len(catalog)), make(map[string]*opSpec, len(catalog)), map[string]*opSpec{}
	argBitNames                        = strings.Fields("externalTaskId lane approvalDigest assignee reconcileDigest eventId fromRoute toRoute subscription eventTypes cursor image releaseVersion mode appDigest businessVerdict previewDigest reason evidenceRefs target action runId baseRevision controlEpoch stepId iteration decision control leaseSeconds resumeAt cancelActive operationId resolution evidence timeoutSeconds until view sourceRunId category waitSeconds requestId namespace app limit after revision policy destination eventType")
	argBits, refTypes                  = make(map[string]uint, len(argBitNames)), map[string]reflect.Type{}
	replySchemas, decPool, openAPIBase = sync.Map{}, sync.Pool{New: func() any { return new(pooledDec) }}, sync.OnceValue(buildOpenAPIBase)
	cachedSchemas                      = sync.OnceValue(func() (s [3]map[string]schema) {
		errS, all, s := errorShape(), of[Args]()["properties"].(schema), [3]map[string]schema{{}, {}, {}}
		for i := range catalog {
			sp, ok := &catalog[i], schema(nil)
			if sp.outR != "" {
				ok = mergeJS(objects(sp.outR, props(sp.outP)), sp.outX)
			} else if ok = objects("", props(cmdProps+" "+sp.outP)); sp.Name == "request_get" {
				ok["oneOf"] = []schema{js[schema](receiptJS), required("items")}
			} else if sp.outX != "" {
				ok["oneOf"] = []schema{mergeJS(required(sp.outX), `{"if":{"properties":{"allowed":{"const":true}}},"then":{"required":["previewDigest"]}}`), js[schema](receiptJS)}
			} else {
				mergeJS(ok, receiptJS)
			}
			ok["not"] = required("error")
			s[0][sp.Name], s[1][sp.Name], s[2][sp.Name] = sp.buildSchema(all), ok, schema{"type": "object", "oneOf": []schema{ok, errS}}
		}
		return s
	})
	numSpecs     = map[string][3]string{"waitSeconds": {"30", "INVALID_WAIT", "waitSeconds must be in 1..30"}, "limit": {"100", "INVALID_PAGE", "limit must be in 1..100"}, "revision": {"2147483647", "INVALID_REVISION", "revision must be a positive integer"}}
	primSchemas  = map[string]schema{"s": {"type": "string"}, "i": {"type": "integer"}, "b": {"type": "boolean"}, "o": {"type": "object"}, "nullableObject": {"type": []string{"object", "null"}}, "t": {"type": "string", "minLength": 1}, "n": {"type": "integer", "minimum": 0}, "d": {"type": "string", "format": "date-time"}, "as": {"type": "array", "items": schema{"type": "string"}}, "at": {"type": "array", "items": schema{"type": "string", "minLength": 1}}, "ao": {"type": "array", "items": schema{"type": "object"}}, "hex": {"type": "string", "pattern": "^[0-9a-f]{64}$"}, "ver": {"type": "string", "pattern": "^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$"}, "pct": {"type": "integer", "minimum": 0, "maximum": 100}}
	fieldOverlay = js[map[string]schema](`{"needs":{"type":["array","null"],"description":"Omit to depend on the previous step. [] starts an independent branch. Each dependency must be earlier in the plan."},"percent":{"minimum":0,"maximum":100},"minReady":{"minimum":1,"maximum":10000},"drainSeconds":{"minimum":1,"maximum":240},"strategy":{"enum":["blueGreen","canary"]},"previewDigest":{"pattern":"^[0-9a-f]{64}$"},"approvalDigest":{"pattern":"^[0-9a-f]{64}$"},"reconcileDigest":{"pattern":"^[0-9a-f]{64}$"},"cursor":{"description":"Opaque cursor from the same run. Reload run_context on expiration."},"waitSeconds":{"minimum":1,"maximum":30},"reason":{"maxLength":512},"limit":{"minimum":1,"maximum":100},"revision":{"minimum":1},"iteration":{"minimum":1},"baseRevision":{"minimum":1},"controlEpoch":{"minimum":1},"seconds":{"minimum":1,"maximum":86400},"leaseSeconds":{"minimum":1,"maximum":86400},"timeoutSeconds":{"minimum":1,"maximum":86400},"port":{"minimum":1,"maximum":65535},"replicas":{"minimum":0,"maximum":10000},"resumeAt":{"description":"Exact stepId and iteration. Use $end with iteration 1 after all branches finish, or rollback with cursor + 1 during a restore."},"externalTaskId":{"pattern":"^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$","description":"External correlation key. Does not replace requestId."},"requestId":{"pattern":"^[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9][a-zA-Z0-9._-]{0,95}$","description":"UTC timestamp YYYYMMDDThhmmssZ and unique suffix, separated by a hyphen. Saved before sending. Reuse after any ambiguous response."},"control":{"enum":["pause","resume","takeover","renew","handback","cancel","resolve"]},"businessVerdict":{"enum":["Passed","Failed","Inconclusive"],"description":"Caller assessment of this decision, with reason and evidenceRefs. Never derived from runState."},"decision":{"enum":["continue","takeover","stop"]},"resolution":{"enum":["Succeeded","Failed"]},"template":{"description":"Name of an administrator-registered Job template for this target."},"evidence":{"minLength":4,"maxLength":512,"description":"Reference to confirmed external completion evidence, without credentials."}}`)
	namedShapes  = map[string][3]string{"err": {"o:code message status retryable", "code:t message:s status:i retryable:b requestId:t"}, "rl": {"a:type reversibility count runId operationId template status receiptRecorded", ""}, "req": {"a:requestId target runId kind digest state createdAt expiresAt", "requestId:t runId:t target:Target kind:t digest:t state:e(Pending|Applied|Rejected)"}, "al": {"a:target", "target:Target error:err", `{"oneOf":[{"required":["state","appDigest","strategy","nextSlot"]},{"required":["error"]}]}`}, "vers": {"o:", "declared:n registered:n limit:n remaining:n archivedIdentities:n", `{"properties":{"protected":{"type":["array","null"],"items":{"type":"string"}}}}`}, "ib": {"a:target", "target:Target cursor:s subscription:s reconciliation:o reconcileDigest:s latestSequence:i floor:i acknowledged:i error:err events:[]DeliveryEvent pending:[]PendingWork", `{"oneOf":[{"required":["events","cursor","acknowledged","latestSequence","floor"]},{"required":["pending"]},{"required":["error"]}],"dependentRequired":{"reconciliation":["reconcileDigest"],"reconcileDigest":["reconciliation"]}}`}, "act": {"a:tool arguments", "tool:t arguments:o required:at choices:at available:b requiresRole:e(approval|collaboration|operations|diagnostics|onboarding|management|artifacts|governance)", `{"properties":{"choiceInputs":{"type":"object","additionalProperties":{"type":"object","required":["required"],"properties":{"required":{"type":"array","items":{"type":"string","minLength":1}}}}}},"allOf":[{"if":{"properties":{"tool":{"const":"run_decide"}},"required":["tool"]},"then":{"required":["choices","required","choiceInputs"]}}]}`}, "rel": {"o:", "approvalPolicy:ApprovalPolicy approval:o(id,status,scope,approvalDigest,subject,deadline) artifactPolicy:ArtifactPolicy hooks:ReleaseHooksSnapshot protection:Protection incident:o rebaseline:o(previous,proposed,differences,backends,previewDigest,evidenceRefs,rollbackAvailable) rollbackLimits:rl candidate:o(version;version:t) stable:o(version;version:t) strategy:e(blueGreen|canary) result:e(InProgress|Blocked|Restoring|Adopted|Rebaselined|Promoted|Restored|RecoveryRequired|NotPromoted)", `{"properties":{"risk":{"type":"object","properties":{"onBreach":{"type":"string","enum":["rollback","pause"]},"onDecisionTimeout":{"type":"string","enum":["rollback","pause"]},"decisionTimeoutSeconds":{"type":"integer","minimum":1,"maximum":86400}}}}}`}, "out": {"o:durationSeconds resourceVerification businessVerdict deliveryOutcome recovery requiresAction", "@DeliveryOutcome resourceVerification:e(Passed|NotVerified) verdictSource:e(ExternalAgent) businessVerdict:e(Passed|Failed|Inconclusive|NotEvaluated) deliveryOutcome:e(InProgress|Promoted|Adopted|Rebaselined|Blocked|Restoring|Restored|NotPromoted|RecoveryRequired|Repaired|Completed|Failed|Cancelled) recovery:e(NotRequired|Required|Running|Succeeded|Failed|Cancelled)", `{"additionalProperties":false,"allOf":[{"if":{"properties":{"deliveryOutcome":{"const":"Promoted"}},"required":["deliveryOutcome"]},"then":{"required":["stableVersion","requestedVersion"]}}]}`}}
)

func baselineOperation(op Operation) opSpec {
	required := `"previewDigest","reason"`
	if op.Kind == "reconcileTemplate" {
		required += `,"approvalDigest"`
	}
	return opSpec{Operation: op, role: "onboarding", grant: op.Kind, req: "target mode releaseVersion evidenceRefs", opt: "previewDigest reason requestId approvalDigest", inP: "mode:e(preview|apply) releaseVersion:ver", inX: `{"allOf":[{"properties":{"evidenceRefs":{"minItems":1,"items":{"minLength":1}}}},{"if":{"properties":{"mode":{"const":"apply"}}},"then":{"required":[` + required + `]},"else":{"propertyNames":{"type":"string","enum":["target","mode","releaseVersion","evidenceRefs"]}}}]}`, outP: "@RebaselinePlan", outX: "target previous proposed generation appDigest allowed differences backends evidenceRefs rollbackAvailable liveDigest"}
}

func init() {
	for i, n := range argBitNames {
		argBits[n] = uint(i)
	}
	for i := range catalog {
		s, reqN := &catalog[i], len(strings.Fields(catalog[i].req))
		Operations[i], s.names, opIndex[s.Name], kindInfo[s.Kind] = s.Operation, strings.Fields(s.req+" "+s.opt), s, s
		for j, n := range s.names {
			s.allowed, s.required = s.allowed|1<<argBits[n], s.required|b2u(j < reqN, argBits[n])
		}
	}
	delete(kindInfo, "")
	Each([]any{v.Target{}, v.Protection{}, v.ArtifactPolicy{}, v.ApprovalPolicy{}, v.Approval{}, v.PatrolPolicy{}, v.Retention{}, v.JobEffect{}, v.EventDelivery{}, v.DeliveryEvent{}, v.EventSummary{}, v.DeadLetter{}, v.Redrive{}, v.RouteTransfer{}, v.GateReview{}, v.Finding{}, v.PendingWork{}, v.AdoptionCandidate{}, v.RebaselinePlan{}, v.TemplateRisk{}, v.Registration{}, v.Readiness{}, v.Inspection{}, v.DeliveryOutcome{}, v.ReleaseHooksSnapshot{}, v.HookEvidence{}, v.NotificationCoverage{}}, func(x any) { refTypes[reflect.TypeOf(x).Name()] = reflect.TypeOf(x) })
	fieldOverlay["percentages"], fieldOverlay["evidenceRefs"] = schema{"maxItems": 7, "items": schema{"type": "integer", "minimum": 0, "maximum": 100}}, schema{"maxItems": 8, "items": schema{"type": "string", "maxLength": 256}}
	fieldOverlay["containerPort"] = schema{"minimum": 1, "maximum": 65535}
	fieldOverlay["ports"] = schema{"minItems": 1, "maxItems": 8}
	fieldOverlay["services"] = schema{"minItems": 1, "maxItems": 8}
	fieldOverlay["localTrafficMode"] = schema{"enum": []string{"requireOverlap", "preserveNodes", "anyNode"}}
}
func Catch(err *error) {
	if r := recover(); r != nil {
		if f, ok := r.(failErr); ok {
			*err = f.err
		} else {
			panic(r)
		}
	}
}
func Try(fn func()) (err error) {
	defer Catch(&err)
	fn()
	return nil
}
func Ensure(ok bool, err error) {
	if !ok {
		panic(failErr{err})
	}
}
func Ensuref(ok bool, format string, args ...any) { Ensure(ok, fmt.Errorf(format, args...)) }
func Check(err error)                             { Ensure(err == nil, err) }
func Must[T any](x T, err error) T {
	Check(err)
	return x
}
func Must2[A, B any](a A, b B, err error) (A, B) {
	Check(err)
	return a, b
}
func Pick[T any](ok bool, a, b T) T {
	if ok {
		return a
	}
	return b
}
func As[T any](x any) (z T) {
	z, _ = x.(T)
	return
}
func PutIf[K comparable, V any](m map[K]V, ok bool, k K, v V) {
	if ok {
		m[k] = v
	}
}
func Deref[T any](p *T) (z T) {
	if p != nil {
		return *p
	}
	return
}
func SetIf[T any](d *T, ok bool, v T) {
	if ok {
		*d = v
	}
}
func AddIf[T any](s *[]T, ok bool, x T) {
	if ok {
		*s = append(*s, x)
	}
}
func DoIf(ok bool, fns ...func()) {
	if ok {
		for _, f := range fns {
			f()
		}
	}
}
func Each[T any](s []T, fn func(T)) {
	for _, x := range s {
		fn(x)
	}
}
func EachPtr[T any](s []T, fn func(*T)) {
	for i := range s {
		fn(&s[i])
	}
}
func EachMap[K comparable, V any](m map[K]V, fn func(K, V)) {
	for k, v := range m {
		fn(k, v)
	}
}
func SetIf2[A, B any](da *A, db *B, ok bool, a A, b B) {
	if ok {
		*da, *db = a, b
	}
}
func Call1[A any](ok bool, fn func(A), a A) {
	if ok {
		fn(a)
	}
}
func Call2[A, B any](ok bool, fn func(A, B), a A, b B) {
	if ok {
		fn(a, b)
	}
}
func ErrOnly[T any](_ T, err error) error     { return err }
func OneOf[T comparable](x T, vals ...T) bool { return slices.Contains(vals, x) }
func Strict(b []byte, out any) error          { return j2.Unmarshal(b, out, j2.RejectUnknownMembers(true)) }
func blank(s string) bool                     { return strings.TrimSpace(s) == "" }
func Core(name string) bool                   { return opOf(opIndex, name).role == "core" }
func ValidUntil(s string) bool                { return strings.Contains(untils, " "+s+" ") }
func NestedTarget(op Operation) bool          { return strings.Contains(nestedKinds, " "+op.Kind+" ") }
func CommandFields(kind string) []string      { return slices.Clone(opOf(kindInfo, kind).names) }
func ToolRole(name string) string             { return opOf(opIndex, name).role }
func baselineKind(kind string) bool           { return OneOf(kind, "rebaseline", "reconcileTemplate") }
func (op Operation) SupportsPreview() bool {
	return OneOf(op.Kind, "adopt", "repair") || baselineKind(op.Kind)
}
func (op Operation) Preview(a Args) bool { return op.SupportsPreview() && a.Mode == "preview" }
func b2u(ok bool, bit uint) uint64       { return Pick[uint64](ok, 1<<bit, 0) }
func inputMask(in *v.Input) uint64 {
	return b2u(in.ExternalTaskID != "", 0) | b2u(in.Lane != "", 1) | b2u(in.ApprovalDigest != "", 2) | b2u(in.Assignee != "", 3) | b2u(in.ReconcileDigest != "", 4) | b2u(in.EventID != "", 5) | b2u(in.FromRoute != "", 6) | b2u(in.ToRoute != "", 7) | b2u(in.Subscription != "", 8) | b2u(len(in.EventTypes) > 0, 9) | b2u(in.Cursor != "", 10) | b2u(in.Image != "", 11) | b2u(in.ReleaseVersion != "", 12) | b2u(in.Mode != "", 13) | b2u(in.AppDigest != "", 14) | b2u(in.BusinessVerdict != "", 15) | b2u(in.PreviewDigest != "", 16) | b2u(in.Reason != "", 17) | b2u(len(in.EvidenceRefs) > 0, 18) | b2u(in.Target != nil, 19) | b2u(in.Action != nil, 20) | b2u(in.RunID != "", 21) | b2u(in.BaseRevision != 0, 22) | b2u(in.Epoch != 0, 23) | b2u(in.StepID != "", 24) | b2u(in.Iteration != 0, 25) | b2u(in.Decision != "", 26) | b2u(in.Control != "", 27) | b2u(in.LeaseSeconds != 0, 28) | b2u(in.ResumeAt != nil, 29) | b2u(in.CancelActive, 30) | b2u(in.OperationID != "", 31) | b2u(in.Resolution != "", 32) | b2u(in.Evidence != "", 33) | b2u(in.Timeout != 0, 34) | b2u(in.Policy != "", 46) | b2u(in.Destination != "", 47)
}
func argsMask(a *Args) uint64 {
	return inputMask(&a.Input) | b2u(a.Until != "", 35) | b2u(a.View != "", 36) | b2u(a.SourceRunID != "", 37) | b2u(a.Category != "", 38) | b2u(a.WaitSeconds != 0, 39) | b2u(a.RequestID != "", 40) | b2u(a.Namespace != "", 41) | b2u(a.App != "", 42) | b2u(a.Limit != 0, 43) | b2u(a.After != "", 44) | b2u(a.Revision != 0, 45) | b2u(a.EventType != "", 48)
}
func opOf(m map[string]*opSpec, k string) *opSpec { return cmp.Or(m[k], &opSpec{}) }
func Lookup(name string) (Operation, bool) {
	k := strings.ReplaceAll(strings.ReplaceAll(name, " ", "_"), "-", "_")
	return opOf(opIndex, k).Operation, opIndex[k] != nil
}
func EligibleTools(grants map[string]bool) (names []string) {
	EachPtr(catalog, func(s *opSpec) {
		if s.Kind == "reconcileTemplate" && !grants["rebaseline"] && !grants["*"] {
			return
		}
		AddIf(&names, s.role != "core" && slices.ContainsFunc(strings.Fields(s.grant), func(a string) bool { return grants[a] || grants["*"] }), s.Name)
	})
	slices.Sort(names)
	return
}
func Catalog(roles string) (out []Operation, err error) {
	sel := map[string]bool{"core": true}
	for r := range strings.SplitSeq(roles, ",") {
		if r != "" && !strings.Contains(" approval collaboration operations diagnostics onboarding management artifacts governance all ", " "+r+" ") {
			return nil, v.Err(400, "INVALID_ROLE", "expected approval, collaboration, operations, diagnostics, onboarding, management, artifacts, governance or all")
		}
		sel[r] = true
	}
	EachPtr(catalog, func(s *opSpec) { AddIf(&out, sel[s.role] || sel["all"], s.Operation) })
	return
}
func (op Operation) QueryFields() []string {
	if op.Method != "GET" || op.Name == "request_get" {
		return nil
	}
	return slices.DeleteFunc(slices.Clone(opOf(opIndex, op.Name).names), func(n string) bool { return strings.Contains(op.Path, "{"+n+"}") })
}
func (op Operation) Command(a Args) v.Command {
	cmd := v.Command{Kind: op.Kind, Input: a.Input}
	switch {
	case op.Name != "release_rollback":
	case a.SourceRunID != "":
		cmd.Kind, cmd.Input.Action = "operation", &v.Action{Type: "rollback", SourceRunID: a.SourceRunID}
	case a.StepID != "":
		cmd.Kind, cmd.Input.Decision = "decide", "rollback"
	default:
		cmd.Kind, cmd.Input.Control = "control", "rollback"
	}
	return cmd
}
func Number(name, value string) (int, error) {
	sp := numSpecs[name]
	maxN, _ := strconv.ParseInt(sp[0], 10, 32)
	if n, err := strconv.ParseInt(value, 10, 32); maxN > 0 && err == nil && n >= 1 && n <= maxN {
		return int(n), nil
	}
	return 0, v.Err(400, cmp.Or(sp[1], "INVALID_ARGUMENT"), "%s", cmp.Or(sp[2], "unknown numeric option"))
}
func scanObject(dec *jsontext.Decoder, fn func(string) error) error {
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return io.ErrUnexpectedEOF
	}
	for dec.PeekKind() != '}' {
		if kt, err := dec.ReadToken(); err != nil {
			return err
		} else if err = fn(kt.String()); err != nil {
			return err
		}
	}
	_, err := dec.ReadToken()
	return err
}
func (op Operation) Decode(data []byte, args *Args) error {
	if Strict(data, args) != nil {
		return v.Err(400, "INVALID_JSON", "expected a JSON argument object with known fields")
	}
	pd := decPool.Get().(*pooledDec)
	pd.br.Reset(data)
	if pd.dec == nil {
		pd.dec = jsontext.NewDecoder(&pd.br)
	}
	pd.dec.Reset(&pd.br)
	dec, allowed := pd.dec, opOf(opIndex, op.Name).allowed
	err := scanObject(dec, func(name string) error {
		switch bit, ok := argBits[name]; {
		case !ok || allowed&(1<<bit) == 0:
			return v.Err(400, "INVALID_ARGUMENT", "unexpected field %s", name)
		case name == "action" && args.Action != nil && args.Action.Type == "job":
			return scanObject(dec, func(f string) error {
				if f != "type" && f != "template" {
					return v.Err(422, "INVALID_PLAN", "a Job accepts only its registered template name")
				}
				return dec.SkipValue()
			})
		case name == "waitSeconds" || name == "limit" || name == "revision":
			val, e := dec.ReadValue()
			if e == nil {
				_, e = Number(name, string(val))
			}
			return e
		case dec.SkipValue() != nil:
			return io.ErrUnexpectedEOF
		case name == "externalTaskId" && args.ExternalTaskID == "":
			return v.Err(400, "INVALID_ARGUMENT", "empty externalTaskId")
		case name == "requestId" && args.RequestID == "":
			return v.Err(400, "REQUEST_ID_INVALID", "omit requestId to generate an ID, or supply a nonempty ID")
		}
		return nil
	})
	pd.br.Reset(nil)
	decPool.Put(pd)
	if _, ok := err.(*v.Error); err == nil || ok {
		return err
	}
	return v.Err(400, "INVALID_JSON", "expected a JSON argument object with known fields")
}
func (op Operation) Validate(a Args) error {
	info, present := opIndex[op.Name], argsMask(&a)
	switch {
	case info == nil:
		return v.Err(400, "UNKNOWN_OPERATION", "unrecognized operation")
	case a.WaitSeconds != 0 && (a.WaitSeconds < 1 || a.WaitSeconds > 30):
		return v.Err(400, "INVALID_WAIT", "waitSeconds must be in 1..30")
	case a.Limit != 0 && (a.Limit < 1 || a.Limit > MaxPageSize):
		return v.Err(400, "INVALID_PAGE", "limit must be in 1..100")
	case a.Revision != 0 && a.Revision < 1:
		return v.Err(400, "INVALID_REVISION", "revision must be a positive integer")
	case present&^info.allowed != 0:
		return v.Err(400, "INVALID_ARGUMENT", "unexpected field %s", argBitNames[bits.TrailingZeros64(present&^info.allowed)])
	case info.required&^present != 0:
		return v.Err(400, "INVALID_ARGUMENT", "missing %s", argBitNames[bits.TrailingZeros64(info.required&^present)])
	case (baselineKind(op.Kind) || op.Kind == "propose" && baselineKind(a.Mode)) && (!isIdent(a.ReleaseVersion, 63, false, "_.-") || !ValidEvidenceRefs(a.EvidenceRefs)):
		return v.Err(400, "INVALID_ARGUMENT", "provide a valid releaseVersion and evidenceRefs")
	case op.Preview(a) && (a.RequestID != "" || a.PreviewDigest != "" || a.ApprovalDigest != "" || a.Reason != "" || !baselineKind(op.Kind) && len(a.EvidenceRefs) > 0):
		return v.Err(400, "INVALID_ARGUMENT", "invalid %s preview arguments", op.Name)
	case op.Kind == "reconcileTemplate" && a.Mode == "apply" && !IsHex64(a.ApprovalDigest):
		return v.Err(400, "INVALID_ARGUMENT", "template reconciliation requires an approvalDigest")
	case op.SupportsPreview() && !op.Preview(a) && (a.Mode != "apply" || a.PreviewDigest == "" || blank(a.Reason) || op.Kind == "adopt" && a.ReleaseVersion == ""):
		return v.Err(400, "INVALID_ARGUMENT", "invalid %s apply arguments", op.Name)
	case a.ExternalTaskID != "" && a.RunID != "" || op.Name == "release_rollback" && (a.SourceRunID != "" && (a.Target == nil || a.RunID != "" || a.Epoch != 0 || a.BaseRevision != 0 || a.StepID != "" || a.Iteration != 0 || a.BusinessVerdict != "" || a.CancelActive) || a.SourceRunID == "" && (a.RunID == "" || a.Target != nil || a.BaseRevision <= 0 || a.Epoch <= 0 || (a.StepID == "") != (a.Iteration == 0) || a.Iteration < 0 || a.StepID != "" && a.CancelActive || a.StepID == "" && a.BusinessVerdict != "")) || OneOf(op.Name, "operation_submit", "run_control", "run_decide") && (a.Control == "rollback" || a.Decision == "rollback" || a.Action != nil && a.Action.Type == "rollback") || op.Name == "identity_get" && a.View != "" && a.View != "permissions" ||
		op.Name == "app_inspect" && !OneOf(a.View, "", "all", "summary", "live", "permissions", "diagnosis") || (op.Name == "run_watch" || op.Name == "run_context") && (!ValidUntil(a.Until) || op.Name == "run_context" && !OneOf(a.View, "", "summary", "full")) || (op.Name == "request_get" || op.Name == "request_list") && (a.RequestID != "" && (a.ExternalTaskID != "" || a.View != "" || a.Namespace != "" || a.App != "" || a.Limit != 0 || a.After != "") || a.RequestID == "" && (!(a.View == "recent" || a.View == "unresolved" || op.Name == "request_list" && a.View == "") || (a.Namespace == "") != (a.App == ""))) || op.Name == "agent_inbox" && (!OneOf(a.View, "", "events", "pending", "actionable") || (a.View == "actionable" || a.View == "pending") && (a.Subscription != "" || a.Namespace != "" && a.After != "" || a.View == "pending" && a.WaitSeconds != 0) || (a.Namespace == "") != (a.App == "")) || op.Name == "notification_preview" && a.EventType != "" && !slices.Contains(v.EventTypes, a.EventType) || op.Name == "notification_status" && (!OneOf(a.Lane, "", "standard", "incident") || a.Policy != "" && !isIdent(a.Policy, 63, true, "-") || a.Destination != "" && !isIdent(a.Destination, 63, true, "-")):
		return v.Err(400, "INVALID_ARGUMENT", "invalid %s arguments", op.Name)
	}
	return nil
}
func isAlnum(r rune, lo bool) bool {
	return r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || !lo && r >= 'A' && r <= 'Z'
}
func isIdent(s string, max int, lower bool, extra string) bool {
	return len(s) > 0 && len(s) <= max && (!lower || s[len(s)-1] != '-') && isAlnum(rune(s[0]), lower) && !strings.ContainsFunc(s[1:], func(r rune) bool { return !isAlnum(r, lower) && !strings.ContainsRune(extra, r) })
}
func IsHex64(s string) bool {
	return len(s) == 64 && !strings.ContainsFunc(s, func(r rune) bool { return (r < '0' || r > '9') && (r < 'a' || r > 'f') })
}
func ExactInt(x any) (int, bool) {
	switch n := x.(type) {
	case float64:
		ok := n >= 0 && float64(int32(n)) == n
		return Pick(ok, int(n), 0), ok
	case json.Number:
		i, err := n.Int64()
		ok := err == nil && i >= 0 && i <= 1<<31-1
		return Pick(ok, int(i), 0), ok
	}
	if rv := reflect.ValueOf(x); rv.CanInt() {
		ok := rv.Int() >= 0 && rv.Int() <= 1<<31-1
		return Pick(ok, int(rv.Int()), 0), ok
	} else if rv.CanUint() {
		ok := rv.Uint() <= 1<<31-1
		return Pick(ok, int(rv.Uint()), 0), ok
	}
	return 0, false
}

// ValidEvidenceRefs checks the per-reference and total limits. Callers that
// require evidence must also check that at least one reference was supplied.
func ValidEvidenceRefs(refs []string) bool {
	return len(refs) <= 8 && !slices.ContainsFunc(refs, func(ref string) bool {
		return len(ref) > 256 || blank(ref) || strings.ContainsAny(ref, "\r\n\x00")
	}) && (len(refs) == 0 || v.Size(refs) <= 1024)
}

// ValidateCommand checks server-side command admission and payload rules.
func ValidateCommand(c v.Command) error {
	info, in := kindInfo[c.Kind], c.Input
	switch {
	case info == nil:
		return v.Err(422, "INVALID_PLAN", "unknown command")
	case baselineKind(c.Kind) && (in.Target == nil || !OneOf(in.Mode, "", "apply") || len(in.EvidenceRefs) == 0):
		return v.Err(422, "INVALID_PLAN", "%s requires a target and independent evidence", c.Kind)
	case c.Kind == "reconcileTemplate" && (in.Mode != "apply" || !IsHex64(in.ApprovalDigest)):
		return v.Err(422, "INVALID_PLAN", "template reconciliation requires apply mode and an approvalDigest")
	case inputMask(&c.Input)&^info.allowed != 0:
		return v.Err(422, "INVALID_PLAN", "unexpected field %s for %s", argBitNames[bits.TrailingZeros64(inputMask(&c.Input)&^info.allowed)], c.Kind)
	}
	noReason, badVer, badPrev := blank(in.Reason), !isIdent(in.ReleaseVersion, 63, false, "_.-"), !IsHex64(in.PreviewDigest)
	imgP, imgD, imgOK := strings.Cut(in.Image, "@sha256:")
	badEv := !ValidEvidenceRefs(in.EvidenceRefs)
	for i, k := range in.EventTypes {
		badEv = badEv || !slices.Contains(v.EventTypes, k) || slices.Contains(in.EventTypes[:i], k)
	}
	if badEv || in.ExternalTaskID != "" && (!isIdent(in.ExternalTaskID, 128, false, "_.:/-") || in.RunID != "" || c.Kind != "release" && c.Kind != "operation") || len(in.Reason) > 512 || in.ApprovalDigest != "" && !IsHex64(in.ApprovalDigest) || in.BusinessVerdict != "" && (!OneOf(in.BusinessVerdict, "Passed", "Failed", "Inconclusive") || noReason || len(in.EvidenceRefs) == 0 || in.Decision == "" || (in.Decision == "continue") != (in.BusinessVerdict == "Passed") || in.Decision == "takeover") || c.Kind != "coordinate" && (in.LeaseSeconds < 0 || in.LeaseSeconds > 86400 || in.LeaseSeconds != 0 && in.Control != "renew" && in.Control != "takeover" && in.Decision != "takeover") ||
		c.Kind == "propose" && (noReason || !OneOf(in.Mode, "release", "repair", "adopt", "rebaseline", "reconcileTemplate") || badPrev || len(in.EvidenceRefs) == 0 || in.Mode == "repair" && in.ReleaseVersion != "" || in.Mode != "repair" && badVer) || (c.Kind == "review" || c.Kind == "vote") && (noReason || !IsHex64(in.ApprovalDigest) || in.Mode != "reject" && in.Mode != "approve" && !(c.Kind == "review" && in.Mode == "withdraw") || c.Kind == "vote" && (in.BaseRevision < 1 || in.Epoch < 1 || in.RunID == "" || in.StepID == "" || in.Iteration < 1 || len(in.EvidenceRefs) == 0)) || c.Kind == "coordinate" && (in.RunID == "" || in.BaseRevision < 1 || in.Epoch < 1 || noReason || !OneOf(in.Mode, "claim", "renew", "offer", "accept", "withdraw", "release") || in.Mode == "offer" && (len(in.Assignee) > 253 || blank(in.Assignee) || strings.ContainsAny(in.Assignee, " \r\n\t\x00")) || in.Mode != "offer" && in.Assignee != "" || in.LeaseSeconds != 0 && (in.LeaseSeconds < 5 || in.LeaseSeconds > 3600 || !OneOf(in.Mode, "claim", "renew", "accept"))) ||
		c.Kind == "delivery" && (!OneOf(in.Lane, "", "standard", "incident") || noReason || len(in.EventID) > 80 || !(in.Mode == "isolate" && in.EventID != "" && in.FromRoute == "" && in.ToRoute == "" || (in.Mode == "replay" || in.Mode == "migrate") && IsHex64(in.FromRoute) && IsHex64(in.ToRoute) && (in.Mode == "replay" && in.FromRoute == in.ToRoute || in.Mode == "migrate" && in.FromRoute != in.ToRoute && in.EventID == ""))) || c.Kind == "notifyControl" && (!isIdent(in.Policy, 63, true, "-") || !isIdent(in.Destination, 63, true, "-") || !OneOf(in.Lane, "", "standard", "incident") || noReason || len(in.EventID) > 80 || !(in.Mode == "isolate" && in.EventID != "" && in.FromRoute == "" && in.ToRoute == "" || (in.Mode == "replay" || in.Mode == "migrate") && IsHex64(in.FromRoute) && IsHex64(in.ToRoute) && (in.Mode == "replay" && in.FromRoute == in.ToRoute || in.Mode == "migrate" && in.FromRoute != in.ToRoute && in.EventID == ""))) || (c.Kind == "subscribe" || c.Kind == "unsubscribe") && (!(c.Kind == "unsubscribe" && in.Subscription == "_inbox") && !isIdent(in.Subscription, 63, true, "-") || len(in.Cursor) > 80) || c.Kind == "inboxAck" && (in.Cursor == "" || len(in.Cursor) > 80 || in.Subscription != "" && !isIdent(in.Subscription, 63, true, "-") || in.ReconcileDigest != "" && !IsHex64(in.ReconcileDigest)) || c.Kind == "repair" && (badPrev || noReason) || (c.Kind == "adopt" || baselineKind(c.Kind)) && (badVer || badPrev || noReason) || c.Kind == "release" && (badVer || badPrev) || c.Kind == "register" && (badVer || len(in.Image) > 326 || !imgOK || len(imgP) == 0 || !IsHex64(imgD) || strings.ContainsFunc(imgP, func(r rune) bool { return !isAlnum(r, false) && !strings.ContainsRune("./_:-", r) })) || c.Kind == "manage" && (!OneOf(in.Mode, "active", "suspended", "archived") || !IsHex64(in.AppDigest) || noReason) ||
		c.Kind == "operation" && (in.Action == nil || in.Timeout < 0 || in.Timeout > 86400 || in.RunID == "" && (in.Epoch != 0 || in.BaseRevision != 0) || in.Action.Type == "rollback" && ((in.RunID == "") == (in.Action.SourceRunID == "") || in.Action.SourceRunID != "" && !isIdent(in.Action.SourceRunID, 63, true, "-")) || in.RunID != "" && OneOf(in.Action.Type, "decision", "wait")) || c.Kind == "control" && (!OneOf(in.Control, "pause", "resume", "takeover", "renew", "handback", "cancel", "rollback", "resolve") || in.ResumeAt != nil && !OneOf(in.Control, "handback", "resume") || in.CancelActive && !OneOf(in.Control, "takeover", "pause", "cancel", "handback", "rollback") || (in.OperationID != "" || in.Resolution != "" || in.Evidence != "") && in.Control != "resolve") || c.Kind == "decide" && (in.StepID == "" || in.Iteration < 1 || !OneOf(in.Decision, "continue", "takeover", "rollback", "stop")) {
		return v.Err(422, "INVALID_PLAN", "invalid %s arguments", c.Kind)
	}
	return nil
}
func (op Operation) ValidateReply(raw json.RawMessage, args Args, mutationID string) (err error) {
	defer Catch(&err)
	compile, _ := replySchemas.LoadOrStore(op.Name, sync.OnceValues(func() (*jsonschema.Resolved, error) {
		var s jsonschema.Schema
		if b, e := json.Marshal(op.successSchema()); e != nil || json.Unmarshal(b, &s) != nil {
			return nil, io.ErrUnexpectedEOF
		}
		return s.Resolve(nil)
	}))
	var val map[string]any
	Check(json.Unmarshal(raw, &val))
	Check(Must(compile.(func() (*jsonschema.Resolved, error))()).Validate(val))
	expectedID := Pick(op.Name == "request_get", args.RequestID, mutationID)
	Ensure(!(expectedID != "" && val["requestId"] != expectedID || op.Name == "request_get" && expectedID == "" && val["items"] == nil || op.Preview(args) && val["allowed"] == nil || args.RunID != "" && (mutationID != "" || op.Name == "run_context" || op.Name == "run_watch") && val["runId"] != args.RunID), io.ErrUnexpectedEOF)
	return nil
}
func js[T any](raw string) (v T) {
	_ = json.Unmarshal([]byte(raw), &v)
	return v
}
func of[T any]() schema        { return infer(reflect.TypeFor[T]()) }
func arrayOf(s schema) schema  { return schema{"type": "array", "items": s} }
func required(f string) schema { return schema{"required": strings.Fields(f)} }
func errorShape() schema {
	return schema{"type": "object", "required": []string{"error"}, "properties": schema{"error": parseType("err")}, "additionalProperties": false}
}
func (op Operation) Schema() schema        { return cachedSchemas()[0][op.Name] }
func (op Operation) successSchema() schema { return cachedSchemas()[1][op.Name] }
func (op Operation) OutputSchema() schema  { return cachedSchemas()[2][op.Name] }
func OpenAPI(version string) map[string]any {
	b := maps.Clone(openAPIBase())
	b["info"] = schema{"title": "AgentCD", "version": version}
	return b
}
func objects(req string, p schema) schema {
	s := schema{"type": "object"}
	PutIf(s, req != "", "required", any(strings.Fields(req)))
	PutIf(s, len(p) > 0, "properties", any(p))
	return s
}
func mergeJS(s schema, raw string) schema {
	if ex := js[schema](raw); ex != nil {
		if ep, ok := ex["properties"].(schema); ok {
			maps.Copy(s["properties"].(schema), ep)
			delete(ex, "properties")
		}
		maps.Copy(s, ex)
	}
	return s
}
func asReceipt(s schema, ok bool) schema {
	if !ok {
		return s
	}
	s = maps.Clone(s)
	delete(s, "oneOf")
	return mergeJS(s, receiptJS)
}
func parseType(k string) schema {
	switch {
	case primSchemas[k] != nil:
		return maps.Clone(primSchemas[k])
	case namedShapes[k][0] != "":
		d := namedShapes[k]
		s := mergeJS(objects(d[0][2:], props(d[1])), d[2])
		return Pick(d[0][0] == 'a', arrayOf(s), s)
	case k == "relP" || k == "relC":
		return mergeJS(parseType("rel"), `{"required":["candidate","`+Pick(k == "relP", "risk", "result")+`","strategy"]}`)
	case k == "arch":
		return arrayOf(schema{"oneOf": []schema{objects("runId digest kind runState endedAt", props("runId:s kind:s digest:s runState:s endedAt:s release:rel")), of[v.Registration]()}})
	case k[0] == 'e' && k[1] == '(':
		return schema{"type": "string", "enum": strings.Split(k[2:len(k)-1], "|")}
	case k[0] == '[' && k[1] == ']':
		return arrayOf(infer(refTypes[k[2:]]))
	case k[0] == '[' || k[0] == 'o' && k[1] == '(':
		req, decl, _ := strings.Cut(strings.TrimPrefix(k[1:len(k)-1], "("), ";")
		s := objects(strings.ReplaceAll(req, ",", " "), props(decl))
		return Pick(k[0] == '[', arrayOf(s), s)
	}
	return infer(refTypes[k])
}
func props(decl string) schema {
	m, depth, start := schema{}, 0, 0
	for i := 0; i <= len(decl); i++ {
		if i == len(decl) || decl[i] == ' ' && depth == 0 {
			if tok := decl[start:i]; strings.HasPrefix(tok, "@") {
				maps.Copy(m, infer(refTypes[tok[1:]])["properties"].(schema))
			} else if k, kind, ok := strings.Cut(tok, ":"); ok {
				m[k] = parseType(kind)
			}
			start = i + 1
		} else if d := strings.IndexByte("([)]", decl[i]); d >= 0 {
			depth += 1 - 2*(d/2)
		}
	}
	return m
}
func buildOpenAPIBase() schema {
	paths, argsP, ct := map[string]schema{}, of[Args]()["properties"].(schema), func(s schema) schema { return schema{"application/json": schema{"schema": s}} }
	for _, op := range Operations {
		if op.Method == "LOCAL" {
			continue
		}
		spec, params := op.buildSchema(argsP), []schema(nil)
		p, req := spec["properties"].(schema), As[[]string](spec["required"])
		for _, name := range Pick(op.Name == "request_get", []string{"requestId"}, opIndex[op.Name].names) {
			hdr := name == "requestId" && op.Method != "GET"
			if in := Pick(strings.Contains(op.Path, "{"+name+"}"), "path", Pick(hdr, "header", "query")); in != "query" || op.Method == "GET" {
				params = append(params, schema{"in": in, "name": Pick(hdr, "Idempotency-Key", name), "required": in == "path" || hdr && !op.SupportsPreview() || slices.Contains(req, name), "schema": p[name]})
				delete(p, name)
				req = slices.DeleteFunc(req, func(f string) bool { return f == name })
			}
		}
		delete(spec, "required")
		PutIf(spec, len(req) > 0, "required", any(req))
		shape := asReceipt(op.successSchema(), op.Name == "request_get")
		resps := schema{"200": schema{"description": "Observed state or the result of a replay", "content": ct(shape)}, "default": schema{"description": "Structured command or transport error", "content": ct(schema{"$ref": "#/components/schemas/Error"})}}
		PutIf(resps, op.Kind != "", "202", any(schema{"description": "Persisted request. Check runState and commandState before advancing.", "headers": schema{"Location": schema{"schema": schema{"type": "string"}}}, "content": ct(asReceipt(shape, op.SupportsPreview()))}))
		method := schema{"operationId": op.Name, "description": op.Description, "responses": resps}
		PutIf(method, len(params) > 0, "parameters", any(params))
		PutIf(method, op.Method != "GET", "requestBody", any(schema{"required": true, "content": ct(spec)}))
		PutIf(paths, paths[op.Path] == nil, op.Path, schema{})
		paths[op.Path][strings.ToLower(op.Method)] = method
	}
	base := js[schema](`{"openapi":"3.1.0","security":[{"agentToken":[]}],"components":{"securitySchemes":{"agentToken":{"type":"http","scheme":"bearer","description":"Kubernetes token for the configured AgentCD audience"}}}}`)
	base["paths"], base["components"].(schema)["schemas"] = paths, schema{"Error": errorShape()}
	return base
}
func infer(t reflect.Type) schema {
	switch k := t.Kind(); {
	case t.PkgPath() == "time" && t.Name() == "Time":
		return schema{"type": "string", "format": "date-time"}
	case k == reflect.Pointer:
		return infer(t.Elem())
	case k == reflect.Map:
		return schema{"type": "object", "additionalProperties": infer(t.Elem())}
	case k == reflect.Slice:
		return arrayOf(infer(t.Elem()))
	case k != reflect.Struct:
		return schema{"type": Pick(k == reflect.Int || k == reflect.Int64, "integer", Pick(k == reflect.Float64 || k == reflect.Float32, "number", Pick(k == reflect.Bool, "boolean", "string")))}
	}
	p, req := schema{}, []string(nil)
	for i := range t.NumField() {
		if f := t.Field(i); f.Anonymous {
			maps.Copy(p, infer(f.Type)["properties"].(schema))
		} else if name, flags, _ := strings.Cut(f.Tag.Get("json"), ","); name != "-" && name != "" {
			item := infer(f.Type)
			maps.Copy(item, fieldOverlay[name])
			p[name] = item
			AddIf(&req, flags != "omitzero" && flags != "omitempty" && name != "needs", name)
		}
	}
	res := schema{"type": "object", "properties": p, "additionalProperties": false}
	PutIf(res, len(req) > 0, "required", any(req))
	if t == reflect.TypeFor[v.EventSummary]() {
		// A completed operation can have no caller verdict. Decision inputs cannot supply this value.
		p["businessVerdict"] = parseType("e(Passed|Failed|Inconclusive|NotEvaluated)")
	}
	if t == reflect.TypeFor[v.Action]() {
		names, variants := slices.DeleteFunc(slices.Sorted(maps.Keys(v.Actions)), func(n string) bool { return n == "rollback" }), []schema(nil)
		for _, n := range names {
			af := v.Actions[n]
			extra := ""
			switch n {
			case "drain":
				extra = `{"properties":{"track":{"type":"string","enum":["stable","candidate"]},"seconds":{"type":"integer","minimum":1,"maximum":240}}}`
			case "configure":
				extra = `{"anyOf":[{"required":["configMap"]},{"required":["secret"]}]}`
			case "deploy":
				extra = `{"oneOf":[{"required":["port"]},{"required":["ports"]}]}`
			case "service":
				extra = `{"oneOf":[{"required":["port"]},{"required":["ports"],"not":{"required":["targetPort"]}}]}`
			}
			vnt := mergeJS(schema{"properties": schema{"type": schema{"const": n}}, "propertyNames": schema{"enum": strings.Fields("type " + af.Required + " " + af.Optional)}}, extra)
			PutIf(vnt, af.Required != "", "required", any(strings.Fields(af.Required)))
			variants = append(variants, vnt)
		}
		res["oneOf"], p["type"].(schema)["enum"] = variants, names
		delete(p, "sourceRunId")
	}
	return res
}
func (op Operation) buildSchema(all schema) schema {
	sp, p := opOf(opIndex, op.Name), schema{}
	Each(sp.names, func(f string) { p[f] = all[f] })
	maps.Copy(p, props(sp.inP))
	PutIf(p, op.Name == "event_subscribe", "eventTypes", any(schema{"type": "array", "items": schema{"type": "string", "enum": v.EventTypes}, "uniqueItems": true, "maxItems": len(v.EventTypes)}))
	PutIf(p, op.Name == "notification_preview", "eventType", any(schema{"type": "string", "enum": v.EventTypes}))
	res := mergeJS(objects(sp.req, p), sp.inX)
	res["additionalProperties"] = false
	return res
}
