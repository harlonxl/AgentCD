package v1alpha1

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
)

const (
	Group, Version, TimeLayout, RollbackScope, roAct, exAct, Managed, Delegated, Draining, Suspended, Ready, Started, Waiting, Succeeded, Failed, Unknown, Cancelled, Completed, Paused, Running, WaitingDecision = "agentcd.io", "v1alpha1", "20060102T150405Z", "ManagedKubernetesOnly", " observe ready endpoints wait decision routeReady drain ", " job rollback traffic drain ", "Managed", "Delegated", "Draining", "Suspended", "Ready", "Started", "Waiting", "Succeeded", "Failed", "Unknown", "Cancelled", "Completed", "Paused", "Running", "WaitingDecision"
	MaxCommand, MaxPlan, MaxSnapshot, MaxAttempts, MaxResult, MaxSteps, MaxRetries, MaxRevisions                                                                                                                  = 64 << 10, 48 << 10, 16 << 10, 64, 4096, 32, 4, 64
)

var (
	Actions        = map[string]ActionFields{"deploy": {"name image replicas track", "port ports container configMap secret"}, "scale": {"name replicas", ""}, "image": {"name image", "container"}, "restart": {"name", ""}, "configure": {"name", "container configMap secret"}, "config": {"name data", ""}, "service": {"name track", "port targetPort ports minReady drainSeconds localTrafficMode"}, "ingress": {"name host service port path", "class"}, "observe": {"name", ""}, "ready": {"name", ""}, "endpoints": {"name", "minReady ports localTrafficMode"}, "traffic": {"name host path port traffic", "minReady drainSeconds"}, "routeReady": {"name", ""}, "drain": {"seconds track", ""}, "wait": {"seconds", ""}, "decision": {"", ""}, "job": {"template", ""}, "rollback": {"", "sourceRunId"}}
	EventTypes     = strings.Fields("artifact.registered release.started release.traffic_changed release.waiting_decision operation.waiting_decision application.drift application.health_changed release.circuit_opened release.rollback_started release.completed release.hook_completed recovery.failed application.repaired application.capacity_warning application.rollback_changed run.assignment_changed approval.requested approval.reviewed run.reviewed operation.resolution_required operation.completed run.intervention_required run.lease_expired release.recovery_required")
	actionResource = map[string]string{"deploy": "Deployment", "image": "Deployment", "scale": "Deployment", "restart": "Deployment", "configure": "Deployment", "observe": "Deployment", "ready": "Deployment", "config": "ConfigMap", "service": "Service", "endpoints": "Service", "ingress": "Ingress", "traffic": "HTTPRoute", "routeReady": "HTTPRoute"}
)

type ActionFields struct{ Required, Optional string }
type Target struct {
	Namespace string `json:"namespace"`
	App       string `json:"app"`
}
type Resource struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}
type PortSpec struct {
	Name           string `json:"name,omitempty"`
	Port           int    `json:"port"`
	ContainerPort  int    `json:"containerPort"`
	TargetPortName string `json:"targetPortName,omitempty"`
}
type ServiceSpec struct {
	Name             string   `json:"name"`
	Ports            []string `json:"ports,omitempty"`
	LocalTrafficMode string   `json:"localTrafficMode,omitempty"`
}
type Action struct {
	Traffic          *Traffic          `json:"traffic,omitempty"`
	MinReady         int               `json:"minReady,omitempty"`
	DrainSeconds     int               `json:"drainSeconds,omitempty"`
	SourceRunID      string            `json:"sourceRunId,omitempty"`
	Type             string            `json:"type"`
	Name             string            `json:"name,omitempty"`
	Container        string            `json:"container,omitempty"`
	Image            string            `json:"image,omitempty"`
	Replicas         *int              `json:"replicas,omitempty"`
	Port             int               `json:"port,omitempty"`
	TargetPort       int               `json:"targetPort,omitempty"`
	Ports            []PortSpec        `json:"ports,omitempty"`
	LocalTrafficMode string            `json:"localTrafficMode,omitempty"`
	Track            string            `json:"track,omitempty"`
	ConfigMap        string            `json:"configMap,omitempty"`
	Secret           string            `json:"secret,omitempty"`
	Data             map[string]string `json:"data,omitempty"`
	Host             string            `json:"host,omitempty"`
	Path             string            `json:"path,omitempty"`
	Service          string            `json:"service,omitempty"`
	Class            string            `json:"class,omitempty"`
	Seconds          int               `json:"seconds,omitempty"`
	Template         string            `json:"template,omitempty"`
}
type Step struct {
	TemplateDigest string   `json:"templateDigest,omitempty"`
	ID             string   `json:"stepId"`
	Needs          []string `json:"needs"`
	Action         Action   `json:"action"`
	Timeout        int      `json:"timeoutSeconds,omitempty"`
	Retries        int      `json:"retries,omitempty"`
	RetryOn        []string `json:"retryOn,omitempty"`
	Backoff        int      `json:"backoffSeconds,omitempty"`
	OnFailure      string   `json:"onFailure,omitempty"`
}
type Position struct {
	StepID    string `json:"stepId"`
	Iteration int    `json:"iteration"`
}
type Plan struct {
	Protect *Availability `json:"protect,omitempty"`
	Steps   []Step        `json:"steps"`
}
type Input struct {
	ExternalTaskID  string    `json:"externalTaskId,omitempty"`
	Lane            string    `json:"lane,omitempty"`
	ApprovalDigest  string    `json:"approvalDigest,omitempty"`
	Assignee        string    `json:"assignee,omitempty"`
	ReconcileDigest string    `json:"reconcileDigest,omitempty"`
	EventID         string    `json:"eventId,omitempty"`
	FromRoute       string    `json:"fromRoute,omitempty"`
	ToRoute         string    `json:"toRoute,omitempty"`
	Subscription    string    `json:"subscription,omitempty"`
	EventTypes      []string  `json:"eventTypes,omitempty"`
	Cursor          string    `json:"cursor,omitempty"`
	Image           string    `json:"image,omitempty"`
	ReleaseVersion  string    `json:"releaseVersion,omitempty"`
	Mode            string    `json:"mode,omitempty"`
	AppDigest       string    `json:"appDigest,omitempty"`
	BusinessVerdict string    `json:"businessVerdict,omitempty"`
	PreviewDigest   string    `json:"previewDigest,omitempty"`
	Reason          string    `json:"reason,omitempty"`
	EvidenceRefs    []string  `json:"evidenceRefs,omitempty"`
	Target          *Target   `json:"target,omitempty"`
	Action          *Action   `json:"action,omitempty"`
	RunID           string    `json:"runId,omitempty"`
	BaseRevision    int       `json:"baseRevision,omitempty"`
	Epoch           int64     `json:"controlEpoch,omitempty"`
	StepID          string    `json:"stepId,omitempty"`
	Iteration       int       `json:"iteration,omitempty"`
	Decision        string    `json:"decision,omitempty"`
	Control         string    `json:"control,omitempty"`
	LeaseSeconds    int       `json:"leaseSeconds,omitempty"`
	ResumeAt        *Position `json:"resumeAt,omitempty"`
	CancelActive    bool      `json:"cancelActive,omitempty"`
	OperationID     string    `json:"operationId,omitempty"`
	Resolution      string    `json:"resolution,omitempty"`
	Evidence        string    `json:"evidence,omitempty"`
	Timeout         int       `json:"timeoutSeconds,omitempty"`
	Policy          string    `json:"policy,omitempty"`
	Destination     string    `json:"destination,omitempty"`
}
type Command struct {
	Kind  string `json:"kind"`
	Input Input  `json:"input"`
}
type Request struct {
	ExternalTaskID string         `json:"externalTaskId,omitempty"`
	TemplateDigest string         `json:"templateDigest,omitempty"`
	ArtifactProof  *ArtifactProof `json:"artifactProof,omitempty"`
	TraceParent    string         `json:"traceParent,omitempty"`
	ID             string         `json:"requestId"`
	Subject        string         `json:"subject"`
	Target         Target         `json:"target"`
	Digest         string         `json:"digest"`
	RunID          string         `json:"runId"`
	Received       time.Time      `json:"receivedAt"`
	Expires        time.Time      `json:"expiresAt"`
	Command        Command        `json:"command"`
}
type RequestState struct {
	State       string `json:"commandState"`
	OperationID string `json:"operationId,omitempty"`
	Revision    int    `json:"revision,omitempty"`
	Error       *Error `json:"error,omitempty"`
}
type Receipt struct {
	CatalogRun *Run         `json:"catalogRun,omitempty"`
	Name       string       `json:"name"`
	Result     RequestState `json:"result"`
}
type Error struct {
	CurrentPlan *Plan  `json:"currentPlan,omitempty"`
	Code        string `json:"code"`
	Message     string `json:"message"`
	Retryable   bool   `json:"retryable"`
	RequestID   string `json:"requestId,omitempty"`
	Revision    int    `json:"appliedRevision,omitempty"`
	Epoch       int64  `json:"controlEpoch,omitempty"`
	Status      int    `json:"status"`
}
type Policy struct {
	Rules []Rule `json:"rules"`
}
type TrafficGate struct {
	AfterPercent int `json:"afterPercent"`
}
type TrafficLimits struct {
	StableService    string       `json:"stableService"`
	CandidateService string       `json:"candidateService"`
	MaxPercent       int          `json:"maxPercent"`
	Header           *HeaderMatch `json:"header,omitempty"`
	Gate             *TrafficGate `json:"gate,omitempty"`
}
type Rule struct {
	TrafficLimits *TrafficLimits      `json:"trafficLimits,omitempty"`
	Subjects      []string            `json:"subjects"`
	Namespaces    []string            `json:"namespaces"`
	Apps          []string            `json:"apps"`
	Actions       []string            `json:"actions"`
	Resources     map[string][]string `json:"resources,omitempty"`
	Images        []string            `json:"images,omitempty"`
	Hosts         []string            `json:"hosts,omitempty"`
	MaxReplicas   int                 `json:"maxReplicas,omitempty"`
	Jobs          []JobTemplate       `json:"jobs,omitempty"`
}
type JobTemplate struct {
	Effect          *JobEffect `json:"effect,omitempty"`
	Name            string     `json:"name"`
	Purpose         string     `json:"purpose"`
	Image           string     `json:"image"`
	ServiceAccount  string     `json:"serviceAccount"`
	Interpreter     string     `json:"interpreter"`
	Script          string     `json:"script"`
	SecretRefs      []string   `json:"secretRefs,omitempty"`
	Direct          bool       `json:"direct,omitempty"`
	BoundTarget     *Target    `json:"boundTarget,omitempty"`
	RequireEvidence bool       `json:"requireEvidence,omitempty"`
}
type GatewayRoute struct {
	Name    string `json:"name"`
	Gateway string `json:"gateway"`
	Host    string `json:"host"`
	Path    string `json:"path"`
}
type Traffic struct {
	Gateway          string       `json:"gateway"`
	StableService    string       `json:"stableService"`
	CandidateService string       `json:"candidateService"`
	Header           *HeaderMatch `json:"header,omitempty"`
	Percent          *int         `json:"percent"`
}
type HeaderMatch struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}
type Availability struct {
	Service           string            `json:"service,omitempty"`
	Services          []string          `json:"services,omitempty"`
	MinReady          int               `json:"minReady"`
	LocalTrafficModes map[string]string `json:"localTrafficModes,omitempty"`
}
type Drain struct {
	Seconds int `json:"seconds"`
}
type Finding struct {
	StepID   string `json:"stepId,omitempty"`
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Message  string `json:"message"`
}
type Impact struct {
	ImageDigest      string   `json:"imageDigest,omitempty"`
	ConfigDigest     string   `json:"configDigest,omitempty"`
	StepID           string   `json:"stepId"`
	Type             string   `json:"type"`
	Resource         string   `json:"resource,omitempty"`
	UID              string   `json:"uid,omitempty"`
	Effect           string   `json:"effect"`
	Recovery         string   `json:"recovery"`
	Before           Patch    `json:"before,omitempty"`
	After            Patch    `json:"after,omitempty"`
	AffectedServices []string `json:"affectedServices,omitempty"`
	PolicyVersion    string   `json:"policyVersion,omitempty"`
}
type Baseline struct {
	Resource Resource `json:"resource"`
	UID      string   `json:"uid,omitempty"`
	Digest   string   `json:"digest,omitempty"`
}
type Preview struct {
	TemplateRisks []TemplateRisk        `json:"optionalTemplateRisks,omitempty"`
	Notifications *NotificationCoverage `json:"notifications,omitempty"`
	RollbackScope string                `json:"rollbackScope"`
	Release       *ReleaseRecord        `json:"release,omitempty"`
	Baselines     []Baseline            `json:"baselines,omitempty"`
	Target        Target                `json:"target"`
	Plan          Plan                  `json:"plan"`
	Allowed       bool                  `json:"allowed"`
	PreviewDigest string                `json:"previewDigest,omitempty"`
	Impacts       []Impact              `json:"impacts"`
	Findings      []Finding             `json:"findings"`
}
type Application struct {
	Rebaseline     *RebaselinePolicy `json:"rebaseline,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	Approval       ApprovalPolicy    `json:"approval,omitzero"`
	ArtifactPolicy ArtifactPolicy    `json:"artifactPolicy,omitzero"`
	Retention      Retention         `json:"retention,omitzero"`
	Patrol         PatrolPolicy      `json:"patrol,omitzero"`
	Hooks          *ReleaseHooks     `json:"hooks,omitempty"`
	ServicePort    int               `json:"servicePort,omitempty"`
	Target         Target            `json:"target"`
	Strategy       string            `json:"strategy"`
	Slots          []Slot            `json:"slots"`
	Service        string            `json:"service,omitempty"`
	Services       []ServiceSpec     `json:"services,omitempty"`
	PreviewService string            `json:"previewService"`
	Container      string            `json:"container"`
	Port           int               `json:"port,omitempty"`
	Ports          []PortSpec        `json:"ports,omitempty"`
	Secret         string            `json:"secret,omitempty"`
	Route          *GatewayRoute     `json:"route,omitempty"`
	Percentages    []int             `json:"percentages,omitempty"`
	MinReady       int               `json:"minReady"`
	DrainSeconds   int               `json:"drainSeconds"`
	ArtifactSource *ArtifactSource   `json:"artifactSource,omitempty"`
	Versions       []Artifact        `json:"versions"`
	Risk           RiskPolicy        `json:"risk"`
}
type ReleaseHooks struct {
	PreDeploy    *HookSpec `json:"preDeploy,omitempty"`
	PostDeploy   *HookSpec `json:"postDeploy,omitempty"`
	PrePromote   *HookSpec `json:"prePromote,omitempty"`
	PostPromote  *HookSpec `json:"postPromote,omitempty"`
	PostRollback *HookSpec `json:"postRollback,omitempty"`
}
type HookSpec struct {
	Template       string `json:"template"`
	TimeoutSeconds int    `json:"timeoutSeconds,omitempty"`
	OnFailure      string `json:"onFailure,omitempty"`
	OnInconclusive string `json:"onInconclusive,omitempty"`
	OnTimeout      string `json:"onTimeout,omitempty"`
	RunOnBootstrap bool   `json:"runOnBootstrap,omitempty"`
}
type ReleaseHooksSnapshot struct {
	Service        string                `json:"service"`
	Services       []string              `json:"services,omitempty"`
	PreviewService string                `json:"previewService"`
	ServicePort    int                   `json:"servicePort"`
	Ports          []PortSpec            `json:"ports,omitempty"`
	RouteHost      string                `json:"routeHost,omitempty"`
	RoutePath      string                `json:"routePath,omitempty"`
	Order          []string              `json:"order,omitempty"`
	Specs          map[string]PinnedHook `json:"specs,omitempty"`
}
type PinnedHook struct {
	Template       string `json:"template"`
	TemplateDigest string `json:"templateDigest"`
	TimeoutSeconds int    `json:"timeoutSeconds"`
	OnFailure      string `json:"onFailure"`
	OnInconclusive string `json:"onInconclusive"`
	OnTimeout      string `json:"onTimeout"`
	Skipped        string `json:"skipped,omitempty"`
}
type HookEvidence struct {
	Stage         string             `json:"stage"`
	Outcome       string             `json:"outcome"`
	Code          string             `json:"code,omitempty"`
	Summary       string             `json:"summary,omitempty"`
	Metrics       map[string]float64 `json:"metrics,omitempty"`
	Baseline      map[string]float64 `json:"baseline,omitempty"`
	EvidenceRefs  []string           `json:"evidenceRefs,omitempty"`
	OutputInvalid bool               `json:"outputInvalid,omitempty"`
}
type Slot struct {
	Deployment string `json:"deployment"`
	Track      string `json:"track"`
}
type Artifact struct {
	Version   string            `json:"version"`
	Image     string            `json:"image"`
	Replicas  int               `json:"replicas"`
	ConfigMap string            `json:"configMap,omitempty"`
	Config    map[string]string `json:"config,omitempty"`
}
type ArtifactSource struct {
	Repository string            `json:"repository"`
	TagPattern string            `json:"tagPattern"`
	Replicas   int               `json:"replicas"`
	ConfigMap  string            `json:"configMap,omitempty"`
	Config     map[string]string `json:"config,omitempty"`
}
type Registration struct {
	ConfigMap      string    `json:"configMap,omitempty"`
	Version        string    `json:"version"`
	Digest         string    `json:"digest"`
	ArtifactDigest string    `json:"artifactDigest"`
	Origin         string    `json:"origin"`
	At             time.Time `json:"registeredAt"`
	RunID          string    `json:"runId,omitempty"`
}
type RiskPolicy struct {
	OnBreach               string `json:"onBreach"`
	DecisionTimeoutSeconds int    `json:"decisionTimeoutSeconds"`
	OnDecisionTimeout      string `json:"onDecisionTimeout"`
	MaxStepPercent         int    `json:"maxStepPercent"`
	MaxReplicas            int    `json:"maxReplicas"`
	MaxScaleDelta          int    `json:"maxScaleDelta"`
	MaxChangedResources    int    `json:"maxChangedResources"`
}
type Adoption struct {
	Resources             []Baseline        `json:"resources"`
	ServiceSelectorDigest string            `json:"serviceSelectorDigest,omitempty"`
	ServiceSelectors      map[string]string `json:"serviceSelectors,omitempty"`
}
type AdoptionCandidate struct {
	Slot             Slot     `json:"slot"`
	UID              string   `json:"uid"`
	Image            string   `json:"image"`
	Replicas         int      `json:"replicas"`
	Ready            bool     `json:"ready"`
	MatchingVersions []string `json:"matchingVersions"`
}
type AdoptPlan struct {
	Notifications *NotificationCoverage `json:"notifications,omitempty"`
	Target        Target                `json:"target"`
	Stable        VersionRef            `json:"stable"`
	AppDigest     string                `json:"appDigest"`
	PreviewDigest string                `json:"previewDigest,omitempty"`
	Allowed       bool                  `json:"allowed"`
}
type OriginalBackend struct {
	DeploymentUID  string `json:"deploymentUid"`
	SelectorDigest string `json:"selectorDigest"`
}
type VersionRef struct {
	TemplateReview *TemplateReview `json:"templateReview,omitempty"`
	VersionEnv     string          `json:"versionEnv,omitempty"`
	VersionPin     string          `json:"versionPin,omitempty"`
	InitContainer  string          `json:"initContainer,omitempty"`
	Adopted        *Adoption       `json:"adopted,omitempty"`
	Version        string          `json:"version"`
	Image          string          `json:"image"`
	Replicas       int             `json:"replicas"`
	ConfigMap      string          `json:"configMap,omitempty"`
	ConfigDigest   string          `json:"configDigest,omitempty"`
	ArtifactDigest string          `json:"artifactDigest"`
	Slot           Slot            `json:"slot"`
	RunID          string          `json:"runId"`
}
type ApplicationState struct {
	Mode           string      `json:"mode"`
	Generation     int64       `json:"generation"`
	Stable         *VersionRef `json:"stable,omitempty"`
	Previous       *VersionRef `json:"previous,omitempty"`
	RecoveryRun    string      `json:"recoveryRunId,omitempty"`
	TopologyDigest string      `json:"topologyDigest,omitempty"`
	LastRelease    string      `json:"lastReleaseId,omitempty"`
}
type ReleaseRecord struct {
	Rebaseline        *RebaselinePlan       `json:"rebaseline,omitempty"`
	FinalOutcome      *DeliveryOutcome      `json:"finalOutcome,omitempty"`
	RollbackLimits    []RollbackLimit       `json:"rollbackLimits,omitempty"`
	ApprovalPolicy    ApprovalPolicy        `json:"approvalPolicy,omitzero"`
	Approval          *Approval             `json:"approval,omitempty"`
	ArtifactPolicy    ArtifactPolicy        `json:"artifactPolicy,omitzero"`
	Hooks             *ReleaseHooksSnapshot `json:"hooks,omitempty"`
	Parent            string                `json:"previousReleaseId,omitempty"`
	PromotedAt        *time.Time            `json:"promotedAt,omitempty"`
	RestoredAt        *time.Time            `json:"restoredAt,omitempty"`
	ApplicationDigest string                `json:"applicationDigest"`
	TopologyDigest    string                `json:"topologyDigest"`
	Generation        int64                 `json:"baseGeneration"`
	Strategy          string                `json:"strategy"`
	Stable            *VersionRef           `json:"stable,omitempty"`
	Candidate         VersionRef            `json:"candidate"`
	Risk              RiskPolicy            `json:"risk"`
	Result            string                `json:"result,omitempty"`
	Incident          *Incident             `json:"incident,omitempty"`
	Protection        *Protection           `json:"protection,omitempty"`
}
type Protection struct {
	Phase     string    `json:"phase"`
	StepID    string    `json:"stepId"`
	StartedAt time.Time `json:"startedAt"`
	Deadline  time.Time `json:"deadline"`
}
type Incident struct {
	At     time.Time `json:"at"`
	StepID string    `json:"stepId"`
	Code   string    `json:"code"`
	Action string    `json:"action"`
	Reason string    `json:"reason"`
}
type ApprovalPolicy struct {
	Mode       string `json:"mode,omitempty"`
	TTLSeconds int    `json:"ttlSeconds,omitempty"`
	StartUTC   string `json:"startUTC,omitempty"`
	EndUTC     string `json:"endUTC,omitempty"`
}
type Vote struct {
	EvidenceRefs  []string  `json:"evidenceRefs,omitempty"`
	Reviewer      string    `json:"reviewer"`
	Mode          string    `json:"mode"`
	Reason        string    `json:"reason"`
	PolicyVersion string    `json:"policyVersion"`
	At            time.Time `json:"at"`
}
type ChangeSummary struct {
	Resource string   `json:"resource"`
	Effect   string   `json:"effect"`
	UID      string   `json:"uid,omitempty"`
	Fields   []string `json:"fields,omitempty"`
}
type Proposal struct {
	Rebaseline     *RebaselinePlan `json:"rebaseline,omitempty"`
	ID             string          `json:"id"`
	Target         Target          `json:"target"`
	Scope          string          `json:"scope"`
	Subject        string          `json:"subject"`
	PolicyVersion  string          `json:"policyVersion"`
	ReleaseVersion string          `json:"releaseVersion,omitempty"`
	PreviewDigest  string          `json:"previewDigest"`
	EvidenceRefs   []string        `json:"evidenceRefs"`
	Reason         string          `json:"reason"`
	Image          string          `json:"image,omitempty"`
	ConfigDigest   string          `json:"configDigest,omitempty"`
	Changes        []ChangeSummary `json:"changes"`
	Policy         ApprovalPolicy  `json:"policy"`
	CreatedAt      time.Time       `json:"createdAt"`
	Deadline       time.Time       `json:"deadline"`
}
type Approval struct {
	Proposal
	Digest     string `json:"approvalDigest"`
	Status     string `json:"status"`
	Votes      []Vote `json:"votes,omitempty"`
	ConsumedBy string `json:"consumedBy,omitempty"`
}
type GateReview struct {
	StepID    string     `json:"stepId"`
	Iteration int        `json:"iteration"`
	Digest    string     `json:"approvalDigest"`
	Required  int        `json:"required"`
	Votes     []Vote     `json:"votes,omitempty"`
	Status    string     `json:"status"`
	Deadline  *time.Time `json:"deadline,omitempty"`
}
type ArtifactPolicy struct {
	Mode            string `json:"mode,omitempty"`
	IntervalSeconds int    `json:"intervalSeconds,omitempty"`
}
type ArtifactCheck struct {
	Role         string `json:"role"`
	Version      string `json:"version"`
	Image        string `json:"image"`
	ConfigMap    string `json:"configMap,omitempty"`
	ImageStatus  string `json:"imageStatus"`
	ConfigStatus string `json:"configStatus"`
	SourceRunID  string `json:"sourceRunId,omitempty"`
	Ready        bool   `json:"ready"`
}
type Readiness struct {
	RollbackScope  string          `json:"rollbackScope"`
	RollbackLimits []RollbackLimit `json:"rollbackLimits,omitempty"`
	Target         Target          `json:"target"`
	Mode           string          `json:"mode"`
	CheckedAt      time.Time       `json:"checkedAt"`
	Generation     int64           `json:"generation"`
	Checks         []ArtifactCheck `json:"checks"`
	Ready          bool            `json:"ready"`
	RollbackReady  bool            `json:"rollbackReady"`
	RollbackReason string          `json:"rollbackReason,omitempty"`
}
type ArtifactProof struct {
	Key       string    `json:"key"`
	CheckedAt time.Time `json:"checkedAt"`
}
type JobEffect struct {
	Type          string `json:"type"`
	Reversibility string `json:"reversibility"`
	Verification  string `json:"verification"`
	Instructions  string `json:"instructions,omitempty"`
}
type TemplateRisk struct {
	Template string    `json:"template"`
	Effect   JobEffect `json:"effect"`
}
type RollbackLimit struct {
	Type            string `json:"type"`
	Reversibility   string `json:"reversibility"`
	Count           int64  `json:"count"`
	RunID           string `json:"runId"`
	OperationID     string `json:"operationId"`
	Template        string `json:"template"`
	Status          string `json:"status"`
	ReceiptRecorded bool   `json:"receiptRecorded"`
}
type DeliveryOutcome struct {
	DriftStatus            string `json:"driftStatus,omitempty"`
	ExternalTaskID         string `json:"externalTaskId,omitempty"`
	PreviousVersion        string `json:"previousVersion,omitempty"`
	DurationSeconds        int64  `json:"durationSeconds"`
	ResourceVerification   string `json:"resourceVerification"`
	BusinessVerdict        string `json:"businessVerdict"`
	VerdictSource          string `json:"verdictSource,omitempty"`
	DeliveryOutcome        string `json:"deliveryOutcome"`
	RequestedVersion       string `json:"requestedVersion,omitempty"`
	StableVersion          string `json:"stableVersion,omitempty"`
	Recovery               string `json:"recovery"`
	RequiresAction         bool   `json:"requiresAction"`
	Circuit                string `json:"circuit,omitempty"`
	RollbackScope          string `json:"rollbackScope,omitempty"`
	ExternalReviewRequired bool   `json:"externalReviewRequired,omitempty"`
}
type Handoff struct {
	Required     []string  `json:"requiredActions,omitempty"`
	To           string    `json:"to"`
	Subject      string    `json:"subject"`
	LeaseSeconds int       `json:"leaseSeconds,omitempty"`
	Revision     int       `json:"revision"`
	ResumeAt     *Position `json:"resumeAt,omitempty"`
	CancelActive bool      `json:"cancelActive,omitempty"`
	Reason       string    `json:"reason,omitempty"`
}
type Assignment struct {
	Owner     string    `json:"owner"`
	OfferedTo string    `json:"offeredTo,omitempty"`
	Until     time.Time `json:"until"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason"`
}
type Control struct {
	Assignment    *Assignment `json:"assignment,omitempty"`
	Mode          string      `json:"mode"`
	Epoch         int64       `json:"epoch"`
	Holder        string      `json:"holder,omitempty"`
	LeaseUntil    *time.Time  `json:"leaseUntil,omitempty"`
	Handoff       *Handoff    `json:"handoff,omitempty"`
	Reason        string      `json:"reason,omitempty"`
	PolicyVersion string      `json:"policyVersion,omitempty"`
}
type Record struct {
	PolicyVersion string    `json:"policyVersion,omitempty"`
	Sequence      int64     `json:"sequence,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	EvidenceRefs  []string  `json:"evidenceRefs,omitempty"`
	At            time.Time `json:"at"`
	Subject       string    `json:"subject"`
	Event         string    `json:"event"`
	Epoch         int64     `json:"epoch"`
	Revision      int       `json:"revision"`
	RequestID     string    `json:"requestId,omitempty"`
	Detail        string    `json:"detail,omitempty"`
}
type Patch map[string]any
type Change struct {
	Drain           *Drain   `json:"drain,omitempty"`
	Resource        Resource `json:"resource"`
	UID             string   `json:"uid,omitempty"`
	ResourceVersion string   `json:"resourceVersion,omitempty"`
	Created         bool     `json:"created,omitempty"`
	Before          Patch    `json:"before,omitempty"`
	After           Patch    `json:"after,omitempty"`
	Container       string   `json:"container,omitempty"`
	Remove          bool     `json:"remove,omitempty"`
	CreatedDigest   string   `json:"createdDigest,omitempty"`
	Marker          string   `json:"marker"`
}
type Operation struct {
	TemplateDigest string         `json:"templateDigest,omitempty"`
	ObservedUID    string         `json:"observedUid,omitempty"`
	ID             string         `json:"operationId"`
	Type           string         `json:"type"`
	State          string         `json:"state"`
	StartedAt      time.Time      `json:"startedAt"`
	EndedAt        *time.Time     `json:"endedAt,omitempty"`
	Deadline       *time.Time     `json:"deadline,omitempty"`
	PolicyVersion  string         `json:"policyVersion,omitempty"`
	Sent           bool           `json:"dispatched,omitempty"`
	Change         *Change        `json:"change,omitempty"`
	Job            *JobStatus     `json:"job,omitempty"`
	Result         map[string]any `json:"result,omitempty"`
	Code           string         `json:"code,omitempty"`
	Message        string         `json:"message,omitempty"`
	Retryable      bool           `json:"retryable,omitempty"`
	Evidence       string         `json:"evidence,omitempty"`
}
type JobStatus struct {
	Effect          JobEffect     `json:"effect,omitzero"`
	Name            string        `json:"name"`
	UID             string        `json:"uid,omitempty"`
	ScriptDigest    string        `json:"scriptDigest"`
	EnvDigest       string        `json:"envDigest,omitempty"`
	SecretRefs      []string      `json:"secretRefs,omitempty"`
	Template        string        `json:"template"`
	Interpreter     string        `json:"interpreter"`
	Direct          bool          `json:"direct,omitempty"`
	Image           string        `json:"image"`
	Identity        string        `json:"identity"`
	Pod             string        `json:"pod,omitempty"`
	PodUID          string        `json:"podUid,omitempty"`
	ExitCode        *int          `json:"exitCode,omitempty"`
	CancelRequested bool          `json:"cancelRequested,omitempty"`
	Stopped         bool          `json:"stopped,omitempty"`
	Terminal        string        `json:"terminal,omitempty"`
	PodsObserved    int           `json:"podsObserved,omitempty"`
	CancelError     string        `json:"cancelError,omitempty"`
	RequireEvidence bool          `json:"requireEvidence,omitempty"`
	Hook            *HookEvidence `json:"hook,omitempty"`
	LastObserved    *time.Time    `json:"lastObservedAt,omitempty"`
}
type Attempt struct {
	Review          *GateReview `json:"review,omitempty"`
	BusinessVerdict string      `json:"businessVerdict,omitempty"`
	Operation
	ChangedAt      int64      `json:"changedAtSequence,omitempty"`
	DecidedBy      string     `json:"decidedBy,omitempty"`
	DecisionReason string     `json:"decisionReason,omitempty"`
	EvidenceRefs   []string   `json:"evidenceRefs,omitempty"`
	StepID         string     `json:"stepId"`
	Iteration      int        `json:"iteration"`
	Number         int        `json:"attempt"`
	Revision       int        `json:"revision"`
	Epoch          int64      `json:"controlEpoch"`
	Actor          string     `json:"actor"`
	Manual         bool       `json:"manual,omitempty"`
	RequestName    string     `json:"requestName,omitempty"`
	UndoOf         string     `json:"undoOf,omitempty"`
	RetryAt        *time.Time `json:"retryAt,omitempty"`
	OnFailure      string     `json:"onFailure,omitempty"`
	Decision       string     `json:"decision,omitempty"`
}
type Revision struct {
	RunID  string `json:"runId"`
	Number int    `json:"revision"`
	Author string `json:"author"`
	Plan   Plan   `json:"plan"`
}
type Restore struct {
	StartedAt   time.Time `json:"startedAt,omitzero"`
	RetryOf     string    `json:"retryOf,omitempty"`
	SourceRunID string    `json:"sourceRunId,omitempty"`
	Operations  []string  `json:"operations"`
	Actor       string    `json:"actor"`
	Cursor      int       `json:"cursor"`
	State       string    `json:"state"`
}
type Run struct {
	ExternalTaskID string         `json:"externalTaskId,omitempty"`
	Approval       *Approval      `json:"approval,omitempty"`
	Repair         *Repair        `json:"repair,omitempty"`
	Release        *ReleaseRecord `json:"release,omitempty"`
	AppMode        string         `json:"appMode,omitempty"`
	Baselines      []Baseline     `json:"baselines,omitempty"`
	Sequence       int64          `json:"sequence,omitempty"`
	HistoryFloor   int64          `json:"historyFloor,omitempty"`
	Archived       bool           `json:"archived,omitempty"`
	ID             string         `json:"runId"`
	Target         Target         `json:"target"`
	Subject        string         `json:"subject"`
	State          string         `json:"runState"`
	Revision       int            `json:"appliedRevision"`
	Revisions      []string       `json:"revisions"`
	Plan           Plan           `json:"plan"`
	Control        Control        `json:"control"`
	Steps          []Attempt      `json:"steps"`
	History        []Record       `json:"history,omitempty"`
	Restore        *Restore       `json:"rollback,omitempty"`
	Created        time.Time      `json:"createdAt"`
	EndedAt        *time.Time     `json:"endedAt,omitempty"`
}
type TargetState struct {
	ExternalPins    map[string]ExternalPin `json:"externalPins,omitempty"`
	RollbackLimits  []RollbackLimit        `json:"rollbackLimits,omitempty"`
	Approval        *Approval              `json:"approval,omitempty"`
	Readiness       *Readiness             `json:"readiness,omitempty"`
	FailedRepair    string                 `json:"failedRepair,omitempty"`
	PinHistory      PinHistory             `json:"pinHistory,omitzero"`
	Feed            EventLog               `json:"feed,omitzero"`
	Inspection      *Inspection            `json:"inspection,omitempty"`
	OpenDrift       string                 `json:"openDrift,omitempty"`
	CapacityWarning bool                   `json:"capacityWarning,omitempty"`
	HistoryFloor    string                 `json:"historyFloor,omitempty"`
	AdoptionClaims  []Resource             `json:"adoptionClaims,omitempty"`
	Catalog         []Registration         `json:"catalog,omitempty"`
	TraceParent     string                 `json:"traceParent,omitempty"`
	Application     *ApplicationState      `json:"application,omitempty"`
	Run             *Run                   `json:"run,omitempty"`
	Pending         *Receipt               `json:"pending,omitempty"`
	Cutoff          *time.Time             `json:"cutoff,omitempty"`
	RestoredAt      *time.Time             `json:"restoredAt,omitempty"`
}
type Binding struct {
	Target   Target   `json:"target"`
	Resource Resource `json:"resource"`
}
type BindingState struct {
	Config     *ConfigProof     `json:"config,omitempty"`
	Original   *OriginalBackend `json:"original,omitempty"`
	RetiredUID string           `json:"retiredUid,omitempty"`
	UID        string           `json:"uid,omitempty"`
}
type RunRef struct {
	ID      string `json:"runId"`
	Target  Target `json:"target"`
	Subject string `json:"subject"`
}
type Response struct {
	ExternalTaskID string           `json:"externalTaskId,omitempty"`
	Archived       bool             `json:"archived,omitempty"`
	Mode           string           `json:"controlMode,omitempty"`
	LeaseUntil     *time.Time       `json:"leaseUntil,omitempty"`
	Cursor         string           `json:"cursor,omitempty"`
	Finished       *bool            `json:"finished,omitempty"`
	Outcome        *DeliveryOutcome `json:"outcome,omitempty"`
	RollbackLimits []RollbackLimit  `json:"rollbackLimits,omitempty"`
	RequestID      string           `json:"requestId,omitempty"`
	Expires        *time.Time       `json:"expiresAt,omitempty"`
	Replayed       bool             `json:"replayed"`
	CommandState   string           `json:"commandState,omitempty"`
	OperationID    string           `json:"operationId,omitempty"`
	RunID          string           `json:"runId"`
	RunState       string           `json:"runState,omitempty"`
	Revision       int              `json:"appliedRevision,omitempty"`
	Epoch          int64            `json:"controlEpoch,omitempty"`
	Active         []string         `json:"activeSteps,omitempty"`
	Blockers       []string         `json:"blockingOperations,omitempty"`
	Next           []string         `json:"nextActions,omitempty"`
	Run            *Run             `json:"run,omitempty"`
}
type DeadLetter struct {
	Event    DeliveryEvent `json:"event"`
	Attempts int           `json:"attempts"`
	Error    string        `json:"error"`
	FailedAt time.Time     `json:"failedAt"`
}
type DeadPage struct {
	Name string `json:"name"`
	End  int64  `json:"end"`
}
type RouteTransfer struct {
	From       string `json:"fromRoute"`
	To         string `json:"toRoute"`
	Through    int64  `json:"through"`
	AuditRunID string `json:"auditRunId"`
}
type Redrive struct {
	RouteTransfer
	EventID   string `json:"eventId,omitempty"`
	After     int64  `json:"after,omitempty"`
	Delivered int    `json:"delivered"`
	Failed    int    `json:"failed"`
	LastError string `json:"lastError,omitempty"`
	Done      bool   `json:"done"`
}
type WebhookState struct {
	Delivery   EventDelivery  `json:"delivery,omitzero"`
	Pending    int64          `json:"pending,omitempty"`
	Oldest     time.Time      `json:"oldest,omitzero"`
	DeadCount  int64          `json:"deadCount,omitempty"`
	Pages      []DeadPage     `json:"pages,omitempty"`
	Tail       []DeadLetter   `json:"tail,omitempty"`
	Transfer   *RouteTransfer `json:"transfer,omitempty"`
	Replay     *Redrive       `json:"replay,omitempty"`
	PreferLive bool           `json:"preferLive,omitempty"`
}
type Retention struct {
	KeepVersions int  `json:"keepVersions,omitempty"`
	VersionDays  int  `json:"versionDays,omitempty"`
	WarnPercent  int  `json:"warnPercent,omitempty"`
	KeepRuns     int  `json:"keepRuns,omitempty"`
	HistoryDays  int  `json:"historyDays,omitempty"`
	ArchiveDays  int  `json:"archiveDays,omitempty"`
	CleanConfigs bool `json:"cleanConfigs,omitempty"`
}
type PatrolPolicy struct {
	Mode            string `json:"mode,omitempty"`
	IntervalSeconds int    `json:"intervalSeconds,omitempty"`
	GraceSeconds    int    `json:"graceSeconds,omitempty"`
}
type PinHistory struct {
	Head  string         `json:"head,omitempty"`
	Count int            `json:"count,omitempty"`
	Tail  []Registration `json:"tail,omitempty"`
}
type RunSummary struct {
	ExternalTaskID string         `json:"externalTaskId,omitempty"`
	Subject        string         `json:"subject"`
	Kind           string         `json:"kind"`
	ID             string         `json:"runId"`
	State          string         `json:"runState"`
	Created        time.Time      `json:"createdAt"`
	Ended          time.Time      `json:"endedAt"`
	Digest         string         `json:"digest"`
	Revision       int            `json:"appliedRevision"`
	Revisions      []string       `json:"revisions,omitempty"`
	Release        *ReleaseRecord `json:"release,omitempty"`
	Restore        *Restore       `json:"rollback,omitempty"`
	Configs        []string       `json:"configs,omitempty"`
}
type Archive struct {
	Dead     []DeadLetter    `json:"dead,omitempty"`
	Target   Target          `json:"target"`
	Kind     string          `json:"kind"`
	Previous string          `json:"previous,omitempty"`
	Pins     []Registration  `json:"pins,omitempty"`
	Events   []DeliveryEvent `json:"events,omitempty"`
	Run      *RunSummary     `json:"run,omitempty"`
}
type PendingWork struct {
	Available      *bool      `json:"available,omitempty"`
	Tool           string     `json:"tool,omitempty"`
	Action         string     `json:"action,omitempty"`
	RequiresRole   string     `json:"requiresRole,omitempty"`
	ExternalTaskID string     `json:"externalTaskId,omitempty"`
	Type           string     `json:"type"`
	Status         string     `json:"status"`
	RunID          string     `json:"runId,omitempty"`
	OperationID    string     `json:"operationId,omitempty"`
	StepID         string     `json:"stepId,omitempty"`
	Iteration      int        `json:"iteration,omitempty"`
	Deadline       *time.Time `json:"deadline,omitempty"`
	Code           string     `json:"code,omitempty"`
	Digest         string     `json:"digest,omitempty"`
}
type EventSummary struct {
	Kind                 string `json:"kind,omitempty"`
	Action               string `json:"action,omitempty"`
	Resource             string `json:"resource,omitempty"`
	Image                string `json:"image,omitempty"`
	Template             string `json:"template,omitempty"`
	ExitCode             *int   `json:"exitCode,omitempty"`
	TrafficPercent       *int   `json:"trafficPercent,omitempty"`
	ResourceVerification string `json:"resourceVerification,omitempty"`
	BusinessVerdict      string `json:"businessVerdict,omitempty"`
	Verified             *bool  `json:"verified,omitempty"`
	Automatic            bool   `json:"automatic,omitempty"`
	SourceRunID          string `json:"sourceRunId,omitempty"`
	HookStage            string `json:"hookStage,omitempty"`
	HookOutcome          string `json:"hookOutcome,omitempty"`
}
type DeliveryEvent struct {
	ExternalTaskID string        `json:"externalTaskId,omitempty"`
	OperationID    string        `json:"operationId,omitempty"`
	ID             string        `json:"id"`
	Sequence       int64         `json:"sequence"`
	Type           string        `json:"type"`
	At             time.Time     `json:"at"`
	RunID          string        `json:"runId,omitempty"`
	Version        string        `json:"version,omitempty"`
	Digest         string        `json:"digest,omitempty"`
	StepID         string        `json:"stepId,omitempty"`
	Iteration      int           `json:"iteration,omitempty"`
	Deadline       *time.Time    `json:"deadline,omitempty"`
	Status         string        `json:"status,omitempty"`
	Code           string        `json:"code,omitempty"`
	Hook           string        `json:"hook,omitempty"`
	Routes         []string      `json:"routes,omitempty"`
	Summary        *EventSummary `json:"summary,omitempty"`
}
type PolicyDeliveryPin struct {
	Key     string `json:"key"`
	Ack     int64  `json:"ack"`
	Pending int64  `json:"pending"`
}
type NotificationTargets struct {
	Namespaces  []string          `json:"namespaces"`
	Apps        []string          `json:"apps,omitempty"`
	ExcludeApps []string          `json:"excludeApps,omitempty"`
	MatchLabels map[string]string `json:"matchLabels,omitempty"`
	Kinds       []string          `json:"kinds,omitempty"`
}
type NotificationDestination struct {
	Name              string   `json:"name"`
	Type              string   `json:"type"`
	SecretRef         string   `json:"secretRef"`
	Template          string   `json:"template,omitempty"`
	EventTypes        []string `json:"eventTypes,omitempty"`
	TitlePrefix       string   `json:"titlePrefix,omitempty"`
	MaxAttempts       int      `json:"maxAttempts,omitempty"`
	MaxPendingSeconds int      `json:"maxPendingSeconds,omitempty"`
	TimeoutSeconds    int      `json:"timeoutSeconds,omitempty"`
	Disabled          bool     `json:"disabled,omitempty"`
}
type NotificationPolicy struct {
	Enabled      *bool                     `json:"enabled,omitempty"`
	Targets      NotificationTargets       `json:"targets"`
	EventTypes   []string                  `json:"eventTypes,omitempty"`
	Destinations []NotificationDestination `json:"destinations"`
}
type NotificationDeliverySpec struct {
	Target      Target `json:"target"`
	Policy      string `json:"policy"`
	Destination string `json:"destination"`
}
type NotificationDeliveryStatus struct {
	Route         string       `json:"route,omitempty"`
	Provider      string       `json:"provider,omitempty"`
	Standard      WebhookState `json:"standard,omitzero"`
	Incidents     WebhookState `json:"incidents,omitzero"`
	DroppedEvents int64        `json:"droppedEvents,omitempty"`
	UpdatedAt     time.Time    `json:"updatedAt,omitzero"`
}
type NotificationCoverage struct {
	Covered             bool     `json:"covered"`
	MatchedPolicies     []string `json:"matchedPolicies,omitempty"`
	MatchedDestinations int      `json:"matchedDestinations"`
	LegacyWebhook       bool     `json:"legacyWebhook"`
	UncoveredEvents     []string `json:"uncoveredEvents,omitempty"`
}
type Subscription struct {
	Subject string   `json:"subject"`
	Name    string   `json:"name"`
	Types   []string `json:"types,omitempty"`
	Ack     int64    `json:"ack"`
}
type EventDelivery struct {
	Ack       int64     `json:"ack,omitempty"`
	Attempts  int       `json:"attempts,omitempty"`
	RetryAt   time.Time `json:"retryAt,omitzero"`
	LastError string    `json:"lastError,omitempty"`
}
type EventPage struct {
	Name string `json:"name"`
	End  string `json:"end"`
}
type EventLog struct {
	Webhook       WebhookState        `json:"webhook,omitzero"`
	FloorID       string              `json:"floorId,omitempty"`
	Sequence      int64               `json:"sequence,omitempty"`
	Floor         int64               `json:"floor,omitempty"`
	Pages         []EventPage         `json:"pages,omitempty"`
	Tail          []DeliveryEvent     `json:"tail,omitempty"`
	Subscriptions []Subscription      `json:"subscriptions,omitempty"`
	Incidents     WebhookState        `json:"incidents,omitzero"`
	PolicyPins    []PolicyDeliveryPin `json:"policyPins,omitempty"`
}
type Difference struct {
	HealthOnly  bool     `json:"healthOnly,omitempty"`
	Fingerprint string   `json:"fingerprint,omitempty"`
	Resource    Resource `json:"resource"`
	UID         string   `json:"uid,omitempty"`
	Field       string   `json:"field"`
	Expected    string   `json:"expected"`
	Actual      string   `json:"actual"`
	Repairable  bool     `json:"repairable"`
}
type PodVersion struct {
	Version   string `json:"version,omitempty"`
	Image     string `json:"image"`
	ConfigMap string `json:"configMap,omitempty"`
	Replicas  int    `json:"replicas"`
	Ready     int    `json:"ready"`
}
type RepairStep struct {
	Resource  Resource `json:"resource"`
	Operation string   `json:"operation"`
	Fields    []string `json:"fields"`
}
type Inspection struct {
	ObservedConfig   string       `json:"observedConfigMap,omitempty"`
	ObservedReplicas *int         `json:"observedReplicas,omitempty"`
	Running          []PodVersion `json:"running,omitempty"`
	RepairSteps      []RepairStep `json:"repairSteps,omitempty"`
	Health           string       `json:"health"`
	StableImage      string       `json:"stableImage,omitempty"`
	ObservedImage    string       `json:"observedImage,omitempty"`
	ObservedVersion  string       `json:"observedVersion,omitempty"`
	Generation       int64        `json:"generation,omitempty"`
	Target           Target       `json:"target"`
	Mode             string       `json:"mode"`
	Status           string       `json:"status"`
	StableVersion    string       `json:"stableVersion,omitempty"`
	StableRunID      string       `json:"stableRunId,omitempty"`
	CheckedAt        time.Time    `json:"checkedAt"`
	Since            time.Time    `json:"since"`
	Differences      []Difference `json:"differences"`
	Allowed          bool         `json:"allowed"`
	PreviewDigest    string       `json:"previewDigest,omitempty"`
	Blocked          string       `json:"blocked,omitempty"`
}
type Repair struct {
	PolicyVersion     string     `json:"policyVersion"`
	Preview           Inspection `json:"preview"`
	Actor             string     `json:"actor"`
	ApplicationDigest string     `json:"appDigest"`
	Deadline          time.Time  `json:"deadline"`
	Error             string     `json:"error,omitempty"`
}
type ConfigProof struct {
	RunID        string    `json:"runId"`
	Marker       string    `json:"marker"`
	Digest       string    `json:"digest"`
	Created      time.Time `json:"createdAt"`
	CleanupAfter time.Time `json:"cleanupAfter,omitzero"`
}

func (t Target) String() string                 { return t.Namespace + "/" + t.App }
func (t Target) ID() string                     { return "target-" + Hash(t.String())[:32] }
func (r Resource) String() string               { return r.Kind + "/" + r.Name }
func (r Resource) BindingName(ns string) string { return "binding-" + Hash(ns + "/" + r.String())[:40] }
func (a Action) Resource() Resource             { return Resource{Kind: actionResource[a.Type], Name: a.Name} }
func (a Action) ReadOnly() bool                 { return strings.Contains(roAct, " "+a.Type+" ") }
func (a Action) Exclusive() bool                { return strings.Contains(exAct, " "+a.Type+" ") }
func (e *Error) Error() string                  { return e.Code + ": " + e.Message }
func (p PortSpec) Key() string {
	return fmt.Sprintf("%s:%d:%d", p.Name, p.Port, p.ContainerPort)
}
func (a Action) EffectivePorts() []PortSpec {
	if len(a.Ports) > 0 {
		return a.Ports
	}
	if a.Port == 0 {
		return nil
	}
	if a.Type == "deploy" {
		return []PortSpec{{Port: a.Port, ContainerPort: a.Port}}
	}
	return []PortSpec{{Port: a.Port, ContainerPort: cmp.Or(a.TargetPort, a.Port)}}
}
func (a *Availability) AllServices() []string {
	if a == nil {
		return nil
	}
	if len(a.Services) > 0 {
		return a.Services
	}
	if a.Service != "" {
		return []string{a.Service}
	}
	return nil
}
func (a *Availability) Contains(name string) bool {
	if a == nil || name == "" {
		return false
	}
	if len(a.Services) > 0 {
		return slices.Contains(a.Services, name)
	}
	return a.Service == name
}
func (a *Availability) LocalTrafficModeFor(name string) string {
	if a != nil && a.LocalTrafficModes[name] != "" {
		return a.LocalTrafficModes[name]
	}
	return "requireOverlap"
}
func (a *Adoption) SelectorDigestFor(svcName string) string {
	if a == nil {
		return ""
	}
	if d := a.ServiceSelectors[svcName]; d != "" {
		return d
	}
	return a.ServiceSelectorDigest
}
func (a Application) PublicPort() int {
	if len(a.Ports) > 0 {
		return a.Ports[0].Port
	}
	return cmp.Or(a.ServicePort, a.Port)
}
func (a Application) EffectivePorts() []PortSpec {
	if len(a.Ports) > 0 {
		return a.Ports
	}
	if a.Port == 0 {
		return nil
	}
	return []PortSpec{{Port: a.PublicPort(), ContainerPort: a.Port}}
}
func (a Application) EffectiveServices() []ServiceSpec {
	if len(a.Services) > 0 {
		return a.Services
	}
	if a.Service == "" {
		return nil
	}
	return []ServiceSpec{{Name: a.Service}}
}
func (a Application) PrimaryService() string {
	if svcs := a.EffectiveServices(); len(svcs) > 0 {
		return svcs[0].Name
	}
	return ""
}
func (a Application) ServiceNames() []string {
	svcs := a.EffectiveServices()
	names := make([]string, len(svcs))
	for i, s := range svcs {
		names[i] = s.Name
	}
	return names
}
func (a Application) ServicePorts(name string) []PortSpec {
	all := a.EffectivePorts()
	for _, s := range a.EffectiveServices() {
		if s.Name == name && len(s.Ports) > 0 {
			out := make([]PortSpec, 0, len(s.Ports))
			for _, pn := range s.Ports {
				for _, p := range all {
					if p.Name == pn {
						out = append(out, p)
						break
					}
				}
			}
			return out
		}
	}
	return all
}
func (a Application) ServiceLocalTrafficMode(name string) string {
	for _, s := range a.EffectiveServices() {
		if s.Name == name && s.LocalTrafficMode != "" {
			return s.LocalTrafficMode
		}
	}
	return "requireOverlap"
}
func (a Application) IsMultiPort() bool    { return len(a.Ports) > 1 }
func (a Application) IsMultiService() bool { return len(a.Services) > 1 }
func (h *ReleaseHooks) Empty() bool {
	return h == nil || h.PreDeploy == nil && h.PostDeploy == nil && h.PrePromote == nil && h.PostPromote == nil && h.PostRollback == nil
}
func (h *ReleaseHooks) Spec(stage string) *HookSpec {
	if h == nil {
		return nil
	}
	switch stage {
	case "preDeploy":
		return h.PreDeploy
	case "postDeploy":
		return h.PostDeploy
	case "prePromote":
		return h.PrePromote
	case "postPromote":
		return h.PostPromote
	case "postRollback":
		return h.PostRollback
	default:
		return nil
	}
}
func (p ApprovalPolicy) Required() int { return map[string]int{"independent": 1, "dual": 2}[p.Mode] }
func (p ApprovalPolicy) Open(now time.Time) bool {
	at := now.UTC().Format("15:04")
	return p.StartUTC == "" && p.EndUTC == "" || p.StartUTC > p.EndUTC && (at >= p.StartUTC || at < p.EndUTC) || p.StartUTC <= p.EndUTC && at >= p.StartUTC && at < p.EndUTC
}
func (p *Preview) Add(step, severity, code, message string) {
	p.Findings = append(p.Findings, Finding{StepID: step, Severity: severity, Code: code, Message: message})
	p.Allowed = p.Allowed && severity != "block"
}
func Err(st int, code, f string, a ...any) *Error {
	return &Error{nil, code, fmt.Sprintf(f, a...), st == 503 || st == 429, "", 0, 0, st}
}
func rawJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
func Hash(s string) string                          { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }
func Digest(v any) string                           { return fmt.Sprintf("%x", sha256.Sum256(rawJSON(v))) }
func Size(v any) int                                { return len(rawJSON(v)) }
func RequestName(subject, id string) string         { return "req-" + Hash(subject + "\x00" + id)[:40] }
func RevisionName(r string, n int, d string) string { return fmt.Sprintf("%s-r%d-%s", r, n, d[:12]) }
func NotificationDeliveryName(t Target, policy, destination string) string {
	return "ndel-" + Hash(t.String() + "\x00" + policy + "/" + destination)[:32]
}
func (r *Run) Finished() bool { return r.EndedAt != nil }
func (r *Run) Find(id string) *Attempt {
	if i := slices.IndexFunc(r.Steps, func(a Attempt) bool { return a.ID == id }); i >= 0 {
		return &r.Steps[i]
	}
	return nil
}
func (r *Run) Operation(id string) *Operation {
	if a := r.Find(id); a != nil {
		return &a.Operation
	}
	return nil
}
func (r *Run) Event(now time.Time, actor, event, id, detail string) {
	if n := len(r.History); n >= 128 {
		r.HistoryFloor, r.History = r.History[n-128].Sequence, r.History[n-127:]
	}
	r.History = append(r.History, Record{Sequence: r.Sequence + 1, At: now, Subject: actor, Event: event, Epoch: r.Control.Epoch, Revision: r.Revision, RequestID: id, Detail: detail})
}
func (r *Run) Blockers() (ids []string) {
	for _, a := range r.Steps {
		if a.State == Started || a.State == Unknown {
			ids = append(ids, a.ID)
		}
	}
	return
}
func unwrap(x any) any {
	if p, ok := x.(Patch); ok {
		x = map[string]any(p)
	}
	if rv := reflect.ValueOf(x); !rv.IsValid() || (rv.Kind() == reflect.Map || rv.Kind() == reflect.Slice) && rv.IsNil() {
		return nil
	}
	return x
}
func jsonNum(x any) (i int64, f float64, k int) {
	if n, ok := x.(json.Number); ok {
		if iv, err := n.Int64(); err == nil {
			return iv, 0, 1
		}
		if fv, err := n.Float64(); err == nil {
			f, k = fv, 2
		}
	} else if rv := reflect.ValueOf(x); rv.CanInt() {
		return rv.Int(), 0, 1
	} else if rv.CanFloat() {
		f, k = rv.Float(), 2
	}
	if k == 2 && f >= -1<<63 && f < 1<<63 && float64(int64(f)) == f {
		return int64(f), 0, 1
	}
	return
}
func JSONEqual(a, b any) bool {
	a, b = unwrap(a), unwrap(b)
	if a == nil || b == nil {
		return a == b
	}
	if _, ok := b.(map[string]any); ok {
		a, b = b, a
	}
	switch x := a.(type) {
	case string, bool:
		return a == b
	case map[string]any:
		if y, ok := b.(map[string]any); ok {
			return maps.EqualFunc(x, y, JSONEqual)
		}
		y, ok := b.(map[string]string)
		return ok && maps.EqualFunc(y, x, func(s string, v any) bool { return v == s })
	case map[string]string:
		y, ok := b.(map[string]string)
		return ok && maps.Equal(x, y)
	}
	if ra, rb := reflect.ValueOf(a), reflect.ValueOf(b); ra.Kind() == reflect.Slice && rb.Kind() == reflect.Slice {
		eq := ra.Len() == rb.Len()
		for i := 0; eq && i < ra.Len(); i++ {
			eq = JSONEqual(ra.Index(i).Interface(), rb.Index(i).Interface())
		}
		return eq
	}
	i1, f1, k1 := jsonNum(a)
	i2, f2, k2 := jsonNum(b)
	return k1 == k2 && (k1 == 1 && i1 == i2 || k1 == 2 && f1 == f2 || k1 == 0 && Digest(a) == Digest(b))
}
