// Package workflow contains pure scheduling and transition rules.
package workflow

import (
	"cmp"
	"fmt"
	"math/bits"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

const (
	MaxParallel, MaxAttemptHistory, MaxVersions, MaxPorts, MaxServices    = 8, v.MaxAttempts + 32, 1024, 8, 8
	fName, fImage, fReplicas, fPort, fTrack                               = uint32(1 << 4), uint32(1 << 6), uint32(1 << 7), uint32(1 << 8), uint32(1 << 10)
	cLow, cUp, cDig, cHex, cDash, cDot, cUnd, cSlash, cColon, cAt, cPrint = uint16(1 << 0), uint16(1 << 1), uint16(1 << 2), uint16(1 << 3), uint16(1 << 4), uint16(1 << 5), uint16(1 << 6), uint16(1 << 7), uint16(1 << 8), uint16(1 << 9), uint16(1 << 10)
	cLoAn, cAlpha, cAlnum                                                 = cLow | cDig, cLow | cUp, cLow | cUp | cDig
)

type (
	rule struct {
		bad bool
		msg string
	}
	ArtifactTemplate struct {
		source *v.ArtifactSource
		filter *regexp.Regexp
	}
)

var (
	ascii         [256]uint16
	tagCache      sync.Map
	tagCount      atomic.Int32
	fieldNames    = strings.Fields("traffic minReady drainSeconds sourceRunId name container image replicas port targetPort track configMap secret data host path service class seconds template ports localTrafficMode")
	actionAllowed = map[string]uint32{}
	HookStages    = []string{"preDeploy", "postDeploy", "prePromote", "postPromote", "postRollback"}
)

func init() {
	for ch := ' '; ch <= '~'; ch++ {
		ascii[ch] = cPrint | c.Pick(ch >= 'a' && ch <= 'z', cLow, 0) | c.Pick(ch >= 'A' && ch <= 'Z', cUp, 0) | c.Pick(ch >= '0' && ch <= '9', cDig|cHex, 0) | c.Pick(ch >= 'a' && ch <= 'f', cHex, 0)
	}
	for i, ch := range []byte("-._/:@") {
		ascii[ch] |= 1 << (4 + i)
	}
	for kind, spec := range v.Actions {
		actionAllowed[kind] = 0
		c.Each(strings.Fields(spec.Required+" "+spec.Optional), func(f string) { actionAllowed[kind] |= 1 << slices.Index(fieldNames, f) })
	}
}
func Invalid(format string, args ...any) *v.Error { return v.Err(422, "INVALID_PLAN", format, args...) }
func outRange(n, lo, hi int) bool                 { return n < lo || n > hi }
func check(rules ...rule) error {
	for _, r := range rules {
		if r.bad {
			return Invalid("%s", r.msg)
		}
	}
	return nil
}
func matchBytes(s string, maxLen int, first, rest uint16) bool {
	ok := len(s) > 0 && len(s) <= maxLen && ascii[s[0]]&first != 0
	for i := 1; ok && i < len(s); i++ {
		ok = ascii[s[i]]&rest != 0
	}
	return ok
}
func isDNS(s string, maxLen int, dots bool) bool {
	ok := len(s) > 0 && len(s) <= maxLen && ascii[s[0]]&cLoAn != 0 && ascii[s[len(s)-1]]&cLoAn != 0
	for i := 1; ok && i < len(s)-1; i++ {
		ch := s[i]
		ok = ch == '.' && dots && s[i-1] != '.' && s[i-1] != '-' && s[i+1] != '-' || ascii[ch]&(cLoAn|cDash) != 0
	}
	return ok
}
func Name(s string) bool      { return isDNS(s, 63, false) }
func Subdomain(s string) bool { return isDNS(s, 253, true) }
func validLabelSegment(s string) bool {
	if outRange(len(s), 1, 63) || ascii[s[0]]&cAlnum == 0 || ascii[s[len(s)-1]]&cAlnum == 0 {
		return false
	}
	for i := 1; i < len(s)-1; i++ {
		if ascii[s[i]]&(cAlnum|cDash|cUnd|cDot) == 0 {
			return false
		}
	}
	return true
}
func LabelKey(s string) bool {
	prefix, name, ok := strings.Cut(s, "/")
	if !ok {
		return validLabelSegment(s)
	}
	return Subdomain(prefix) && validLabelSegment(name)
}
func LabelValue(s string) bool { return s == "" || validLabelSegment(s) }
func Labels(m map[string]string, maxPairs int) error {
	if len(m) > maxPairs {
		return Invalid("labels may contain at most %d pairs", maxPairs)
	}
	for k, val := range m {
		if !LabelKey(k) || !LabelValue(val) {
			return Invalid("invalid label %q=%q", k, val)
		}
	}
	return nil
}
func PortName(s string) bool {
	if outRange(len(s), 1, 15) || ascii[s[0]]&cLoAn == 0 || ascii[s[len(s)-1]]&cLoAn == 0 {
		return false
	}
	hasAlpha := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ascii[ch]&(cLoAn|cDash) == 0 || ch == '-' && i > 0 && s[i-1] == '-' {
			return false
		}
		hasAlpha = hasAlpha || ascii[ch]&cLow != 0
	}
	return hasAlpha
}
func validLocalTrafficMode(s string) bool {
	return c.OneOf(s, "", "requireOverlap", "preserveNodes", "anyNode")
}
func validatePorts(ports []v.PortSpec) error {
	if outRange(len(ports), 1, MaxPorts) {
		return Invalid("ports must contain 1..%d entries", MaxPorts)
	}
	seenPort, seenCP, seenName := make(map[int]bool, len(ports)), make(map[int]bool, len(ports)), make(map[string]bool, len(ports))
	for _, p := range ports {
		needName := len(ports) > 1 || p.TargetPortName != ""
		if err := check(
			rule{outRange(p.Port, 1, 65535) || seenPort[p.Port], "port must be unique and in 1..65535"},
			rule{outRange(p.ContainerPort, 1, 65535) || seenCP[p.ContainerPort], "containerPort must be unique and in 1..65535"},
			rule{needName && p.Name == "" || p.Name != "" && (!PortName(p.Name) || seenName[p.Name]), "port name must be a unique IANA_SVC_NAME"},
			rule{p.TargetPortName != "" && !PortName(p.TargetPortName), "targetPortName must be a valid IANA_SVC_NAME"},
		); err != nil {
			return err
		}
		seenPort[p.Port], seenCP[p.ContainerPort] = true, true
		c.PutIf(seenName, p.Name != "", p.Name, true)
	}
	return nil
}
func Target(t v.Target) error {
	return check(rule{!Name(t.Namespace) || !Name(t.App), "namespace and app must be DNS labels"})
}
func Version(s string) bool { return matchBytes(s, 63, cAlnum, cAlnum|cUnd|cDot|cDash) }
func SHA256Digest(s string) bool {
	return len(s) == 71 && strings.HasPrefix(s, "sha256:") && matchBytes(s[7:], 64, cHex, cHex)
}
func Repository(s string) bool {
	host, name, ok := strings.Cut(s, "/")
	ok = ok && len(s) <= 255 && len(name) > 0 && ascii[name[0]]&cLoAn != 0 && ascii[name[len(name)-1]]&cLoAn != 0
	for i := 1; ok && i < len(name)-1; i++ {
		ch := name[i]
		ok = ascii[ch]&(cLoAn|cSlash|cDot|cUnd|cDash) != 0 && (ascii[ch]&cLoAn != 0 || ascii[name[i-1]]&cLoAn != 0 || ch == name[i-1] && (ch == '-' || ch == '_' && (i <= 1 || name[i-2] != '_')))
	}
	hostname, port, hasPort := strings.Cut(host, ":")
	n, err := strconv.ParseUint(c.Pick(hasPort, port, "1"), 10, 16)
	return ok && isDNS(hostname, 253, true) && (hasPort && err == nil && n > 0 && port[0] != '0' || !hasPort && (strings.Contains(hostname, ".") || hostname == "localhost"))
}
func TagFilter(pattern string) (*regexp.Regexp, error) {
	if outRange(len(pattern), 1, 256) {
		return nil, Invalid("tagPattern must have 1..256 bytes")
	} else if re, ok := tagCache.Load(pattern); ok {
		return re.(*regexp.Regexp), nil
	} else if re, err := regexp.Compile("^(?:" + pattern + ")$"); err != nil {
		return nil, Invalid("invalid artifact tagPattern")
	} else {
		if tagCount.Add(1)&255 == 0 {
			tagCache.Clear()
		}
		tagCache.Store(pattern, re)
		return re, nil
	}
}
func Action(a v.Action) error {
	allowed, ok := actionAllowed[a.Type]
	if !ok {
		return Invalid("unsupported action %q", a.Type)
	}
	var present uint32
	for i, set := range [...]bool{a.Traffic != nil, a.MinReady != 0, a.DrainSeconds != 0, a.SourceRunID != "", a.Name != "", a.Container != "", a.Image != "", a.Replicas != nil, a.Port != 0, a.TargetPort != 0, a.Track != "", a.ConfigMap != "", a.Secret != "", len(a.Data) > 0, a.Host != "", a.Path != "", a.Service != "", a.Class != "", a.Seconds != 0, a.Template != "", len(a.Ports) > 0, a.LocalTrafficMode != ""} {
		present |= c.Pick(set, uint32(1)<<i, 0)
	}
	if bad := present &^ allowed; bad != 0 {
		return Invalid("%s does not accept %s", a.Type, fieldNames[bits.TrailingZeros32(bad)])
	}
	multiPortAct := a.Type == "deploy" || a.Type == "service"
	var portsErr error
	if len(a.Ports) > 0 {
		portsErr = validatePorts(a.Ports)
	}
	badCfg := a.Type == "config" && (len(a.Data) == 0 || v.Size(a.Data) > 8192)
	for k := range c.Pick(a.Type == "config" && !badCfg, a.Data, nil) {
		badCfg = badCfg || k == "." || k == ".." || !matchBytes(k, 253, cAlnum|cDash|cUnd|cDot, cAlnum|cDash|cUnd|cDot)
	}
	tr := a.Traffic
	return cmp.Or(check(
		rule{badCfg, "invalid config data or key"},
		rule{allowed&fName != 0 && !Name(a.Name) || a.Container != "" && !Name(a.Container) || a.ConfigMap != "" && !Name(a.ConfigMap) || a.Secret != "" && !Name(a.Secret) || a.Class != "" && !Name(a.Class), "invalid resource, reference or container name"},
		rule{allowed&fImage != 0 && !matchBytes(a.Image, 512, cAlnum, cAlnum|cUnd|cDot|cSlash|cColon|cAt|cDash) || allowed&fTrack != 0 && !Name(a.Track), "image or track is required"},
		rule{multiPortAct && ((a.Port != 0) == (len(a.Ports) > 0) || len(a.Ports) > 0 && a.TargetPort != 0), "specify either port or ports (and omit targetPort with ports)"},
		rule{outRange(a.TargetPort, 0, 65535) || (allowed&fPort != 0 && (!multiPortAct || a.Port != 0)) && outRange(a.Port, 1, 65535) || allowed&fReplicas != 0 && (a.Replicas == nil || outRange(*a.Replicas, 0, 10000)) || outRange(a.MinReady, 0, 10000) || outRange(a.DrainSeconds, 0, 240) || !validLocalTrafficMode(a.LocalTrafficMode), "invalid port, replicas, minReady, drainSeconds or localTrafficMode"},
		rule{a.Type == "traffic" && (tr == nil || tr.Percent == nil || outRange(*tr.Percent, 0, 100) || !Name(tr.Gateway) || !Name(tr.StableService) || !Name(tr.CandidateService) || tr.StableService == tr.CandidateService || !isDNS(a.Host, 253, true) || len(a.Path) > 512 || !strings.HasPrefix(a.Path, "/") || strings.ContainsAny(a.Path, "?# \r\n") || strings.Contains(a.Path, "//") || tr.Header != nil && (!matchBytes(tr.Header.Name, 63, cAlpha, cAlnum|cDash) || !matchBytes(tr.Header.Value, 128, cPrint, cPrint) || strings.TrimSpace(tr.Header.Value) != tr.Header.Value || c.OneOf(strings.ToLower(tr.Header.Name), "host", "authorization", "cookie", "proxy-authorization"))), "invalid traffic route or header"},
		rule{a.Type == "drain" && (outRange(a.Seconds, 1, 240) || a.Track != "stable" && a.Track != "candidate") || a.Type == "wait" && outRange(a.Seconds, 1, 86400), "invalid wait or drain duration/track"},
		rule{a.Type == "configure" && a.ConfigMap == "" && a.Secret == "" || a.Type == "job" && !Name(a.Template), "missing configure reference or job template"},
		rule{a.Type == "ingress" && (!Name(a.Service) || !isDNS(a.Host, 253, true) || !strings.HasPrefix(a.Path, "/") || len(a.Path) > 512), "invalid service, host or path"},
	), portsErr)
}
func Needs(plan v.Plan, i int) []string {
	if plan.Steps[i].Needs == nil && i > 0 {
		return []string{plan.Steps[i-1].ID}
	}
	return plan.Steps[i].Needs
}
func Index(p v.Plan, id string) int {
	return slices.IndexFunc(p.Steps, func(s v.Step) bool { return s.ID == id })
}
func validateProtect(p *v.Availability) error {
	if p == nil {
		return nil
	}
	svcs := p.AllServices()
	if err := check(
		rule{(p.Service != "") == (len(p.Services) > 0), "protect must specify either service or services"},
		rule{outRange(len(svcs), 1, MaxServices) || outRange(p.MinReady, 1, 10000), "protect requires 1..8 Services and minReady in 1..10000"},
	); err != nil {
		return err
	}
	seen := make(map[string]bool, len(svcs))
	for _, s := range svcs {
		if !Name(s) || seen[s] {
			return Invalid("protect requires unique valid Service names")
		}
		seen[s] = true
	}
	for k, m := range p.LocalTrafficModes {
		if !seen[k] || !c.OneOf(m, "requireOverlap", "preserveNodes", "anyNode") {
			return Invalid("invalid localTrafficMode for protected Service %q", k)
		}
	}
	return nil
}
func Plan(plan v.Plan) error {
	if err := cmp.Or(validateProtect(plan.Protect), check(rule{v.Size(plan) > v.MaxPlan || outRange(len(plan.Steps), 1, v.MaxSteps), "plan size or step count out of range"})); err != nil {
		return err
	}
	seen, total := map[string]bool{}, 0
	for i, s := range plan.Steps {
		deps, okDeps, dup := map[string]bool{}, true, seen[s.ID]
		c.Each(Needs(plan, i), func(d string) { okDeps, deps[d] = okDeps && seen[d] && !deps[d], true })
		seen[s.ID], total = true, total+1+s.Retries
		if err := cmp.Or(check(
			rule{dup || !matchBytes(s.ID, 48, cAlpha, cAlnum|cUnd|cDash) || !okDeps, "invalid step ID or dependencies"},
			rule{outRange(s.Retries, 0, v.MaxRetries) || outRange(s.Backoff, 0, 3600) || outRange(s.Timeout, 0, 86400) || !c.OneOf(s.OnFailure, "", "stop", "pause", "rollback", "review") || s.OnFailure == "review" && s.Action.Type != "job" || s.Action.SourceRunID != "" || len(s.RetryOn) > 0 && s.Retries == 0 || s.Action.Type == "rollback" && i != len(plan.Steps)-1 || slices.ContainsFunc(s.RetryOn, func(code string) bool {
				return !c.OneOf(code, "NOT_FOUND", "TIMEOUT", "EXECUTOR_UNAVAILABLE", "JOB_FAILED")
			}), "invalid step configuration"},
		), Action(s.Action)); err != nil {
			return Invalid("step %s: %s", s.ID, err)
		}
	}
	return check(rule{total > v.MaxAttempts, fmt.Sprintf("plan permits %d attempts, limit is %d", total, v.MaxAttempts)})
}
func CheckResume(r *v.Run, pos *v.Position) error {
	if pos == nil || pos.Iteration != 1 {
		return Invalid("resumeAt must identify a valid step and iteration")
	} else if pos.StepID == "$end" {
		return check(rule{slices.ContainsFunc(r.Plan.Steps, func(s v.Step) bool { return !Settled(s, Latest(r, s.ID)) }), "cannot finish with remaining steps"})
	}
	i, a := Index(r.Plan, pos.StepID), Latest(r, pos.StepID)
	return check(
		rule{i < 0, "resumeAt must identify a valid step and iteration"},
		rule{i >= 0 && slices.ContainsFunc(Needs(r.Plan, i), func(id string) bool {
			j := Index(r.Plan, id)
			return j < 0 || !Settled(r.Plan.Steps[j], Latest(r, id))
		}), "resumeAt has unmet dependencies"},
		rule{a != nil && (!(a.State == v.Waiting || a.State == v.Ready || a.RetryAt != nil || a.State == v.Failed && a.Evidence != "" && a.OnFailure != "pause" && a.OnFailure != "review") || a.Iteration != pos.Iteration), "resume position is already executed or unreachable"},
	)
}
func EffectiveRisk(app v.Application) v.RiskPolicy {
	r := app.Risk
	r.DecisionTimeoutSeconds, r.OnDecisionTimeout = cmp.Or(r.DecisionTimeoutSeconds, 300), cmp.Or(r.OnDecisionTimeout, r.OnBreach)
	return r
}
func EffectiveRetention(p v.Retention) v.Retention {
	p.KeepVersions, p.WarnPercent, p.KeepRuns, p.HistoryDays = cmp.Or(p.KeepVersions, 256), cmp.Or(p.WarnPercent, 80), cmp.Or(p.KeepRuns, 50), cmp.Or(p.HistoryDays, 30)
	p.ArchiveDays = cmp.Or(p.ArchiveDays, max(365, p.HistoryDays))
	return p
}
func EffectivePatrol(p v.PatrolPolicy) v.PatrolPolicy {
	p.Mode, p.IntervalSeconds, p.GraceSeconds = cmp.Or(p.Mode, "notify"), cmp.Or(p.IntervalSeconds, 60), cmp.Or(p.GraceSeconds, 120)
	return p
}
func Maintenance(app v.Application) error {
	r, p := EffectiveRetention(app.Retention), EffectivePatrol(app.Patrol)
	return check(rule{outRange(r.KeepVersions, 1, MaxVersions) || outRange(r.VersionDays, 0, 3650) || outRange(r.WarnPercent, 1, 100) || outRange(r.KeepRuns, 1, 10000) || outRange(r.HistoryDays, 1, 3650) || outRange(r.ArchiveDays, r.HistoryDays, 3650) || !c.OneOf(p.Mode, "ignore", "notify", "approval", "auto") || outRange(p.IntervalSeconds, 5, 86400) || outRange(p.GraceSeconds, 5, 86400), "invalid retention or patrol policy"})
}
func configured(app v.Application) bool {
	return len(app.Versions) > 0 && app.Versions[0].ConfigMap != "" || len(app.Versions) == 0 && app.ArtifactSource != nil && app.ArtifactSource.ConfigMap != ""
}
func ValidateSource(app v.Application, s *v.ArtifactSource) error {
	if s == nil {
		return nil
	} else if _, reErr := TagFilter(s.TagPattern); reErr != nil {
		return reErr
	} else if err := check(rule{!Repository(s.Repository) || outRange(s.Replicas, app.MinReady, app.Risk.MaxReplicas) || configured(app) != (s.ConfigMap != "") || len(s.Config) > 0 && s.ConfigMap == "" || s.ConfigMap != "" && !strings.Contains(s.ConfigMap, "{version}"), "invalid artifactSource"}); err != nil || s.ConfigMap == "" {
		return err
	}
	return Action(v.Action{Type: "config", Name: strings.ReplaceAll(s.ConfigMap, "{version}", "v1"), Data: s.Config})
}
func Template(s *v.ArtifactSource) (ArtifactTemplate, error) {
	if s == nil {
		return ArtifactTemplate{}, v.Err(409, "NO_ARTIFACT_SOURCE", "configure artifactSource on the application")
	}
	re, err := TagFilter(s.TagPattern)
	return ArtifactTemplate{s, re}, err
}
func (t ArtifactTemplate) Expand(version, digest string) (v.Artifact, error) {
	s := t.source
	if s == nil || t.filter == nil || !Version(version) || !t.filter.MatchString(version) || !SHA256Digest(digest) {
		return v.Artifact{}, v.Err(422, "ARTIFACT_REJECTED", "version must match tagPattern and have a SHA-256 digest")
	}
	art := v.Artifact{Version: version, Image: s.Repository + "@" + digest, Replicas: s.Replicas, ConfigMap: strings.ReplaceAll(s.ConfigMap, "{version}", version)}
	c.DoIf(s.Config != nil, func() { art.Config = make(map[string]string, len(s.Config)) }, func() {
		c.EachMap(s.Config, func(k, val string) { art.Config[k] = strings.ReplaceAll(val, "{version}", version) })
	})
	return art, c.Pick(art.ConfigMap != "", func() error { return Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}) }, func() error { return nil })()
}
func validateAppEndpoints(app v.Application) error {
	if err := check(
		rule{(app.Port != 0) == (len(app.Ports) > 0), "specify either port or ports"},
		rule{len(app.Ports) > 0 && app.ServicePort != 0, "servicePort is only valid with single port"},
		rule{(app.Service != "") == (len(app.Services) > 0), "specify either service or services"},
		rule{!Name(app.PreviewService), "invalid previewService name"},
	); err != nil {
		return err
	}
	if len(app.Ports) > 0 {
		if err := validatePorts(app.Ports); err != nil {
			return err
		}
		if err := check(rule{app.Strategy == "canary" && len(app.Ports) > 1, "multi-port applications require blueGreen strategy"}); err != nil {
			return err
		}
	} else if err := check(rule{outRange(app.Port, 1, 65535) || outRange(app.PublicPort(), 1, 65535), "invalid port or servicePort"}); err != nil {
		return err
	}
	if len(app.Services) > 0 {
		if err := check(
			rule{app.Strategy != "blueGreen", "services requires blueGreen strategy"},
			rule{outRange(len(app.Services), 1, MaxServices), fmt.Sprintf("services must contain 1..%d entries", MaxServices)},
		); err != nil {
			return err
		}
		portNames := make(map[string]bool, len(app.Ports))
		for _, p := range app.Ports {
			c.PutIf(portNames, p.Name != "", p.Name, true)
		}
		seenSvc := make(map[string]bool, len(app.Services))
		for _, svc := range app.Services {
			if err := check(
				rule{!Name(svc.Name) || seenSvc[svc.Name] || svc.Name == app.PreviewService, "services must have unique DNS names distinct from previewService"},
				rule{!validLocalTrafficMode(svc.LocalTrafficMode), "invalid service localTrafficMode"},
				rule{len(svc.Ports) > 0 && len(app.Ports) == 0, "service ports subset requires named application ports"},
			); err != nil {
				return err
			}
			seenSvc[svc.Name] = true
			seenSP := make(map[string]bool, len(svc.Ports))
			for _, pn := range svc.Ports {
				if !portNames[pn] || seenSP[pn] {
					return Invalid("service %q references unknown or duplicate port %q", svc.Name, pn)
				}
				seenSP[pn] = true
			}
		}
		return nil
	}
	return check(rule{!Name(app.Service) || app.Service == app.PreviewService, "invalid Service or duplicate previewService"})
}
func HookStepID(stage string) string {
	if stage == "postRollback" {
		return "hook:postRollback"
	}
	return "hook_" + stage
}
func HookStageOfStep(stepID string) (string, bool) {
	switch stepID {
	case "hook_preDeploy":
		return "preDeploy", true
	case "hook_postDeploy":
		return "postDeploy", true
	case "hook_prePromote":
		return "prePromote", true
	case "hook_postPromote":
		return "postPromote", true
	case "hook:postRollback", "hook_postRollback":
		return "postRollback", true
	default:
		return "", false
	}
}
func HookStageOfAttempt(a v.Attempt) (string, bool) {
	if a.UndoOf == "hook:postRollback" {
		return "postRollback", true
	}
	if a.Manual || a.UndoOf != "" {
		return "", false
	}
	return HookStageOfStep(a.StepID)
}
func IsHookAttempt(a v.Attempt) bool {
	_, ok := HookStageOfAttempt(a)
	return ok
}
func EffectiveHook(stage string, h *v.HookSpec) v.HookSpec {
	eff := c.Deref(h)
	eff.TimeoutSeconds = cmp.Or(eff.TimeoutSeconds, 60)
	switch stage {
	case "postPromote":
		eff.OnFailure = cmp.Or(eff.OnFailure, "review")
		eff.OnInconclusive = cmp.Or(eff.OnInconclusive, "review")
		eff.OnTimeout = cmp.Or(eff.OnTimeout, eff.OnInconclusive)
	case "postRollback":
		eff.OnFailure = cmp.Or(eff.OnFailure, "recoveryRequired")
		eff.OnInconclusive = cmp.Or(eff.OnInconclusive, "recoveryRequired")
		eff.OnTimeout = cmp.Or(eff.OnTimeout, eff.OnInconclusive)
	default:
		eff.OnFailure = cmp.Or(eff.OnFailure, "block")
		eff.OnInconclusive = cmp.Or(eff.OnInconclusive, "block")
		eff.OnTimeout = cmp.Or(eff.OnTimeout, eff.OnInconclusive)
	}
	return eff
}
func ForwardHookCount(h *v.ReleaseHooks) int {
	if h == nil {
		return 0
	}
	return c.Pick(h.PreDeploy != nil, 1, 0) + c.Pick(h.PostDeploy != nil, 1, 0) + c.Pick(h.PrePromote != nil, 1, 0) + c.Pick(h.PostPromote != nil, 1, 0)
}
func validateHooks(app v.Application) error {
	if app.Hooks.Empty() {
		return nil
	}
	risk := EffectiveRisk(app)
	for _, stage := range HookStages {
		hs := app.Hooks.Spec(stage)
		if hs == nil {
			continue
		}
		eff := EffectiveHook(stage, hs)
		if err := check(
			rule{!Name(hs.Template), fmt.Sprintf("hook %s requires a valid template name", stage)},
			rule{hs.TimeoutSeconds != 0 && outRange(hs.TimeoutSeconds, 5, 3600), fmt.Sprintf("hook %s timeoutSeconds must be in 5..3600", stage)},
		); err != nil {
			return err
		}
		switch stage {
		case "preDeploy", "postDeploy", "prePromote":
			if err := check(
				rule{!c.OneOf(hs.OnFailure, "", "block") || !c.OneOf(hs.OnInconclusive, "", "block") || !c.OneOf(hs.OnTimeout, "", "block"), fmt.Sprintf("hook %s only allows block failure policies", stage)},
				rule{stage == "prePromote" && hs.RunOnBootstrap, "prePromote hook cannot run on bootstrap releases"},
			); err != nil {
				return err
			}
		case "postPromote":
			if err := check(
				rule{!c.OneOf(hs.OnFailure, "", "review", "rollback", "pause") || !c.OneOf(hs.OnInconclusive, "", "review", "pause", "rollback") || !c.OneOf(hs.OnTimeout, "", "review", "pause", "rollback"), "postPromote hook allows only review, pause or rollback policies"},
				rule{eff.TimeoutSeconds >= risk.DecisionTimeoutSeconds, "postPromote timeoutSeconds must be strictly less than risk.decisionTimeoutSeconds"},
			); err != nil {
				return err
			}
		case "postRollback":
			if err := check(
				rule{!c.OneOf(hs.OnFailure, "", "recoveryRequired") || !c.OneOf(hs.OnInconclusive, "", "recoveryRequired") || !c.OneOf(hs.OnTimeout, "", "recoveryRequired"), "postRollback hook only allows recoveryRequired failure policies"},
				rule{hs.RunOnBootstrap, "postRollback hook cannot run on bootstrap releases"},
			); err != nil {
				return err
			}
		}
	}
	fwd := ForwardHookCount(app.Hooks)
	if app.Strategy == "canary" {
		return check(rule{10+3*len(app.Percentages)+fwd > v.MaxSteps, "canary stages and lifecycle hooks exceed the 32-step workflow limit"})
	}
	return check(rule{7+2*len(app.EffectiveServices())+fwd > v.MaxSteps, "services and lifecycle hooks exceed the 32-step workflow limit"})
}
func validateStrategy(app v.Application) error {
	if err := validateAppEndpoints(app); err != nil {
		return err
	}
	if app.Strategy != "canary" {
		return cmp.Or(check(rule{app.Strategy != "blueGreen" || app.Route != nil || len(app.Percentages) > 0, "choose blueGreen with a Service or canary with an HTTPRoute"}), validateHooks(app))
	}
	ok := app.Route != nil && !outRange(len(app.Percentages), 1, 7) && app.Percentages[len(app.Percentages)-1] == 100
	for i, w := range app.Percentages {
		ok = ok && w > 0 && w <= 100 && (i == 0 || w > app.Percentages[i-1])
	}
	return cmp.Or(check(rule{!ok, "canary requires a Gateway route and 1..7 increasing stages ending at 100"}), c.Pick(ok, func() error { return Action(officialRoute(app)) }, func() error { return nil })(), validateHooks(app))
}
func Application(app v.Application) error {
	if p := app.Rebaseline; p != nil {
		if p.TemplateReview != nil {
			if err := p.TemplateReview.Validate(); err != nil {
				return err
			}
		}
		if p.InitContainer != "" && (!Name(p.InitContainer) || p.InitContainer == app.Container) {
			return v.Err(422, "INVALID_PLAN", "rebaseline initContainer must name a distinct init container")
		}
		if !matchBytes(p.VersionEnv, 128, cAlpha|cUnd, cAlnum|cUnd) || len(p.Pins) > MaxVersions || p.Pins != nil && len(p.Pins) == 0 {
			return v.Err(422, "INVALID_PLAN", "invalid rebaseline versionEnv or pins")
		}
		seen := make(map[string]bool, len(p.Pins))
		for version, pin := range p.Pins {
			if !Version(version) || len(pin) == 0 || len(pin) > 256 || strings.IndexFunc(pin, func(r rune) bool { return r < '!' || r > '~' || r == '$' }) >= 0 || seen[pin] {
				return v.Err(422, "INVALID_PLAN", "rebaseline pins must map valid versions to unique nonempty public values")
			}
			seen[pin] = true
		}
	}
	a, p, r := app.Approval, app.ArtifactPolicy, EffectiveRisk(app)
	badWin := (a.StartUTC != "" || a.EndUTC != "" || a.Mode == "dual") && (a.StartUTC == a.EndUTC || slices.ContainsFunc([]string{a.StartUTC, a.EndUTC}, func(s string) bool {
		_, err := time.Parse("15:04", s)
		return err != nil || len(s) != 5
	}))
	if err := cmp.Or(check(
		rule{!c.OneOf(a.Mode, "", "autonomous", "evidence", "independent", "dual") || a.TTLSeconds != 0 && outRange(a.TTLSeconds, 30, 86400) || badWin || !c.OneOf(p.Mode, "", "monitor", "enforce") || p.IntervalSeconds != 0 && (p.Mode == "" || outRange(p.IntervalSeconds, 5, 86400)), "invalid approval or artifactPolicy"},
		rule{Target(app.Target) != nil || !Name(app.Container) || len(app.Slots) != 2 || app.Slots[0].Deployment == app.Slots[1].Deployment || app.Slots[0].Track == app.Slots[1].Track || !Name(app.Slots[0].Deployment) || !Name(app.Slots[0].Track) || !Name(app.Slots[1].Deployment) || !Name(app.Slots[1].Track), "invalid target, container or slots"},
		rule{app.MinReady < 1 || outRange(app.DrainSeconds, 1, 240) || outRange(r.DecisionTimeoutSeconds, 1, 86400) || r.OnDecisionTimeout != "rollback" && r.OnDecisionTimeout != "pause" || r.OnBreach != "rollback" && r.OnBreach != "pause" || outRange(r.MaxStepPercent, 1, 100) || outRange(r.MaxReplicas, 1, 10000) || outRange(r.MaxScaleDelta, 0, 10000) || outRange(r.MaxChangedResources, 1, v.MaxSteps) || len(app.Versions) == 0 && app.ArtifactSource == nil || len(app.Versions) > 2*MaxVersions, "invalid readiness, drain, risk limits or version catalog"},
	), Labels(app.Labels, 32), Maintenance(app), validateStrategy(app), ValidateSource(app, app.ArtifactSource)); err != nil {
		return err
	}
	versions, configs := map[string]bool{}, map[string]bool{}
	for _, art := range app.Versions {
		repo, digest, _ := strings.Cut(art.Image, "@")
		hasCfg := art.ConfigMap != "" || len(art.Config) > 0
		if err := cmp.Or(check(
			rule{!Version(art.Version) || versions[art.Version] || art.Replicas < app.MinReady || p.Mode == "enforce" && (!Repository(repo) || !SHA256Digest(digest)) || (art.ConfigMap == "") != (app.Versions[0].ConfigMap == ""), fmt.Sprintf("invalid or duplicate artifact %q", art.Version)},
			rule{hasCfg && configs[art.ConfigMap], "use a distinct immutable ConfigMap per version"},
		), Action(deployVersion(app, app.Slots[0], art)), c.Pick(hasCfg, func() error { return Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}) }, func() error { return nil })()); err != nil {
			return err
		}
		versions[art.Version], configs[art.ConfigMap] = true, hasCfg
	}
	return nil
}
func Topology(app v.Application) string {
	if len(app.Services) == 0 && len(app.Ports) == 0 {
		return v.Digest([]any{app.Target, app.Strategy, app.Slots, app.Service, app.PreviewService, app.Container, app.Port, app.PublicPort(), app.Route, app.Secret, configured(app)})
	}
	return v.Digest([]any{app.Target, app.Strategy, app.Slots, app.EffectiveServices(), app.PreviewService, app.Container, app.EffectivePorts(), app.Route, app.Secret, configured(app)})
}
func deployVersion(app v.Application, slot v.Slot, art v.Artifact) v.Action {
	a := v.Action{Type: "deploy", Name: slot.Deployment, Container: app.Container, Track: slot.Track, Image: art.Image, Replicas: &art.Replicas, ConfigMap: art.ConfigMap, Secret: app.Secret}
	if len(app.Ports) > 0 {
		a.Ports = app.Ports
	} else {
		a.Port = app.Port
	}
	return a
}
func officialRoute(app v.Application) v.Action {
	return v.Action{Type: "traffic", Name: app.Route.Name, Host: app.Route.Host, Path: app.Route.Path, Port: app.PublicPort(), MinReady: app.MinReady, Traffic: &v.Traffic{StableService: app.PrimaryService(), CandidateService: app.PreviewService, Gateway: app.Route.Gateway, Percent: new(0)}}
}
func StableActions(app v.Application, ref v.VersionRef) []v.Action {
	actions := []v.Action{deployVersion(app, ref.Slot, v.Artifact{Image: ref.Image, Replicas: ref.Replicas, ConfigMap: ref.ConfigMap})}
	for _, svc := range app.EffectiveServices() {
		sa := v.Action{Type: "service", Name: svc.Name, Track: ref.Slot.Track, LocalTrafficMode: svc.LocalTrafficMode}
		if len(app.Ports) > 0 {
			sa.Ports = app.ServicePorts(svc.Name)
		} else {
			sa.Port, sa.TargetPort = app.PublicPort(), app.Port
		}
		actions = append(actions, sa)
	}
	c.DoIf(app.Route != nil, func() { actions = append(actions, officialRoute(app)) })
	return actions
}
func ApplicationPlan(app v.Application, art v.Artifact, slot v.Slot, bootstrap, reuse bool) (p v.Plan, err error) {
	if err = cmp.Or(validateStrategy(app), check(rule{art.Replicas < app.MinReady, "candidate replicas are below minReady"})); err != nil {
		return p, err
	}
	risk, svcs := EffectiveRisk(app), app.EffectiveServices()
	add := func(ok bool, id string, a v.Action) {
		c.AddIf(&p.Steps, ok, v.Step{ID: id, Action: a, OnFailure: c.Pick(!bootstrap && a.Type == "decision", "", "pause"), Timeout: c.Pick(a.Type == "decision", risk.DecisionTimeoutSeconds, c.Pick(a.Type == "drain", a.Seconds+30, 0))})
	}
	addSvc := func(id, epID, name string, drain bool, localMode string) {
		sa := v.Action{Type: "service", Name: name, Track: slot.Track, MinReady: app.MinReady, DrainSeconds: c.Pick(drain, app.DrainSeconds, 0), LocalTrafficMode: localMode}
		ea := v.Action{Type: "endpoints", Name: name, MinReady: app.MinReady, LocalTrafficMode: localMode}
		if len(app.Ports) > 0 {
			ports := app.ServicePorts(name)
			sa.Ports, ea.Ports = ports, ports
		} else {
			sa.Port, sa.TargetPort = app.PublicPort(), c.Pick(app.PublicPort() != app.Port, app.Port, 0)
		}
		add(true, id, sa)
		add(true, epID, ea)
	}
	addRoute := func(id, accID string, w int, drain bool) {
		rt := officialRoute(app)
		rt.Traffic.Percent, rt.DrainSeconds = &w, c.Pick(drain, app.DrainSeconds, 0)
		add(true, id, rt)
		add(true, accID, v.Action{Type: "routeReady", Name: app.Route.Name})
	}
	addHook := func(stage string) {
		hs := app.Hooks.Spec(stage)
		if hs == nil || bootstrap && (stage == "prePromote" || !hs.RunOnBootstrap) {
			return
		}
		eff := EffectiveHook(stage, hs)
		p.Steps = append(p.Steps, v.Step{
			ID:        HookStepID(stage),
			Action:    v.Action{Type: "job", Template: eff.Template},
			Timeout:   eff.TimeoutSeconds,
			OnFailure: c.Pick(stage == "postPromote", eff.OnFailure, "pause"),
		})
	}
	addHook("preDeploy")
	add(art.ConfigMap != "" && !reuse, "config", v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config})
	add(true, "candidate", deployVersion(app, slot, art))
	add(true, "ready", v.Action{Type: "ready", Name: slot.Deployment})
	if !bootstrap {
		var modes map[string]string
		for _, svc := range svcs {
			if svc.LocalTrafficMode != "" {
				if modes == nil {
					modes = map[string]string{}
				}
				modes[svc.Name] = svc.LocalTrafficMode
			}
		}
		if len(svcs) == 1 {
			p.Protect = &v.Availability{Service: svcs[0].Name, MinReady: app.MinReady, LocalTrafficModes: modes}
		} else {
			p.Protect = &v.Availability{Services: app.ServiceNames(), MinReady: app.MinReady, LocalTrafficModes: modes}
		}
	}
	if post := app.Hooks.Spec("postDeploy"); !bootstrap || post != nil && post.RunOnBootstrap {
		addSvc("previewService", "backends", app.PreviewService, false, "")
	}
	addHook("postDeploy")
	addHook("prePromote")
	if !bootstrap && app.Strategy == "canary" {
		for _, w := range app.Percentages {
			suf := strconv.Itoa(w)
			addRoute("traffic"+suf, "accepted"+suf, w, true)
			c.DoIf(w == 100, func() { addHook("postPromote") })
			add(true, "review"+suf, v.Action{Type: "decision"})
		}
		addSvc("promote", "promotedBackends", svcs[0].Name, false, svcs[0].LocalTrafficMode)
		addRoute("officialRoute", "officialAccepted", 0, true)
	} else {
		for i, svc := range svcs {
			id := c.Pick(i == 0, "switch", fmt.Sprintf("switch-%d", i+1))
			epID := c.Pick(i == 0, "routed", fmt.Sprintf("routed-%d", i+1))
			addSvc(id, epID, svc.Name, !bootstrap, svc.LocalTrafficMode)
		}
		c.DoIf(bootstrap && app.Route != nil, func() { addRoute("officialRoute", "accepted", 0, false) })
		addHook("postPromote")
		add(true, "review100", v.Action{Type: "decision"})
	}
	add(!bootstrap, "drain", v.Action{Type: "drain", Track: "stable", Seconds: app.DrainSeconds})
	return p, Plan(p)
}
func Latest(r *v.Run, step string) *v.Attempt {
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.StepID == step {
			return a
		}
	}
	return nil
}
func Done(a *v.Attempt) bool { return a != nil && a.State == v.Succeeded }
func Settled(s v.Step, a *v.Attempt) bool {
	return Done(a) || a != nil && a.State == v.Failed && a.RetryAt == nil && a.OnFailure == "review" && s.Action.Type == "job"
}
func CutoverAnchor(r *v.Run) (startedAt, deadline time.Time, ok bool) {
	if r == nil || r.Release == nil {
		return time.Time{}, time.Time{}, false
	}
	hi := Index(r.Plan, HookStepID("postPromote"))
	if hi <= 0 {
		return time.Time{}, time.Time{}, false
	}
	ready := Latest(r, r.Plan.Steps[hi-1].ID)
	if !Done(ready) || ready.EndedAt == nil {
		return time.Time{}, time.Time{}, false
	}
	t0 := *ready.EndedAt
	to := cmp.Or(r.Release.Risk.DecisionTimeoutSeconds, 300)
	return t0, t0.Add(time.Duration(to) * time.Second), true
}
func clampCutoverDeadline(r *v.Run, stepID string, dl *time.Time) *time.Time {
	if _, cutDL, ok := CutoverAnchor(r); ok && (stepID == HookStepID("postPromote") || stepID == "review100") && (dl == nil || cutDL.Before(*dl)) {
		return new(cutDL)
	}
	return dl
}
func stepDeadline(step v.Step, now time.Time) *time.Time {
	t := cmp.Or(step.Timeout, c.Pick(c.OneOf(step.Action.Type, "decision", "wait"), 0, c.Pick(step.Action.Type == "drain", step.Action.Seconds+30, c.Pick(c.OneOf(step.Action.Type, "job", "ready", "routeReady", "endpoints"), 300, 30))))
	return c.Pick(t > 0, new(now.Add(time.Duration(t)*time.Second)), nil)
}
func Start(r *v.Run, step v.Step, it, number, rev int, actor string, now time.Time) v.Attempt {
	return v.Attempt{Operation: v.Operation{ID: "op-" + v.Hash(fmt.Sprintf("%s/%s/%d/%d", r.ID, step.ID, it, number))[:36], Type: step.Action.Type, TemplateDigest: step.TemplateDigest, State: c.Pick(c.OneOf(step.Action.Type, "decision", "wait"), v.Waiting, v.Started), StartedAt: now, Deadline: stepDeadline(step, now)}, StepID: step.ID, Iteration: it, Number: number, Revision: rev, Epoch: r.Control.Epoch, Actor: actor, OnFailure: step.OnFailure}
}
func Finish(a *v.Attempt, step v.Step, now time.Time) {
	a.EndedAt, a.RetryAt = &now, nil
	if a.State == v.Failed {
		a.Retryable = a.Retryable && len(step.RetryOn) == 0 || len(step.RetryOn) > 0 && slices.Contains(step.RetryOn, a.Code) && (a.Retryable || a.Job != nil && a.Job.Stopped && !a.Job.RequireEvidence && c.OneOf(a.Code, "JOB_FAILED", "TIMEOUT"))
		if a.Retryable && a.Number <= step.Retries {
			a.RetryAt = new(now.Add(time.Duration(max(1, step.Backoff)) * time.Second << (a.Number - 1)))
		}
	}
}
func End(r *v.Run, state string, now time.Time) {
	r.State, r.EndedAt = state, &now
	c.EachPtr(r.Steps, func(a *v.Attempt) {
		c.SetIf2(&a.State, &a.EndedAt, a.State == v.Waiting || a.State == v.Ready, v.Cancelled, &now)
	})
}
func Advance(r *v.Run, now time.Time, lookup func(*v.Attempt) v.Step) bool {
	if r.Finished() || r.Control.Mode != v.Managed || r.Restore != nil {
		return false
	}
	n, nonManaged := len(r.Plan.Steps), false
	var latest [v.MaxSteps]*v.Attempt
	var actBuf [MaxParallel]*v.Attempt
	activeOps := actBuf[:0]
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.State == v.Started || a.State == v.Unknown {
			nonManaged, activeOps = nonManaged || a.Manual || a.UndoOf != "", append(activeOps, a)
		}
		if !a.Manual && a.UndoOf == "" {
			j := i
			if i >= n || r.Plan.Steps[i].ID != a.StepID {
				j = Index(r.Plan, a.StepID)
			}
			if j >= 0 && latest[j] == nil {
				latest[j] = a
			}
		}
	}
	changed, active, complete, waiting, timed, stop := false, 0, 0, false, false, (*v.Attempt)(nil)
	for i, a := range latest[:n] {
		if a == nil {
			continue
		}
		if a.State == v.Waiting {
			pinned := lookup(a)
			if due := a.StartedAt.Add(time.Duration(pinned.Action.Seconds) * time.Second); a.Type == "wait" && !now.Before(due) && (a.Deadline == nil || !due.After(*a.Deadline)) {
				a.State, changed = v.Succeeded, true
				Finish(a, pinned, now)
			} else if a.Deadline != nil && !now.Before(*a.Deadline) {
				a.State, a.Code, a.Retryable, changed = v.Failed, "TIMEOUT", true, true
				Finish(a, pinned, now)
			}
		}
		if a.State == v.Unknown {
			r.Control.Mode, r.Control.Reason, r.State = v.Suspended, "operation result unknown: "+a.ID, v.Paused
			return true
		}
		settled := Settled(r.Plan.Steps[i], a)
		timed, waiting = timed || a.State == v.Waiting && a.Type != "decision" || a.RetryAt != nil, waiting || a.State == v.Waiting && a.Type == "decision"
		complete, active, stop = complete+c.Pick(settled, 1, 0), active+c.Pick(a.State == v.Started, 1, 0), c.Pick(stop == nil && !settled && (a.State == v.Failed || a.State == v.Cancelled) && a.RetryAt == nil, a, stop)
	}
	if stop != nil && active != 0 {
		return changed
	} else if stop != nil && stop.OnFailure == "pause" {
		r.State, r.Control.Mode, r.Control.Reason = v.Paused, v.Suspended, "step failed: "+stop.StepID
		return true
	} else if stop != nil && stop.OnFailure == "rollback" {
		Drain(r, "rollback", r.Control.Holder, "step failed: "+stop.StepID)
		return true
	} else if stop != nil || complete == n {
		End(r, c.Pick(stop != nil, v.Failed, v.Completed), now)
		return true
	}
	if active < MaxParallel {
		var actSliceBuf [MaxParallel]v.Action
		activeActs := actSliceBuf[:0]
		for _, a := range c.Pick(!nonManaged, activeOps, nil) {
			activeActs = append(activeActs, lookup(a).Action)
		}
		for i, s := range r.Plan.Steps {
			if s.Needs == nil && i > 0 && !Settled(r.Plan.Steps[i-1], latest[i-1]) || s.Needs != nil && slices.ContainsFunc(s.Needs, func(id string) bool {
				j := Index(r.Plan, id)
				return j < 0 || !Settled(r.Plan.Steps[j], latest[j])
			}) {
				continue
			}
			cur, rev, it, num, actor := latest[i], r.Revision, 1, 1, r.Control.Holder
			if cur != nil {
				if Settled(s, cur) || cur.State != v.Ready && (cur.RetryAt == nil || now.Before(*cur.RetryAt)) {
					continue
				}
				rev, it, num, s = c.Pick(cur.State == v.Ready, r.Revision, cur.Revision), c.Pick(cur.State == v.Ready, 1, cur.Iteration), c.Pick(cur.State == v.Ready, 1, cur.Number+1), lookup(cur)
			}
			if act := s.Action; act.Type != "wait" && act.Type != "decision" && (nonManaged || slices.ContainsFunc(activeActs, func(o v.Action) bool {
				return act.Exclusive() || o.Exclusive() || act.Resource() == o.Resource() && (!act.ReadOnly() || !o.ReadOnly())
			})) {
				continue
			}
			if cur != nil && cur.State == v.Ready {
				cur.Actor, cur.Epoch, cur.State, cur.StartedAt, cur.Deadline, r.State = actor, r.Control.Epoch, v.Started, now, clampCutoverDeadline(r, s.ID, stepDeadline(s, now)), v.Running
			} else if len(r.Steps) >= MaxAttemptHistory {
				r.Control.Mode, r.Control.Reason, r.State = v.Suspended, "attempt history limit", v.Paused
			} else {
				a := Start(r, s, it, num, rev, actor, now)
				a.Deadline = clampCutoverDeadline(r, s.ID, a.Deadline)
				if a.Type == "rollback" && a.State == v.Started {
					a.State, a.EndedAt = v.Succeeded, &now
					Drain(r, "rollback", actor, "workflow requested rollback")
				}
				r.Steps, r.State = append(r.Steps, a), v.Running
			}
			return true
		}
	}
	state := c.Pick(waiting && active == 0 && !timed, v.WaitingDecision, v.Running)
	r.State, changed = state, changed || r.State != state
	return changed
}
func Drain(r *v.Run, to, actor, reason string) {
	r.Control.Mode, r.Control.LeaseUntil, r.Control.Reason, r.Control.Handoff = v.Draining, nil, reason, &v.Handoff{To: to, Subject: actor, Revision: r.Revision, Reason: reason}
}
func RouteReadiness(r *v.Run, stepID string) (checks []v.Attempt) {
	parents, seen := map[string]bool{stepID: true}, map[string]bool{}
	for i := Index(r.Plan, stepID); i >= 0; i-- {
		c.Each(c.Pick(parents[r.Plan.Steps[i].ID], Needs(r.Plan, i), nil), func(dep string) { parents[dep] = true })
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; a.State == v.Succeeded {
			c.PutIf(seen, a.Change != nil && a.Change.Resource.Kind == "Deployment", c.Deref(a.Change).Resource.Name, true)
			if name := c.As[string](a.Result["name"]); a.Type == "ready" && parents[a.StepID] && Latest(r, a.StepID) == a && !seen[name] {
				checks, seen[name] = append(checks, *a), true
			}
		}
	}
	return checks
}
func HasRestorableWrite(r *v.Run) bool {
	return r != nil && slices.ContainsFunc(r.Steps, func(a v.Attempt) bool {
		return a.UndoOf == "" && a.State == v.Succeeded && a.Change != nil && c.OneOf(a.Change.Resource.Kind, "ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress")
	})
}
func RestoreOrder(r *v.Run) (result []string) {
	ops, created, candidate, routed, promoted := []*v.Operation(nil), map[string]bool{}, map[string]bool{}, map[string]bool{}, ""
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; a.UndoOf == "" && a.State == v.Succeeded && a.Change != nil {
			ops = append(ops, &a.Operation)
			if ch := a.Change; ch.Resource.Kind == "Deployment" {
				created[ch.UID], candidate[ch.UID] = created[ch.UID] || ch.Created, candidate[ch.UID] || r.Plan.Protect != nil && a.Type == "deploy"
			}
		}
	}
	if a := Latest(r, "promote"); r.Release != nil && r.Release.Strategy == "canary" && Done(a) && a.Change != nil && !a.Change.Created {
		promoted, result = a.ID, append(result, a.ID, "endpoints:"+a.ID)
	}
	for i, kind := range []string{"ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress", "Deployment", "HTTPRoute", "Ingress", "Service", "Deployment"} {
		checked, ready := map[string]bool{}, []string(nil)
		if i == 3 {
			var protOps, epChecks, otherOps []string
			seenEP, drainOp, drainSec := map[string]bool{}, "", 0
			for _, op := range ops {
				if ch := op.Change; ch.Resource.Kind != "Service" || ch.Created || op.ID == promoted {
					continue
				} else if r.Plan.Protect.Contains(ch.Resource.Name) || ch.Drain != nil {
					protOps = append(protOps, op.ID)
					if r.Plan.Protect.Contains(ch.Resource.Name) {
						epKey := cmp.Or(ch.UID, ch.Resource.Name)
						if !seenEP[epKey] {
							seenEP[epKey] = true
							epChecks = append(epChecks, "endpoints:"+op.ID)
						}
					}
					if ch.Drain != nil && (drainOp == "" || ch.Drain.Seconds >= drainSec) {
						drainOp, drainSec = op.ID, ch.Drain.Seconds
					}
				} else {
					otherOps = append(otherOps, op.ID)
				}
			}
			result = append(result, protOps...)
			result = append(result, epChecks...)
			c.AddIf(&result, drainOp != "", "drain:"+drainOp)
			result = append(result, otherOps...)
			continue
		}
		for _, op := range ops {
			if ch := op.Change; ch.Resource.Kind != kind {
				continue
			} else if (i == 1 || i == 5) && !ch.Created && candidate[ch.UID] == (i == 5) {
				result = append(result, op.ID)
				c.AddIf(&ready, !created[ch.UID] && !checked[ch.UID], "ready:"+op.ID)
				checked[ch.UID] = checked[ch.UID] || !created[ch.UID]
			} else if i > 5 && ch.Created {
				result = append(result, op.ID)
			} else if i < 5 && i != 1 && op.ID != promoted && (!ch.Created || kind == "ConfigMap") && (kind != "HTTPRoute" || !routed[ch.UID]) {
				routed[ch.UID], result = routed[ch.UID] || kind == "HTTPRoute", append(result, op.ID)
				c.AddIf(&result, ch.Drain != nil, "drain:"+op.ID)
			}
		}
		result = append(result, ready...)
	}
	return result
}
func RouteUndo(r *v.Run, op *v.Operation) (*v.Change, error) {
	if op == nil || op.Change == nil {
		return nil, Invalid("missing route change")
	}
	undo := *op.Change
	if undo.Resource.Kind != "HTTPRoute" || undo.Created {
		return &undo, nil
	}
	var first, last *v.Change
	for i := range r.Steps {
		if a, ch := &r.Steps[i], r.Steps[i].Change; a.UndoOf == "" && ch != nil && a.State == v.Succeeded && ch.Resource == undo.Resource && ch.UID == undo.UID {
			if last != nil && !v.JSONEqual(last.After, ch.Before) {
				return nil, v.Err(409, "RESOURCE_DRIFT", "non-contiguous HTTPRoute history")
			}
			first, last = c.Pick(first == nil && !ch.Created, ch, first), ch
			if a.ID == op.ID {
				break
			}
		}
	}
	if first == nil {
		return nil, Invalid("unknown route preimage")
	}
	undo.Before = first.Before
	return &undo, nil
}
