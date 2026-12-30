package controller

import (
	"context"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/workflow"
)

const reconcileTemplate = "reconcileTemplate"

type templateDriver interface {
	// The Secret name is used for authorization only, never serialized into the plan.
	InspectTemplateReconciliation(context.Context, v.Application, v.VersionRef, string) (v.RebaselineObservation, string, error)
}

type rebaselineDriver interface {
	InspectRebaseline(context.Context, v.Application, v.VersionRef, string) (v.RebaselineObservation, error)
}

// Cloning an adopted slot carries its init container into the candidate
// even if a completely different main image was requested.
func (a *application) usesSharedPin() bool {
	stable := a.state.Stable
	return stable != nil && stable.Adopted != nil &&
		(stable.InitContainer != "" || a.spec.Rebaseline != nil && a.spec.Rebaseline.InitContainer != "")
}

func (a *application) requiresExternalPin(art v.Artifact) bool {
	if a.usesSharedPin() {
		return true
	}
	if a.snap == nil || len(a.snap.state.ExternalPins) == 0 {
		return false
	}
	if _, known := a.snap.state.ExternalPins[art.Version]; known || a.spec.Rebaseline != nil && a.spec.Rebaseline.Pins[art.Version] != "" {
		return true
	}
	image := v.Hash(art.Image)
	for _, pin := range a.snap.state.ExternalPins {
		if pin.ImageHash == image {
			return true
		}
	}
	return false
}

func externalPins(app v.Application, p v.RebaselinePlan) map[string]v.ExternalPin {
	if p.Proposed.VersionEnv == "" {
		return nil
	}
	pins := make(map[string]v.ExternalPin, 2)
	for _, ref := range []v.VersionRef{p.Previous, p.Proposed} {
		value := ref.VersionPin
		if value == "" {
			value = app.Rebaseline.Pin(ref.Version)
		}
		pins[ref.Version] = v.ExternalPin{ImageHash: v.Hash(ref.Image),
			Identity: v.Digest([]string{ref.ArtifactDigest, p.Proposed.VersionEnv, value})}
	}
	return pins
}

func (a *application) rebaselineBlock() string {
	if a.snap == nil {
		return "NO_STABLE_VERSION"
	}
	if code := inspectable(&a.snap.state); code != "" {
		return code
	}
	if a.state.Stable.Adopted == nil || a.state.LastRelease == "" || a.state.Stable.RunID == "" {
		return "REBASELINE_CONFLICT"
	}
	if workflow.Topology(a.spec) != a.state.TopologyDigest {
		return "TOPOLOGY_CHANGED"
	}
	if slices.ContainsFunc(a.limits, func(l v.RollbackLimit) bool { return l.Status == v.Unknown || l.Status == v.Started }) {
		return "TARGET_BUSY"
	}
	return ""
}

// RebaselinePlan verifies a previously adopted workload without reserving
// resources or writing to the target. Evidence references are supplied by the
// independent verifier, not inferred from a matching container image.
func (e *Engine) RebaselinePlan(ctx context.Context, who string, t v.Target, version string, evidenceRefs []string) (p v.RebaselinePlan, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildRebaselinePlan(ctx, who, t, version, evidenceRefs, "rebaseline")
	return p, nil
}

// ReconcileTemplatePlan is deliberately separate from artifact-only rebaseline.
// Both share the original ownership, approval and atomic history checks.
func (e *Engine) ReconcileTemplatePlan(ctx context.Context, who string, t v.Target, version string, evidenceRefs []string) (p v.RebaselinePlan, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildRebaselinePlan(ctx, who, t, version, evidenceRefs, reconcileTemplate)
	return p, nil
}

func (e *Engine) buildRebaselinePlan(ctx context.Context, who string, t v.Target, version string, evidenceRefs []string, scope string) (v.RebaselinePlan, application) {
	a := ct.Must(e.application(ctx, who, t))
	grant := ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: "rebaseline"}))
	var extraGrants []string
	if scope == reconcileTemplate {
		extraGrants = append(extraGrants, ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: scope})).Version)
		fail(a.spec.Approval.Required() == 0, 409, "APPROVAL_REQUIRED", "template reconciliation requires independent or dual review")
		inv(a.spec.Rebaseline == nil || a.spec.Rebaseline.TemplateReview == nil, "configure an explicit template review")
		ct.Check(a.spec.Rebaseline.TemplateReview.Validate())
	}
	inv(!workflow.Version(version) || len(evidenceRefs) == 0 || !ct.ValidEvidenceRefs(evidenceRefs), "supply an explicit version and independent evidence references")
	code := a.rebaselineBlock()
	fail(code != "", 409, code, "rebaseline requires an idle active adopted baseline without pending effects or recovery")
	prev := *a.state.Stable
	fail(prev.Version == version, 409, "ALREADY_STABLE", "a different verified version is required")
	art := a.artifact(version)
	fail(art == nil, 404, "VERSION_NOT_FOUND", "the proposed version must be in the application catalog")
	if old := a.artifact(prev.Version); old != nil {
		fail(vArtifactDigest(*old) != prev.ArtifactDigest, 409, "ARTIFACT_CHANGED", "the adopted version was redefined")
	}
	if prior := a.state.Previous; prior != nil && prior.Version == version {
		fail(prior.ArtifactDigest != vArtifactDigest(*art), 409, "ARTIFACT_CHANGED", "the previous version was redefined")
	}
	source, err := e.historyEntry(ctx, &a, prev.RunID)
	checkNF(err, 409, "HISTORY_INCOMPLETE", "cannot verify the adopted release")
	fail(source.EndedAt == nil || source.State != v.Completed || !ct.OneOf(source.Release.Result, "Adopted", "Rebaselined") ||
		v.Digest(source.Release.Candidate) != v.Digest(prev), 409, "HISTORY_INCOMPLETE", "the adopted baseline does not match its release record")
	if prev.RunID != a.state.LastRelease {
		head, err := e.historyEntry(ctx, &a, a.state.LastRelease)
		checkNF(err, 409, "HISTORY_INCOMPLETE", "cannot verify the current release head")
		fail(head.EndedAt == nil, 409, "TARGET_BUSY", "release head is not finished")
	}

	var obs v.RebaselineObservation
	if scope == reconcileTemplate {
		d := driverAs[templateDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot verify a reviewed template")
		var secret string
		obs, secret = ct.Must2(d.InspectTemplateReconciliation(ctx, a.spec, prev, version))
		review := a.spec.Rebaseline.TemplateReview
		fail(v.Digest(obs.Proposed.TemplateReview) != v.Digest(review) || (review.VolumeName != "") != (secret != ""),
			409, "REBASELINE_CONFLICT", "executor did not verify the configured template review")
		if secret != "" {
			extraGrants = append(extraGrants, ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: scope, Secret: secret})).Version)
		}
	} else {
		d := driverAs[rebaselineDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot verify an adopted baseline")
		obs = ct.Must(d.InspectRebaseline(ctx, a.spec, prev, version))
		fail(v.Digest(obs.Proposed.TemplateReview) != v.Digest(prev.TemplateReview), 409, "REBASELINE_CONFLICT", "ordinary rebaseline cannot change a template review")
	}
	next := obs.Proposed
	fail(next.Version != version || next.RunID != "" || next.ArtifactDigest != vArtifactDigest(*art) || next.Image != art.Image ||
		next.ConfigMap != art.ConfigMap || next.Replicas != art.Replicas || next.Slot != prev.Slot || next.Adopted == nil ||
		len(obs.Differences) == 0 || len(obs.Backends) != len(a.spec.EffectiveServices()) || obs.LiveDigest == "",
		409, "REBASELINE_CONFLICT", "incomplete or mismatched live verification")
	versions := append(e.checkBaselineResources(ctx, who, a, next, true), extraGrants...)
	// LiveDigest covers every Pod. Keep the preview and its copies in the
	// proposal and release audit bounded even with many large Services.
	for i := range obs.Backends {
		b := &obs.Backends[i]
		fail(b.UID == "" || b.Required != next.Replicas || b.Ready != b.Required || len(b.PodUIDs) != b.Ready,
			409, "BACKENDS_CONVERGING", "all backends must be ready")
		if len(b.PodUIDs) > 32 {
			b.PodUIDs = slices.Clone(b.PodUIDs[:32])
		}
	}
	p := v.RebaselinePlan{RebaselineObservation: obs, Target: t, Previous: prev, Generation: a.state.Generation,
		AppDigest: a.appDigest(), EvidenceRefs: evidenceRefs, Allowed: true}
	for name, pin := range externalPins(a.spec, p) {
		known, ok := a.snap.state.ExternalPins[name]
		fail(ok && known != pin, 409, "ARTIFACT_CHANGED", "a previously confirmed artifact was redefined. Register a new version")
	}
	p.PreviewDigest = v.Digest([]any{scope, who, grant.Version, versions, a.targetRecord.UID, a.limits, a.catalog, a.snap.state.ExternalPins, p})
	return p, a
}

func (e *Engine) applyRebaseline(ctx context.Context, state *v.TargetState, r *v.Run, request v.Request) {
	in := request.Command.Input
	p, a := e.buildRebaselinePlan(ctx, request.Subject, request.Target, in.ReleaseVersion, in.EvidenceRefs, request.Command.Kind)
	fail(p.PreviewDigest != in.PreviewDigest || v.Digest(state.Application) != v.Digest(a.state), 409, "PREVIEW_STALE", "refresh the rebaseline preview")
	e.checkProof(a, request)

	// Verify the proposed head under normal patrol rules before the single
	// target CAS. A failed check must not advance generation or consume a vote.
	next := p.Proposed
	next.RunID = r.ID
	app := a.state
	app.Generation, app.Stable, app.Previous, app.LastRelease = app.Generation+1, &next, nil, r.ID
	probe := *state
	probe.Application = &app
	view, _ := ct.Must2(e.inspect(ctx, request.Subject, a.spec, a.digest, &probe))
	fail(view.Status != "Healthy" || view.Health != "Healthy" || len(view.Differences) != 0,
		409, "PREVIEW_STALE", "the proposed baseline no longer verifies as healthy")
	// A healthy replacement Pod or a different binding can still invalidate
	// the preview. Recollect identity, readiness and grants after the probe.
	final, _ := e.buildRebaselinePlan(ctx, request.Subject, request.Target, in.ReleaseVersion, in.EvidenceRefs, request.Command.Kind)
	fail(final.PreviewDigest != p.PreviewDigest, 409, "PREVIEW_STALE", "the live state or authorization changed during verification")
	ct.Check(e.stillLeader(ctx))
	approval := ct.Must(e.consumeApproval(ctx, a.spec.Approval, request, state))
	// Parent preserves history. Stable and PromotedAt on the release record
	// stay empty so the superseded state cannot become a rollback source.
	r.Release = &v.ReleaseRecord{Result: "Rebaselined", Rebaseline: &p, Parent: a.state.LastRelease,
		Candidate: next, Generation: p.Generation, ApplicationDigest: a.digest, TopologyDigest: app.TopologyDigest,
		ApprovalPolicy: a.spec.Approval, Approval: approval, ArtifactPolicy: a.spec.ArtifactPolicy,
		Strategy: a.spec.Strategy, Risk: a.spec.Risk, RollbackLimits: a.limits}
	r.Plan.Steps = []v.Step{}
	now := e.now()
	r.Event(now, request.Subject, "rebaselined", request.ID, p.PreviewDigest)
	workflow.End(r, v.Completed, now)
	state.Application, state.Run, state.Readiness, state.FailedRepair = &app, r, nil, ""
	if pins := externalPins(a.spec, p); pins != nil {
		if state.ExternalPins == nil {
			state.ExternalPins = pins
		} else {
			maps.Copy(state.ExternalPins, pins)
		}
	}
	e.recordInspection(ctx, state, view)
}
