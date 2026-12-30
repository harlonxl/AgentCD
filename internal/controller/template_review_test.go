package controller

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

func (d *rebaselineFixture) InspectTemplateReconciliation(ctx context.Context, app v.Application, old v.VersionRef, version string) (v.RebaselineObservation, string, error) {
	obs, err := d.InspectRebaseline(ctx, app, old, version)
	obs.Proposed.TemplateReview = app.Rebaseline.TemplateReview
	diff := obs.Differences[0]
	for _, change := range [][2]string{
		{"spec.template.spec.volumes[metrics]", app.Rebaseline.TemplateReview.VolumeDigest},
		{"spec.template.spec.containers[app].volumeMounts[metrics]", app.Rebaseline.TemplateReview.MountDigest},
	} {
		diff.Field, diff.Expected, diff.Actual = change[0], "absent", change[1]
		obs.Differences = append(obs.Differences, diff)
	}
	return obs, "nonpublic-name", err
}

type templateAccess struct{ deny string }

func (p templateAccess) Check(ctx context.Context, who string, target v.Target, a v.Action) (policy.Grant, error) {
	if p.deny != "" && (a.Type == p.deny || a.Secret == p.deny) {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "denied")
	}
	return reviewAccess{}.Check(ctx, who, target, a)
}

func TestTemplateReconciliationApprovalAndReplay(t *testing.T) {
	ctx := t.Context()
	e, d, cmd := adoptedTarget(t, "independent")
	in := &cmd.Input
	preview := func() (v.RebaselinePlan, error) {
		return e.ReconcileTemplatePlan(ctx, "agent", target, in.ReleaseVersion, in.EvidenceRefs)
	}
	_, err := preview()
	checkError(t, err, "INVALID_PLAN")
	app, _, err := e.appSpec(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "VERSION", TemplateReview: &v.TemplateReview{
		PreviousDigest: v.Hash("old"), ProposedDigest: v.Hash("new"), VolumeName: "metrics", VolumeDigest: v.Hash("volume"), MountDigest: v.Hash("mount"),
	}}
	row, err := e.DB.Get(ctx, store.Applications, applicationName(target))
	if err != nil {
		t.Fatal(err)
	}
	if err = e.DB.Delete(ctx, store.Applications, row); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, e.DB, store.Applications, applicationName(target), app, nil)
	for _, deny := range []string{"rebaseline", reconcileTemplate, "nonpublic-name"} {
		e.Policy = templateAccess{deny: deny}
		_, err = preview()
		checkError(t, err, "FORBIDDEN")
	}
	e.Policy = templateAccess{}
	p, err := preview()
	if err != nil {
		t.Fatal(err)
	}
	plain, err := e.RebaselinePlan(ctx, "agent", target, in.ReleaseVersion, in.EvidenceRefs)
	if err != nil || p.PreviewDigest == plain.PreviewDigest || plain.Proposed.TemplateReview != nil {
		t.Fatal("separate scope required", err)
	}
	cmd.Kind, in.Mode, in.PreviewDigest = reconcileTemplate, "apply", p.PreviewDigest
	proposal := cmd
	proposal.Kind, proposal.Input.Mode = "propose", reconcileTemplate
	a := applyCommand(t, e, key(origin, "proposal"), proposal).Run.Approval
	if a.Scope != reconcileTemplate || len(a.Changes) != 3 || a.Rebaseline == nil || a.Rebaseline.Proposed.TemplateReview == nil {
		t.Fatal("review does not cover template")
	}
	in.ApprovalDigest = a.Digest
	vote := v.Command{Kind: "review", Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: a.Digest, Reason: "verified the exact changes"}}
	if _, err = e.Submit(ctx, "alice", key(origin, "vote"), vote); err != nil {
		t.Fatal(err)
	}
	reject := func(id, code string, other v.Command) {
		t.Helper()
		_, err := e.Submit(ctx, "agent", key(origin, id), other)
		checkError(t, err, code)
		_, state, err := e.target(ctx, target, false)
		if err != nil || state.Application.Stable.Version != "v1" || state.Approval.Status != "Approved" {
			t.Fatal("rejection changed baseline or approval", err)
		}
	}
	other := cmd
	other.Input.Reason = "unrelated"
	reject("reason", "APPROVAL_STALE", other)
	other = cmd
	other.Kind, other.Input.PreviewDigest = "rebaseline", plain.PreviewDigest
	reject("wrong-scope", "APPROVAL_STALE", other)
	d.afterProbe = func() { d.live = "replacement" }
	reject("pods", "PREVIEW_STALE", cmd)
	d.afterProbe, d.live = nil, "first"
	e.Policy = templateAccess{deny: "nonpublic-name"}
	reject("revoked", "FORBIDDEN", cmd)
	e.Policy = templateAccess{}
	id := key(origin, "confirmed")
	reply := applyCommand(t, e, id, cmd)
	_, st, err := e.target(ctx, target, false)
	if err != nil || st.Application.Stable.TemplateReview == nil || st.Application.Generation != 2 || st.Application.Previous != nil || st.Approval.Status != "Consumed" || st.Inspection.Status != "Healthy" || d.dispatches != 0 {
		t.Fatal("invalid confirmation", err)
	}
	if r := reply.Run.Release; r.Parent != p.Previous.RunID || r.Rebaseline.PreviewDigest != p.PreviewDigest || r.Rebaseline.RollbackAvailable {
		t.Fatal("invalid release history")
	}
	b, err := json.Marshal(st)
	if err != nil || strings.Contains(string(b), "nonpublic-name") {
		t.Fatal("Secret identity persisted", err)
	}
	again, err := e.Submit(ctx, "agent", id, cmd)
	if err != nil || !again.Replayed || again.RunID != reply.RunID {
		t.Fatal("confirmation did not replay", err)
	}
}
