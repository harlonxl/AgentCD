package contract

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRebaselinePreviewAndApproval(t *testing.T) {
	op, _ := Lookup("app_rebaseline")
	if !slices.Contains(EligibleTools(map[string]bool{"rebaseline": true}), op.Name) || slices.Contains(EligibleTools(map[string]bool{"adopt": true, "repair": true}), op.Name) {
		t.Fatal("tool discovery must use the dedicated rebaseline grant")
	}
	preview := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, Mode: "preview", ReleaseVersion: "v2", EvidenceRefs: []string{"incident/42"}}}
	if !op.Preview(preview) || op.Validate(preview) != nil || ValidateCommand(op.Command(preview)) == nil {
		t.Fatal("a valid preview must be read-only")
	}
	input := invPropResolveSchema(t, op.Schema())
	if err := input.Validate(invPropToMap(t, preview)); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*Args){
		func(a *Args) { a.RequestID = "20261229T090000Z-apply" },
		func(a *Args) { a.ApprovalDigest = strings.Repeat("a", 64) },
		func(a *Args) { a.Mode = "apply" },
		func(a *Args) { a.EvidenceRefs = []string{""} },
		func(a *Args) { a.ReleaseVersion = "bad/version" },
	} {
		args := preview
		mutate(&args)
		if op.Validate(args) == nil || input.Validate(invPropToMap(t, args)) == nil {
			t.Fatalf("invalid rebaseline arguments accepted: %+v", args)
		}
	}
	propose, _ := Lookup("approval_request")
	review := preview
	review.Mode, review.Reason, review.PreviewDigest = "rebaseline", "confirmed live artifact", strings.Repeat("c", 64)
	if err := invPropResolveSchema(t, propose.Schema()).Validate(invPropToMap(t, review)); err != nil {
		t.Fatal(err)
	}
	if err := ValidateCommand(propose.Command(review)); err != nil {
		t.Fatal(err)
	}
	review.ReleaseVersion = ""
	if err := ValidateCommand(propose.Command(review)); err == nil {
		t.Fatal("accepted an unversioned rebaseline proposal")
	}
}

func TestTemplateReconciliationRequiresSeparateGrantAndApproval(t *testing.T) {
	op, ok := Lookup("app_reconcile_template")
	if !ok || op.Kind != "reconcileTemplate" || op.Path != "/v1/apps/reconcile-template" || op.Method != "POST" {
		t.Fatal(op)
	}
	grants := EligibleTools(map[string]bool{op.Kind: true, "rebaseline": true})
	if !slices.Contains(grants, op.Name) || slices.Contains(EligibleTools(map[string]bool{op.Kind: true}), op.Name) ||
		slices.Contains(EligibleTools(map[string]bool{"adopt": true, "repair": true, "rebaseline": true}), op.Name) {
		t.Fatal("template reconciliation needs its own grant")
	}
	preview := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, Mode: "preview", ReleaseVersion: "v2", EvidenceRefs: []string{"audit/2"}}}
	input := invPropResolveSchema(t, op.Schema())
	if op.Validate(preview) != nil || !op.Preview(preview) || input.Validate(invPropToMap(t, preview)) != nil || ValidateCommand(op.Command(preview)) == nil {
		t.Fatal("a preview must be read-only")
	}
	apply := preview
	apply.Mode, apply.Reason, apply.PreviewDigest, apply.ApprovalDigest = "apply", "reviewed template", strings.Repeat("a", 64), strings.Repeat("b", 64)
	if op.Validate(apply) != nil || input.Validate(invPropToMap(t, apply)) != nil || ValidateCommand(op.Command(apply)) != nil {
		t.Fatal("valid template confirmation rejected")
	}
	for _, field := range []string{"target", "releaseVersion", "evidenceRefs", "previewDigest", "reason", "approvalDigest", "mode"} {
		obj := invPropToMap(t, apply)
		delete(obj, field)
		var missing Args
		data, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &missing); err != nil {
			t.Fatal(err)
		}
		if op.Validate(missing) == nil || input.Validate(obj) == nil || ValidateCommand(op.Command(missing)) == nil {
			t.Fatalf("accepted apply without %s", field)
		}
	}
	propose, _ := Lookup("approval_request")
	review := apply
	review.Mode, review.ApprovalDigest = op.Kind, ""
	schema := invPropResolveSchema(t, propose.Schema())
	if propose.Validate(review) != nil || schema.Validate(invPropToMap(t, review)) != nil || ValidateCommand(propose.Command(review)) != nil || propose.Command(review).Input.Mode != op.Kind {
		t.Fatal("template approval scope lost")
	}
	review.ReleaseVersion = ""
	if propose.Validate(review) == nil || schema.Validate(invPropToMap(t, review)) == nil || ValidateCommand(propose.Command(review)) == nil {
		t.Fatal("accepted unversioned template approval")
	}
}

func TestRebaselineResponses(t *testing.T) {
	op, _ := Lookup("app_rebaseline")
	target := v.Target{Namespace: "shop", App: "orders"}
	plan := v.RebaselinePlan{
		Target: target, Previous: v.VersionRef{Version: "v1"}, Generation: 1,
		EvidenceRefs: []string{"incident/42"}, PreviewDigest: strings.Repeat("c", 64), Allowed: true,
		RebaselineObservation: v.RebaselineObservation{
			Proposed: v.VersionRef{Version: "v2"}, LiveDigest: strings.Repeat("a", 64),
			Differences: []v.Difference{{Field: "version", Expected: "v1", Actual: "v2"}},
			Backends:    []v.BackendReadiness{{Service: "orders", Ready: 1, Required: 1, PodUIDs: []string{"pod-1"}}},
		},
	}
	args := Args{Input: v.Input{Target: &target, Mode: "preview", ReleaseVersion: "v2", EvidenceRefs: plan.EvidenceRefs}}
	data, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"app_rebaseline", "app_reconcile_template"} {
		check, _ := Lookup(name)
		if err := check.ValidateReply(data, args, ""); err != nil {
			t.Fatal(name, err)
		}
	}
	reply := invPropToMap(t, plan)
	delete(reply, "backends")
	if err := invPropResolveSchema(t, op.OutputSchema()).Validate(reply); err == nil {
		t.Fatal("preview without backend evidence accepted")
	}
	history, _ := Lookup("release_history")
	page := map[string]any{"target": target, "state": v.ApplicationState{}, "items": []any{
		map[string]any{"runId": "run-2", "runState": "Completed", "createdAt": "2026-12-29T09:00:00Z", "result": "Rebaselined", "candidate": plan.Proposed, "from": plan.Previous, "rollbackAvailable": false,
			"outcome": v.DeliveryOutcome{DeliveryOutcome: "Rebaselined", BusinessVerdict: "NotEvaluated", Recovery: "NotRequired", ResourceVerification: "Passed", DriftStatus: "Healthy", StableVersion: "v2", RequestedVersion: "v2"}},
	}}
	if err := invPropResolveSchema(t, history.OutputSchema()).Validate(invPropToMap(t, page)); err != nil {
		t.Fatal(err)
	}
}

func TestCE4PercentagesMaxItems(t *testing.T) {
	app := infer(reflect.TypeFor[v.Application]())
	props := app["properties"].(schema)
	pct := props["percentages"].(schema)
	if got := pct["maxItems"]; got != 7 {
		t.Fatalf("percentages maxItems = %v, want 7 (CE-4: 10+3*7=31 <= MaxSteps=32)", got)
	}
	in := infer(reflect.TypeFor[v.Input]())["properties"].(schema)
	if got := in["evidenceRefs"].(schema)["maxItems"]; got != 8 {
		t.Fatalf("evidenceRefs maxItems = %v, want 8", got)
	}
}

func TestInboxAcceptsUnevaluatedCompletion(t *testing.T) {
	op, _ := Lookup("agent_inbox")
	page := []byte(`{"items":[{"target":{"namespace":"shop","app":"orders"},
		"cursor":"1.event","acknowledged":0,"latestSequence":1,"floor":0,
		"events":[{"id":"1.event","sequence":1,"type":"operation.completed","at":"2026-12-28T00:00:00Z",
			"summary":{"kind":"standalone_operation","businessVerdict":"NotEvaluated"}}]}]}`)
	if err := op.ValidateReply(page, Args{}, ""); err != nil {
		t.Fatal(err)
	}
}

func TestValidateCommandParity(t *testing.T) {
	hex64 := strings.Repeat("a", 64)
	hex64b := strings.Repeat("b", 64)
	tgt := &v.Target{Namespace: "shop", App: "orders"}
	img := "ghcr.io/acme/orders@sha256:" + hex64
	validCases := []v.Command{
		{Kind: "release", Input: v.Input{Target: tgt, ReleaseVersion: "v1.2.3", PreviewDigest: hex64, ExternalTaskID: "ticket/42"}},
		{Kind: "register", Input: v.Input{Target: tgt, ReleaseVersion: "v1", Image: img}},
		{Kind: "adopt", Input: v.Input{Target: tgt, ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "adopt live"}},
		{Kind: "repair", Input: v.Input{Target: tgt, PreviewDigest: hex64, Reason: "fix drift"}},
		{Kind: "manage", Input: v.Input{Target: tgt, Mode: "suspended", AppDigest: hex64, Reason: "maintenance"}},
		{Kind: "propose", Input: v.Input{Target: tgt, Mode: "release", ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "ship", EvidenceRefs: []string{"ci/1"}}},
		{Kind: "propose", Input: v.Input{Target: tgt, Mode: "repair", PreviewDigest: hex64, Reason: "fix", EvidenceRefs: []string{"ci/1"}}},
		{Kind: "review", Input: v.Input{Target: tgt, Mode: "withdraw", ApprovalDigest: hex64, Reason: "cancel"}},
		{Kind: "vote", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, StepID: "gate", Iteration: 1, ApprovalDigest: hex64, Mode: "approve", Reason: "lgtm", EvidenceRefs: []string{"dash/1"}}},
		{Kind: "coordinate", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Mode: "claim", Reason: "owning", LeaseSeconds: 60}},
		{Kind: "coordinate", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Mode: "offer", Assignee: "bob", Reason: "handoff"}},
		{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "isolate", EventID: "ev-1", Reason: "poison", Lane: "incident"}},
		{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "replay", FromRoute: hex64, ToRoute: hex64, Reason: "retry"}},
		{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "migrate", FromRoute: hex64, ToRoute: hex64b, Reason: "new hook"}},
		{Kind: "inboxAck", Input: v.Input{Target: tgt, Cursor: "c-1", Subscription: "ops", ReconcileDigest: hex64}},
		{Kind: "subscribe", Input: v.Input{Target: tgt, Subscription: "ops", EventTypes: []string{"release.completed"}, Cursor: "latest"}},
		{Kind: "unsubscribe", Input: v.Input{Target: tgt, Subscription: "_inbox"}},
		{Kind: "operation", Input: v.Input{Target: tgt, Action: &v.Action{Type: "rollback", SourceRunID: "run-old"}, Timeout: 60}},
		{Kind: "control", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Control: "takeover", LeaseSeconds: 120, CancelActive: true}},
		{Kind: "control", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Control: "resolve", OperationID: "op-1", Resolution: "Succeeded", Evidence: "confirmed"}},
		{Kind: "decide", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, StepID: "gate", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed", Reason: "green", EvidenceRefs: []string{"m/1"}}},
	}
	for _, cmd := range validCases {
		if err := ValidateCommand(cmd); err != nil {
			t.Errorf("valid %s rejected: %v", cmd.Kind, err)
		}
	}
	invalidCases := []struct {
		name string
		cmd  v.Command
	}{
		{"unknown-kind", v.Command{Kind: "bogus"}},
		{"rebaseline-without-evidence", v.Command{Kind: "rebaseline", Input: v.Input{Target: tgt, Mode: "apply", ReleaseVersion: "v2", PreviewDigest: hex64, Reason: "updated"}}},
		{"rebaseline-blank-reference", v.Command{Kind: "rebaseline", Input: v.Input{Target: tgt, Mode: "apply", ReleaseVersion: "v2", PreviewDigest: hex64, Reason: "updated", EvidenceRefs: []string{" "}}}},
		{"unexpected-field", v.Command{Kind: "repair", Input: v.Input{Target: tgt, PreviewDigest: hex64, Reason: "x", Image: img}}},
		{"bad-ext-task-kind", v.Command{Kind: "repair", Input: v.Input{Target: tgt, PreviewDigest: hex64, Reason: "x", ExternalTaskID: "t1"}}},
		{"propose-repair-version", v.Command{Kind: "propose", Input: v.Input{Target: tgt, Mode: "repair", ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "x", EvidenceRefs: []string{"a"}}}},
		{"vote-withdraw", v.Command{Kind: "vote", Input: v.Input{RunID: "r", BaseRevision: 1, Epoch: 1, StepID: "s", Iteration: 1, ApprovalDigest: hex64, Mode: "withdraw", Reason: "x", EvidenceRefs: []string{"a"}}}},
		{"coord-bad-lease", v.Command{Kind: "coordinate", Input: v.Input{RunID: "r", BaseRevision: 1, Epoch: 1, Mode: "release", Reason: "x", LeaseSeconds: 60}}},
		{"coord-offer-space", v.Command{Kind: "coordinate", Input: v.Input{RunID: "r", BaseRevision: 1, Epoch: 1, Mode: "offer", Assignee: "a b", Reason: "x"}}},
		{"delivery-migrate-event", v.Command{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "migrate", FromRoute: hex64, ToRoute: hex64b, EventID: "e1", Reason: "x"}}},
		{"subscribe-inbox", v.Command{Kind: "subscribe", Input: v.Input{Target: tgt, Subscription: "_inbox"}}},
		{"subscribe-dup-event", v.Command{Kind: "subscribe", Input: v.Input{Target: tgt, Subscription: "s1", EventTypes: []string{"release.completed", "release.completed"}}}},
		{"register-unpinned", v.Command{Kind: "register", Input: v.Input{Target: tgt, ReleaseVersion: "v1", Image: "nginx:latest"}}},
		{"op-delegated-wait", v.Command{Kind: "operation", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, Action: &v.Action{Type: "wait"}}}},
		{"control-bad-cancel", v.Command{Kind: "control", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, Control: "resume", CancelActive: true}}},
		{"verdict-mismatch", v.Command{Kind: "decide", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, StepID: "s", Iteration: 1, Decision: "continue", BusinessVerdict: "Failed", Reason: "bad", EvidenceRefs: []string{"e"}}}},
		{"lease-on-continue", v.Command{Kind: "decide", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, StepID: "s", Iteration: 1, Decision: "continue", LeaseSeconds: 10}}},
	}
	for _, tc := range invalidCases {
		err := ValidateCommand(tc.cmd)
		var fault *v.Error
		if !errors.As(err, &fault) || fault.Status != 422 || fault.Code != "INVALID_PLAN" {
			t.Errorf("%s: expected 422 INVALID_PLAN, got %v", tc.name, err)
		}
	}
}

func TestDecodeAndValidateZeroAlloc(t *testing.T) {
	op, _ := Lookup("operation_submit")
	var args Args
	if err := op.Decode([]byte(`{"target":{"namespace":"shop","app":"orders"},"action":{"type":"job","template":"smoke"}}`), &args); err != nil {
		t.Fatal(err)
	}
	if err := op.Decode([]byte(`null`), &args); err == nil {
		t.Fatal("accepted null")
	}
	if err := op.Decode([]byte(`{"action":{"type":"job","template":"smoke","name":"extra"}}`), &args); err == nil {
		t.Fatal("accepted extra job field")
	}
	var fault *v.Error
	err := op.Decode([]byte(`{"action":{"type":"job","template":"smoke","name":"extra"}}`), &args)
	if !errors.As(err, &fault) || fault.Code != "INVALID_PLAN" {
		t.Fatalf("expected INVALID_PLAN for extra job field, got %v", err)
	}
	relOp, _ := Lookup("release_submit")
	hex64 := strings.Repeat("a", 64)
	relArgs := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, ReleaseVersion: "v1.0.0", PreviewDigest: hex64}}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := relOp.Validate(relArgs); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("Operation.Validate allocated %v times, want 0", allocs)
	}
	cmd := relOp.Command(relArgs)
	if allocs := testing.AllocsPerRun(100, func() {
		if err := ValidateCommand(cmd); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ValidateCommand allocated %v times, want 0", allocs)
	}
}

func TestOpenAPIAndSchemaConcurrency(t *testing.T) {
	var wg sync.WaitGroup
	for _, ver := range []string{"v1", "v2", "v3", "v4"} {
		wg.Go(func() {
			doc := OpenAPI(ver)
			if doc["info"].(schema)["version"] != ver {
				t.Errorf("version mismatch: %v", doc["info"])
			}
			for _, op := range Operations {
				if op.Schema()["type"] != "object" || op.OutputSchema()["type"] != "object" {
					t.Errorf("invalid schema for %s", op.Name)
				}
			}
		})
	}
	wg.Wait()
}

func TestIssue1MultiPortActionAndAppSchemas(t *testing.T) {
	actSchema := invPropResolveSchema(t, infer(reflect.TypeFor[v.Action]()))
	validActions := []map[string]any{
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green", "port": 8080},
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green", "ports": []any{
			map[string]any{"name": "http", "port": 80, "containerPort": 8080, "targetPortName": "http"},
			map[string]any{"name": "https", "port": 443, "containerPort": 8443, "targetPortName": "https"},
		}},
		{"type": "service", "name": "rgnix-public", "track": "green", "port": 80, "targetPort": 8080},
		{"type": "service", "name": "rgnix-public", "track": "green", "localTrafficMode": "preserveNodes", "ports": []any{
			map[string]any{"name": "http", "port": 80, "containerPort": 8080},
		}},
		{"type": "endpoints", "name": "rgnix-public", "minReady": 2, "ports": []any{
			map[string]any{"name": "http", "port": 80, "containerPort": 8080},
		}},
	}
	for i, a := range validActions {
		if err := actSchema.Validate(a); err != nil {
			t.Errorf("valid action[%d] rejected by schema: %v", i, err)
		}
	}
	invalidActions := []map[string]any{
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green"},
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green", "port": 8080, "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
		{"type": "service", "name": "rgnix-public", "track": "green"},
		{"type": "service", "name": "rgnix-public", "track": "green", "port": 80, "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
		{"type": "service", "name": "rgnix-public", "track": "green", "targetPort": 8080, "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
		{"type": "service", "name": "rgnix-public", "track": "green", "localTrafficMode": "bogus", "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
	}
	for i, a := range invalidActions {
		if err := actSchema.Validate(a); err == nil {
			t.Errorf("invalid action[%d] accepted by schema: %v", i, a)
		}
	}
	// app_inspect output schema includes optional services: []string.
	op, _ := Lookup("app_inspect")
	props := op.successSchema()["properties"].(schema)
	if props["services"] == nil {
		t.Fatal("app_inspect output schema missing services property")
	}
}

func BenchmarkContractHotPaths(b *testing.B) {
	op, _ := Lookup("release_submit")
	hex64 := strings.Repeat("a", 64)
	args := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, ReleaseVersion: "v1.0.0", PreviewDigest: hex64}}
	cmd := op.Command(args)
	raw := []byte(`{"target":{"namespace":"shop","app":"orders"},"releaseVersion":"v1.0.0","previewDigest":"` + hex64 + `"}`)
	b.Run("Schema", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if op.Schema() == nil {
				b.Fatal("nil")
			}
		}
	})
	b.Run("OpenAPI", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if OpenAPI("v1") == nil {
				b.Fatal("nil")
			}
		}
	})
	b.Run("Validate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := op.Validate(args); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ValidateCommand", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateCommand(cmd); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var dst Args
			if err := op.Decode(raw, &dst); err != nil {
				b.Fatal(err)
			}
		}
	})
}
