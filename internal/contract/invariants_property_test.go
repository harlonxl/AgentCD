package contract

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"github.com/google/jsonschema-go/jsonschema"
)

func invPropResolveSchema(t *testing.T, raw schema) *jsonschema.Resolved {
	t.Helper()
	b, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	var s jsonschema.Schema
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatalf("unmarshal jsonschema: %v", err)
	}
	resolved, err := s.Resolve(nil)
	if err != nil {
		t.Fatalf("resolve jsonschema: %v", err)
	}
	return resolved
}

func invPropToMap(t *testing.T, val any) map[string]any {
	t.Helper()
	b, err := json.Marshal(val)
	if err != nil {
		t.Fatalf("marshal value: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal map: %v", err)
	}
	return m
}

// TestProperty_CE4_PercentagesSchemaMatchesWorkflowBoundary verifies CE-4 schema/workflow
// alignment: the inferred Application JSON Schema enforces percentages.maxItems == 7
// (matching 10 + 3*7 = 31 <= v.MaxSteps=32 while 9 + 3*8 = 33 > 32) and validates
// lengths 0..20 and item bounds [0..100] consistently.
func TestProperty_CE4_PercentagesSchemaMatchesWorkflowBoundary(t *testing.T) {
	appSchema := infer(reflect.TypeFor[v.Application]())
	props := appSchema["properties"].(schema)
	pctSchema := props["percentages"].(schema)
	maxItems, ok := pctSchema["maxItems"].(int)
	if !ok || maxItems != 7 {
		t.Fatalf("CE-4 schema mismatch: percentages.maxItems = %v, want 7", pctSchema["maxItems"])
	}
	// Verify mathematical step-budget alignment with v.MaxSteps (32):
	// worst-case canary post-bootstrap step count = 10 + 3*k (with ConfigMap) / 9 + 3*k (without).
	if 10+3*maxItems > v.MaxSteps {
		t.Fatalf("maxItems=%d allows %d steps > MaxSteps=%d", maxItems, 10+3*maxItems, v.MaxSteps)
	}
	if 9+3*(maxItems+1) <= v.MaxSteps {
		t.Fatalf("maxItems+1=%d unexpectedly fits in MaxSteps=%d", maxItems+1, v.MaxSteps)
	}

	resolved := invPropResolveSchema(t, appSchema)
	baseApp := func(pcts []int) v.Application {
		return v.Application{
			Target:         v.Target{Namespace: "shop", App: "orders"},
			Strategy:       "canary",
			Slots:          []v.Slot{{Deployment: "orders-blue", Track: "blue"}, {Deployment: "orders-green", Track: "green"}},
			Service:        "orders",
			PreviewService: "orders-preview",
			Container:      "app",
			Port:           8080,
			MinReady:       1,
			DrainSeconds:   5,
			Route:          &v.GatewayRoute{Name: "orders-route", Gateway: "gw", Host: "orders.test", Path: "/"},
			Percentages:    pcts,
			Versions:       []v.Artifact{{Version: "v1", Image: "shop:v1", Replicas: 2}},
			Risk:           v.RiskPolicy{OnBreach: "rollback", DecisionTimeoutSeconds: 300, OnDecisionTimeout: "rollback", MaxStepPercent: 100, MaxReplicas: 10, MaxScaleDelta: 5, MaxChangedResources: 5},
		}
	}

	rng := rand.New(rand.NewPCG(4041, 2026))
	for n := 0; n <= 20; n++ {
		var pcts []int
		if n > 0 {
			pcts = make([]int, n)
			for i := range n - 1 {
				pcts[i] = min(99, (i+1)*100/(n+1)+rng.IntN(2))
			}
			pcts[n-1] = 100
		}
		val := invPropToMap(t, baseApp(pcts))
		err := resolved.Validate(val)
		if n <= 7 && err != nil {
			t.Fatalf("len(percentages)=%d (%v): Application schema rejected valid length: %v", n, pcts, err)
		}
		if n >= 8 && err == nil {
			t.Fatalf("CE-4 violation: Application schema ACCEPTED len(percentages)=%d (> maxItems=7)", n)
		}
	}

	// Verify item bounds [0, 100] enforced by schema.
	for _, bad := range [][]int{{-1, 100}, {10, 101}} {
		if err := resolved.Validate(invPropToMap(t, baseApp(bad))); err == nil {
			t.Fatalf("Application schema accepted out-of-range percentages %v", bad)
		}
	}
}

// TestProperty_OpenAPIAndOperationSchemaConsistency verifies that every operation in
// Operations has mutually consistent OpenAPI spec, JSON input/output schemas,
// Decode field masks, Validate rules, and ValidateCommand admission rules.
func TestProperty_OpenAPIAndOperationSchemaConsistency(t *testing.T) {
	doc := OpenAPI("v1.0.0-test")
	paths := doc["paths"].(map[string]schema)
	rng := rand.New(rand.NewPCG(909, 2026))

	hex64 := strings.Repeat("a", 64)
	hex64b := strings.Repeat("b", 64)
	tgt := &v.Target{Namespace: "shop", App: "orders"}
	img := "ghcr.io/acme/orders@sha256:" + hex64

	// Canonical valid Args sample for every operation in catalog.
	validSamples := map[string]Args{
		"app_inspect":          {Namespace: "shop", App: "orders", View: "summary"},
		"app_adopt":            {Input: v.Input{Target: tgt, Mode: "apply", ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "adopt live"}},
		"app_rebaseline":       {Input: v.Input{Target: tgt, Mode: "apply", ReleaseVersion: "v2", PreviewDigest: hex64, Reason: "verified live update", EvidenceRefs: []string{"incident/42"}}},
		"app_repair":           {Input: v.Input{Target: tgt, Mode: "apply", PreviewDigest: hex64, Reason: "repair drift"}},
		"release_rollback":     {Input: v.Input{Target: tgt, Reason: "rollback"}, SourceRunID: "run-1"},
		"run_watch":            {Input: v.Input{RunID: "run-1"}, Until: "action", WaitSeconds: 5},
		"run_context":          {Input: v.Input{RunID: "run-1"}, View: "summary"},
		"agent_inbox":          {View: "actionable", Limit: 10},
		"operation_submit":     {Input: v.Input{Target: tgt, Action: &v.Action{Type: "observe", Name: "orders"}}},
		"app_list":             {Limit: 20},
		"approval_get":         {Namespace: "shop", App: "orders"},
		"approval_request":     {Input: v.Input{Target: tgt, Mode: "release", ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "ship", EvidenceRefs: []string{"ci/1"}}},
		"approval_review":      {Input: v.Input{Target: tgt, Mode: "approve", ApprovalDigest: hex64, Reason: "lgtm"}},
		"run_review":           {Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, StepID: "review100", Iteration: 1, ApprovalDigest: hex64, Mode: "approve", Reason: "ok", EvidenceRefs: []string{"m/1"}}},
		"inbox_ack":            {Input: v.Input{Target: tgt, Cursor: "1.abc"}},
		"webhook_status":       {Namespace: "shop", App: "orders", Lane: "standard"},
		"webhook_control":      {Input: v.Input{Target: tgt, Mode: "migrate", FromRoute: hex64, ToRoute: hex64b, Reason: "switch", Lane: "incident"}},
		"notification_preview": {Namespace: "shop", App: "orders", EventType: "release.completed"},
		"notification_status":  {Namespace: "shop", App: "orders", Lane: "standard"},
		"notification_control": {Input: v.Input{Target: tgt, Policy: "production", Destination: "release-bot", Mode: "replay", EventID: "1.abc", FromRoute: hex64, ToRoute: hex64, Reason: "redrive", Lane: "standard"}},
		"event_subscribe":      {Input: v.Input{Target: tgt, Subscription: "ops", EventTypes: []string{"release.completed"}, Cursor: "latest"}},
		"event_unsubscribe":    {Input: v.Input{Target: tgt, Subscription: "ops"}},
		"retention_status":     {Namespace: "shop", App: "orders"},
		"archive_list":         {Namespace: "shop", App: "orders", Category: "runs"},
		"rollback_readiness":   {Namespace: "shop", App: "orders"},
		"artifact_list":        {Namespace: "shop", App: "orders"},
		"artifact_register":    {Input: v.Input{Target: tgt, ReleaseVersion: "v1.0.0", Image: img}},
		"app_control":          {Input: v.Input{Target: tgt, Mode: "suspended", AppDigest: hex64, Reason: "maintenance"}},
		"release_history":      {Namespace: "shop", App: "orders"},
		"release_plan":         {Input: v.Input{ReleaseVersion: "v1"}, Namespace: "shop", App: "orders"},
		"release_submit":       {Input: v.Input{Target: tgt, ReleaseVersion: "v1", PreviewDigest: hex64}},
		"run_decide":           {Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed", Reason: "green", EvidenceRefs: []string{"m/1"}}},
		"run_coordinate":       {Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Mode: "claim", Reason: "owning", LeaseSeconds: 60}},
		"run_control":          {Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Control: "pause"}},
		"run_revision":         {Input: v.Input{RunID: "run-1"}, Revision: 1},
		"request_get":          {RequestID: "20261226T073000Z-orders-01"},
		"target_get":           {Namespace: "shop", App: "orders"},
		"run_list":             {Limit: 10},
		"request_list":         {View: "recent", Limit: 10},
		"request_local":        {Limit: 10},
		"identity_get":         {View: "permissions"},
	}
	template := validSamples["app_rebaseline"]
	template.ApprovalDigest = hex64b
	validSamples["app_reconcile_template"] = template

	for _, op := range Operations {
		sp := opIndex[op.Name]
		if sp == nil {
			t.Fatalf("operation %s missing from opIndex", op.Name)
		}
		if got, ok := Lookup(op.Name); !ok || got != op {
			t.Fatalf("Lookup(%s) = (%+v, %v), want %+v", op.Name, got, ok, op)
		}

		// 1. All 3 schemas (input, success, output) must compile cleanly.
		inResolved := invPropResolveSchema(t, op.Schema())
		_ = invPropResolveSchema(t, op.successSchema())
		_ = invPropResolveSchema(t, op.OutputSchema())

		// 2. Exact bijection between Schema() properties/required and opSpec bitmasks.
		props := op.Schema()["properties"].(schema)
		if len(props) != len(sp.names) {
			t.Fatalf("%s: schema has %d properties, opSpec has %d names", op.Name, len(props), len(sp.names))
		}
		for propName := range props {
			bit, ok := argBits[propName]
			if !ok || sp.allowed&(1<<bit) == 0 {
				t.Fatalf("%s: schema property %q not in allowed bitmask", op.Name, propName)
			}
		}
		for _, field := range sp.names {
			if _, ok := props[field]; !ok {
				t.Fatalf("%s: allowed field %q missing from input Schema()", op.Name, field)
			}
		}
		reqFields := As[[]string](op.Schema()["required"])
		for _, rf := range reqFields {
			bit := argBits[rf]
			if sp.required&(1<<bit) == 0 {
				t.Fatalf("%s: schema required field %q not in required bitmask", op.Name, rf)
			}
		}
		for _, rf := range strings.Fields(sp.req) {
			if !slices.Contains(reqFields, rf) {
				t.Fatalf("%s: required field %q missing from Schema().required", op.Name, rf)
			}
		}

		// 3. OpenAPI alignment for every HTTP operation.
		if op.Method != "LOCAL" {
			pathItem, ok := paths[op.Path]
			if !ok {
				t.Fatalf("%s: path %s missing from OpenAPI", op.Name, op.Path)
			}
			methodSpec, ok := pathItem[strings.ToLower(op.Method)].(schema)
			if !ok || methodSpec["operationId"] != op.Name {
				t.Fatalf("%s: OpenAPI method %s %s mismatch: %#v", op.Name, op.Method, op.Path, methodSpec)
			}
			resps := methodSpec["responses"].(schema)
			if resps["200"] == nil || resps["default"] == nil {
				t.Fatalf("%s: OpenAPI missing 200 or default response", op.Name)
			}
			if op.Kind != "" && resps["202"] == nil {
				t.Fatalf("%s: mutating op missing 202 response in OpenAPI", op.Name)
			}
			if op.Method != "GET" {
				body := methodSpec["requestBody"].(schema)["content"].(schema)["application/json"].(schema)["schema"].(schema)
				if body["additionalProperties"] != false {
					t.Fatalf("%s: OpenAPI requestBody must have additionalProperties=false", op.Name)
				}
				_ = invPropResolveSchema(t, body)
			}
		}

		// 4. Sample payload passes Schema() + Decode + Validate + ValidateCommand (for mutating ops).
		sample, ok := validSamples[op.Name]
		if !ok {
			t.Fatalf("missing canonical test sample for operation %s (catalog changed?)", op.Name)
		}
		rawBytes, err := json.Marshal(sample)
		if err != nil {
			t.Fatalf("%s: marshal sample: %v", op.Name, err)
		}
		if err := inResolved.Validate(invPropToMap(t, sample)); err != nil {
			t.Fatalf("%s: valid sample rejected by input Schema(): %v", op.Name, err)
		}
		var decoded Args
		if err := op.Decode(rawBytes, &decoded); err != nil {
			t.Fatalf("%s: valid sample rejected by Decode(): %v", op.Name, err)
		}
		if err := op.Validate(decoded); err != nil {
			t.Fatalf("%s: valid sample rejected by Validate(): %v", op.Name, err)
		}
		if op.Kind != "" && !op.Preview(decoded) {
			cmd := op.Command(decoded)
			if err := ValidateCommand(cmd); err != nil {
				t.Fatalf("%s: valid sample rejected by ValidateCommand(): %v", op.Name, err)
			}
		}

		// 5. Injecting an unknown field is rejected by BOTH Schema() and Decode().
		m := invPropToMap(t, sample)
		m["__unknown_prop__"] = "evil"
		if err := inResolved.Validate(m); err == nil {
			t.Fatalf("%s: input Schema() accepted unknown field", op.Name)
		}
		badRaw, _ := json.Marshal(m)
		var dst Args
		if err := op.Decode(badRaw, &dst); err == nil {
			t.Fatalf("%s: Decode() accepted unknown field", op.Name)
		}

		// 6. Injecting a disallowed known arg field is rejected by Decode() AND Validate().
		var disallowed []string
		for _, name := range argBitNames {
			if sp.allowed&(1<<argBits[name]) == 0 {
				disallowed = append(disallowed, name)
			}
		}
		if len(disallowed) > 0 {
			pick := disallowed[rng.IntN(len(disallowed))]
			m2 := invPropToMap(t, sample)
			m2[pick] = "unexpected"
			badRaw2, _ := json.Marshal(m2)
			var dst2 Args
			if err := op.Decode(badRaw2, &dst2); err == nil {
				t.Fatalf("%s: Decode() accepted disallowed field %q", op.Name, pick)
			}
		}

		// 7. Omitting any required field is rejected by BOTH Schema() and Validate().
		for _, rf := range reqFields {
			m3 := invPropToMap(t, sample)
			delete(m3, rf)
			if err := inResolved.Validate(m3); err == nil {
				t.Fatalf("%s: input Schema() accepted payload missing required field %q", op.Name, rf)
			}
			raw3, _ := json.Marshal(m3)
			var dst3 Args
			if err := op.Decode(raw3, &dst3); err == nil {
				if err := op.Validate(dst3); err == nil {
					t.Fatalf("%s: Validate() accepted payload missing required field %q", op.Name, rf)
				}
			}
		}
	}

	// 8. ValidateCommand rejects every disallowed field injected into every command kind.
	for kind, sp := range kindInfo {
		var cmd v.Command
		cmd.Kind = kind
		if sp.allowed&(1<<argBits["reason"]) == 0 {
			cmd.Input.Reason = "bad"
		} else if sp.allowed&(1<<argBits["image"]) == 0 {
			cmd.Input.Image = img
		} else {
			cmd.Input.Assignee = "bob"
		}
		err := ValidateCommand(cmd)
		var fault *v.Error
		if !errors.As(err, &fault) || fault.Status != 422 || fault.Code != "INVALID_PLAN" {
			t.Fatalf("ValidateCommand(%s) with disallowed field returned %v, want 422 INVALID_PLAN", kind, err)
		}
	}
}
