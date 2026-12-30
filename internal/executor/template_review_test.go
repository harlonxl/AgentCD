package executor

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

func templateFixture(t *testing.T, loader string, probe, mount bool) (*rebaselineFixture, *Kubernetes) {
	t.Helper()
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", loader)
	if loader == "" {
		f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "ARTIFACT"}
	}
	f.rollout("1", "shop:v1", "v1")
	review := &v.TemplateReview{PreviousDigest: f.templateHash()}
	f.rollout("2", "shop:v1", "v2")
	f.editLoader(func(spec M) {
		ct := spec["containers"].([]any)[0].(M)
		if probe {
			ct["startupProbe"] = M{"exec": M{"command": []any{"private-command"}}}
			review.StartupProbeDigest = v.Digest(ct["startupProbe"])
		}
		if mount {
			vol := M{"name": "metrics", "secret": M{"secretName": "private-source", "defaultMode": int64(288), "optional": true, "items": []any{M{"key": "private-key", "path": "private-file"}}}}
			m := M{"name": "metrics", "mountPath": "/private-directory", "readOnly": true}
			spec["volumes"], ct["volumeMounts"] = []any{vol}, []any{m}
			review.VolumeName, review.VolumeDigest, review.MountDigest = "metrics", v.Digest(vol), v.Digest(m)
		}
	})
	review.ProposedDigest = f.templateHash()
	f.app.Rebaseline.TemplateReview = review
	return f, &Kubernetes{Client: f.client, DB: f.db}
}

func (f *rebaselineFixture) templateHash() string {
	return v.Digest(f.get("deployments", "blue")["spec"].(M)["template"])
}

func TestTemplateReconciliation(t *testing.T) {
	for _, tc := range []struct {
		name, loader string
		probe, mount bool
	}{
		{"probe", "", true, false},
		{"mount", "fetch", false, true},
		{"both", "fetch", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, k := templateFixture(t, tc.loader, tc.probe, tc.mount)
			ctx := t.Context()
			pod := f.get("pods", "1")
			ct := pod["spec"].(M)["containers"].([]any)[0].(M)
			ct["terminationMessagePolicy"], ct["terminationMessagePath"], ct["resources"] = "File", "/dev/termination-log", M{}
			f.put("pods", "1", pod)
			before := v.Digest([]any{f.objects, f.old, f.app})
			f.inspect(t, "REBASELINE_CONFLICT")
			out, secret, err := k.InspectTemplateReconciliation(ctx, f.app, f.old, "v2")
			if err != nil {
				t.Fatal(err)
			}
			ref, review := out.Proposed, f.app.Rebaseline.TemplateReview
			if ref.TemplateReview == nil || *ref.TemplateReview != *review || ref.TemplateReview == review || ref.VersionPin != "v2" || len(out.Backends) != 2 || (tc.mount && secret != "private-source") || (!tc.mount && secret != "") {
				t.Fatal("incomplete proof")
			}
			expected := map[string]string{}
			if tc.probe {
				expected["spec.template.spec.containers[gateway].startupProbe"] = review.StartupProbeDigest
			}
			if tc.mount {
				expected["spec.template.spec.containers[gateway].volumeMounts[metrics]"] = review.MountDigest
				expected["spec.template.spec.volumes[metrics]"] = review.VolumeDigest
			}
			for _, d := range out.Differences {
				if strings.HasSuffix(d.Field, "env[ARTIFACT].value") {
					continue
				}
				if d.Expected != "absent" || d.Actual == "" || d.Actual != expected[d.Field] || d.Repairable {
					t.Fatal("unexpected template diff")
				}
				delete(expected, d.Field)
			}
			raw, err := json.Marshal(out)
			if err != nil || len(expected) > 0 || strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "never-export-this") {
				t.Fatal("incomplete or unredacted observation")
			}
			if again, _, err := k.InspectTemplateReconciliation(ctx, f.app, f.old, "v2"); err != nil || v.Digest(again) != v.Digest(out) || v.Digest([]any{f.objects, f.old, f.app}) != before || len(f.puts) > 0 {
				t.Fatal("preview must be deterministic and read-only")
			}
			f.app.Rebaseline = nil
			if err := k.CheckStable(ctx, f.app, ref); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTemplateReconciliationRejectsUnprovenChanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*v.TemplateReview, M, M, M, M)
	}{
		{"wrong prior digest", func(r *v.TemplateReview, s, ct, vol, m M) { r.PreviousDigest = v.Digest("other") }},
		{"wrong probe", func(r *v.TemplateReview, s, ct, vol, m M) { r.StartupProbeDigest = v.Digest("other") }},
		{"wrong mount", func(r *v.TemplateReview, s, ct, vol, m M) { r.MountDigest = v.Digest("other") }},
		{"wrong volume", func(r *v.TemplateReview, s, ct, vol, m M) { r.VolumeDigest = v.Digest("other") }},
		{"unreviewed probe", func(r *v.TemplateReview, s, ct, vol, m M) { r.StartupProbeDigest = "" }},
		{"partial review", func(r *v.TemplateReview, s, ct, vol, m M) { r.VolumeDigest = "" }},
		{"unrelated change", func(r *v.TemplateReview, s, ct, vol, m M) { s["hostNetwork"] = true }},
		{"missing probe", func(r *v.TemplateReview, s, ct, vol, m M) { delete(ct, "startupProbe") }},
		{"writable", func(r *v.TemplateReview, s, ct, vol, m M) { m["readOnly"] = false; r.MountDigest = v.Digest(m) }},
		{"root mount", func(r *v.TemplateReview, s, ct, vol, m M) { m["mountPath"] = "/"; r.MountDigest = v.Digest(m) }},
		{"overlap root", func(r *v.TemplateReview, s, ct, vol, m M) {
			ct["volumeMounts"] = []any{M{"name": "root", "mountPath": "/"}, m}
		}},
		{"mixed source", func(r *v.TemplateReview, s, ct, vol, m M) {
			vol["hostPath"] = M{"path": "/"}
			r.VolumeDigest = v.Digest(vol)
		}},
		{"non Secret", func(r *v.TemplateReview, s, ct, vol, m M) {
			delete(vol, "secret")
			vol["configMap"] = M{"name": "other"}
			r.VolumeDigest = v.Digest(vol)
		}},
		{"duplicate mount", func(r *v.TemplateReview, s, ct, vol, m M) { ct["volumeMounts"] = []any{m, m} }},
		{"duplicate volume", func(r *v.TemplateReview, s, ct, vol, m M) { s["volumes"] = []any{vol, vol} }},
		{"shared with init", func(r *v.TemplateReview, s, ct, vol, m M) {
			s["initContainers"].([]any)[0].(M)["volumeMounts"] = []any{m}
		}},
		{"alias", func(r *v.TemplateReview, s, ct, vol, m M) {
			s["volumes"] = []any{vol, M{"name": "alias", "secret": vol["secret"]}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, k := templateFixture(t, "fetch", true, true)
			r := f.app.Rebaseline.TemplateReview
			f.editLoader(func(s M) {
				ct := s["containers"].([]any)[0].(M)
				tc.change(r, s, ct, s["volumes"].([]any)[0].(M), ct["volumeMounts"].([]any)[0].(M))
			})
			r.ProposedDigest = f.templateHash()
			_, secret, err := k.InspectTemplateReconciliation(t.Context(), f.app, f.old, "v2")
			assertCode(t, err, "REBASELINE_CONFLICT")
			if secret != "" || strings.Contains(err.Error(), "private-") || len(f.puts) != 0 {
				t.Fatal("exposed values or wrote to the cluster")
			}
		})
	}
}

func TestTemplateReconciliationChecksPodsDuringPatrolAndRollback(t *testing.T) {
	f, k := templateFixture(t, "fetch", true, true)
	ctx := t.Context()
	out, _, err := k.InspectTemplateReconciliation(ctx, f.app, f.old, "v2")
	if err != nil {
		t.Fatal(err)
	}
	stable := out.Proposed
	task := &Task{ApplicationContainer: f.app.Container, Target: f.app.Target, Release: &v.ReleaseRecord{Stable: &stable}, Protect: &v.Availability{Services: f.app.ServiceNames()}, Undo: &v.Change{}}
	route := func() error {
		return c.Try(func() { k.routingPods(ctx, task, res("Service", "secondary"), "uid-secondary", M{"secondary": "yes"}) })
	}
	if err := route(); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"containers", "initContainers", "ephemeralContainers", "volumes", "startupProbe", "volumeMounts"} {
		t.Run(field, func(t *testing.T) {
			pod := f.get("pods", "2")
			defer f.put("pods", "2", f.get("pods", "2"))
			spec := pod["spec"].(M)
			main := spec["containers"].([]any)[0].(M)
			switch field {
			case "startupProbe", "volumeMounts":
				delete(main, field)
			case "volumes":
				spec[field].([]any)[0].(M)["secret"] = M{"secretName": "private-injected"}
			default:
				spec[field] = append(at[[]any](spec, field), M{"name": "extra", "image": "shop:extra", "volumeMounts": main["volumeMounts"]})
			}
			f.put("pods", "2", pod)
			_, secret, err := k.InspectTemplateReconciliation(ctx, f.app, f.old, "v2")
			assertCode(t, err, "REBASELINE_CONFLICT")
			if secret != "" {
				t.Fatal("failed inspection returned a secret name")
			}
			app := f.app
			app.Rebaseline = nil
			assertCode(t, k.CheckStable(ctx, app, stable), "RESOURCE_DRIFT")
			assertCode(t, route(), "RESOURCE_DRIFT")
			view, err := k.ObserveStable(ctx, app, stable)
			if err != nil || view.Status != "Drifted" || view.Health != "Unhealthy" || !slices.ContainsFunc(view.Differences, func(d v.Difference) bool { return d.Field == "runningTemplate" && !d.Repairable }) {
				t.Fatal("patrol missed admission-time drift")
			}
		})
	}
}

func TestTemplateReconciliationPreservesConfirmedFields(t *testing.T) {
	f, k := templateFixture(t, "", true, false)
	ctx := t.Context()
	out, _, err := k.InspectTemplateReconciliation(ctx, f.app, f.old, "v2")
	if err != nil {
		t.Fatal(err)
	}
	f.app.Versions = append(f.app.Versions, v.Artifact{Version: "v3", Image: "shop:v1", Replicas: 2})
	f.editLoader(func(s M) {
		s["containers"].([]any)[0].(M)["env"].([]any)[0].(M)["value"] = "v3"
	})
	_, _, err = k.InspectTemplateReconciliation(ctx, f.app, out.Proposed, "v3")
	assertCode(t, err, "REBASELINE_CONFLICT")
	f.app.Rebaseline = nil
	next, err := k.InspectRebaseline(ctx, f.app, out.Proposed, "v3")
	if err != nil || next.Proposed.TemplateReview == nil || *next.Proposed.TemplateReview != *out.Proposed.TemplateReview {
		t.Fatal("normal pin change lost review", err)
	}
	pod := f.get("pods", "1")
	delete(pod["spec"].(M)["containers"].([]any)[0].(M), "startupProbe")
	f.put("pods", "1", pod)
	assertCode(t, k.CheckStable(ctx, f.app, next.Proposed), "RESOURCE_DRIFT")
}

// An already mounted sibling is part of the old fingerprint. The reviewed
// entry may appear at any index, but removing it must leave the rest intact.
func TestTemplateReconciliationPreservesExistingFields(t *testing.T) {
	for _, tc := range []struct {
		name, oldPath string
		reject        bool
	}{
		{"sibling", "/other", false},
		{"parent root", "/", true},
		{"child", "/private-directory/sub", true},
		{"replacement", "/other", true},
		{"shared secret", "/other", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, k := templateFixture(t, "", true, true)
			ctx := t.Context()
			addOld := func(spec M) {
				ct := spec["containers"].([]any)[0].(M)
				if tc.name == "shared secret" {
					ct["envFrom"] = []any{M{"prefix": "OLD_", "secretRef": M{"name": "private-source"}}}
				}
				spec["volumes"] = append(at[[]any](spec, "volumes"), M{"name": "sibling", "emptyDir": M{}})
				ct["volumeMounts"] = append(at[[]any](ct, "volumeMounts"), M{"name": "sibling", "mountPath": tc.oldPath})
			}
			f.editLoader(addOld)
			f.app.Rebaseline.TemplateReview.ProposedDigest = f.templateHash()
			live := f.objects
			f.reset()
			f.rollout("1", "shop:v1", "v1")
			f.editLoader(addOld)
			if tc.name == "replacement" {
				f.editLoader(func(spec M) {
					spec["containers"].([]any)[0].(M)["startupProbe"] = M{"httpGet": M{"path": "/health", "port": int64(8080)}}
				})
			}
			f.app.Rebaseline.TemplateReview.PreviousDigest = f.templateHash()
			old, err := k.InspectAdoption(ctx, f.app, "v1")
			if err != nil {
				t.Fatal(err)
			}
			f.objects = live
			_, _, err = k.InspectTemplateReconciliation(ctx, f.app, old, "v2")
			if tc.reject {
				assertCode(t, err, "REBASELINE_CONFLICT")
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTemplateReconciliationRequiresBothDigestsAndAdoptedFingerprint(t *testing.T) {
	f, k := templateFixture(t, "", true, false)
	ctx := t.Context()
	review := f.app.Rebaseline.TemplateReview
	blocked := func() {
		t.Helper()
		_, _, err := k.InspectTemplateReconciliation(ctx, f.app, f.old, "v2")
		assertCode(t, err, "REBASELINE_CONFLICT")
	}
	f.app.Rebaseline.TemplateReview = nil
	blocked()
	f.app.Rebaseline.TemplateReview = review
	review.ProposedDigest = v.Digest("wrong")
	blocked()
	review.ProposedDigest = f.templateHash()
	dep := f.get("deployments", "blue")
	dep["spec"].(M)["minReadySeconds"] = int64(5)
	f.put("deployments", "blue", dep)
	blocked()
}
