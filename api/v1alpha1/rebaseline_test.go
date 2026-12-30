package v1alpha1

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestTemplateReviewValidation(t *testing.T) {
	base := TemplateReview{PreviousDigest: Digest("old"), ProposedDigest: Digest("new")}
	probe := base
	probe.StartupProbeDigest = Digest("probe")
	volume := base
	volume.VolumeName, volume.VolumeDigest, volume.MountDigest = "telemetry-0", Digest("volume"), Digest("mount")
	both := volume
	both.StartupProbeDigest = probe.StartupProbeDigest
	for _, r := range []TemplateReview{probe, volume, both} {
		if err := r.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	if (*TemplateReview)(nil).Validate() == nil || base.Validate() == nil {
		t.Fatal("accepted missing or empty review")
	}
	for _, tc := range []struct {
		name   string
		change func(*TemplateReview)
	}{
		{"missing previous", func(r *TemplateReview) { r.PreviousDigest = "" }},
		{"missing proposed", func(r *TemplateReview) { r.ProposedDigest = "" }},
		{"same digest", func(r *TemplateReview) { r.PreviousDigest = r.ProposedDigest }},
		{"upper case", func(r *TemplateReview) { r.ProposedDigest = strings.Repeat("F", 64) }},
		{"nonhex", func(r *TemplateReview) { r.StartupProbeDigest = strings.Repeat("g", 64) }},
		{"short", func(r *TemplateReview) { r.VolumeDigest = r.VolumeDigest[:63] }},
		{"prefix", func(r *TemplateReview) { r.MountDigest = "sha256:" + r.MountDigest }},
		{"no name", func(r *TemplateReview) { r.VolumeName = "" }},
		{"no volume", func(r *TemplateReview) { r.VolumeDigest = "" }},
		{"no mount", func(r *TemplateReview) { r.MountDigest = "" }},
		{"name alone", func(r *TemplateReview) { r.VolumeDigest, r.MountDigest = "", "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := both
			tc.change(&r)
			if r.Validate() == nil {
				t.Fatal("accepted invalid review")
			}
		})
	}
	for _, name := range []string{"-a", "a-", "a.b", "Probe", "a_b", strings.Repeat("a", 64)} {
		r := both
		r.VolumeName = name
		if r.Validate() == nil {
			t.Errorf("accepted volume %q", name)
		}
	}
}

func TestTemplateReviewAuditRoundTrip(t *testing.T) {
	review := TemplateReview{PreviousDigest: Digest("old"), ProposedDigest: Digest("new"), StartupProbeDigest: Digest("probe")}
	policy := RebaselinePolicy{VersionEnv: "BUILD"}
	before := Digest(policy)
	if strings.Contains(string(rawJSON(policy)), "templateReview") || strings.Contains(string(rawJSON(VersionRef{})), "templateReview") {
		t.Fatal("legacy objects must omit templateReview")
	}
	policy.TemplateReview = &review
	if Digest(policy) == before {
		t.Fatal("policy digest does not cover review")
	}
	ref := VersionRef{Version: "v2", TemplateReview: policy.TemplateReview}
	var restored VersionRef
	if err := json.Unmarshal(rawJSON(ref), &restored); err != nil || restored.TemplateReview == nil || *restored.TemplateReview != review {
		t.Fatal("review did not survive a version reference round trip")
	}
	for _, item := range []any{ref, policy} {
		var wire struct {
			Review map[string]string `json:"templateReview"`
		}
		if err := json.Unmarshal(rawJSON(item), &wire); err != nil || len(wire.Review) != 3 ||
			wire.Review["previousDigest"] != review.PreviousDigest ||
			wire.Review["proposedDigest"] != review.ProposedDigest ||
			wire.Review["startupProbeDigest"] != review.StartupProbeDigest {
			t.Fatal("unexpected probe-only review fields")
		}
	}
}
