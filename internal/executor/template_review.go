package executor

import (
	"maps"
	"path"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	core "k8s.io/api/core/v1"
)

func templateConflict() error {
	return v.Err(409, "REBASELINE_CONFLICT", "the template or a serving Pod does not match the reviewed additions")
}

var workloadGroups = []string{"containers", "initContainers", "ephemeralContainers"}

// Scheduling changes the surrounding Pod spec. Compare all containers and
// volumes after normalizing only the default termination fields and empty
// resource requirements. Never normalize probes, mounts or Secret references.
func workloadDigest(spec M) string {
	fields := M{"volumes": spec["volumes"]}
	for _, group := range workloadGroups {
		items := slices.Clone(at[[]any](spec, group))
		for i, raw := range items {
			ct := maps.Clone(c.As[M](raw))
			if ct["terminationMessagePolicy"] == string(core.TerminationMessageReadFile) {
				delete(ct, "terminationMessagePolicy")
			}
			if ct["terminationMessagePath"] == core.TerminationMessagePathDefault {
				delete(ct, "terminationMessagePath")
			}
			if resources, ok := ct["resources"].(M); ok && len(resources) == 0 {
				delete(ct, "resources")
			}
			items[i] = ct
		}
		fields[group] = items
	}
	return v.Digest(fields)
}

// reverseReview mutates only the private reconstruction of the old template.
// Removing the approved fields must reproduce both the old template digest and
// the previously adopted full Deployment fingerprint.
func reverseReview(spec M, main string, review v.TemplateReview) string {
	conflict := templateConflict()
	var target M
	containers := map[string]M{}
	for _, group := range workloadGroups {
		for _, raw := range at[[]any](spec, group) {
			ct := c.As[M](raw)
			name := at[string](ct, "name")
			c.Ensure(name != "" && containers[name] == nil, conflict)
			containers[name] = ct
			if name == main && group == "containers" {
				target = ct
			}
		}
	}
	c.Ensure(target != nil, conflict)
	if review.StartupProbeDigest != "" {
		probe := at[M](target, "startupProbe")
		c.Ensure(len(probe) > 0 && v.Digest(probe) == review.StartupProbeDigest, conflict)
		delete(target, "startupProbe")
	}
	if review.VolumeName == "" {
		return ""
	}
	volume := removeReviewed(spec, "volumes", review.VolumeName, review.VolumeDigest)
	mount := removeReviewed(target, "volumeMounts", review.VolumeName, review.MountDigest)
	source := at[M](volume, "secret")
	secret := at[string](source, "secretName")
	dir := at[string](mount, "mountPath")
	c.Ensure(len(volume) == 2 && secret != "" &&
		mount["readOnly"] == true && path.IsAbs(dir) && path.Clean(dir) == dir && dir != "/" &&
		mount["subPath"] == nil && mount["subPathExpr"] == nil && mount["mountPropagation"] == nil, conflict)
	// The reviewed Secret must not be accessible through another volume,
	// container, environment reference, or device.
	for _, raw := range at[[]any](spec, "volumes") {
		other := c.As[M](raw)
		c.Ensure(at[M](other, "secret")["secretName"] != secret, conflict)
		for _, src := range at[[]any](at[M](other, "projected"), "sources") {
			c.Ensure(at[M](c.As[M](src), "secret")["name"] != secret, conflict)
		}
	}
	for name, ct := range containers {
		for _, m := range at[[]any](ct, "volumeMounts") {
			other := c.As[M](m)
			otherDir := path.Clean(at[string](other, "mountPath"))
			c.Ensure(other["name"] != review.VolumeName && (name != main || (otherDir != "/" &&
				!strings.HasPrefix(otherDir+"/", dir+"/") && !strings.HasPrefix(dir+"/", otherDir+"/"))), conflict)
		}
		for _, dev := range at[[]any](ct, "volumeDevices") {
			c.Ensure(c.As[M](dev)["name"] != review.VolumeName, conflict)
		}
		for _, e := range at[[]any](ct, "env") {
			c.Ensure(at[M](at[M](c.As[M](e), "valueFrom"), "secretKeyRef")["name"] != secret, conflict)
		}
		for _, e := range at[[]any](ct, "envFrom") {
			c.Ensure(at[M](c.As[M](e), "secretRef")["name"] != secret, conflict)
		}
	}
	return secret
}

func removeReviewed(parent M, field, name, digest string) M {
	items := at[[]any](parent, field)
	index := -1
	for i, raw := range items {
		if c.As[M](raw)["name"] == name {
			c.Ensure(index == -1 && v.Digest(raw) == digest, templateConflict())
			index = i
		}
	}
	c.Ensure(index >= 0, templateConflict())
	entry := c.As[M](items[index])
	if len(items) == 1 {
		delete(parent, field)
	} else {
		parent[field] = slices.Delete(items, index, index+1)
	}
	return entry
}
