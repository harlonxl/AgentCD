package v1alpha1

import "regexp"

// TemplateReview binds an explicitly reviewed change to two complete Pod
// templates. Only the digests and the volume name are kept in audit records.
type TemplateReview struct {
	PreviousDigest     string `json:"previousDigest"`
	ProposedDigest     string `json:"proposedDigest"`
	StartupProbeDigest string `json:"startupProbeDigest,omitempty"`
	VolumeName         string `json:"volumeName,omitempty"`
	VolumeDigest       string `json:"volumeDigest,omitempty"`
	MountDigest        string `json:"mountDigest,omitempty"`
}

var (
	templateDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)
	templateVolume = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
)

// Validate checks the shape of a review. The executor must independently
// verify each digest against the exact reviewed template fields.
func (r *TemplateReview) Validate() error {
	if r == nil || !templateDigest.MatchString(r.PreviousDigest) || !templateDigest.MatchString(r.ProposedDigest) || r.PreviousDigest == r.ProposedDigest {
		return Err(422, "INVALID_PLAN", "templateReview requires distinct previous and proposed template digests")
	}
	if r.StartupProbeDigest != "" && !templateDigest.MatchString(r.StartupProbeDigest) {
		return Err(422, "INVALID_PLAN", "invalid templateReview startup probe digest")
	}
	if r.VolumeName != "" || r.VolumeDigest != "" || r.MountDigest != "" {
		if len(r.VolumeName) > 63 || !templateVolume.MatchString(r.VolumeName) || !templateDigest.MatchString(r.VolumeDigest) || !templateDigest.MatchString(r.MountDigest) {
			return Err(422, "INVALID_PLAN", "templateReview requires a valid volume name and both volume and mount digests")
		}
	} else if r.StartupProbeDigest == "" {
		return Err(422, "INVALID_PLAN", "templateReview requires a startup probe or volume and mount")
	}
	return nil
}

// RebaselinePolicy identifies a public literal in the main container. When
// InitContainer is set, the named loader must share the very same pin.
type RebaselinePolicy struct {
	TemplateReview *TemplateReview   `json:"templateReview,omitempty"`
	VersionEnv     string            `json:"versionEnv"`
	InitContainer  string            `json:"initContainer,omitempty"`
	Pins           map[string]string `json:"pins,omitempty"`
}

func (p *RebaselinePolicy) Pin(version string) string {
	if p != nil && len(p.Pins) > 0 {
		return p.Pins[version]
	}
	return version
}

// PreservesBinding allows a legacy baseline to opt in. Once verified, the
// loader and its variable must be declared again on each new confirmation.
func (p *RebaselinePolicy) PreservesBinding(ref VersionRef) bool {
	if ref.InitContainer != "" && (p == nil || p.InitContainer != ref.InitContainer) {
		return false
	}
	return ref.VersionEnv == "" || p == nil || p.VersionEnv == ref.VersionEnv
}

// ExternalPin keeps version identity after its release leaves the rollback
// window. A normal image-only release cannot reproduce this artifact.
type ExternalPin struct {
	ImageHash string `json:"imageHash"`
	Identity  string `json:"identity"`
}

type BackendReadiness struct {
	Service  string   `json:"service"`
	UID      string   `json:"uid"`
	Ready    int      `json:"ready"`
	Required int      `json:"required"`
	PodUIDs  []string `json:"podUids"`
}

type RebaselineObservation struct {
	Proposed    VersionRef         `json:"proposed"`
	Differences []Difference       `json:"differences"`
	Backends    []BackendReadiness `json:"backends"`
	LiveDigest  string             `json:"liveDigest"`
}

// RebaselinePlan is also the immutable audit snapshot. Previous is evidence
// of the superseded baseline and must never be used as a rollback target.
type RebaselinePlan struct {
	RebaselineObservation
	Target            Target     `json:"target"`
	Previous          VersionRef `json:"previous"`
	Generation        int64      `json:"generation"`
	AppDigest         string     `json:"appDigest"`
	PreviewDigest     string     `json:"previewDigest,omitempty"`
	EvidenceRefs      []string   `json:"evidenceRefs"`
	RollbackAvailable bool       `json:"rollbackAvailable"`
	Allowed           bool       `json:"allowed"`
}
