package executor

import (
	"context"
	"fmt"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/policy"
)

// Reuse the adoption reads so the digest, readiness checks and proposed
// fingerprints all describe the same objects. No adoption claims are created.
func (k *Kubernetes) InspectRebaseline(ctx context.Context, app v.Application, previous v.VersionRef, version string) (v.RebaselineObservation, error) {
	out, _, err := k.inspectRebaseline(ctx, app, previous, version, false)
	return out, err
}

// InspectTemplateReconciliation returns the referenced Secret name separately
// for controller authorization. Never include it in the observation or errors.
func (k *Kubernetes) InspectTemplateReconciliation(ctx context.Context, app v.Application, previous v.VersionRef, version string) (v.RebaselineObservation, string, error) {
	return k.inspectRebaseline(ctx, app, previous, version, true)
}

func (k *Kubernetes) inspectRebaseline(ctx context.Context, app v.Application, previous v.VersionRef, version string, reconcile bool) (out v.RebaselineObservation, secret string, err error) {
	defer c.Catch(&err)
	c.Ensure(previous.Adopted != nil && version != "" && version != previous.Version, v.Err(409, "REBASELINE_CONFLICT", "choose a new version for an adopted stable application"))
	proof := rebaselineCheck{previous: previous, revisions: map[string]string{}}
	if reconcile {
		c.Ensure(previous.TemplateReview == nil, v.Err(409, "REBASELINE_CONFLICT", "this baseline already has a reviewed template"))
		cfg := app.Rebaseline
		c.Ensure(cfg != nil && cfg.VersionEnv != "" && cfg.TemplateReview.Validate() == nil, templateConflict())
		proof.review = cfg.TemplateReview
	}
	ref := k.inspectAdoption(ctx, app, version, &proof)
	c.Ensure(len(previous.Adopted.Resources) == len(ref.Adopted.Resources), v.Err(409, "REBASELINE_CONFLICT", "the adopted resource set changed"))
	for _, b := range ref.Adopted.Resources {
		old := proof.original(b.Resource, b.UID)
		c.Ensure(b.Resource.Kind == "Deployment" || b == old, v.Err(409, "REBASELINE_CONFLICT", "%s changed outside the application artifact", b.Resource))
		row, binding, ok := k.bindingOf(ctx, app.Target, b.Resource)
		c.Ensure(ok && binding.UID == b.UID && binding.RetiredUID == "", v.Err(409, "OWNERSHIP_CONFLICT", "%s is no longer bound to the adopted UID", b.Resource))
		if b.Resource.Kind == "Service" {
			selector := ref.Adopted.SelectorDigestFor(b.Resource.Name)
			c.Ensure(selector == previous.Adopted.SelectorDigestFor(b.Resource.Name) && binding.Original != nil && binding.Original.SelectorDigest == selector && binding.Original.DeploymentUID == proof.deploymentUID, v.Err(409, "OWNERSHIP_CONFLICT", "%s no longer has its original backend", b.Resource))
		}
		proof.revisions["binding/"+row.Name] = v.Digest([]any{row.UID, row.Version, binding})
	}
	proof.Proposed.Adopted = ref.Adopted
	proof.LiveDigest = v.Digest([]any{proof.revisions, ref.Adopted, proof.Backends})
	return proof.RebaselineObservation, proof.secret, nil
}

type rebaselineCheck struct {
	v.RebaselineObservation
	previous      v.VersionRef
	review        *v.TemplateReview
	secret        string
	workload      string
	revisions     map[string]string
	deploymentUID string
	imageID       string
	loader        initLoader
	pods          map[string]*obj
}

func (p *rebaselineCheck) original(r v.Resource, id string) v.Baseline {
	for _, b := range p.previous.Adopted.Resources {
		if b.Resource == r && b.UID == id && id != "" {
			return b
		}
	}
	c.Check(v.Err(409, "OWNERSHIP_CONFLICT", "%s is not the originally adopted object", r))
	return v.Baseline{}
}

func (p *rebaselineCheck) track(o *obj) {
	key := o.GetKind() + "/" + o.GetName()
	c.Ensure(!del(o) && uid(o) != "", v.Err(409, "OWNERSHIP_CONFLICT", "%s is missing its UID or being deleted", key))
	digest := v.Digest([]any{uid(o), o.GetGeneration(), o.GetResourceVersion()})
	before, seen := p.revisions[key]
	c.Ensure(!seen || digest == before, v.Err(409, "PREVIEW_STALE", "%s changed during backend verification", key))
	p.revisions[key] = digest
}

func (p *rebaselineCheck) deployment(app v.Application, ref v.VersionRef, dep *obj) {
	prev := p.previous
	p.Proposed = ref
	if prev.TemplateReview != nil {
		review := *prev.TemplateReview
		p.Proposed.TemplateReview = &review
	}
	if p.review != nil || prev.TemplateReview != nil {
		p.workload = workloadDigest(mapAt(dep, "spec", "template", "spec"))
	}
	c.Ensure(ref.Slot == prev.Slot && ref.Replicas == prev.Replicas && ref.ConfigMap == prev.ConfigMap && ref.ConfigDigest == prev.ConfigDigest, v.Err(409, "REBASELINE_CONFLICT", "slot, replica count and configuration must match the adoption"))
	p.deploymentUID = uid(dep)
	r := res("Deployment", ref.Slot.Deployment)
	old := p.original(r, uid(dep))
	c.Ensure(baseline(r, dep) != old, v.Err(409, "NO_DRIFT", "the Deployment still matches its adopted baseline"))
	mainPath := fmt.Sprintf("spec.template.spec.containers[%s].", app.Container)
	add := func(field, before, after string) {
		p.Differences = append(p.Differences, v.Difference{Resource: r, UID: uid(dep), Field: field, Expected: before, Actual: after, Fingerprint: v.Digest([]string{before, after})})
	}

	// Old adoptions only retain a fingerprint. Reverse exactly the proposed
	// changes on a private copy and require the entire old fingerprint.
	prior := dep.DeepCopy()
	ct := container(prior, app.Container, true)
	cfg := app.Rebaseline
	if cfg != nil {
		p.Proposed.InitContainer, p.Proposed.VersionEnv = cfg.InitContainer, cfg.VersionEnv
	}
	c.Ensure(cfg.PreservesBinding(prev), v.Err(409, "REBASELINE_CONFLICT", "keep the confirmed version variable and init container binding"))
	if p.review != nil {
		c.Ensure(prev.Image == ref.Image && v.Digest(field(dep, "spec", "template")) == p.review.ProposedDigest, templateConflict())
	}
	if prev.Image != ref.Image {
		c.Ensure(p.Proposed.InitContainer == "", v.Err(409, "REBASELINE_CONFLICT", "shared pin confirmation requires unchanged images"))
		c.Ensure(policy.PinnedImage(ref.Image), v.Err(409, "ARTIFACT_MISMATCH", "a changed image must be pinned by digest"))
		add(mainPath+"image", prev.Image, ref.Image)
		ct["image"] = prev.Image
	}
	if cfg == nil && prev.VersionEnv == "" && prev.VersionPin == "" && baseline(r, prior) == old {
		for _, art := range app.Versions {
			c.Ensure(art.Version == ref.Version || art.Image != ref.Image || art.Replicas != ref.Replicas || art.ConfigMap != ref.ConfigMap, v.Err(409, "AMBIGUOUS_VERSION", "the new image matches more than one catalog version"))
		}
		return
	}
	oldPin, newPin := cfg.Pin(prev.Version), cfg.Pin(ref.Version)
	if prev.VersionEnv != "" || prev.VersionPin != "" {
		c.Ensure(prev.VersionEnv != "" && prev.VersionPin != "", v.Err(409, "REBASELINE_CONFLICT", "the accepted version pin is incomplete"))
		c.Ensure(cfg == nil || len(cfg.Pins) == 0 || oldPin == prev.VersionPin, v.Err(409, "ARTIFACT_MISMATCH", "the previously accepted pin was redefined"))
		p.Proposed.VersionEnv, oldPin = prev.VersionEnv, prev.VersionPin
	}
	c.Ensure(oldPin != "" && newPin != "" && oldPin != newPin, v.Err(409, "ARTIFACT_MISMATCH", "distinct pins must be declared for both versions"))
	p.Proposed.VersionPin = newPin
	if p.Proposed.InitContainer != "" {
		mainPin, initPin, image := sharedPins(mapAt(prior, "spec", "template", "spec"), app.Container, p.Proposed)
		mainPin["value"], initPin["value"] = oldPin, oldPin
		p.loader.image = image
	} else {
		pin := literalPin(ct, p.Proposed.VersionEnv, newPin)
		pin["value"] = oldPin
		p.Proposed.VersionEnv = at[string](pin, "name")
	}
	if p.review != nil {
		p.secret = reverseReview(mapAt(prior, "spec", "template", "spec"), app.Container, *p.review)
		c.Ensure(v.Digest(field(prior, "spec", "template")) == p.review.PreviousDigest, templateConflict())
		review := *p.review
		p.Proposed.TemplateReview = &review
	}
	c.Ensure(baseline(r, prior) == old, v.Err(409, "REBASELINE_CONFLICT", "the previous fingerprint cannot be reconstructed from the permitted changes"))
	field := "env[" + p.Proposed.VersionEnv + "].value"
	add(mainPath+field, oldPin, newPin)
	if p.Proposed.InitContainer != "" {
		add("spec.template.spec.initContainers["+p.Proposed.InitContainer+"]."+field, oldPin, newPin)
	}
	if review := p.review; review != nil {
		if review.StartupProbeDigest != "" {
			add(mainPath+"startupProbe", "absent", review.StartupProbeDigest)
		}
		if review.VolumeName != "" {
			add(mainPath+"volumeMounts["+review.VolumeName+"]", "absent", review.MountDigest)
			add("spec.template.spec.volumes["+review.VolumeName+"]", "absent", review.VolumeDigest)
		}
	}
}

// Never report arbitrary live environment contents. Only the two known
// catalog versions or their declared public pin values may appear in a diff.
func literalPin(ct M, name, value string) M {
	var found M
	for _, raw := range at[[]any](ct, "env") {
		entry := c.As[M](raw)
		if name != "" && entry["name"] != name || name == "" && entry["value"] != value {
			continue
		}
		c.Ensure(found == nil, v.Err(409, "AMBIGUOUS_VERSION", "more than one environment entry matches the version pin"))
		found = entry
	}
	c.Ensure(at[string](found, "name") != "" && found["value"] == value && found["valueFrom"] == nil, v.Err(409, "ARTIFACT_MISMATCH", "a literal version pin matching the declared artifact is required"))
	if name == "" {
		return literalPin(ct, at[string](found, "name"), value)
	}
	return found
}

// Only the two declared containers may participate in a shared pin. Use the
// same checks for the template and for each Pod after admission.
func sharedPins(spec M, mainName string, ref v.VersionRef) (mainPin, initPin M, initImage string) {
	c.Ensure(ref.VersionEnv != "" && ref.VersionPin != "" && ref.InitContainer != mainName,
		v.Err(409, "ARTIFACT_MISMATCH", "the shared artifact requires an explicit variable and pin"))
	var main, loader M
	for _, group := range []string{"containers", "initContainers", "ephemeralContainers"} {
		for _, raw := range at[[]any](spec, group) {
			ct := c.As[M](raw)
			switch ct["name"] {
			case mainName:
				c.Ensure(group == "containers" && main == nil, v.Err(409, "AMBIGUOUS_VERSION", "the main container must be unique"))
				main = ct
			case ref.InitContainer:
				c.Ensure(group == "initContainers" && loader == nil, v.Err(409, "AMBIGUOUS_VERSION", "the init container must be unique"))
				loader = ct
			default:
				for _, env := range at[[]any](ct, "env") {
					c.Ensure(c.As[M](env)["name"] != ref.VersionEnv, v.Err(409, "AMBIGUOUS_VERSION", "an undeclared container also uses the shared pin"))
				}
			}
		}
	}
	initImage = at[string](loader, "image")
	c.Ensure(main["image"] == ref.Image && initImage != "" && loader["restartPolicy"] != "Always",
		v.Err(409, "ARTIFACT_MISMATCH", "the main image and a one-shot init container are required"))
	return literalPin(main, ref.VersionEnv, ref.VersionPin), literalPin(loader, ref.VersionEnv, ref.VersionPin), initImage
}

// A tag can resolve differently on different nodes. Compare runtime IDs
// within each observation without treating them as the artifact pin.
type initLoader struct {
	image, imageID string
}

func (loader *initLoader) checkPodPin(pod *obj, mainName string, ref v.VersionRef) {
	if ref.InitContainer == "" {
		literalPin(podContainer(pod, mainName, "spec", "containers"), ref.VersionEnv, ref.VersionPin)
		return
	}
	_, _, image := sharedPins(mapAt(pod, "spec"), mainName, ref)
	status := podContainer(pod, ref.InitContainer, "status", "initContainerStatuses")
	terminated := at[M](at[M](status, "state"), "terminated")
	c.Ensure(image == loader.image && terminated["exitCode"] == int64(0),
		v.Err(409, "ARTIFACT_MISMATCH", "the expected init container must have completed successfully on every backend"))
	if !policy.PinnedImage(image) {
		id := at[string](status, "imageID")
		c.Ensure(id != "", v.Err(409, "ARTIFACT_MISMATCH", "a tagged init container requires a runtime image ID"))
		c.Ensure(loader.imageID == "" || loader.imageID == id, v.Err(409, "AMBIGUOUS_VERSION", "the init container tag resolves to different images"))
		loader.imageID = id
	}
}

func (p *rebaselineCheck) backend(app v.Application, ref v.VersionRef, svc *obj, ready map[string]string, pods []obj, owners map[string]*obj) {
	ids := slices.Sorted(maps.Keys(ready))
	c.Ensure(len(pods) == ref.Replicas && (len(p.Backends) == 0 || slices.Equal(p.Backends[0].PodUIDs, ids)), v.Err(409, "BACKENDS_CONVERGING", "all Services must exclusively select the same ready Pods"))
	p.pods = make(map[string]*obj, len(pods))
	pinned := policy.PinnedImage(ref.Image)
	for i := range pods {
		pod := &pods[i]
		p.track(pod)
		p.track(owners[owner(pod, "ReplicaSet")])
		p.pods[uid(pod)] = pod
		if p.workload != "" {
			c.Ensure(workloadDigest(mapAt(pod, "spec")) == p.workload, templateConflict())
		}
		main := podContainer(pod, app.Container, "spec", "containers")
		c.Ensure(main["image"] == ref.Image && unprefixedConfig(main) == ref.ConfigMap, v.Err(409, "ARTIFACT_MISMATCH", "a selected Pod is running another artifact"))
		if p.Proposed.VersionEnv != "" {
			p.loader.checkPodPin(pod, app.Container, p.Proposed)
		}
		status := podContainer(pod, app.Container, "status", "containerStatuses")
		imageID := at[string](status, "imageID")
		if !pinned {
			c.Ensure(imageID != "" && status["ready"] == true && at[M](status, "state")["running"] != nil, v.Err(409, "ARTIFACT_MISMATCH", "an image tag requires a verified runtime image ID on each ready Pod"))
			c.Ensure(p.imageID == "" || p.imageID == imageID, v.Err(409, "AMBIGUOUS_VERSION", "the image tag resolves to different running images"))
			p.imageID = imageID
		}
		p.revisions["runtime/"+uid(pod)] = imageID
	}
	p.Backends = append(p.Backends, v.BackendReadiness{Service: svc.GetName(), UID: uid(svc), Ready: len(ready), Required: ref.Replicas, PodUIDs: ids})
}

// Pod admission can change the effective pin without touching the Deployment.
// Always check the accepted literal, even after its catalog policy changes.
func verifyRunningPin(ref v.VersionRef, containerName string, dep *obj, pods []obj, report *stableCheck) {
	if ref.TemplateReview == nil && ref.VersionEnv == "" && ref.VersionPin == "" && ref.InitContainer == "" {
		return
	}
	var loader initLoader
	var workload string
	if ref.TemplateReview != nil {
		workload = workloadDigest(mapAt(dep, "spec", "template", "spec"))
	}
	if ref.InitContainer != "" {
		loader.image = at[string](podContainer(dep, ref.InitContainer, "spec", "template", "spec", "initContainers"), "image")
	}
	for i := range pods {
		key := "runningVersionPin"
		if workload != "" && workloadDigest(mapAt(&pods[i], "spec")) != workload {
			key = "runningTemplate"
		} else if ref.VersionEnv != "" && ref.VersionPin != "" && c.Try(func() { loader.checkPodPin(&pods[i], containerName, ref) }) == nil {
			continue
		}
		r := res("Deployment", ref.Slot.Deployment)
		if report != nil {
			report.diff(true, r, dep, key, "confirmed", "unverified", false, false)
			report.ObservedVersion, report.Health, report.ready = "", "Unhealthy", false
		}
		c.Check(drift(r, "a selected Pod does not match the confirmed version pin or template"))
	}
}

// The official Service may still point at the candidate during rollback, so
// full CheckStable cannot run yet. Check the intended backend before preparing
// the undo and again before each Service or HTTPRoute write.
func (k *Kubernetes) routingPods(ctx context.Context, t *Task, service v.Resource, id string, selector M) map[string]string {
	if t.Undo == nil || !t.Protect.Contains(service.Name) || t.Release == nil || t.Release.Stable == nil || t.Release.Stable.Adopted == nil {
		return k.servicePods(ctx, t.Target, service, id, selector)
	}
	ref := t.Release.Stable
	r := res("Deployment", ref.Slot.Deployment)
	dep := k.getOpt(ctx, t.Target, r)
	c.Ensure(unowned(dep, t.Target.App) && slices.Contains(ref.Adopted.Resources, baseline(r, dep)) && depReady(dep),
		drift(r, "the adopted rollback destination changed or is not ready"))
	_, deploymentBinding, ok := k.bindingOf(ctx, t.Target, r)
	c.Ensure(ok && deploymentBinding.RetiredUID == "" && deploymentBinding.UID == uid(dep), drift(r, "the adopted Deployment binding changed"))
	_, svcBinding, ok := k.bindingOf(ctx, t.Target, service)
	c.Ensure(ok && svcBinding.RetiredUID == "" && originalDeploymentUID(svcBinding, id, selector) == uid(dep) &&
		ref.Adopted.SelectorDigestFor(service.Name) == v.Digest(selector) && slices.ContainsFunc(ref.Adopted.Resources, func(b v.Baseline) bool {
		return b.Resource == service && b.UID == id
	}), drift(service, "the original Service binding or selector changed"))
	ready, pods, _ := k.selectedPods(ctx, t.Target, selector, uid(dep))
	verifyRunningPin(*ref, t.ApplicationContainer, dep, pods, nil)
	return ready
}

func podContainer(pod *obj, name string, path ...string) M {
	var found M
	for _, raw := range sliceAt(pod, path...) {
		if ct := c.As[M](raw); ct["name"] == name {
			if found != nil {
				return nil
			}
			found = ct
		}
	}
	return found
}

func (p *rebaselineCheck) endpoints(svc, slice *obj, owned bool, endpoints []any) {
	c.Ensure(owned, v.Err(409, "FOREIGN_BACKEND", "Service %s has an unowned EndpointSlice", svc.GetName()))
	p.track(slice)
	for _, raw := range endpoints {
		ep := c.As[M](raw)
		ref, cond := at[M](ep, "targetRef"), at[M](ep, "conditions")
		pod := p.pods[at[string](ref, "uid")]
		c.Ensure(pod != nil && ref["kind"] == "Pod" && (ref["name"] == nil || ref["name"] == pod.GetName()) && (ref["namespace"] == nil || ref["namespace"] == pod.GetNamespace()), v.Err(409, "FOREIGN_BACKEND", "Service %s references a different Pod", svc.GetName()))
		c.Ensure(cond["ready"] == true && cond["terminating"] != true && cond["serving"] != false, v.Err(409, "BACKENDS_CONVERGING", "Service %s still has unready endpoints", svc.GetName()))
		addresses := at[[]any](ep, "addresses")
		c.Ensure(len(addresses) > 0, v.Err(409, "FOREIGN_BACKEND", "Service %s has an endpoint without an address", svc.GetName()))
		for _, addr := range addresses {
			ip := c.As[string](addr)
			c.Ensure(ip != "" && (ip == textAt(pod, "status", "podIP") || slices.ContainsFunc(sliceAt(pod, "status", "podIPs"), func(x any) bool { return c.As[M](x)["ip"] == ip })), v.Err(409, "FOREIGN_BACKEND", "Service %s has an address outside the referenced Pod", svc.GetName()))
		}
	}
}
