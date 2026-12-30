// Package policy interprets admin-managed ReleasePolicy resources.
package policy

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

const kDep, kSvc, kRt, kCfg, kIng, kGw, kSec = 0, 1, 2, 3, 4, 5, 6

type (
	M     = map[string]any
	Grant struct {
		Job             *v.JobTemplate
		TrafficGate     *v.TrafficGate
		Version         string
		RequireEvidence bool
	}
	Access interface {
		Check(context.Context, string, v.Target, v.Action) (Grant, error)
	}
	Engine       struct{ DB store.Store }
	strSet       []string
	compiledRule struct {
		v.Rule
		ns, app, act, img, host strSet
		res                     [7]strSet
	}
	compiledDoc struct {
		key     [3]string
		version string
		raw     []byte
		rules   []compiledRule
		bySub   map[string][]int
		snap    *snapshot
	}
	snapshot struct {
		docs []*compiledDoc
		err  error
	}
)

var (
	lastDoc  atomic.Pointer[compiledDoc]
	docCache sync.Map
	docCount atomic.Int32
	allSet   = strSet{"*"}
)

func mStr(m any, k string) string { return c.As[string](c.As[M](m)[k]) }
func makeSet(l []string) strSet   { return c.Pick(slices.Contains(l, "*"), allSet, strSet(l)) }
func (s strSet) has(x string) bool {
	return len(s) > 0 && (s[0] == "*" || x != "" && slices.Contains(s, x))
}
func PinnedImage(image string) bool {
	repo, pin, ok := strings.Cut(image, "@")
	return ok && repo != "" && workflow.SHA256Digest(pin) && !strings.ContainsFunc(repo, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexRune("./_:-", c) >= 0)
	})
}
func compileDoc(row store.Record) (*compiledDoc, error) {
	key := [3]string{row.Name, row.UID, row.Version}
	if c := lastDoc.Load(); c != nil && c.key == key && (row.UID != "" && row.Version != "" && len(c.raw) == len(row.Spec) || bytes.Equal(c.raw, row.Spec)) {
		return c, nil
	} else if val, ok := docCache.Load(key); ok {
		if c := val.(*compiledDoc); row.UID != "" && row.Version != "" && len(c.raw) == len(row.Spec) || bytes.Equal(c.raw, row.Spec) {
			lastDoc.Store(c)
			return c, nil
		}
	}
	var spec v.Policy
	if err := row.Decode(&spec, nil); err != nil {
		return nil, err
	}
	doc := &compiledDoc{key: key, version: row.Name + "@" + row.Version, raw: bytes.Clone(row.Spec), rules: make([]compiledRule, len(spec.Rules)), bySub: map[string][]int{}}
	doc.snap = &snapshot{docs: []*compiledDoc{doc}}
	for i, r := range spec.Rules {
		doc.rules[i] = compiledRule{Rule: r, ns: makeSet(r.Namespaces), app: makeSet(r.Apps), act: makeSet(r.Actions), img: makeSet(r.Images), host: makeSet(r.Hosts)}
		for ri, k := range [7]string{"Deployment", "Service", "HTTPRoute", "ConfigMap", "Ingress", "Gateway", "Secret"} {
			doc.rules[i].res[ri] = makeSet(r.Resources[k])
		}
		for _, sub := range r.Subjects {
			doc.bySub[sub] = append(doc.bySub[sub], i)
		}
	}
	for sub, list := range doc.bySub {
		list = append(list, doc.bySub["*"]...)
		slices.Sort(list)
		doc.bySub[sub] = slices.Compact(list)
	}
	if docCount.Add(1)&255 == 0 {
		docCache.Clear()
	}
	docCache.Store(key, doc)
	lastDoc.Store(doc)
	return doc, nil
}
func compile(rows ...store.Record) *snapshot {
	var docs []*compiledDoc
	for _, row := range rows {
		if d, err := compileDoc(row); err != nil {
			return &snapshot{docs, err}
		} else if len(rows) == 1 {
			return d.snap
		} else {
			docs = append(docs, d)
		}
	}
	return &snapshot{docs: docs}
}
func Snapshot(ctx context.Context, p Access) (Access, error) {
	if e, ok := p.(*Engine); ok && e != nil {
		p = *e
	}
	if e, ok := p.(Engine); ok {
		if rows, err := e.DB.List(ctx, store.Policies); err != nil {
			return nil, err
		} else {
			return compile(rows...), nil
		}
	}
	return p, nil
}
func Evaluate(r []store.Record, a string, t v.Target, x v.Action) (Grant, error) {
	return compile(r...).check(a, t, &x)
}
func (s *snapshot) Check(_ context.Context, a string, t v.Target, x v.Action) (Grant, error) {
	return s.check(a, t, &x)
}
func (e Engine) Check(ctx context.Context, a string, t v.Target, act v.Action) (Grant, error) {
	if p, err := Snapshot(ctx, e); err != nil {
		return Grant{}, err
	} else {
		return p.(*snapshot).check(a, t, &act)
	}
}
func (d *compiledDoc) sub(actor string) []int {
	if idx := d.bySub[actor]; idx != nil {
		return idx
	}
	return d.bySub["*"]
}
func (s *snapshot) eachRule(actor string, t *v.Target, fn func(*compiledDoc, *compiledRule) bool) {
	if s != nil {
		for _, d := range s.docs {
			for _, idx := range d.sub(actor) {
				if r := &d.rules[idx]; (t == nil || r.ns.has(t.Namespace) && r.app.has(t.App)) && !fn(d, r) {
					return
				}
			}
		}
	}
}
func (r *compiledRule) validSecretRefs(refs []string) bool {
	if len(refs) > 2 {
		return false
	}
	for i, s := range refs {
		if !workflow.Name(s) || slices.Contains(refs[:i], s) || !r.res[kSec].has(s) {
			return false
		}
	}
	return true
}
func (r *compiledRule) jobFor(t v.Target, name string) *v.JobTemplate {
	i := slices.IndexFunc(r.Jobs, func(j v.JobTemplate) bool { return j.Name == name })
	if i < 0 || slices.IndexFunc(r.Jobs[i+1:], func(j v.JobTemplate) bool { return j.Name == name }) >= 0 {
		return nil
	}
	j, x := &r.Jobs[i], JobEffect(r.Jobs[i])
	return c.Pick((j.BoundTarget == nil || *j.BoundTarget == t) && workflow.Name(j.Name) && workflow.Name(j.ServiceAccount) && PinnedImage(j.Image) && c.OneOf(j.Purpose, "check", "migration") && strings.HasPrefix(j.Interpreter, "/") && !strings.Contains(j.Interpreter, "\x00") && j.Script != "" && len(j.Script) <= 16<<10 && !strings.Contains(j.Script, "\x00") && (!j.Direct || j.BoundTarget != nil) && r.validSecretRefs(j.SecretRefs) && len(x.Instructions) <= 256 && !strings.ContainsAny(x.Instructions, "\x00\r\n") && (x.Verification == "externalReceipt" || x.Verification == "jobExit" && !j.RequireEvidence && !j.Direct && j.Purpose != "migration" && x.Type == "none") && (x.Type == "none" && !j.Direct && j.Purpose != "migration" && x.Reversibility == "notApplicable" || c.OneOf(x.Type, "cluster", "database", "external") && c.OneOf(x.Reversibility, "compensatable", "irreversible")), j, nil)
}
func (r *compiledRule) allows(t *v.Target, a *v.Action) bool {
	at := a.Type
	if !r.act.has(at) || at == "job" && r.jobFor(*t, a.Template) == nil {
		return false
	}
	// Template confirmation must explicitly authorize the referenced Secret.
	// An existing blanket resource grant is not a review of a new mount.
	if at == "reconcileTemplate" && a.Secret != "" && !slices.Contains(r.Resources["Secret"], a.Secret) {
		return false
	}
	dep := at == "observe" || at == "deploy" || at == "ready" || at == "scale" || at == "image" || at == "configure" || at == "restart"
	if dep && !r.res[kDep].has(a.Name) || !dep && ((at == "service" || at == "endpoints") && !r.res[kSvc].has(a.Name) || (at == "traffic" || at == "routeReady") && !r.res[kRt].has(a.Name) || at == "config" && !r.res[kCfg].has(a.Name) || at == "ingress" && !r.res[kIng].has(a.Name)) {
		return false
	} else if a.Traffic == nil && a.Replicas == nil && (len(a.Image)|len(a.Host)|len(a.ConfigMap)|len(a.Secret)|len(a.Service)) == 0 {
		return true
	} else if tr, l := a.Traffic, r.TrafficLimits; tr != nil && (l != nil && (l.MaxPercent < 0 || l.MaxPercent > 100 || l.StableService == "" || l.CandidateService == "" || l.StableService == l.CandidateService || l.Gate != nil && (l.Gate.AfterPercent < 0 || l.Gate.AfterPercent > l.MaxPercent) || tr.Percent == nil && (tr.StableService != tr.CandidateService || tr.StableService != l.StableService && tr.StableService != l.CandidateService) || tr.Percent != nil && (*tr.Percent < 0 || *tr.Percent > l.MaxPercent || tr.StableService != l.StableService || tr.CandidateService != l.CandidateService || tr.Header != nil && (l.Header == nil || *tr.Header != *l.Header))) || !r.res[kGw].has(tr.Gateway) || !r.res[kSvc].has(tr.StableService) || !r.res[kSvc].has(tr.CandidateService)) {
		return false
	}
	if a.Image != "" && !r.img.has(a.Image) {
		repo, _, _ := strings.Cut(a.Image, "@")
		if !PinnedImage(a.Image) || !r.img.has(repo+"@sha256:*") && !r.img.has("*@sha256:*") {
			return false
		}
	}
	return (a.Replicas == nil || *a.Replicas >= 0 && r.MaxReplicas > 0 && *a.Replicas <= r.MaxReplicas) && (a.Host == "" || r.host.has(a.Host)) && (a.ConfigMap == "" || r.res[kCfg].has(a.ConfigMap)) && (a.Secret == "" || r.res[kSec].has(a.Secret)) && (a.Service == "" || r.res[kSvc].has(a.Service))
}
func (s *snapshot) check(actor string, t v.Target, a *v.Action) (g Grant, err error) {
	s.eachRule(actor, &t, func(d *compiledDoc, r *compiledRule) bool {
		if !r.allows(&t, a) {
			return true
		}
		g = Grant{Version: d.version}
		if a.Type == "job" {
			g.Job = r.jobFor(t, a.Template)
			g.RequireEvidence = JobEffect(*g.Job).Verification == "externalReceipt"
		}
		if r.TrafficLimits != nil {
			g.TrafficGate = r.TrafficLimits.Gate
		}
		return false
	})
	if g.Version != "" {
		return g, nil
	}
	return Grant{}, cmp.Or(s.err, error(v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", a.Type, t)))
}
func CheckPlan(ctx context.Context, p Access, actor string, t v.Target, plan v.Plan) (err error) {
	if p, err = Snapshot(ctx, p); err != nil {
		return err
	}
	snap, _ := p.(*snapshot)
	if snap != nil && len(snap.docs) == 1 && snap.err == nil {
		if sub := snap.docs[0].sub(actor); len(sub) == 1 && snap.docs[0].rules[sub[0]].ns.has(t.Namespace) && snap.docs[0].rules[sub[0]].app.has(t.App) {
			r0 := &snap.docs[0].rules[sub[0]]
			if plan.Protect != nil {
				if !r0.act.has("endpoints") || len(plan.Protect.Services) == 0 && !r0.res[kSvc].has(plan.Protect.Service) {
					return v.Err(403, "FORBIDDEN", "no matching authorization for endpoints on %s", t)
				}
				for _, svc := range plan.Protect.Services {
					if !r0.res[kSvc].has(svc) {
						return v.Err(403, "FORBIDDEN", "no matching authorization for endpoints on %s", t)
					}
				}
			}
			for i := range plan.Steps {
				if st := &plan.Steps[i]; !r0.allows(&t, &st.Action) {
					return v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", st.Action.Type, t)
				} else if st.Action.DrainSeconds > 0 && !r0.act.has("drain") {
					return v.Err(403, "FORBIDDEN", "no matching authorization for drain on %s", t)
				} else if st.OnFailure == "rollback" && !r0.act.has("rollback") {
					return v.Err(403, "FORBIDDEN", "no matching authorization for rollback on %s", t)
				}
			}
			return nil
		}
	}
	if plan.Protect != nil {
		if len(plan.Protect.Services) == 0 {
			_, err = p.Check(ctx, actor, t, v.Action{Type: "endpoints", Name: plan.Protect.Service})
		} else {
			for _, svc := range plan.Protect.Services {
				if _, err = p.Check(ctx, actor, t, v.Action{Type: "endpoints", Name: svc}); err != nil {
					return err
				}
			}
		}
	}
	for i, dOK, rOK := 0, false, false; err == nil && i < len(plan.Steps); i++ {
		st := &plan.Steps[i]
		if _, err = p.Check(ctx, actor, t, st.Action); err == nil && st.Action.DrainSeconds > 0 && !dOK {
			_, err = p.Check(ctx, actor, t, v.Action{Type: "drain"})
			dOK = snap != nil
		}
		if err == nil && st.OnFailure == "rollback" && !rOK {
			_, err = p.Check(ctx, actor, t, v.Action{Type: "rollback"})
			rOK = snap != nil
		}
	}
	return err
}
func Describe(p Access, actor string, t v.Target) ([]M, error) {
	s, _ := p.(*snapshot)
	if s != nil && s.err != nil {
		return nil, s.err
	}
	out := []M{}
	s.eachRule(actor, &t, func(_ *compiledDoc, cr *compiledRule) bool {
		jobs := []M{}
		c.Each(c.Pick(cr.act.has("job"), cr.Jobs, nil), func(j v.JobTemplate) {
			c.DoIf(cr.jobFor(t, j.Name) != nil, func() {
				e := JobEffect(j)
				jobs = append(jobs, M{"name": j.Name, "purpose": j.Purpose, "requireEvidence": e.Verification == "externalReceipt", "effect": e})
			})
		})
		out = append(out, M{"jobTemplates": jobs, "actions": cr.Actions, "resources": cr.Resources, "images": cr.Images, "hosts": cr.Hosts, "maxReplicas": cr.MaxReplicas, "trafficLimits": cr.TrafficLimits})
		return true
	})
	return out, nil
}
func DiscoveryGrants(ctx context.Context, p Access, who string) (map[string]bool, error) {
	p, err := Snapshot(ctx, p)
	s, _ := p.(*snapshot)
	if err != nil || s == nil || s.err != nil {
		return nil, cmp.Or(err, c.Deref(s).err)
	}
	rules, out := []*compiledRule(nil), map[string]bool{}
	s.eachRule(who, nil, func(_ *compiledDoc, cr *compiledRule) bool {
		rules = append(rules, cr)
		return true
	})
	over := func(a, b strSet) bool {
		return len(a) > 0 && len(b) > 0 && (a[0] == "*" || b[0] == "*" || slices.ContainsFunc(a, b.has))
	}
	c.Each(rules, func(r *compiledRule) {
		c.Each(c.Pick(slices.ContainsFunc(rules, func(rd *compiledRule) bool { return rd.act.has("read") && over(r.ns, rd.ns) && over(r.app, rd.app) }), r.Actions, nil), func(a string) { out[a] = true })
	})
	return out, nil
}
func JobEffect(j v.JobTemplate) v.JobEffect {
	x := c.Deref(j.Effect)
	x.Type = cmp.Or(x.Type, c.Pick(j.Purpose == "migration", "database", c.Pick(j.Direct, "cluster", "none")))
	x.Reversibility = cmp.Or(x.Reversibility, c.Pick(x.Type == "none", "notApplicable", "irreversible"))
	x.Verification = cmp.Or(x.Verification, c.Pick(j.RequireEvidence || j.Direct || j.Purpose == "migration" || x.Type != "none", "externalReceipt", "jobExit"))
	return x
}
func HookTemplateEligible(j *v.JobTemplate) bool {
	if j == nil {
		return false
	}
	x := JobEffect(*j)
	return j.Purpose == "check" && !j.Direct && !j.RequireEvidence && x.Type == "none" && x.Reversibility == "notApplicable" && x.Verification == "jobExit"
}
func TemplateRisks(_ context.Context, p Access, who string, t v.Target) (risks []v.TemplateRisk, err error) {
	s, _ := p.(*snapshot)
	if s != nil && s.err != nil {
		return nil, s.err
	}
	seen := map[string]bool{}
	s.eachRule(who, &t, func(_ *compiledDoc, cr *compiledRule) bool {
		for _, j := range c.Pick(cr.act.has("job"), cr.Jobs, nil) {
			if !seen[j.Name] && cr.jobFor(t, j.Name) != nil {
				e := JobEffect(j)
				seen[j.Name] = true
				c.AddIf(&risks, e.Type != "none", v.TemplateRisk{Template: j.Name, Effect: e})
			}
		}
		return true
	})
	slices.SortFunc(risks, func(a, b v.TemplateRisk) int { return strings.Compare(a.Template, b.Template) })
	return risks, nil
}
func exactInt(x any) (int, bool) { return c.ExactInt(x) }
func CheckRestore(ctx context.Context, p Access, actor string, t v.Target, ch *v.Change) (err error) {
	defer c.Catch(&err)
	p = c.Must(Snapshot(ctx, p))
	res, f := ch.Resource, c.Pick(ch.Created, ch.After, ch.Before)
	need := func(ok bool, a v.Action) {
		c.Ensure(ok, v.Err(403, "FORBIDDEN", "invalid restore %s", res.Kind))
		c.DoIf(a.Type != "", func() { c.Must(p.Check(ctx, actor, t, a)) })
	}
	need(true, c.Pick(ch.Created && res.Kind != "ConfigMap", v.Action{Type: "rollbackCreated"}, v.Action{}))
	switch res.Kind {
	case "Deployment":
		_, real := p.(*snapshot)
		has := func(ks ...string) bool {
			return slices.ContainsFunc(ks, func(k string) bool {
				_, ok := f[k]
				return ok
			})
		}
		need(!ch.Created || len(f) == 0 && !real || c.As[string](f["image"]) != "" && f["replicas"] != nil && (f["track"] != nil || f["application"] != nil || f["containerPort"] != nil || f["containerPorts"] != nil), v.Action{Type: "observe", Name: res.Name})
		c.Each([][2]string{{"deploy", "track application containerPort containerPorts"}, {"configure", "envFrom"}, {"restart", "restart"}}, func(g [2]string) {
			need(true, c.Pick(ch.Created && g[0] == "deploy" || has(strings.Fields(g[1])...), v.Action{Type: g[0], Name: res.Name}, v.Action{}))
		})
		need(!has("image") || c.As[string](f["image"]) != "", c.Pick(has("image"), v.Action{Type: "image", Name: res.Name, Image: c.As[string](f["image"])}, v.Action{}))
		if rep, ok := f["replicas"]; ok {
			n, valid := exactInt(c.Pick[any](rep == nil, 1, rep))
			need(valid, v.Action{Type: "scale", Name: res.Name, Replicas: &n})
		}
		need(f["envFrom"] == nil || c.As[[]any](f["envFrom"]) != nil, v.Action{})
		c.Each(c.As[[]any](f["envFrom"]), func(e any) {
			need(true, v.Action{Type: "configure", Name: res.Name, Secret: mStr(c.As[M](e)["secretRef"], "name"), ConfigMap: mStr(c.As[M](e)["configMapRef"], "name")})
		})
	case "Service", "ConfigMap":
		need(true, v.Action{Type: c.Pick(res.Kind == "Service", "service", "config"), Name: res.Name})
	case "HTTPRoute":
		host, parents, rules := c.As[[]any](f["hostnames"]), c.As[[]any](f["parentRefs"]), c.As[[]any](f["rules"])
		need(len(host) == 1 && len(parents) == 1 && len(rules) > 0 && c.As[string](host[0]) != "" && mStr(parents[0], "name") != "", v.Action{})
		c.Each(rules, func(raw any) {
			refs := c.As[[]any](c.As[M](raw)["backendRefs"])
			need(len(refs) > 0, v.Action{})
			c.Each(refs, func(e any) {
				need(mStr(e, "name") != "", v.Action{Type: "traffic", Name: res.Name, Host: c.As[string](host[0]), Traffic: &v.Traffic{Gateway: mStr(parents[0], "name"), StableService: mStr(e, "name"), CandidateService: mStr(e, "name")}})
			})
		})
	case "Ingress":
		need(c.As[string](f["host"]) != "" && c.As[string](f["service"]) != "", v.Action{Type: "ingress", Name: res.Name, Host: c.As[string](f["host"]), Service: c.As[string](f["service"])})
	default:
		need(false, v.Action{})
	}
	return nil
}
