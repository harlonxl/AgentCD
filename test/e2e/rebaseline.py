"""Verify a live, externally updated binary without replacing Pods or switching traffic."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import sys
import threading

from cluster_restore import docker
from disaster import disposable
from harness import Stdio, cli, command, control, emit, get, http, kube, request_id, run, wait, wait_for
from leadership import restart_service
from lifecycle import api, approve, gate, plan, submit, target
from platform_acceptance import APP, NAME, T, apply, originals, patch, validate

DEPLOYMENT = APP + "-blue"
PATH = "apps/rebaseline"


def setup(folder, loader, next_image):
    # Serve the local builds on an ephemeral Pod IP inside the test cluster.
    kube("-n", "shop", "run", "artifacts", "--image=" + loader, "--restart=Never",
         "--image-pull-policy=IfNotPresent", '--overrides={"spec":{"automountServiceAccountToken":false}}',
         "--command", "--", "httpd", "-f", "-p", "8080", "-h", "/tmp")
    kube("-n", "shop", "wait", "--for=condition=ready", "pod/artifacts", "--timeout=60s", timeout=75)
    host = get("pod", "artifacts", "shop")["status"]["podIP"]
    for version in ("v1", "v2", "v4"):
        kube("cp", str(folder / version), "shop/artifacts:/tmp/" + version)
    container = application_container(loader, "v1", "if test -x /orders; then exec /orders; fi\n"
                                      f'wget -qO /tmp/orders "http://{host}:8080/$BINARY_VERSION"\n'
                                      "chmod +x /tmp/orders\nexec /tmp/orders")
    install(APP, loader, next_image, {"containers": [container]})


def application_container(loader, pin, script):
    return {"name": "app", "image": loader, "imagePullPolicy": "IfNotPresent",
            "ports": [{"containerPort": 8080, "name": "web"}],
            "readinessProbe": {"httpGet": {"path": "/", "port": "web"}, "periodSeconds": 1},
            "env": [{"name": "BINARY_VERSION", "value": pin}], "command": ["sh", "-ec", script]}


def install(name, loader, next_image, pod):
    manifests = kube("create", "--dry-run=client", "-o", "json", "-f", "examples/applications/shipping.yaml").replace(APP, name)
    app, end = json.JSONDecoder().raw_decode(manifests)
    policy = json.loads(manifests[end:])
    app["spec"]["versions"] = [{"version": v, "replicas": 2, "image": image}
                               for v, image in [("v1", loader), ("v2", loader), ("v3", next_image), ("hotfix-4", loader)]]
    app["spec"]["patrol"] = {"mode": "notify", "intervalSeconds": 5}
    rule = policy["spec"]["rules"][0]
    rule["actions"].extend(["adopt", "repair", "propose", "approve", "rebaseline"])
    rule["images"] = [loader, next_image]
    policy["spec"]["rules"].append({**rule, "subjects": ["system:serviceaccount:shop:orders-backup"],
                                     "actions": [a for a in rule["actions"] if a != "rebaseline"]})
    apply(policy)
    apply(app)
    selector = {"app.kubernetes.io/name": "original-" + name}
    apply({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": name + "-blue", "namespace": "shop"},
           "spec": {"replicas": 2, "selector": {"matchLabels": selector},
                    "template": {"metadata": {"labels": selector},
                                 "spec": {"automountServiceAccountToken": False, **pod}}}})
    apply({"apiVersion": "v1", "kind": "Service", "metadata": {"namespace": "shop", "name": name},
           "spec": {"selector": selector, "ports": [{"port": 8080, "targetPort": "web"}]}})


def verify_binary(folder, version, *, serving=True, app=APP):
    kube("-n", "shop", "rollout", "status", "deployment/" + app + "-blue", "--timeout=75s", timeout=90)
    expected = hashlib.sha256((folder / version).read_bytes()).hexdigest()

    def ready_pods():
        pods = [p for p in get("pods", ns="shop")["items"]
                if p["metadata"].get("labels", {}).get("app.kubernetes.io/name") == "original-" + app]
        endpoints = [e for s in get("endpointslices", ns="shop")["items"]
                     if s["metadata"]["labels"].get("kubernetes.io/service-name") == app
                     for e in s.get("endpoints", [])]
        ready = {e["targetRef"]["uid"] for e in endpoints if e["conditions"].get("ready")
                 and not e["conditions"].get("terminating")}
        selected = {p["metadata"]["uid"] for p in pods}
        if len(pods) == len(endpoints) == len(ready) == 2 and (ready == selected if serving else ready.isdisjoint(selected)):
            return [p["metadata"]["name"] for p in pods]

    for name in wait_for("exactly two ready backends", ready_pods, bool):
        actual = kube("-n", "shop", "exec", name, "-c", "app", "--", "sha256sum", "/proc/1/exe").split()[0]
        assert actual == expected, (name, actual, expected)
    return "sha256:" + expected


def serve(node, url, *, starting=False):
    # EndpointSlice readiness may precede kube-proxy's first Service rule.
    # Never retry a traffic sample during confirmation.
    retry = ["--retry", "5", "--retry-connrefused", "--retry-delay", "1"] if starting else []
    return json.loads(docker("exec", node, "curl", "-fsS", "--max-time", "3", *retry, url))["version"]


def sample_traffic(node, url, stop, started):
    count = 0
    while not stop.is_set():
        assert serve(node, url) == "v2", "wrong binary served during rebaseline"
        count += 1
        started.set()
        stop.wait(.05)
    return count


@contextmanager
def check_traffic(node, url):
    stop, started = threading.Event(), threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        samples = pool.submit(sample_traffic, node, url, stop, started)
        try:
            assert started.wait(10)
            yield samples
        finally:
            stop.set()
    assert samples.result() > 1


def inspect():
    return http("apps/" + NAME + "?view=live")


def reject_changes(client, preview, before):
    denied = http(PATH, preview, token=os.environ["AGENTCD_BACKUP_FILE"], status=403)
    assert denied["error"]["code"] == "FORBIDDEN"
    assert client.call("app_adopt", {"target": T, "mode": "preview"}, error=True)["error"]["code"] == "ADOPTION_CONFLICT"
    kube("-n", "shop", "label", "deployment", DEPLOYMENT, "agentcd.io/app=foreign")
    try:
        http(PATH, preview, status=409)
    finally:
        kube("-n", "shop", "label", "deployment", DEPLOYMENT, "agentcd.io/app-")
    mismatch = http(PATH, {**preview, "releaseVersion": "hotfix-4"}, status=409)
    assert mismatch["error"]["code"] == "ARTIFACT_MISMATCH", mismatch
    # An unowned slice referencing even a real ready Pod is not an authorized backend.
    owned = next(s for s in get("endpointslices", ns="shop")["items"]
                 if s["metadata"]["labels"].get("kubernetes.io/service-name") == APP and s.get("endpoints"))
    extra = "shipping-external"
    apply({"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": owned["addressType"],
           "metadata": {"name": extra, "namespace": "shop", "labels": {
               "kubernetes.io/service-name": APP, "endpointslice.kubernetes.io/managed-by": "external-test"}},
           "ports": owned["ports"], "endpoints": owned["endpoints"][:1]})
    try:
        assert http(PATH, preview, status=409)["error"]["code"] == "FOREIGN_BACKEND"
    finally:
        kube("-n", "shop", "delete", "endpointslice", extra)
    old = http(PATH, preview)
    kube("-n", "shop", "annotate", "deployment", DEPLOYMENT, "fixture-revision=2")
    stale = {**preview, "mode": "apply", "previewDigest": old["previewDigest"], "reason": "stale snapshot"}
    result = http(PATH, stale, request_id("stale"), status=409)
    assert result["error"]["code"] == "PREVIEW_STALE", result
    assert inspect()["state"] == before
    emit("rebaseline-rejected", dedicatedGrantRequired=True, adoptionConflict=True,
         foreignOwnerRejected=True, wrongArtifactRejected=True, foreignBackendRejected=True,
         staleLiveVersionRejected=True, oldBaselineIntact=True)


def reviewed_change(client, preview, before, snapshot):
    info = client.call("app_rebaseline", preview)
    validate("app_rebaseline", info)
    assert info["allowed"] and not info["rollbackAvailable"] and info["liveDigest"]
    assert info["previous"] == before["stable"] and info["generation"] == before["generation"]
    assert info["proposed"]["version"] == "v2" and info["proposed"]["image"] == info["previous"]["image"]
    assert info["evidenceRefs"] == preview["evidenceRefs"]
    change, = info["differences"]
    assert "BINARY_VERSION" in change["field"] and change["uid"] == snapshot[0][0][0], change
    assert change["expected"] == "v1" and change["actual"] == "v2", change
    backend, = info["backends"]
    assert backend["service"] == APP and backend["uid"] == snapshot[0][1][0]
    assert backend["ready"] == backend["required"] == 2 and sorted(backend["podUids"]) == snapshot[1]
    check = cli("app", "rebaseline", NAME, "--mode", "preview", "--release-version", "v2",
                "--evidence-refs", ",".join(preview["evidenceRefs"]))
    assert check == info, (check, info)
    body = {**preview, "mode": "apply", "previewDigest": info["previewDigest"],
            "reason": "Verified the running executable on both replacement Pods"}
    approve_change(client, APP, info, body, before)
    return info, body


def approve_change(client, name, info, body, before, *, path=PATH, scope="rebaseline"):
    # Template reconciliation requires a well-formed approval digest even to
    # submit the request. A fabricated digest cannot stand in for a vote.
    unapproved = body if scope == "rebaseline" else {**body, "approvalDigest": "0" * 64}
    assert http(path, unapproved, request_id("unapproved"), status=409)["error"]["code"] == "APPROVAL_REQUIRED"
    assert http(api(name, "?view=live"))["state"] == before
    proposed = client.call("approval_request", {**body, "mode": scope})
    review = run(proposed["runId"])["run"]["approval"]
    assert review["scope"] == scope and review["evidenceRefs"] == body["evidenceRefs"]
    assert review["rebaseline"] == info and len(review["changes"]) == len(info["differences"])
    digest = review["approvalDigest"]
    vote = {"target": body["target"], "mode": "approve", "approvalDigest": digest, "reason": "Checked both backend binaries"}
    assert http("approvals/reviews", vote, request_id(), status=403)["error"]["code"] == "SELF_APPROVAL"
    approved = http("approvals/reviews", vote, request_id(), token=os.environ["AGENTCD_BACKUP_FILE"])
    assert run(approved["runId"])["run"]["approval"]["status"] == "Approved"
    body["approvalDigest"] = digest
    swapped = http(path, {**body, "evidenceRefs": ["unreviewed"]}, request_id(), status=409)
    assert swapped["error"]["code"] in ("PREVIEW_STALE", "APPROVAL_STALE"), swapped
    assert http(api(name, "?view=live"))["state"] == before


def accept(client, preview, before, snapshot, node, url):
    with check_traffic(node, url) as samples:
        info, body = reviewed_change(client, preview, before, snapshot)
        key = request_id("rebaseline")
        receipt = client.call("app_rebaseline", {**body, "requestId": key})
        validate("app_rebaseline", receipt)
        assert receipt["runState"] == "Completed" and receipt["outcome"]["deliveryOutcome"] == "Rebaselined"
        assert receipt["outcome"]["driftStatus"] == "Healthy" and receipt["outcome"]["businessVerdict"] == "NotEvaluated"
        rid = receipt["runId"]
        live = inspect()
        assert live["stableVerified"] and live["lastInspection"]["status"] == "Healthy", live
        assert live["state"]["generation"] == before["generation"] + 1 and "previous" not in live["state"]
        assert live["state"]["stable"]["runId"] == live["state"]["lastReleaseId"] == rid
        assert live["state"]["stable"]["version"] == "v2"
        release = run(rid)["run"]["release"]
        assert release["previousReleaseId"] == before["lastReleaseId"]
        assert release["rebaseline"]["previewDigest"] == info["previewDigest"]
        assert release["approval"]["status"] == "Consumed"
        assert originals() == snapshot
        assert serve(node, url) == "v2"
    emit("rebaseline-accepted", runId=rid, previous=before["lastReleaseId"], independentApproval=True,
         digest=preview["evidenceRefs"][0], deploymentAndServiceSpecsUnchanged=True,
         podUIDs=snapshot[1], requests=samples.result(), httpErrors=0, stableVerified=True)
    old, new = restart_service()
    assert old != new
    replay = cli("app", "rebaseline", "--request-id", key, body=body)
    assert replay["replayed"] and replay["runId"] == rid and inspect()["state"] == live["state"]
    history = client.call("release_history", T)["items"]
    assert [x["result"] for x in history] == ["Rebaselined", "Adopted"], history
    assert history[0]["from"] == before["stable"] and history[0]["rollbackAvailable"] is False
    # A regular release would inherit BINARY_VERSION=v2 while claiming v1.
    assert http("apps/" + NAME + "/plan?releaseVersion=v1", status=409)["error"]["code"] == "EXTERNAL_PIN_REQUIRED"
    conflict = http(PATH, {**body, "reason": "changed request"}, key, status=409)
    assert conflict["error"]["code"] == "REQUEST_ID_CONFLICT"
    for source in (before["lastReleaseId"], rid):
        denied = http("releases/rollback", {"target": T, "sourceRunId": source}, request_id(), status=409)
        assert denied["error"]["code"] in ("STALE_RELEASE", "NO_PREVIOUS_VERSION"), denied
    assert originals() == snapshot
    emit("rebaseline-recovery", leaderChanged=True, replayed=True, conflictingReplayRejected=True, previousChainRetained=True,
         directRollbackRejected=True)


def next_release(client, snapshot, node, url, folder):
    # The separate v3 exercise uses the fixture's normal autonomous policy.
    patch("deliveryapplication", "shop.shipping", {"approval": None, "rebaseline": {
        "versionEnv": "BINARY_VERSION", "pins": {"v2": "v2", "v3": "third-build"}}})
    assert http("apps/" + NAME + "/plan?releaseVersion=v3", status=409)["error"]["code"] == "EXTERNAL_PIN_REQUIRED"
    patch("deliveryapplication", "shop.shipping", {"rebaseline": None})
    assert plan(APP, "v3")["allowed"]
    rid = submit(client, APP, "v3")
    review = gate(rid)
    busy = http(PATH, {"target": T, "mode": "preview", "releaseVersion": "v3",
                       "evidenceRefs": ["fixture/active-release"]}, status=409)
    assert busy["error"]["code"] == "TARGET_BUSY", busy
    wait_for("v3 traffic", lambda: serve(node, url), lambda v: v == "v3")
    approve(client, review)
    done = wait(rid, predicate=lambda d: d["runState"] in ("Completed", "Failed", "Paused"), seconds=120)
    assert done["run"]["release"]["result"] == "Promoted", done["run"]["steps"][-1:]
    assert http("apps/" + NAME + "/plan?releaseVersion=v1", status=409)["error"]["code"] == "EXTERNAL_PIN_REQUIRED"
    # Drift the idle slot behind the Service. Healthy Pods alone cannot establish
    # that a rollback would serve the previously verified executable.
    serving = originals()[0][1]
    kube("-n", "shop", "set", "env", "deployment/" + DEPLOYMENT, "BINARY_VERSION=v1")
    verify_binary(folder, "v1", serving=False)
    undo = client.call("release_rollback", {"target": T, "sourceRunId": rid})
    failed = wait(undo["runId"], state="Failed", seconds=90)
    assert failed["run"]["steps"][-1]["code"] == "RESOURCE_DRIFT", failed["run"]["steps"][-1]
    assert originals()[0][1] == serving and serve(node, url) == "v3"
    locked = http(PATH, {"target": T, "mode": "preview", "releaseVersion": "v2",
                         "evidenceRefs": ["fixture/recovery"]}, status=409)
    assert locked["error"]["code"] == "RECOVERY_REQUIRED", locked
    kube("-n", "shop", "set", "env", "deployment/" + DEPLOYMENT, "BINARY_VERSION=v2")
    verify_binary(folder, "v2", serving=False)
    recovered_pods = originals()[1]
    control(run(undo["runId"]), "rollback")
    restored = wait(undo["runId"], predicate=lambda d: d["runState"] in ("Completed", "Failed", "Paused"), seconds=120)
    assert restored["run"]["release"]["result"] == "Restored", restored["run"]["steps"][-1:]
    assert inspect()["stableVerified"] and inspect()["state"]["stable"]["version"] == "v2"
    assert originals() == (snapshot[0], recovered_pods) and serve(node, url) == "v2"
    history = client.call("release_history", T)["items"]
    assert [x["result"] for x in history] == ["Restored", "Promoted", "Rebaselined", "Adopted"], history
    emit("rebaseline-followup", activeReleaseRejected=True, stalePinReleaseRejected=True, declaredPinRejected=True,
         driftedRollbackBlockedBeforeSwitch=True, recoveryLockEnforced=True, promoted="v3", restored="v2",
         history=[x["result"] for x in history])


def accept_mapped_pin(folder, node, url):
    # After historical rollback the current stable run and the history head differ.
    before = inspect()["state"]
    patch("deliveryapplication", "shop.shipping", {"rebaseline": {
        "versionEnv": "BINARY_VERSION", "pins": {"v2": "v2", "hotfix-4": "v4"}}})
    kube("-n", "shop", "set", "env", "deployment/" + DEPLOYMENT, "BINARY_VERSION=v4")
    evidence = verify_binary(folder, "v4")
    snapshot = originals()
    args = {"target": T, "mode": "preview", "releaseVersion": "hotfix-4", "evidenceRefs": [evidence]}
    info = http(PATH, args)
    assert info["previous"]["runId"] == before["stable"]["runId"]
    assert info["proposed"]["versionPin"] == "v4" and info["proposed"]["versionEnv"] == "BINARY_VERSION"
    reply = http(PATH, {**args, "mode": "apply", "previewDigest": info["previewDigest"],
                        "reason": "Verified the mapped hotfix on the two new Pods"}, request_id("mapped"))
    assert run(reply["runId"])["run"]["release"]["previousReleaseId"] == before["lastReleaseId"]
    assert inspect()["stableVerified"] and inspect()["state"]["stable"]["version"] == "hotfix-4"
    assert originals() == snapshot and serve(node, url) == "v4"
    # Changing a historical version's mapping must not change its identity.
    approved = inspect()["state"]
    patch("deliveryapplication", "shop.shipping", {"rebaseline": {"pins": {"v2": "v1"}}})
    kube("-n", "shop", "set", "env", "deployment/" + DEPLOYMENT, "BINARY_VERSION=v1")
    other = verify_binary(folder, "v1")
    mismatch = http(PATH, {**args, "releaseVersion": "v2", "evidenceRefs": [other]}, status=409)
    assert mismatch["error"]["code"] == "ARTIFACT_CHANGED", mismatch
    assert inspect()["state"] == approved
    patch("deliveryapplication", "shop.shipping", {"rebaseline": {"pins": {"v2": "v2"}}})
    kube("-n", "shop", "set", "env", "deployment/" + DEPLOYMENT, "BINARY_VERSION=v4")
    assert verify_binary(folder, "v4") == evidence and inspect()["stableVerified"]
    emit("rebaseline-mapped-pin", version="hotfix-4", binary="v4", digest=evidence,
         historyHeadPreserved=True, podUIDsUnchanged=True, historicalPinRedefinitionRejected=True)


def shared_loader(loader, host, main_pin, fetch_pin, telemetry=False):
    mount = {"name": "artifact", "mountPath": "/artifact"}
    fetch = {"name": "fetch", "image": loader, "imagePullPolicy": "IfNotPresent",
             "env": [{"name": "BINARY_VERSION", "value": fetch_pin}], "volumeMounts": [mount],
             "command": ["sh", "-ec", f'wget -qO /artifact/orders "http://{host}:8080/$BINARY_VERSION"\n'
                         'chmod +x /artifact/orders\necho "$BINARY_VERSION" > /artifact/pin']}
    # Deliberately keep serving on mismatch so rejection must be based on the
    # pins, not on unavailable Pods. The actual executable follows fetch.
    app = application_container(loader, main_pin,
                                'test "$BINARY_VERSION" = "$(cat /artifact/pin)" || echo "pin mismatch" >&2\n'
                                'exec /artifact/orders')
    app["volumeMounts"] = [{**mount, "readOnly": True}]
    volumes = [{"name": "artifact", "emptyDir": {}}]
    if telemetry:
        volumes.append({"name": "telemetry", "emptyDir": {}})
        app["volumeMounts"].append({"name": "telemetry", "mountPath": "/telemetry", "readOnly": True})
    return {"initContainers": [fetch], "containers": [app], "volumes": volumes}


def shared_pin(client, folder, node, loader, next_image):
    name = "parcel"
    t = target(name)
    old, new = "build-41", "build-42"
    host = get("pod", "artifacts", "shop")["status"]["podIP"]
    for version, pin in [("v1", old), ("v2", new)]:
        kube("-n", "shop", "exec", "artifacts", "--", "ln", "/tmp/" + version, "/tmp/" + pin)
    install(name, loader, next_image, shared_loader(loader, host, old, old))
    verify_binary(folder, "v1", app=name)
    binding = {"versionEnv": "BINARY_VERSION", "initContainer": "fetch", "pins": {"v1": old, "v2": new}}
    patch("deliveryapplication", "shop." + name, {"rebaseline": binding})
    adopt = {"target": t, "mode": "preview", "releaseVersion": "v1"}
    fresh = client.call("app_adopt", adopt)
    assert fresh["stable"]["initContainer"] == "fetch" and fresh["stable"]["versionPin"] == old
    wrong = client.call("app_adopt", {**adopt, "releaseVersion": "v2"}, error=True)
    assert wrong["error"]["code"] == "ARTIFACT_MISMATCH", wrong
    # An earlier adoption contains only the old Deployment fingerprint.
    patch("deliveryapplication", "shop." + name, {"rebaseline": None})
    adoption = client.call("app_adopt", adopt)
    assert "initContainer" not in adoption["stable"]
    client.call("app_adopt", {**adopt, "mode": "apply",
                              "previewDigest": adoption["previewDigest"], "reason": "Verified initial fetch binary"})
    before = http(api(name, "?view=live"))["state"]
    for invalid in ("app", "bad_name"):
        rejected = command("kubectl", "-n", "agentcd", "patch", "deliveryapplication", "shop." + name,
                           "--type=merge", "--dry-run=server", "-p", json.dumps({
                               "spec": {"rebaseline": {**binding, "initContainer": invalid}}}), fail=False)
        assert rejected.returncode and "invalid" in rejected.stderr.lower(), rejected
    patch("deliveryapplication", "shop." + name, {"rebaseline": binding})
    assert get("deliveryapplication", "shop." + name)["spec"]["rebaseline"] == binding
    permissions = http(api(name, "?view=permissions"))
    assert permissions["canRebaselinePlan"] and not permissions["canPlan"]
    assert http(api(name, "/plan?releaseVersion=v3"), status=409)["error"]["code"] == "EXTERNAL_PIN_REQUIRED"

    def rollout(main, fetch, telemetry=False):
        pod = shared_loader(loader, host, main, fetch, telemetry)
        patch("deployment", name + "-blue", {"template": {"spec": pod}}, "shop")
        return verify_binary(folder, "v2" if fetch == new else "v1", app=name)

    preview = {"target": t, "mode": "preview", "releaseVersion": "v2"}
    for main, fetch, mount, code in [(new, old, False, "ARTIFACT_MISMATCH"),
                                     (old, new, False, "ARTIFACT_MISMATCH"),
                                     (new, new, True, "REBASELINE_CONFLICT")]:
        evidence = rollout(main, fetch, mount)
        result = http(PATH, {**preview, "evidenceRefs": [evidence]}, status=409)
        assert result["error"]["code"] == code, result
        assert http(api(name, "?view=live"))["state"] == before
    emit("shared-pin-rejected", wrongAdoptionPin=True, invalidContainerNames=True, appOnly=True, initOnly=True,
         independentMount=True, oldBaselineIntact=True)

    patch("deliveryapplication", "shop." + name, {"approval": {"mode": "independent"}})
    preview["evidenceRefs"] = [rollout(new, new)]
    snapshot = originals(name)
    url = "http://" + snapshot[0][1][1]["clusterIP"] + ":8080/parcel"
    assert serve(node, url, starting=True) == "v2"
    stale = http(PATH, preview)
    kube("-n", "shop", "annotate", "pod", "-l", "app.kubernetes.io/name=original-" + name, "fixture-revision=2")
    body = {**preview, "mode": "apply", "reason": "Both binaries verified with the shared pin",
            "previewDigest": stale["previewDigest"]}
    assert http(PATH, body, request_id("shared-stale"), status=409)["error"]["code"] == "PREVIEW_STALE"
    assert http(api(name, "?view=live"))["state"] == before
    info = client.call("app_rebaseline", preview)
    validate("app_rebaseline", info)
    assert info["previous"] == before["stable"] and info["liveDigest"] != stale["liveDigest"]
    assert info["proposed"]["initContainer"] == "fetch" and info["proposed"]["versionPin"] == new
    changes = info["differences"]
    assert len(changes) == 2 and {d["field"] for d in changes} == {
        "spec.template.spec.containers[app].env[BINARY_VERSION].value",
        "spec.template.spec.initContainers[fetch].env[BINARY_VERSION].value"}, changes
    assert all(d["expected"] == old and d["actual"] == new and d["uid"] == snapshot[0][0][0] for d in changes)
    assert sorted(info["backends"][0]["podUids"]) == snapshot[1]
    body["previewDigest"] = info["previewDigest"]
    with check_traffic(node, url) as samples:
        approve_change(client, name, info, body, before)
        reply = cli("app", "rebaseline", "--request-id", request_id("shared"), body=body)
        assert originals(name) == snapshot and serve(node, url) == "v2"
    assert reply["outcome"]["deliveryOutcome"] == "Rebaselined" and reply["outcome"]["driftStatus"] == "Healthy"
    release = run(reply["runId"])["run"]["release"]
    assert release["previousReleaseId"] == before["lastReleaseId"] and release["rebaseline"] == info
    assert not info["rollbackAvailable"] and info["evidenceRefs"] == preview["evidenceRefs"]
    patch("deliveryapplication", "shop." + name, {"rebaseline": None})
    permissions = http(api(name, "?view=permissions"))
    assert not permissions["canRebaselinePlan"] and not permissions["canPlan"]
    live = http(api(name, "?view=live"))
    assert live["stableVerified"] and live["state"]["stable"]["initContainer"] == "fetch"
    assert http(api(name, "/plan?releaseVersion=v3"), status=409)["error"]["code"] == "EXTERNAL_PIN_REQUIRED"
    assert originals(name) == snapshot and serve(node, url) == "v2"
    emit("shared-pin-accepted", runId=reply["runId"], previous=before["lastReleaseId"], pin=new,
         digest=preview["evidenceRefs"][0], podUIDs=snapshot[1], stableVerified=True, stalePodsRejected=True,
         deploymentAndServiceSpecsUnchanged=True, newImageBlockedAfterPolicyRemoval=True,
         independentApproval=True, requests=samples.result(), httpErrors=0)

    # The stored binding still governs patrol after the declaration is gone.
    rollout(new, old)
    observed = client.call("app_repair", {"target": t, "mode": "preview"})
    assert observed["status"] == "Drifted" and not observed.get("observedVersion")
    assert any(d["field"] == "runningVersionPin" for d in observed["differences"])
    assert rollout(new, new) == preview["evidenceRefs"][0]
    recovered = http(api(name, "?view=live"))
    assert recovered["stableVerified"] and recovered["state"] == live["state"]
    emit("shared-pin-patrol", initOnlyDriftDetected=True, bindingRetained=True, restored=True)


def template_digest(value):
    # Match v.Digest on Kubernetes' string-keyed maps. Go's JSON encoder
    # escapes HTML characters, including shell redirects in the loader.
    wire = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    for char in "<>&\u2028\u2029":
        wire = wire.replace(char, "\\u%04x" % ord(char))
    return hashlib.sha256(wire.encode()).hexdigest()


def reviewed_template(client, folder, node, loader, next_image):
    name, secret = "freight", "freight-fixture-credentials"
    path, scope = "apps/reconcile-template", "reconcileTemplate"
    t = target(name)
    host = get("pod", "artifacts", "shop")["status"]["podIP"]
    install(name, loader, next_image, shared_loader(loader, host, "v1", "v1"))
    first = verify_binary(folder, "v1", app=name)
    adopt = {"target": t, "mode": "preview", "releaseVersion": "v1"}
    adoption = client.call("app_adopt", adopt)
    client.call("app_adopt", {**adopt, "mode": "apply", "previewDigest": adoption["previewDigest"],
                              "reason": "Checked original executable and both ready endpoints"})
    before = http(api(name, "?view=live"))["state"]
    baseline, old_pods = originals(name)
    old = baseline[0][1]["template"]

    # One external rollout in this disposable fixture. The probe checks the
    # mounted file without exposing its contents in the command or logs.
    apply({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": secret, "namespace": "shop"},
           "stringData": {"marker": "synthetic-telemetry-marker"}})
    pod = shared_loader(loader, host, "v2", "v2", telemetry=True)
    pod["volumes"][-1] = {"name": "telemetry", "secret": {"secretName": secret}}
    pod["containers"][0]["startupProbe"] = {
        "exec": {"command": ["sh", "-ec", "test -s /telemetry/marker"]}, "periodSeconds": 1}
    patch("deployment", name + "-blue", {"template": {"spec": pod}}, "shop")
    second = verify_binary(folder, "v2", app=name)
    snapshot = originals(name)
    assert first != second and not set(old_pods).intersection(snapshot[1])
    assert baseline[0][0] == snapshot[0][0][0] and baseline[1] == snapshot[0][1]
    url = "http://" + snapshot[0][1][1]["clusterIP"] + ":8080/" + name
    assert serve(node, url, starting=True) == "v2"

    # Include API defaulting in every digest. A local manifest alone omits
    # fields such as defaultMode and the probe timeout.
    new = snapshot[0][0][1]["template"]
    main, = new["spec"]["containers"]
    volume, = [v for v in new["spec"]["volumes"] if v["name"] == "telemetry"]
    mount, = [m for m in main["volumeMounts"] if m["name"] == "telemetry"]
    assert mount["readOnly"] and volume["secret"]["secretName"] == secret
    review = {"previousDigest": template_digest(old), "proposedDigest": template_digest(new),
              "startupProbeDigest": template_digest(main["startupProbe"]), "volumeName": "telemetry",
              "volumeDigest": template_digest(volume), "mountDigest": template_digest(mount)}
    binding = {"versionEnv": "BINARY_VERSION", "initContainer": "fetch",
               "pins": {"v1": "v1", "v2": "v2"}, "templateReview": review}
    patch("deliveryapplication", "shop." + name, {"rebaseline": binding, "approval": {"mode": "independent"}})
    assert get("deliveryapplication", "shop." + name)["spec"]["rebaseline"] == binding
    preview = {"target": t, "mode": "preview", "releaseVersion": "v2", "evidenceRefs": [second]}
    assert http(PATH, preview, status=409)["error"]["code"] == "REBASELINE_CONFLICT"
    assert http(path, preview, status=403)["error"]["code"] == "FORBIDDEN"
    policy = get("releasepolicy", "shop-" + name)["spec"]
    rule = policy["rules"][0]
    rule["actions"].append(scope)
    for grant in ["other-secret", "*", secret]:
        rule["resources"]["Secret"] = [grant]
        patch("releasepolicy", "shop-" + name, policy)
        if grant != secret:
            denied = http(path, preview, status=403)
            assert denied["error"]["code"] == "FORBIDDEN" and secret not in json.dumps(denied)
    assert http(api(name, "?view=live"))["state"] == before

    info = client.call("app_reconcile_template", preview)
    validate("app_reconcile_template", info)
    assert info["allowed"] and not info["rollbackAvailable"] and info["previous"] == before["stable"]
    assert info["proposed"]["templateReview"] == review and info["proposed"]["versionPin"] == "v2"
    assert info["proposed"]["initContainer"] == "fetch" and sorted(info["backends"][0]["podUids"]) == snapshot[1]
    assert len(info["differences"]) == 5 and {d["field"]: d["actual"] for d in info["differences"]} == {
        "spec.template.spec.containers[app].env[BINARY_VERSION].value": "v2",
        "spec.template.spec.initContainers[fetch].env[BINARY_VERSION].value": "v2",
        "spec.template.spec.containers[app].startupProbe": review["startupProbeDigest"],
        "spec.template.spec.containers[app].volumeMounts[telemetry]": review["mountDigest"],
        "spec.template.spec.volumes[telemetry]": review["volumeDigest"]}
    body = {**preview, "mode": "apply", "previewDigest": info["previewDigest"],
            "reason": "Verified both binaries and reviewed the added startup probe and read-only mount"}
    with check_traffic(node, url) as samples:
        approve_change(client, name, info, body, before, path=path, scope=scope)
        receipt = client.call("app_reconcile_template", {**body, "requestId": request_id("template")})
        validate("app_reconcile_template", receipt)
        assert receipt["runState"] == "Completed" and receipt["outcome"]["deliveryOutcome"] == "Rebaselined"
        assert originals(name) == snapshot and serve(node, url) == "v2"
    rid = receipt["runId"]
    live = http(api(name, "?view=live"))
    assert live["stableVerified"] and live["state"]["generation"] == before["generation"] + 1
    assert live["state"]["stable"]["runId"] == rid and live["state"]["stable"]["templateReview"] == review
    release = run(rid)["run"]["release"]
    assert release["previousReleaseId"] == before["lastReleaseId"] and release["rebaseline"] == info
    assert release["approval"]["status"] == "Consumed" and release["approval"]["scope"] == scope
    history = client.call("release_history", t)["items"]
    assert [row["result"] for row in history] == ["Rebaselined", "Adopted"]
    assert history[0]["from"] == before["stable"] and not history[0]["rollbackAvailable"]
    for marker in (secret, "synthetic-telemetry-marker", "/telemetry/marker"):
        assert marker not in json.dumps([info, release, history])
    assert verify_binary(folder, "v2", app=name) == second and originals(name) == snapshot
    emit("template-reconciled", runId=rid, previous=before["lastReleaseId"], digest=second,
         podUIDs=snapshot[1], independentApproval=True, artifactOnlyRejected=True,
         wildcardSecretRejected=True, deploymentAndServiceSpecsUnchanged=True,
         stableVerified=True, requests=samples.result(), httpErrors=0)


def main(folder, loader, next_image):
    node = disposable() + "-control-plane"
    setup(folder, loader, next_image)
    first = verify_binary(folder, "v1")
    url = "http://" + get("service", APP, "shop")["spec"]["clusterIP"] + ":8080/shipping"
    assert serve(node, url, starting=True) == "v1"
    with closing(Stdio("onboarding,approval,governance")) as client:
        adoption = client.call("app_adopt", {"target": T, "mode": "preview", "releaseVersion": "v1"})
        client.call("app_adopt", {"target": T, "mode": "apply", "releaseVersion": "v1",
                                  "previewDigest": adoption["previewDigest"], "reason": "Verified both initial binaries"})
        baseline, old_pods = originals()
        before = inspect()
        assert before["stableVerified"] and before["state"]["stable"]["version"] == "v1"
        kube("-n", "shop", "set", "env", "deployment/" + DEPLOYMENT, "BINARY_VERSION=v2")
        second = verify_binary(folder, "v2")
        snapshot = originals()
        assert first != second and not set(old_pods).intersection(snapshot[1])
        assert baseline[0][0] == snapshot[0][0][0] and baseline[1] == snapshot[0][1]
        assert serve(node, url) == "v2"
        assert inspect()["stableIssue"] == "RESOURCE_DRIFT"
        repair = client.call("app_repair", {"target": T, "mode": "preview"})
        assert repair["status"] == "Drifted" and repair["blocked"] == "POLICY_READ_ONLY"
        assert not repair.get("observedVersion") and all(not pod.get("version") for pod in repair["running"])
        assert any(d["field"] == "adoptedFingerprint" for d in repair["differences"])
        assert http("apps/" + NAME + "/plan?releaseVersion=v3", status=409)["error"]["code"] == "RESOURCE_DRIFT"
        emit("rebaseline-drift", loader=loader, oldArtifact=first, newArtifact=second, originalPodsReplaced=True)
        preview = {"target": T, "mode": "preview", "releaseVersion": "v2", "evidenceRefs": [second]}
        reject_changes(client, preview, before["state"])
        patch("deliveryapplication", "shop.shipping", {"approval": {"mode": "independent"}})
        accept(client, preview, before["state"], snapshot, node, url)
        next_release(client, snapshot, node, url, folder)
        accept_mapped_pin(folder, node, url)
        shared_pin(client, folder, node, loader, next_image)
        reviewed_template(client, folder, node, loader, next_image)


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2], sys.argv[3])
