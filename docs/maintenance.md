# Retention, events and drift repair

Keep consuming events after a release. Each subscription has its own checkpoint. Background patrol defaults to `notify`, which records changes and emits events without modifying workloads.

## Retention policy

Merge the necessary fields into `DeliveryApplication.spec`. These are the defaults. See the [catalog example](../examples/applications/catalog.yaml).

```yaml
spec:
  retention:
    keepVersions: 256
    versionDays: 0
    warnPercent: 80
    keepRuns: 50
    historyDays: 30
    archiveDays: 365
    cleanConfigs: false
  patrol:
    mode: notify
    intervalSeconds: 60
    graceSeconds: 120
```

| Field | Behavior |
| --- | --- |
| `keepVersions` | Keep the latest 1–1,024 dynamic registrations by registration order. Protected references take precedence and a new candidate may temporarily exceed the count. Static declarations have a separate 1,024 limit. |
| `versionDays` | Zero disables age rotation. Otherwise 1–3,650 days from registration. Unreferenced expired, surplus or incompatible entries move to the archive. |
| `warnPercent` | 1–100. Compare dynamic versions with their target, static declarations with their limit and state with 780 KiB. `retention_status.warning` flags pressure. Entering catalog warning emits an event. |
| `keepRuns` | Preserve the latest 1–10,000 runs including releases, repairs, registrations and subscription audits. |
| `historyDays` | 1–3,650 days. Only completed runs beyond both age and count thresholds can compact. |
| `archiveDays` | 1–3,650 days from completion, at least `historyDays`. Default is the greater of 365 and `historyDays`. |
| `cleanConfigs` | Off by default. Requires extra workload rights and verifiable creation records. |

The leader checks at startup and every `AGENTCD_MAINTENANCE_INTERVAL`, normally one hour. Successful registration also rotates the catalog. Stable and previous versions, actual rollback sources, unfinished releases, pending commands and recovery references outrank age and count. State space still limits admission.

```bash
agentctl retention status shop/catalog
agentctl archive list shop/catalog --category pins --limit 30
agentctl archive list shop/catalog --category runs --limit 30
agentctl release history shop/catalog --limit 30
```

- `versions.protected` identifies protected versions. `remaining` uses the configured count. `archivedIdentities` counts all distinct archived identities, even reactivated ones. `archive_list` with `pins` shows currently inactive archived registrations. Follow `next` as `after`.
- Archived names, original digests, config names and expanded fingerprints persist in sealed pages and a tail. Polling never reactivates them. [CI](onboarding.md) can register the identical version and digest under a compatible template and filter. Use a new version for changed content. Arrange registry retention separately.
- AgentCD writes and verifies a `DeliveryArchive` summary before deleting the source `WorkflowRun` with UID and resource version checks. Unreferenced `WorkflowRevision` and delivered `IncidentNotification` records can then be collected. Summaries preserve identity, time, outcome, versions and digests.
- Current work, unknown effects, recovery locks, undelivered notifications, valid request receipts and stable or rollback sources extend retention. `AGENTCD_RETENTION` controls request IDs separately, default 720 hours. Archived runs return `RUN_ARCHIVED`. A summary cannot replace the rollback snapshot.
- Incomplete scans stop cleanup. Concurrent policy, target or object changes defer work. Size management storage and [backups](resilience.md#cold-management-backup) for retained identities, event backlogs and active applications.

## Configuration and bindings

Enable `cleanConfigs` only for exclusively managed versioned configuration. First bind the [optional role](../deploy/rbac.yaml) in the workload namespace. Replace `shop` as needed.

```bash
kubectl -n shop create rolebinding agentcd-config-retention \
  --clusterrole=agentcd-config-retention --serviceaccount=agentcd:agentcd
```

Only immutable ConfigMaps proven to have been created directly by a managed release are candidates. AgentCD checks age, receipts, bindings, declarations, active registrations and run and recovery references. It scans Pods, PodTemplates, ReplicationControllers, ReplicaSets, Deployments, StatefulSets, DaemonSets, Jobs and CronJobs, including scaled-to-zero templates, environment, volumes and projections. It waits at least an hour after the first unreferenced observation and checks again. A new reference cancels collection.

Deletion checks UID, operation marker, content and spec digests, resource version and owner. A binding is released only after confirmed absence. Adopted originals, replacements, unclear owners, missing evidence and finalizers prevent deletion. Kubernetes cannot atomically check references across objects and delete a ConfigMap. Leave cleanup off for custom controllers, external readers by name or competing writers.

## Subscribe and acknowledge

Use [agent_inbox](autonomy.md#start-with-outstanding-work) for single or multiple applications. Pending event consumption and acknowledgement require `read` and `subscribe`. With only `read`, replay one target with `after=start` or an event ID and no named subscription. Named subscriptions always require `subscribe`. The default checkpoint `_inbox` is created on first acknowledgement. Each target permits up to 64 subscriptions isolated by subject and name.

```bash
agentctl event subscribe shop/catalog --subscription reviewer \
  --event-types release.waiting_decision,release.circuit_opened,release.completed,recovery.failed \
  --cursor latest
agentctl agent inbox shop/catalog --subscription reviewer --wait-seconds 20 --limit 8
```

For `event_subscribe` use a nested target. Omit `eventTypes` for all types.

```json
{
  "target": {"namespace": "shop", "app": "catalog"},
  "subscription": "reviewer",
  "cursor": "latest",
  "eventTypes": ["release.waiting_decision", "release.circuit_opened", "release.completed", "recovery.failed"]
}
```

| Event | Next step |
| --- | --- |
| `artifact.registered` | Verify the CI or registry digest and preview if desired. Static edits do not generate this event. |
| `release.waiting_decision` | Read the run, check the step, iteration, configured weight, readiness and deadline, query external evidence and refresh context. |
| `application.drift` | Correlate `Drifted` and `Resolved` by digest. A failed read cannot resolve drift. Preview a repair. |
| `application.health_changed` | Verify readiness, endpoints and Gateway. `Unknown` leaves resource health unresolved. Check business health separately. |
| `release.circuit_opened` | Inspect the incident and pause or recovery progress. |
| `operation.resolution_required` | Verify the external or native effect and current authority before resolving. |
| `operation.completed` | Check operation ID, result and remaining work. |
| `run.intervention_required`, `run.lease_expired` | Inspect control, blockers and resume locations. Verify outstanding effects during draining. |
| `release.recovery_required` | Inspect the recovery lock and rollback cursor. Resume the offered action. |
| `release.completed` | Check status, code, history and external goals. Recovery or failure can also end a release. |
| `release.hook_completed` | Inspect hook stage, outcome (`Passed`/`Failed`/`Inconclusive`/`Timeout`) and recorded evidence. |
| `recovery.failed` | Diagnose uncertain rollback operations or repair errors. Escalate if necessary. |
| `application.repaired` | Confirm the same stable generation and business recovery. |
| `application.capacity_warning` | Inspect retention, storage, protected references and backlogs. |
| `application.rollback_changed` | Recheck snapshots, images and ConfigMaps. A first release may lack a predecessor. |
| `run.assignment_changed` | Refresh owner, invitation, lease and control epoch. |
| `approval.requested`, `approval.reviewed` | Inspect scope, votes, expiration and status. The initiator must still submit. |
| `run.reviewed` | Check live gate digest, votes, status and deadline. |

1. Subscription `cursor` defaults to `start`, the oldest retained position. Use `latest` for future events or an ID on the same target. Sequences increase per target. State and its event commit together. Deduplicate by cluster, target and event ID.
2. Provide `namespace` and `app` for one target. Normal consumption scans up to 64 and returns up to eight matches. Explicit replay defaults to 30 events, maximum 100. Long polls allow 1–30 seconds. Recheck authority and live state for delayed events.
3. Persist the entire page before acknowledging `items[].cursor`. This marks the last scanned event, even on a filtered empty page. An empty cursor means no progress. Top-level `next` pages across targets. Use distinct named subscriptions for independent consumers.
4. Replaying with `after` leaves checkpoints untouched. Normal retention rotates in pages of 64, keeping at least the latest 2,048 events. Slow consumers cannot prevent expiry. For HTTP 410 `EVENT_CURSOR_EXPIRED`, omit `after` and [reconcile the gap](autonomy.md#reconcile-a-retention-gap) before acknowledging with `reconcileDigest`. Missing reconciliation yields `RECONCILIATION_REQUIRED`. On `EVENT_LOG_INCOMPLETE` stop acknowledging and check storage and backups.
5. Recover lost responses by original request ID and body. Check `commandState`. Subscription changes create separate audit runs. Unsubscribing removes that subscription and its progress.

```bash
# Use this target’s nonempty items[].cursor only after processing the entire gap-free page.
agentctl inbox ack shop/catalog --subscription reviewer --cursor "$cursor"
# Replay leaves the checkpoint unchanged.
agentctl agent inbox shop/catalog --subscription reviewer --after start
# Run the following command only to retire this consumer.
agentctl event unsubscribe shop/catalog --subscription reviewer
```

### Acknowledged events and open work

Use `agentctl agent inbox --view actionable` for work you can perform and `--view pending` for all visible outstanding items. Narrow the query with `agentctl agent inbox shop/catalog --view pending`. These live views require no acknowledgement. Consuming a notification leaves its underlying gate, repair or unresolved effect open until separately addressed.

## Notification policies and Feishu

Use declarative `NotificationPolicy` CRs in the `agentcd` namespace to fan out events for managed or standalone targets to up to eight independent destinations per target, including signed Feishu custom bots (`type: feishu`, templates `release-card` or `summary`) and HTTPS webhooks (`type: webhook`, templates `envelope` or `summary`, with optional `Authorization: Bearer` and `X-Agentcd-Signature-256` HMAC-SHA256 headers). See [production-feishu.yaml](../examples/notifications/production-feishu.yaml).

- **Deterministic 3-tier routing.** Policies list explicit `targets.namespaces` (no `*`), optional `apps`/`excludeApps`, `matchLabels` (matched against `DeliveryApplication.spec.labels`), `kinds` (`managed`/`standalone`) and `eventTypes`. Precedence resolves `exact` (explicit app) > `label` (`matchLabels`) > `wildcard` (`apps: ["*"]`), deduplicating identical `(type, secretRef)` pairs so one event never sends duplicate alerts to the same bot. When policies exist and none match a target, `release_plan` and `app_inspect(view=diagnosis)` surface `NO_NOTIFICATION_COVERAGE`.
- **Signed Feishu custom bots & HTTP 200 failure detection.** Feishu destinations sign payloads with HMAC-SHA256 (`timestamp` + `\n` + `signingSecret`) and render non-Turing-complete interactive cards that distinguish verified managed promotions (`green`) from unverified standalone operations (`wathet`, never green). Because Feishu custom bots can return HTTP 200 with a nonzero JSON `code` or `StatusCode`, AgentCD parses the response body and treats any nonzero code or invalid JSON as a retryable delivery failure (`FEISHU_CODE_<n>` / `INVALID_BOT_RESPONSE`).
- **Control-plane-only Secret isolation & SSRF egress.** Destination credentials live strictly in the `agentcd` namespace—either as Secrets labeled `agentcd.io/secret-role: notification-destination` with `type: agentcd.io/notification-destination` (enabled via `AGENTCD_NOTIFICATION_SECRETS=1`) or mounted read-only via `-notification-secrets-dir` (`os.OpenRoot`, zero Kubernetes Secrets RBAC). Every resolved IP is validated before dialing to block loopback, link-local, IMDS (`169.254.169.254` / `fd00:ec2::254`), private/CGNAT ranges, Kubernetes API IP and pod IP; Feishu defaults to `open.feishu.cn` and `open.larksuite.com` unless explicitly extended via `-notification-allowed-hosts` with a private `caPEM`.
- **Per-destination state and diagnostics.** Each `(target, policy, destination)` maintains its own `NotificationDelivery` CR with separate `standard` and `incident` lanes. Use `notification_preview`, `notification_status` and `notification_control`—see [NotificationPolicy diagnostics and recovery](autonomy.md#notificationpolicy-diagnostics-and-recovery).

## Webhook delivery

An administrator configures an HTTPS receiver and 1–1,024 exact `targets`. Omit `eventTypes` to select all. `caPEM` holds the trusted CA chain and `token` is optional. Build the Secret from a protected file. Keep credentials out of declarations and agent inputs.

```bash
umask 077
jq -n --rawfile ca ./receiver-ca.crt --rawfile token ./receiver-token \
  '{url:"https://receiver.example.com/agentcd", caPEM:$ca,
    token:($token|rtrimstr("\n")), maxAttempts:6, maxPendingSeconds:600,
    targets:[{namespace:"shop",app:"catalog"}]}' \
  > destination.json
kubectl -n agentcd create secret generic agentcd-event-webhook \
  --from-file=destination.json --dry-run=client -o yaml | kubectl apply -f -
export AGENTCD_EVENT_WEBHOOK=1
# Preserve the existing image, cluster ID, registry and other enabled options.
bash deploy/install.sh
```

The receiver gets JSON `{cluster,target,event}`, `Idempotency-Key: <event.id>` and an optional Bearer header. Persist before returning 2xx. Timeout is three seconds. Redirects are disabled. Each target and lane preserves order, but incident and ordinary deliveries can interleave. Isolation lets later events proceed.

Only routes matching at creation are queued. Inspect `retention_status.events.webhookPending` and `deadLetters`. Attempts or age limits isolate failures. `RouteUnavailable` isolates immediately. After changing the destination follow [explicit migration and redelivery](autonomy.md#webhook-failure-and-recovery).

## Patrol and repair

Set `intervalSeconds` and `graceSeconds` to 5–86,400 seconds each. Background checks require an active idle application with a verified stable version. Active runs, pending adoption or commands, unresolved effects and recovery locks block repair. The stable release defines desired state.

| Mode | Behavior |
| --- | --- |
| `ignore` | Skip background patrol. Explicit inspection remains available. |
| `notify` | Default. Record drift and health changes without writes. |
| `approval` | An authorized caller previews and confirms the exact change. |
| `auto` | Requires at least two observations of identical drift within the same authority scope and the grace period to elapse. Explicit confirmation is still possible. |

```bash
agentctl app repair shop/catalog --mode preview
```

Inspect `stableVersion`, `stableRunId`, `generation` and `observedVersion`. Template fields describe image, config and replica count. `running` groups actual Pods by image and configuration, confirms ReplicaSet ownership and counts ready Pods. Groups beyond eight are summarized. Ambiguous versions stay unidentified. `differences` includes resource, UID, field, expected and actual digests, `repairable` and `healthOnly`. It excludes config bodies and Secret contents. Review `repairSteps`, `allowed` and `blocked`.

- Repair existing, confirmed stable resources only. Apply conditional changes to managed Deployment fields, Service selectors or ports, then the dedicated route. Verify workload readiness before switching the Service and check the Service and Gateway before routing.
- Config references can be restored. Corrupt immutable contents, missing resources, UID replacement, altered adopted baselines, competing controllers, unverified backends and shared routes require investigation. Health changes alone do not identify a field to modify.
- Grant the confirmer `read`, `repair` and the relevant resource actions. Grant `system:agentcd:repair` separately for automatic repairs. Limit it to the intended application and resources.
- A preview digest binds the caller, grants, declaration, stable generation and differences. Use a fresh preview for this identity. `lastInspection` is diagnostic only. Execution rechecks leadership and permissions and reads back ambiguous writes. Repair runs have a five-minute limit.

Patrol never accepts a changed adoption fingerprint as the new baseline. For this drift, an explicit repair preview reports `POLICY_READ_ONLY` in `notify` or `ignore` mode and `MANUAL_INTERVENTION` in `approval` or `auto` mode. If a loader downloads the application at startup, `observedVersion` alone cannot verify the running binary. To keep an intentional emergency update, independently verify each backend and [rebaseline the adopted application](onboarding.md#rebaseline-an-adopted-application). Leave the patrol policy in place.

In approval mode `CONFIRMATION_REQUIRED` prompts a caller-specific preview. The patrol subject needs no automatic write permission for this mode. Respect any additional [approval policy](autonomy.md). Set `preview` to the reviewed digest.

```bash
agentctl app repair shop/catalog --mode apply --preview-digest "$preview_digest" --reason "$reason"
agentctl run context "$run_id"
agentctl app repair shop/catalog --mode preview
agentctl app inspect shop/catalog --view live
```

### Recover an adopted template

An added `volume` or `volumeMount` changes the adopted fingerprint, even for a reviewed, read-only telemetry mount. The recorded UID and digest cannot reconstruct the original template. A `rebaseline` grant covers artifact changes only.

1. Pause competing writers. Compare the live Deployment with the last confirmed manifest from your deployment system. Review the volume source, mount path and affected containers. Obtain separate authorization for the workload change.
2. If you can remove the mount, use that system to restore the confirmed template in place. To keep a verified new artifact, retain only the supported version changes relative to that template. Preserve Deployment and Service UIDs and selectors. Expect a rollout when the Pod template changes.
3. Wait for every backend to become ready and check `agentctl app inspect shop/shipping --view live` with your target. If only the artifact still differs, verify every backend again, then obtain a fresh [rebaseline preview and any required approvals](onboarding.md#rebaseline-an-adopted-application).

When an authorized rollout already added a startup probe or a read-only Secret mount, use the separate procedure below to keep those changes. Leave all other drift visible until the workload owner resolves it. Never edit management records or repeat adoption to clear drift.

### Confirm reviewed template additions

`app_reconcile_template` is a one-time confirmation on an adopted baseline. It supports an updated artifact pin with unchanged images, plus a new main-container startup probe, a new read-only Secret volume and mount, or both. Existing probes and mounts cannot be replaced. Submit all additions together. The command updates the management record and preserves the release chain. It never rolls Pods or writes workloads, Services or Secrets.

1. Follow the [artifact verification steps](onboarding.md#verify-the-live-artifact). Stop competing writers. Keep the last confirmed, API-defaulted Deployment and compare it with the serving one. Verify the executable on every backend and record independent, non-sensitive evidence. Inspect the probe command and Secret projection locally. AgentCD never reads Secret data and cannot verify that an optional Secret exists.
2. Grant the operator `reconcileTemplate` in addition to `rebaseline`, its resource permissions and `propose`. For a mount, the rule granting `reconcileTemplate` must explicitly name the source Secret in `resources.Secret`. A wildcard alone fails. Require `independent` or `dual` approval by distinct reviewers. Upgrade the CRDs, both replicas and clients before enabling this operation.
3. Set `spec.rebaseline.templateReview` through the application's configuration owner. Replace the placeholders below. Hash each complete old and new Deployment `spec.template` and each added object separately (the probe, one volume and its corresponding mount). Use lowercase SHA-256 of Go `encoding/json.Marshal` on each unstructured object with sorted map keys, HTML escaping and no trailing newline, as in [the test fixture](../test/e2e/rebaseline.py). Keep the API defaults and array order. Omit all three volume fields for a probe alone. Omit the probe digest for a mount alone. Omit `initContainer` for a single pin.

```yaml
spec:
  approval:
    mode: independent
  rebaseline:
    versionEnv: BINARY_VERSION
    initContainer: fetch
    pins: {v1: build-41, v2: build-42}
    templateReview:
      previousDigest: "<previous-template-sha256>"
      proposedDigest: "<proposed-template-sha256>"
      startupProbeDigest: "<probe-sha256>"
      volumeName: telemetry
      volumeDigest: "<volume-sha256>"
      mountDigest: "<mount-sha256>"
```

Read the declaration back. Check both template digests, all differences, the prior release, and the ready backends in the preview before submitting the proposal. Set `work` to a private directory, `evidence` to the ordered evidence references and `reason` to the change justification.

```bash
agentctl app reconcile-template shop/shipping --mode preview --release-version v2 \
  --evidence-refs "$evidence" > "$work/preview.json"
jq --arg reason "$reason" '{target, mode:"reconcileTemplate", releaseVersion:.proposed.version,
    previewDigest, evidenceRefs, reason:$reason}' "$work/preview.json" > "$work/proposal.json"
agentctl approval request -f "$work/proposal.json"
agentctl approval get shop/shipping
```

An independent reviewer must check the original manifests against the digests and [approve the proposal](autonomy.md). Use the approved digest for `approval_digest`. The proposer must keep the same identity, reason, version and evidence in the same order.

```bash
jq --arg digest "$approval_digest" '.mode="apply" | .approvalDigest=$digest' \
  "$work/proposal.json" > "$work/confirmation.json"
agentctl app reconcile-template -f "$work/confirmation.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

Confirm `stableVerified=true` and check the new history entry and the previous run. A stale preview or a failed check leaves the old head intact. The previous version is evidence only. Probe commands and Secret contents stay out of the plan. The controller reconstructs the complete old fingerprint on a private copy. Extra changes, injected containers or mounts, shared or writable mounts, and mismatched serving Pods stop confirmation. After acceptance you can remove the review declaration and its extra grant. Subsequent artifact-only confirmations retain the recorded template checks.

## Verification

Prepare the [local tools](quickstart.md) and a Distribution registry binary, then run `AGENTCD_REGISTRY_BIN=/path/to/registry make e2e-maintenance`. It uses an isolated Kind cluster. See the [verification results](verification.md).
