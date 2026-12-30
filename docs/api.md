# Agent API reference

On the development branch, `agentctl schema` lists the 15 default MCP tools. `agentctl schema --all` includes 27 role extensions for 42 tools in total. Run `agentctl schema run_decide` to inspect one input and output schema. `agentctl openapi` covers 41 HTTP operations. `request_local` reads a private client directory.

The `onboarding` role has included `app_rebaseline` since 1.1.2. Version 1.1.3 adds [shared pin checks](onboarding.md#share-a-pin-with-an-init-container) with the same request fields. [Upgrade the CRDs, controller and CLI](operations.md#failover-and-maintenance) before granting the separate `rebaseline` permission.

## Operation lookup

The table lists unconditional requirements. Check the schema for alternatives, conditional fields, enums and limits. Pass the application as `namespace/app` on the CLI. With HTTP, substitute path variables, put the remaining GET fields in the query string and POST fields in the JSON body.

| MCP | agentctl | HTTP | Role | Required inputs |
| --- | --- | --- | --- | --- |
| `identity_get` | `identity get` | `GET /v1/whoami` | `core` | — |
| `app_list` | `app list` | `GET /v1/apps` | `core` | — |
| `app_inspect` | `app inspect` | `GET /v1/apps/{namespace}/{app}` | `core` | `namespace`, `app` |
| `artifact_list` | `artifact list` | `GET /v1/apps/{namespace}/{app}/artifacts` | `core` | `namespace`, `app` |
| `release_plan` | `release plan` | `GET /v1/apps/{namespace}/{app}/plan` | `core` | `namespace`, `app`, `releaseVersion` |
| `release_submit` | `release submit` | `POST /v1/releases` | `core` | `target`, `releaseVersion`, `previewDigest` |
| `release_rollback` | `release rollback` | `POST /v1/releases/rollback` | `core` | — |
| `release_history` | `release history` | `GET /v1/apps/{namespace}/{app}/releases` | `core` | `namespace`, `app` |
| `run_context` | `run context` | `GET /v1/runs/{runId}/context` | `core` | `runId` |
| `run_decide` | `run decide` | `POST /v1/runs/{runId}/decisions` | `core` | `runId`, `baseRevision`, `controlEpoch`, `stepId`, `iteration`, `decision` |
| `run_control` | `run control` | `POST /v1/runs/{runId}/control` | `core` | `runId`, `baseRevision`, `controlEpoch`, `control` |
| `operation_submit` | `operation submit` | `POST /v1/operations` | `core` | `action` |
| `agent_inbox` | `agent inbox` | `GET /v1/inbox` | `core` | — |
| `inbox_ack` | `inbox ack` | `POST /v1/inbox/ack` | `core` | `target`, `cursor` |
| `request_get` | `request get` | `GET /v1/requests/{requestId}` | `core` | — |
| `app_adopt` | `app adopt` | `POST /v1/apps/adopt` | `onboarding` | `target`, `mode` |
| `app_rebaseline` | `app rebaseline` | `POST /v1/apps/rebaseline` | `onboarding` | `target`, `mode`, `releaseVersion`, `evidenceRefs` |
| `app_reconcile_template` | `app reconcile-template` | `POST /v1/apps/reconcile-template` | `onboarding` | `target`, `mode`, `releaseVersion`, `evidenceRefs` |
| `app_control` | `app control` | `POST /v1/apps/control` | `management` | `target`, `mode`, `appDigest`, `reason` |
| `artifact_register` | `artifact register` | `POST /v1/artifacts` | `artifacts` | `target`, `releaseVersion`, `image` |
| `app_repair` | `app repair` | `POST /v1/apps/repair` | `governance` | `target`, `mode` |
| `approval_get` | `approval get` | `GET /v1/apps/{namespace}/{app}/approval` | `approval` | `namespace`, `app` |
| `approval_request` | `approval request` | `POST /v1/approvals` | `approval` | `target`, `mode`, `previewDigest`, `reason`, `evidenceRefs` |
| `approval_review` | `approval review` | `POST /v1/approvals/reviews` | `approval` | `target`, `mode`, `approvalDigest`, `reason` |
| `run_review` | `run review` | `POST /v1/runs/{runId}/reviews` | `approval` | `runId`, `baseRevision`, `controlEpoch`, `stepId`, `iteration`, `approvalDigest`, `mode`, `reason`, `evidenceRefs` |
| `run_coordinate` | `run coordinate` | `POST /v1/runs/{runId}/coordination` | `collaboration` | `runId`, `baseRevision`, `controlEpoch`, `mode`, `reason` |
| `webhook_status` | `webhook status` | `GET /v1/apps/{namespace}/{app}/webhook` | `operations` | `namespace`, `app` |
| `webhook_control` | `webhook control` | `POST /v1/webhooks/control` | `operations` | `target`, `mode`, `reason` |
| `notification_preview` | `notification preview` | `GET /v1/targets/{namespace}/{app}/notifications/preview` | `operations` | `namespace`, `app` |
| `notification_status` | `notification status` | `GET /v1/targets/{namespace}/{app}/notifications` | `operations` | `namespace`, `app` |
| `notification_control` | `notification control` | `POST /v1/notifications/control` | `operations` | `target`, `policy`, `destination`, `mode`, `reason` |
| `event_subscribe` | `event subscribe` | `POST /v1/events/subscribe` | `operations` | `target`, `subscription` |
| `event_unsubscribe` | `event unsubscribe` | `POST /v1/events/unsubscribe` | `operations` | `target`, `subscription` |
| `retention_status` | `retention status` | `GET /v1/apps/{namespace}/{app}/retention` | `operations` | `namespace`, `app` |
| `archive_list` | `archive list` | `GET /v1/apps/{namespace}/{app}/archives` | `operations` | `namespace`, `app`, `category` |
| `rollback_readiness` | `rollback readiness` | `GET /v1/apps/{namespace}/{app}/rollback-readiness` | `operations` | `namespace`, `app` |
| `run_watch` | `run watch` | `GET /v1/runs/{runId}/watch` | `diagnostics` | `runId` |
| `run_revision` | `run revision` | `GET /v1/runs/{runId}/revisions/{revision}` | `diagnostics` | `runId`, `revision` |
| `target_get` | `target get` | `GET /v1/targets/{namespace}/{app}` | `diagnostics` | `namespace`, `app` |
| `run_list` | `run list` | `GET /v1/runs` | `diagnostics` | — |
| `request_list` | `request list` | `GET /v1/requests` | `diagnostics` | — |
| `request_local` | `request local` | `LOCAL` | `diagnostics` | — |

`core` is the default set. Use `request_get` with a single `requestId` or search via `GET /v1/requests` with `view=unresolved` or `view=recent`. Choose one of the three [rollback](#rollback) input shapes.

## From discovery to confirmation

1. Check `identity_get` and `agent_inbox(view=actionable)`. Page through `app_list`. Narrow `app_inspect` to `summary`, `permissions`, `live` or `diagnosis`. See [applications](applications.md).
2. Choose an immutable version from `artifact_list`. Pass `namespace`, `app` and `releaseVersion` at the top level of `release_plan`. Read `allowed`, `findings`, `impacts`, windows, template constraints and recovery permissions. Obtain required approvals for this exact preview.
3. Send `target`, `releaseVersion` and the original `previewDigest` to `release_submit`. An `Applied` receipt concerns the command. Save `requestId`, `runId` and `cursor`, then follow the run for the delivery result. Recover uncertain requests first.
4. Use `run_context` to wait for a gate. Compare the candidate and baseline on your external platform. Recheck the target, run, step, revision, epoch and deadline immediately before writing. Use the current `actions`, supplying `required` and the selected `choiceInputs`. MCP reports `available` and `requiresRole` for this session.
5. Authorize each gate separately. Wait externally for more samples. Pausing or transferring control preserves the original deadline. Check `finished`, `outcome`, `release_history` and `app_inspect(view=live)`. Verify business recovery independently.

### Correlation, waits and outcomes

A new release, standalone operation or historical rollback can carry `externalTaskId`. Use 1–128 characters, starting with an ASCII letter or digit and continuing with letters, digits, `_`, `.`, `:`, `/` or `-`. The ID follows the run through requests, context, events and history. It can repeat. A new session can use `request_get(view=recent,externalTaskId=...)`. Idempotency is scoped to the subject and `requestId`.

`run_context` returns immediately by default. Supply `waitSeconds` (1–30) and `until` for a long poll. With `change`, the default, pass the last cursor or start from the current version. Use `action` for a decision or intervention, or wait specifically for `decision`, `intervention` or `finished`. Completion wakes all waits. Read `reason` and save the new cursor even on `timedOut=true`. A current gate can satisfy a wait with `changed=false`. Use `view=full` for the plan, steps, history and `assessmentHistory`, or `run_watch` with the diagnostics role for deltas.

Use `cluster`, `target`, `release.stable` and `release.candidate` to select the right versions, digests, Deployments and slots on your observability platform. Open gates expose `stage`, `configuredTrafficPercent`, `stageReadyAt` and `decisionDeadline`. `routeAcceptedAt` appears only for a ready HTTPRoute. Measure actual traffic and choose an observation window externally.

For a managed gate, retain `actions[].arguments` and add `decision="continue"`, a nonempty `reason` (up to 512 bytes) and 1–8 `evidenceRefs`. Use single-line durable IDs of at most 256 bytes each, up to 1,024 bytes for the JSON array. Exclude credentials and raw data. AgentCD validates the format and length without fetching the evidence. Optionally declare `businessVerdict="Passed"` when advancing, or `Failed` or `Inconclusive` when rolling back or stopping.

- `outcome.deliveryOutcome` distinguishes `InProgress`, `Promoted`, `Restored` and `RecoveryRequired`, among other states. Inspect `previousVersion`, `requestedVersion`, `stableVersion` and `durationSeconds`.
- Read `resourceVerification` separately from `businessVerdict` and `verdictSource`. Only an external statement sets the business result. An earlier stage or an independent vote cannot imply final success. Without a final verdict expect `NotEvaluated`. Restoration preserves the rejection.
- Check `recovery`, `requiresAction`, `circuit` and `rollbackScope`. Review `rollbackLimits` and `externalReviewRequired` before assuming a database or other external effect was undone.

### Rebaseline after an emergency update

Use [the rebaseline procedure](onboarding.md#rebaseline-an-adopted-application) after independently verifying the new version on every backend of an adopted application. Check `app_inspect(view=permissions).canRebaselinePlan` first. The preview checks resource permissions and live state.

For a [shared pin](onboarding.md#share-a-pin-with-an-init-container), the administrator names the loader in `DeliveryApplication.spec.rebaseline.initContainer`. The request stays the same. Check `proposed.initContainer`, `proposed.versionEnv`, `proposed.versionPin` and the two matching changes in `differences`.

For an adopted app with a shared pin, `app_inspect(view=permissions)` reports `canPlan=false`. If the confirmed loader binding is missing or renamed, `canRebaselinePlan` is also false. Restore the recorded binding before requesting a new preview.

1. For `mode=preview`, send only `target`, `mode`, `releaseVersion` and 1–8 `evidenceRefs`. Omit the HTTP `Idempotency-Key`. Compare `previous`, `proposed`, `differences`, `backends` and `liveDigest`. Rebaselining provides no rollback to the previous version (`rollbackAvailable=false`).
2. For `mode=apply`, keep the same target, version and ordered references. Add the `previewDigest` from an allowed preview and a nonempty `reason`. If [approval](autonomy.md#from-preview-to-execution) is required, first request it with `mode=rebaseline` and include the approved `approvalDigest` when applying. Send one HTTP `Idempotency-Key` per mutation. If the preview becomes stale, inspect again and obtain a fresh preview and any required approvals.
3. A successful run returns `outcome.deliveryOutcome=Rebaselined` and `outcome.driftStatus=Healthy`. See `run_context(view=full).run.release.rebaseline` for the audit record and `release_history` for the previous version in `from`. Check the live application again.

### Reconcile an adopted template

This operation is under development and unavailable in 1.1.3. Use `app_reconcile_template` for an independently verified version change that also added a startup probe, a read-only Secret volume and mount, or both. Ordinary `app_rebaseline` remains limited to artifact changes.

1. Require both `rebaseline` and `reconcileTemplate` grants. The administrator must bind the old and new template digests and the exact additions in `spec.rebaseline.templateReview`, with `spec.approval.mode` set to `independent` or `dual`. Check `app_inspect(view=permissions).canReconcileTemplatePlan`.
2. Use the preview fields above on `POST /v1/apps/reconcile-template`. Check every difference and serving backend against independent evidence. Stop on any mismatch. Keep sensitive values outside the evidence references.
3. Submit `approval_request(mode="reconcileTemplate")` for the exact target, version, preview digest, reason and ordered evidence references. Wait for the required independent reviews. A `rebaseline` approval cannot authorize this operation.
4. Only after approval, send `mode=apply` with the reviewed fields, `approvalDigest` and one HTTP `Idempotency-Key`. Missing approval is rejected. Confirm the new baseline and preserved history, then verify that Pod UIDs and traffic are unchanged.

### Rollback

Choose one form of `release_rollback`. Recover a lost response with the original business request ID.

| Intent | Inputs | Conditions |
| --- | --- | --- |
| Undo a promoted release | `target`, `sourceRunId` | The source must still be the current reversible release. An active run or a newer promotion blocks it. |
| Undo an active run or retry recovery | `runId`, `baseRevision`, `controlEpoch` | Requires current control, recovery rights and recorded reversible changes or failed recovery progress. |
| Reject a gate | The previous row plus `stepId` and `iteration` | Requires decision and rollback rights for this exact open, unexpired gate. |

### Ongoing work

Filter `agent_inbox` by `namespace` and `app`, or follow `next` as `after` across applications. Restart each sweep from the beginning as priorities can change. Wait up to 30 seconds with `waitSeconds`.

| View | Returns | Next action |
| --- | --- | --- |
| `actionable` | Work for the current subject, grants, control, invitations and vote state | Follow `pending[].tool` and `action`. Address recovery and uncertain effects first, then interventions, transfers, deadlines and drift. |
| `pending` | Live work, including items owned by others | Refresh after a change. Both live views are independent of acknowledgements. |
| `events` (default) | Durable events and replay | Persist each application's events in order, then use `inbox_ack` with its `target`, `cursor` and applicable subscription or `reconcileDigest`. |

An event with `summary.businessVerdict=NotEvaluated` has no final business verdict. Clients can read this value in completion events, including webhook and notification history. When submitting a decision without a verdict, omit `businessVerdict`.

Omit `after` to resume a single target from its durable position. `after=start` or an old event ID starts a replay. Never acknowledge the tail of a replay in place of the next pending page. Filtered empty pages can still advance the cursor. Deduplicate by cluster, target and event ID. Inspect `reconciliation` for gaps. See [cross-session work](autonomy.md).

## Role extensions

Use `agentctl mcp --roles approval,collaboration` or `AGENTCD_MCP_ROLES`. `all` selects all eligible roles. Use `identity_get(view=permissions)` and refresh `tools/list` when grants change. The client filters extensions and rechecks eligibility at call time. The server authorizes each target, action and resource independently of tool visibility.

- `onboarding` covers adoption and rebaselining with separate `adopt` and `rebaseline` grants. `management`, `artifacts` and `governance` cover lifecycle changes, registration and drift repair respectively.
- `approval` enables independent change and gate reviews. `collaboration` covers claims, transfers and leases. See [coordination](autonomy.md).
- `operations` covers subscriptions, `NotificationPolicy` preview/status/per-destination recovery (`notification_preview`, `notification_status`, `notification_control`), legacy Webhook delivery, archives, capacity and rollback readiness. `diagnostics` exposes run deltas, revisions, targets and request records.

Administrators manage Kubernetes RBAC, `ReleasePolicy`, `DeliveryApplication`, `NotificationPolicy` and server flags directly. CLI subcommands remain subject to server authorization.

## Connection, identity and request records

| Variable | Value |
| --- | --- |
| `AGENTCD_SERVER` | Service URL including the scheme. Use HTTPS. HTTP is restricted to explicit local development on a loopback IP. |
| `AGENTCD_CA` | Optional PEM CA or demo certificate. Otherwise use the system trust store. |
| `AGENTCD_TOKEN_FILE` | Reread for every call. TokenReview checks the expected audience, `agentcd` by default. |
| `AGENTCD_STATE_DIR` | Private request directory, default `~/.agentcd/requests`. Point MCP and CLI at the same directory to share local records. |

The CLI takes JSON with `-f FILE` or `-f -`. Success goes to stdout. Errors go to stderr with nonzero exit status. API subcommands accept `--server`, `--ca`, `--token-file`, `--state-dir` and `--timeout` after positional arguments. The HTTP timeout defaults to 45 seconds.

Before sending a mutation, the client verifies identity with the same token, atomically records the server, cluster, subject fingerprint, ID, operation, digest and timestamp, and syncs the file and directory. Permissions are 0600 and 0700 respectively. A write failure stops submission. Records exclude tokens and command bodies. Use `--request-id` on the CLI, `requestId` in MCP or one `Idempotency-Key` header over HTTP.

For a given cluster, subject and ID, identical inputs return the existing request's current state. Differences conflict. The digest includes action, arguments, template name, revision, epoch and recovery position. JSON key order and JSON-RPC IDs have no effect. Preserve the business ID across clients. A dropped response can produce `TRANSPORT_ERROR` with that ID. Query it before explicitly retrying the same body. Safe reads can retry within their budget.

IDs use UTC `YYYYMMDDThhmmssZ`, a hyphen and a unique 1–96 character suffix starting with an ASCII letter or digit. The remaining characters can also include `.`, `_` and `-`. Maximum future skew is five minutes. Default retention is 30 days from creation. Existing records take precedence. After cleanup, extending retention cannot revive an expired ID.

### Lost response or missing local record

```bash
agentctl request get --view unresolved --namespace shop --app catalog
agentctl request get --view recent --namespace shop --app catalog --limit 20
agentctl request get "$id"
agentctl request local --limit 20
```

Use `request_get` with `{"view":"recent","namespace":"shop","app":"catalog","limit":20}` or `GET /v1/requests?view=recent&namespace=shop&app=catalog&limit=20`. Results are newest first for the subject's readable targets. `unresolved` includes pending requests and applied requests tied to active or recovering runs. Failed repair stays actionable while drift persists. A healthy patrol clears the pending item. `recent` also includes terminal and rejected records. Match target, operation, time and digest, then check the exact ID. Inspect associated runs when several match.

`request_local` is scoped to server, cluster and subject. Pages default to 30, maximum 100. Pass `next` as `after`. Invalid entries count toward `skipped`. At most once per day per directory, a write removes verified records when both creation time and modification time exceed 30 days. Server retention is independent.

### Response validation

MCP `outputSchema` describes success and an error with `code`, `message`, `status` and `retryable`. OpenAPI separates responses by HTTP status. CLI and MCP reject empty success objects, incomplete receipts and mismatched IDs. For `INVALID_RESPONSE` recover by request ID before issuing another mutation.

## HTTP calls

In a configured Linux session, use curl, jq and OpenSSL for a check. Read [request handling after restore](resilience.md#requests-after-restore) before generating a new ID. The token goes through curl's configuration input.

```bash
(
set -euo pipefail
agentcd_http() {
  printf 'header = "Authorization: Bearer %s"\n' "$(cat "$AGENTCD_TOKEN_FILE")" |
    curl --silent --show-error --cacert "$AGENTCD_CA" --config - "$@"
}
tag=$(agentcd_http --fail "$AGENTCD_SERVER/v1/whoami" | jq -er '.requestIdTag // ""')
suffix=$(openssl rand -hex 12)
id="$(date -u +%Y%m%dT%H%M%SZ)-${tag}$suffix"
mkdir -p .agentcd
printf '%s\n' "$id" > .agentcd/request-id
agentcd_http -H "Idempotency-Key: $id" -H 'Content-Type: application/json' \
  --data-binary @examples/shop/job-fixed.json "$AGENTCD_SERVER/v1/operations"
agentcd_http "$AGENTCD_SERVER/v1/requests/$id"
)
```

First acceptance returns HTTP 202 and `Location`. Replays return 200. On disconnect or 503, look up the original ID. If absent, retry only the same ID and content. A recorded rejection remains a rejection. Choose a fresh ID only for a new intent.

## MCP integration

Launch `agentctl mcp` over local stdio. Replace the example paths with absolute paths visible to the client. Keep the bearer token in a file.

```json
{
  "mcpServers": {
    "agentcd": {
      "command": "/opt/agentcd/bin/agentctl",
      "args": ["mcp"],
      "env": {
        "AGENTCD_SERVER": "https://agentcd.example.internal",
        "AGENTCD_CA": "/etc/agentcd/ca.crt",
        "AGENTCD_TOKEN_FILE": "/run/agentcd/token",
        "AGENTCD_STATE_DIR": "/home/agent/.agentcd/requests"
      }
    }
  }
}
```

A macOS host can start the Linux client with OrbStack. Replace the sample path with the `env.sh` printed by `make demo-agent`. It refreshes the demo token on startup.

```json
{
  "mcpServers": {
    "agentcd-demo": {
      "command": "orb",
      "args": ["-m", "ubuntu", "bash", "-lc", "source /path/to/env.sh && exec agentctl mcp"]
    }
  }
}
```

A `tools/call` parameter example follows. The client creates a missing mutation ID before sending. `structuredContent` and the JSON text in `content` carry equivalent results. Forward one copy to the model. When compacting receipts, preserve request and run IDs plus error information. Inspect `isError` and `error.code` for failures.

```json
{
  "name": "release_plan",
  "arguments": {"namespace": "shop", "app": "catalog", "releaseVersion": "v2"}
}
```

Read `agentcd://skills/cli` and `agentcd://skills/mcp` offline through `resources/list` and `resources/read`. CLI equivalents are `agentctl skill list`, `agentctl skill get cli` and `agentctl skill get mcp`.

## Error handling

| HTTP | Codes | Next step |
| --- | --- | --- |
| 404 | `SUBSCRIPTION_NOT_FOUND` | Check the name and target before creating a subscription. |
| 409 | `SUBSCRIPTION_EXISTS`, `SUBSCRIPTION_LIMIT` | Reuse the existing subscription or retire an unused one deliberately. |
| 409 | `POLICY_READ_ONLY`, `MANUAL_INTERVENTION`, `RISK_LIMIT` | Inspect ownership, limits and drift before another write. |
| 409 | `ROLLBACK_EXPIRED` | The protected rollback window closed. Evaluate a new managed release. |
| 410 | `EVENT_CURSOR_EXPIRED` | Read the named subscription in the inbox, reconcile any gap and acknowledge it. |
| 409 | `RECONCILIATION_REQUIRED`, `INBOX_CHANGED` | Refresh the target and digest. Acknowledge only the contiguous processed page. |
| 409 / 503 | `INBOX_INCOMPLETE`, `DEAD_LOG_INCOMPLETE` | Keep this application's position. Check the archive and backups. |
| 409 | `DELIVERY_CHANGED`, `ROUTE_CHANGED`, `REDRIVE_BUSY`, `MIGRATION_BUSY` | Refresh `notification_status` (or `webhook_status`), the route fingerprint and the previous intervention. |
| 409 | `APPROVAL_PENDING`, `APPROVAL_REQUIRED`, `APPROVAL_STALE`, `ALREADY_REVIEWED` | Inspect the live proposal or gate, reviewer, evidence and expiration. |
| 403 | `SELF_APPROVAL`, `ASSIGNEE_INELIGIBLE` | Use an independent reviewer or a recipient authorized for the remaining plan. |
| 409 | `WINDOW_CLOSED`, `ASSIGNMENT_CHANGED` | Check UTC windows, owner, invitation and lease. Keep the original deadline. |
| 409 | `IMAGE_NOT_PINNED`, `REGISTRY_NOT_CONFIGURED`, `MANIFEST_UNAVAILABLE`, `BLOB_UNAVAILABLE` | Check the pinned digest, registry grants, manifest and layer availability. |
| 409 | `ROLLBACK_NOT_READY`, `ARTIFACT_CHECK_STALE`, `CONFIG_CONFLICT` | Recheck the current release, protected snapshot and configuration before planning. |
| 410 | `RUN_ARCHIVED` | Use `archive_list` for the summary. Original step details have expired. |
| 404 | `APP_NOT_FOUND`, `VERSION_NOT_FOUND` | Refresh visible applications and the version catalog. |
| 409 | `APP_STALE`, `PREVIEW_STALE`, `STALE_RELEASE` | Refresh the application, preview and stable source. |
| 409 | `REBASELINE_CONFLICT`, `AMBIGUOUS_VERSION`, `ARTIFACT_MISMATCH` | Compare the adopted fingerprint and declared version with the live image, version pin and other template fields. Investigate any additional change. |
| 409 | `EXTERNAL_PIN_REQUIRED` | A normal release could inherit the wrong artifact. For a shared pin, update both values externally, verify every backend and rebaseline. Changing the main image alone cannot update the loader. |
| 409 | `BACKENDS_CONVERGING` | Wait for every Service to select the same ready Pods. Verify all backends again before previewing. |
| 409 | `APP_INACTIVE`, `RECOVERY_REQUIRED`, `CIRCUIT_OPEN` | Resolve lifecycle or recovery work before starting another release. |
| 409 | `MANAGED_APPLICATION`, `GATE_REQUIRED` | Use the managed release path with the required gates and evidence. |
| 409 | `DECISION_STALE`, `TARGET_BUSY` | Refresh run, step, control and deadline. Check recovery in progress. |
| 409 | `RESOURCE_DRIFT`, `NOT_READY` | Check managed fields, readiness generation, endpoints and route. |
| 400 | `REQUEST_ID_REQUIRED`, `REQUEST_ID_INVALID`, `INVALID_JSON`, `RUN_MISMATCH` | Check timestamps, IDs, path and JSON fields. Unknown or duplicate fields are rejected. |
| 400 | `INVALID_PAGE`, `INVALID_REVISION`, `INVALID_ARGUMENT` | Check bounds and cursor scope. Remove duplicate parameters. |
| 409 | `HISTORY_INCOMPLETE` | Investigate missing, duplicate, unmatched or partly archived history before trusting the page. |
| 401 / 403 | `UNAUTHENTICATED`, `FORBIDDEN` | Check token audience and target grants. Reads and mutations have separate checks. |
| 404 | `NOT_FOUND` | Confirm cluster and ID. Preserve the ID after a lost response. |
| 409 | `REQUEST_ID_CONFLICT`, `REVISION_CONFLICT`, `CONTROL_CHANGED` | Inspect conflicts and re-read context. `REVISION_CONFLICT` includes `error.currentPlan`, revision and epoch at rejection. Replays preserve the rejection. |
| 409 | `CONTROL_REQUIRED`, `RUN_INACTIVE`, `RUN_FINISHED` | Check the current holder and phase. Use `target` and `sourceRunId` for historical rollback. |
| 409 | `NO_ROLLBACK`, `ROLLBACK_ACTIVE`, `STILL_RUNNING`, `NOT_RESOLVABLE`, `UNVERIFIED_RESULT` | Inspect rollback source, proof of termination and resolution rights. |
| 409 | `EVIDENCE_REQUIRED` | Verify externally, supply reasons and references or keep the gate open. |
| 410 | `CURSOR_EXPIRED` | Refresh `run_context`. Use `view=full` to recover detailed state. |
| 410 | `REQUEST_ID_EXPIRED` | Stop replay. Inspect the run and target before considering a fresh intent. |
| 413 / 422 | `COMMAND_TOO_LARGE`, `INVALID_PLAN`, `STATE_LIMIT` | Check input size, release constraints and capacity. Refresh the plan. |
| 503 | `RECOVERING`, `CONCURRENT_UPDATE`, `AUTH_UNAVAILABLE`, `UNAVAILABLE` | Back off and query by the same ID. A timeout leaves the outcome uncertain. |

Step errors also include `RESOURCE_DRIFT`, `UID_CHANGED`, `OWNERSHIP_CONFLICT`, `LOCAL_NODE_COVERAGE`, `JOB_FAILED`, `HOOK_FAILED`, `HOOK_INCONCLUSIVE`, `HOOK_TIMEOUT`, `INVALID_HOOK_OUTPUT`, `STALE_HOOK_RESULT`, `TIMEOUT`, `RESULT_UNKNOWN` and `EVIDENCE_REQUIRED`. Plan findings can also report `HOOK_TEMPLATE_INELIGIBLE`, `LOCAL_TRAFFIC_POLICY` or `NO_NOTIFICATION_COVERAGE`. Check [operations and control](workflows.md) before intervening.
