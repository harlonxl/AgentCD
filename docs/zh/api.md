# Agent 接入契约

在开发分支中，`agentctl schema` 输出默认的 15 个工具，`agentctl schema --all` 另含 27 个角色扩展（共 42 个工具）。`agentctl schema run_decide` 可单独查询输入约束和输出结构。`agentctl openapi` 列出 41 个 HTTP 操作。`request_local` 读取客户端请求目录，因而没有 HTTP 路由。

自 1.1.2 起，`onboarding` 角色提供 `app_rebaseline`。1.1.3 新增[共享制品版本](onboarding.md#与初始化容器共享制品版本)校验，调用参数不变。先[升级 CRD、控制器和 CLI](operations.md#主备切换和维护)，再单独授予 `rebaseline` 权限。

## 接口速查

表中列出无条件必填项。互斥的参数组合、条件必填字段、枚举、长度和分页上限见对应工具的 JSON Schema。CLI 用 `namespace/app` 表示应用，复杂输入可传 `-f`。HTTP 将路径参数放在 URL 中，其余查询字段放在查询字符串中，变更字段放在 JSON 正文中。

| MCP | agentctl | HTTP | 角色 | 必填参数 |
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

`core` 是默认工具集。`request_get` 可以凭 `requestId` 查一条请求，或用 `view=unresolved`、`view=recent` 通过 `GET /v1/requests` 检索。`release_rollback` 需要下文所述的三组参数之一。

## 从发现到确认

1. 先读 `identity_get` 和 `agent_inbox(view=actionable)`。通过 `app_list` 翻页发现应用。`app_inspect` 可用 `summary`、`permissions`、`live` 或 `diagnosis` 缩小响应。详见[应用登记和发现](applications.md)。
2. 通过 `artifact_list` 选择注册的不可变制品。`release_plan` 的 `namespace`、`app`、`releaseVersion` 是顶层参数。核对 `allowed`、`findings`、`impacts`、变更窗口、模板限制和回退权限。按需取得针对同一预览的审批。
3. `release_submit` 提交 `target`、`releaseVersion` 和原 `previewDigest`。命令回执的 `Applied` 表示已应用该命令，发布结果要看运行终态。保存 `requestId`、`runId` 和 `cursor`。响应不明时先恢复原请求。
4. 用 `run_context` 读取或等到下一个门禁，使用独立观测平台核实候选和基线。在提交前再次核对 `runId`、步骤、版本、代次、目标和截止时间。只使用返回的 `actions`，补齐 `required` 和所选 `choiceInputs` 的参数。MCP 的 `available` 表示当前会话能否使用该工具，`requiresRole` 指明扩展角色。
5. 每个门禁分别授权。需要延后时在外部等待。接管、暂停或交还不改原截止时间。最终检查 `finished`、`outcome`、`release_history` 和 `app_inspect(view=live)`。资源复原后仍须在外部验证业务。

### 关联、等待与交付结论

新发布、新的独立操作以及按 `sourceRunId` 发起的历史回退可带 `externalTaskId`。使用 1 至 128 个字符，以字母或数字开头，其余可用英文字母、数字、`_`、`.`、`:`、`/` 和 `-`。后续命令沿用运行上的关联标识。请求查询、上下文、事件和发布历史可关联同一外部任务。它允许重复，幂等仍由主体和 `requestId` 保证。新会话可用 `request_get(view=recent,externalTaskId=...)` 查找。

`run_context` 默认立即返回摘要。传 `waitSeconds` 1 至 30 和 `until` 等待。`change` 是默认条件，沿用上次的 `cursor`，无游标时从当前版本开始等待。`action` 等待决策或干预，也可指定 `decision`、`intervention` 或 `finished`。终态会唤醒所有等待。`reason` 给出唤醒原因，`changed` 表示游标是否变化。已在门禁时可有 `changed=false`。`timedOut=true` 仅表示本次等待超时，仍需保存新游标。`view=full` 返回计划、步骤、历史和 `assessmentHistory`。诊断角色的 `run_watch` 用于增量排查。

`cluster`、`target`、`release.stable` 和 `release.candidate` 定位应用、版本、制品摘要、Deployment 和槽位。开放的托管门禁提供 `stage`、`configuredTrafficPercent`、`stageReadyAt` 和 `decisionDeadline`。`routeAcceptedAt` 只在 HTTPRoute 就绪后返回，权重指配置值。关联实际流量、选择时间窗口和评估样本均在外部完成。

托管放行保留 `actions[].arguments`，加入 `decision="continue"`、非空 `reason` 和 1 至 8 条 `evidenceRefs`。理由最多 512 字节，每条引用最多 256 字节、单行，数组 JSON 最多 1024 字节。只传外部持久标识，避免凭据和原始数据。AgentCD 仅限制格式和长度，不访问或解释引用。业务通过时可显式声明 `businessVerdict="Passed"`。回退或停止可声明 `Failed` 或 `Inconclusive`。没有声明的最终业务结果保持 `NotEvaluated`，独立评审票不会自动填入业务结论。

- `outcome.deliveryOutcome` 区分 `InProgress`、`Promoted`、`Restored`、`RecoveryRequired` 等状态。`previousVersion`、`requestedVersion`、`stableVersion` 和 `durationSeconds` 描述本次运行。
- `resourceVerification` 给出资源核验结果。`businessVerdict` 和 `verdictSource=ExternalAgent` 只记录外部声明。中间阶段的通过不会变成最终通过。拒绝后即使回退成功也保留原拒绝结论。
- `recovery`、`requiresAction`、`circuit` 和 `rollbackScope` 描述恢复与待办。`rollbackLimits` 和 `externalReviewRequired` 提醒核实数据库等外部副作用。

### 紧急更新后重新确认基线

独立核实已接管应用每个后端的实际版本后，按[重新确认基线的步骤](onboarding.md#重新确认已接管应用的基线)操作。先查看 `app_inspect(view=permissions).canRebaselinePlan`，预览时还会核对具体资源权限和现场状态。

[共享制品版本](onboarding.md#与初始化容器共享制品版本)时，管理员在 `DeliveryApplication.spec.rebaseline.initContainer` 中指定初始化容器。请求参数保持不变。核对 `proposed.initContainer`、`proposed.versionEnv`、`proposed.versionPin` 和 `differences` 中两条对应的版本变化。

已接管应用启用共享版本后，`app_inspect(view=permissions)` 返回 `canPlan=false`。如果已确认的初始化容器绑定被删除或改名，`canRebaselinePlan` 也会变为 `false`。请恢复原绑定后再发起预览。

1. `mode=preview` 只传 `target`、`mode`、`releaseVersion` 和 1 至 8 条 `evidenceRefs`。HTTP 请求不带 `Idempotency-Key`。核对 `previous`、`proposed`、`differences`、`backends` 和 `liveDigest`。本次操作不提供回退到旧基线的能力（`rollbackAvailable=false`）。
2. `mode=apply` 保留同一目标、版本和原顺序的证据引用，补上获准预览的 `previewDigest` 和非空 `reason`。若需[独立审批](autonomy.md#从预览到执行)，先以 `mode=rebaseline` 提案，通过后在确认请求中加入 `approvalDigest`。每个 HTTP 变更请求携带一个 `Idempotency-Key`。预览失效后重新检查现场、预览并按策略重新审批。
3. 成功时返回 `outcome.deliveryOutcome=Rebaselined` 和 `outcome.driftStatus=Healthy`。在 `run_context(view=full).run.release.rebaseline` 查看审计记录，在 `release_history` 的 `from` 查看先前版本。完成后再次核对应用现场。

### 核准已接管应用的模板变更

该操作仍在开发中，1.1.3 尚不支持。已独立核实的版本更新如果还新增了启动探针、Secret 卷及其只读挂载，或同时新增两者，可使用 `app_reconcile_template`。常规 `app_rebaseline` 仍只接受制品变化。

1. 操作人需同时具备 `rebaseline` 和 `reconcileTemplate` 权限。管理员在 `spec.rebaseline.templateReview` 中绑定新旧模板和各新增字段的摘要，将 `spec.approval.mode` 设为 `independent` 或 `dual`。检查 `app_inspect(view=permissions).canReconcileTemplatePlan`。
2. 使用上文的预览参数请求 `POST /v1/apps/reconcile-template`，对照独立证据逐项核对差异和全部在用后端。发现不一致就停止。证据引用中不得包含敏感值。
3. 通过 `approval_request(mode="reconcileTemplate")` 提交完全一致的目标、版本、预览摘要、原因和按原顺序排列的证据引用，等待独立或双人审批通过。已有的 `rebaseline` 审批不能用于此操作。
4. 审批通过后才可提交 `mode=apply`。保留已审批字段，另附 `approvalDigest` 和一个 HTTP `Idempotency-Key`。缺少审批会被拒绝。复核稳定基线和历史记录，确认 Pod UID 和流量均未变化。

### 回退

`release_rollback` 只选择下表中的一种形式。三种形式保留各自的授权检查和目标约束。响应丢失后，按最初的业务请求 ID 查询。

| 场景 | 输入 | 约束 |
| --- | --- | --- |
| 稳定版转正后的历史回退 | `target`、`sourceRunId` | 来源必须是当前可逆的稳定发布。不能跳过更新版本或覆盖活动任务 |
| 活动发布或失败恢复 | `runId`、`baseRevision`、`controlEpoch` | 当前控制权及恢复权限仍有效，具备已记录的可逆写入或失败的恢复进度 |
| 在决策门禁回退 | 上一行加 `stepId`、`iteration` | 决策与回退授权，门禁仍等待且未超时。不能复用旧门禁 |

### 持续治理

`agent_inbox` 支持三种视图。传 `namespace` 和 `app` 限定单个应用。全局查询用返回的 `next` 作为下页 `after`。轮巡结束从头开始，新事项的优先级可能改变。可传 `waitSeconds` 至多 30 秒。

| 视图 | 用途 | 处理方式 |
|---|---|---|
| `actionable` | 按当前主体、权限、控制权、交接邀请和投票进度筛选 | 优先处理恢复和结果不明的操作，其次为干预和交接，再按截止时间处理发布、审批，最后处理可修复的漂移。按 `pending[].tool` 和 `action` 接续 |
| `pending` | 读取实时未决事项，包括需要其他主体处理的工作 | 与 `actionable` 一样无需确认，事实改变后重新读取 |
| `events`（默认） | 持久事件与历史重放 | 对每个目标按顺序处理，在持久化后调用 `inbox_ack`，带上该项的 `target`、`cursor`、可选订阅和 `reconcileDigest` |

完成事件中的 `summary.businessVerdict=NotEvaluated` 表示没有最终业务结论。收件箱、Webhook 和通知历史都可能返回这个值。提交决策时，若没有业务结论，应省略 `businessVerdict`。

单目标事件读取时省略 `after` 才会从持久确认点开始。`after=start` 或指定旧事件 ID 是历史重放，可跨越多页正常消费范围。不要用历史页末尾代替待确认页的游标。空过滤页仍可能有需确认的游标。按集群、目标、事件 ID 去重。遇到缺口先核对 `reconciliation`，见[跨会话处理](autonomy.md)。

## 按角色扩展

`agentctl mcp --roles approval,collaboration` 或 `AGENTCD_MCP_ROLES` 选择角色。`all` 选择全部角色。`identity_get(view=permissions)` 查看身份可用的扩展。授权变化后重新请求 `tools/list`。客户端按当前授权过滤扩展，并在调用时复核。服务端继续对每个目标、动作和资源授权。默认工具的可见性也不代表拥有对应权限。

- `onboarding` 用于接管已有应用和重新确认基线，分别需要 `adopt` 和 `rebaseline` 授权。`management`、`artifacts`、`governance` 分别用于管理生命周期、登记制品和修复漂移。
- `approval` 负责变更审批与独立门禁评审，`collaboration` 用于认领、转交和续租。参见[协作与审批](autonomy.md)。
- `operations` 负责订阅、`NotificationPolicy` 路由预览/状态诊断与单目标投递恢复（`notification_preview`、`notification_status`、`notification_control`）、旧版 Webhook 投递、归档、容量与回退检查。`diagnostics` 可读取现场、运行增量、计划版本及请求记录。

管理员通过 Kubernetes RBAC、`ReleasePolicy`、`DeliveryApplication`、`NotificationPolicy` 和服务端命令配置平台。CLI 可调用全部管理子命令，实际权限仍由服务端判断。

## 连接、身份和请求记录

| 环境变量 | 作用 |
|---|---|
| `AGENTCD_SERVER` | 带协议的服务地址。推荐使用 HTTPS，显式本地开发可用环回 IP 上的 HTTP |
| `AGENTCD_CA` | 可选的 PEM 格式 CA 或演示用自签名证书。省略时使用系统信任链 |
| `AGENTCD_TOKEN_FILE` | 令牌文件路径。每次调用重新读取，服务端通过 Kubernetes TokenReview 核验受众，默认 `agentcd` |
| `AGENTCD_STATE_DIR` | 可选的本地请求目录，默认 `~/.agentcd/requests`。CLI 和 MCP 必须指向同一目录才能共享本地记录 |

CLI 使用 `-f 文件` 或 `-f -` 接收 JSON，正常输出写入 stdout。命令错误写入 stderr 并非零退出。普通 API 命令可以在子命令及位置参数后传 `--server`、`--ca`、`--token-file`、`--state-dir`、`--timeout`。默认单次 HTTP 等待 45 秒。

新变更先用同一令牌核实身份，原子写入本地记录并同步文件和目录，然后发送业务请求。记录仅含地址、集群、主体指纹、请求 ID、操作名、摘要和时间，不存储令牌或命令正文。目录和文件权限分别为 0700 和 0600。写入失败时不发送变更。CLI 用 `--request-id` 指定已有 ID，MCP 在参数中传 `requestId`。HTTP 直接调用方自行保存 ID 并提交单一 `Idempotency-Key` 请求头。

同一集群、主体和 ID 下，参数相同就返回原任务的当前状态，参数变化会冲突。输入摘要覆盖动作、参数、模板名、版本、代次与恢复位置。JSON 键顺序不影响摘要。MCP 的 JSON-RPC 消息编号不参与去重。更换入口时必须传递原业务 ID。调用方不得根据镜像名猜测哪次请求应重放。

CLI 和 MCP 发送变更时保留幂等键。复用连接时若服务端已收到正文、返回响应头前断开，客户端返回带原请求 ID 的 `TRANSPORT_ERROR`，不会在传输层自动重发变更。先查询原请求，再决定是否以相同 ID 和内容显式重试。安全的 GET 查询仍可在超时预算内自动重试。

ID 格式是 UTC 时间 `YYYYMMDDThhmmssZ`、连字符、1 至 96 个 ASCII 字符构成的唯一后缀。后缀以数字或字母开头，可包含 `.`、`_` 和 `-`。服务容许最多 5 分钟未来偏差。默认保留期为从生成时间起算的 30 天。已有记录优先于过期判断。过期记录清理后，服务会拒绝该 ID，即使后来延长了保留窗口。

### 响应丢失或本机记录缺失

```bash
agentctl request get --view unresolved --namespace shop --app catalog
agentctl request get --view recent --namespace shop --app catalog --limit 20
agentctl request get "$id"
agentctl request local --limit 20
```

MCP 使用同一个 `request_get`，例如 `{"view":"recent","namespace":"shop","app":"catalog","limit":20}`。HTTP 对应 `GET /v1/requests?view=recent&namespace=shop&app=catalog&limit=20`。服务端按当前主体与可读目标过滤，从最新请求向前分页。跨应用查询按页读取目标快照，指定应用时只读取该目标。`unresolved` 包含待处理请求，以及仍关联活动任务或待恢复任务的已生效请求。修复失败且漂移仍在时，原修复请求可在待办与未决请求中找到。后续巡检确认健康后，这项待办消失，失败记录仍可通过历史查询。`recent` 包含在保留期内的终态与拒绝记录。先匹配类型、目标、时间和摘要，再按单个 ID 核对回执。多条记录无法区分时先检查相应运行，避免重复执行。

本地日志按服务、集群和主体隔离，默认每页 30 条，最大 100 条。沿用 `next` 作为 `after`，不要推断文件名或按顺序判断时间。损坏项计入 `skipped`，其他记录仍可见。写入时检查清理进度，每个目录每天最多清理一次。仅当文件修改时间和记录创建时间都已超过 30 天，且能核对身份与摘要时，才移除对应文件。服务端保留策略独立生效。

### 返回值校验

每个 MCP 工具的 `outputSchema` 分为成功和结构化错误两支，错误包含 `code`、`message`、`status` 和 `retryable`。HTTP 以状态码分支，`agentctl openapi` 提供成功文档和错误类型。CLI 与 MCP 校验成功响应，拒绝空对象、缺字段的回执以及与请求不符的标识。出现 `INVALID_RESPONSE` 时按原请求 ID 查询，避免创建第二次变更。

## HTTP 调用

下例在已配置的 Linux 环境中用 curl、jq 和 OpenSSL 提交一次检查。先读取[恢复后的请求标记](resilience.md#恢复后的请求)，只为全新操作生成 ID。令牌通过 curl 的配置输入传递。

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

首次受理返回 HTTP 202 和 `Location`，重复提交同一请求返回 200。网络中断或 503 时先按原编号查询，缺少记录时只能用原 ID 和原内容重试。若原请求已明确被拒绝，沿用同 ID 不会绕过拒绝。只有决定发起一个新的发布意图后才签发新 ID。

## MCP 接入

启动命令为 `agentctl mcp`，协议采用本地 stdio。使用实际绝对路径替换示例中的文件名。令牌由客户端读取文件，避免将令牌明文写入宿主配置。Linux 进程只接受它可见的路径。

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

macOS 上的 MCP 宿主可以使用 `orb` 启动 Ubuntu 内的客户端。先在 Ubuntu 中加载演示环境一次，随后传入该环境的配置。若采用 `env.sh`，它每次启动都会刷新令牌，适合本地演示。将 `/path/to/env.sh` 替换成 `make demo-agent` 输出的实际路径。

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

示例工具调用参数如下。写操作省略 `requestId` 时由客户端在发送前生成。`tools/call` 返回的 `structuredContent` 是机器可读结果，`content` 内也包含等价的 JSON 文本。支持结构化结果的宿主只需把一份结果传给模型。精简回执时保留 `requestId`、运行标识和错误信息，后续通过 `run_context` 读取当前状态。业务错误用 `isError=true` 和 `error.code` 表达。
```json
{
  "name": "release_plan",
  "arguments": {"namespace": "shop", "app": "catalog", "releaseVersion": "v2"}
}
```

可通过 `resources/list` 和 `resources/read` 离线读取 `agentcd://skills/cli`、`agentcd://skills/mcp`。CLI 对应 `agentctl skill list`、`agentctl skill get cli` 和 `agentctl skill get mcp`。

## 错误处理

错误体以 `error` 包裹，字段有 `code`、`status`、`message`、`retryable`，以及可用的请求 ID、版本和代次。HTTP 命令错误与异步步骤结果分开。查询到任务失败或未决仍是成功查询，HTTP 返回 200，CLI 正常退出，MCP 不设置执行错误。

| HTTP | 常用错误码 | 调用方处理 |
|---|---|---|
| 404 | `SUBSCRIPTION_NOT_FOUND` | 核对集群、身份、目标和订阅名 |
| 409 | `SUBSCRIPTION_EXISTS`、`SUBSCRIPTION_LIMIT` | 复用已有订阅，或明确停用不再消费的订阅 |
| 409 | `POLICY_READ_ONLY`、`MANUAL_INTERVENTION`、`RISK_LIMIT` | 只读诊断，核实对象归属、现场和策略 |
| 409 | `ROLLBACK_EXPIRED` | 超出可回退范围，重新评估受管发布方案 |
| 410 | `EVENT_CURSOR_EXPIRED` | 使用同一命名订阅查 `agent_inbox`，核对缺口后通过 `inbox_ack` 确认 |
| 409 | `RECONCILIATION_REQUIRED`、`INBOX_CHANGED` | 重读对应目标和摘要，仅确认已处理的连续区间 |
| 409 / 503 | `INBOX_INCOMPLETE`、`DEAD_LOG_INCOMPLETE` | 核实归档及备份，保留该应用的进度 |
| 409 | `DELIVERY_CHANGED`、`ROUTE_CHANGED`、`REDRIVE_BUSY`、`MIGRATION_BUSY` | 重读 `notification_status`（或 `webhook_status`），核实路由指纹和上次处置结果 |
| 409 | `APPROVAL_PENDING`、`APPROVAL_REQUIRED`、`APPROVAL_STALE`、`ALREADY_REVIEWED` | 刷新提案或门禁，核对预览、身份、票据期限与当前证据 |
| 403 | `SELF_APPROVAL`、`ASSIGNEE_INELIGIBLE` | 由独立身份评审，交接给有权处理剩余计划的主体 |
| 409 | `WINDOW_CLOSED`、`ASSIGNMENT_CHANGED` | 检查 UTC 时段、当前持有者、邀请和租期，保留原决策期限 |
| 409 | `IMAGE_NOT_PINNED`、`REGISTRY_NOT_CONFIGURED`、`MANIFEST_UNAVAILABLE`、`BLOB_UNAVAILABLE` | 检查镜像摘要、仓库授权、清单和层的可读性 |
| 409 | `ROLLBACK_NOT_READY`、`ARTIFACT_CHECK_STALE`、`CONFIG_CONFLICT` | 重新核实当前版本、历史快照与版本化配置，再生成计划 |
| 410 | `RUN_ARCHIVED` | 通过 `archive_list` 查摘要，原始步骤不在归档中 |
| 404 | `APP_NOT_FOUND`、`VERSION_NOT_FOUND` | 重新读取可见应用与版本目录 |
| 409 | `APP_STALE`、`PREVIEW_STALE`、`STALE_RELEASE` | 使用新的应用快照和计划，核对稳定版来源 |
| 409 | `REBASELINE_CONFLICT`、`AMBIGUOUS_VERSION`、`ARTIFACT_MISMATCH` | 对照接管指纹和版本声明，核对现场镜像、版本变量和模板其他字段，查清额外变更 |
| 409 | `EXTERNAL_PIN_REQUIRED` | 普通发布可能沿用错误的制品。共享版本时，在外部同步更新两个值、核实每个后端，再重新确认基线。仅更换主镜像不会更新初始化容器 |
| 409 | `BACKENDS_CONVERGING` | 等待所有 Service 指向同一组就绪 Pod，重新核实每个后端后再预览 |
| 409 | `APP_INACTIVE`、`RECOVERY_REQUIRED`、`CIRCUIT_OPEN` | 查询生命周期和恢复任务，先恢复现场 |
| 409 | `MANAGED_APPLICATION`、`GATE_REQUIRED` | 按托管发布入口操作，保留门禁和证据 |
| 409 | `DECISION_STALE`、`TARGET_BUSY` | 刷新运行、步骤和控制权，确认是否已过期或正在恢复 |
| 409 | `RESOURCE_DRIFT`、`NOT_READY` | 核对现场、受管字段、就绪代次与路由，不能凭旧现场继续放量 |
| 400 | `REQUEST_ID_REQUIRED`、`REQUEST_ID_INVALID`、`INVALID_JSON`、`RUN_MISMATCH` | 校对 ID、时间、字段和路径。JSON 未知字段与重复字段会被拒绝 |
| 400 | `INVALID_PAGE`、`INVALID_REVISION`、`INVALID_ARGUMENT` | 核对参数范围与分页游标所属的应用，删除重复参数 |
| 409 | `HISTORY_INCOMPLETE` | 当前页遇到缺失、归档未完成、身份不匹配或重复的历史记录。请管理员核对发布链，勿把截断的结果当成完整历史 |
| 401 / 403 | `UNAUTHENTICATED`、`FORBIDDEN` | 核对令牌受众和应用授权。读取和操作权限分别检查 |
| 404 | `NOT_FOUND` | 核对集群和编号。丢响应后找不到记录时仍需使用原 ID |
| 409 | `REQUEST_ID_CONFLICT`、`REVISION_CONFLICT`、`CONTROL_CHANGED` | `REVISION_CONFLICT` 附带冲突时的 `error.currentPlan`、版本与代次。重试同一个被拒请求会返回原错误，需要最新事实时重新读取任务 |
| 409 | `CONTROL_REQUIRED`、`RUN_INACTIVE`、`RUN_FINISHED` | 不能绕过目标当前控制方。历史回退使用 `release_rollback` 的 `target` 和 `sourceRunId` |
| 409 | `NO_ROLLBACK`、`ROLLBACK_ACTIVE`、`STILL_RUNNING`、`NOT_RESOLVABLE`、`UNVERIFIED_RESULT` | 核对回退来源、旧操作终止证据或处置权限 |
| 409 | `EVIDENCE_REQUIRED` | 在外部核对判断依据，按动作要求补齐原因和引用。证据不足时保留原门禁或回退 |
| 410 | `CURSOR_EXPIRED` | 读取 `run_context`，需要完整操作时加 `view=full` |
| 410 | `REQUEST_ID_EXPIRED` | 停止重放，查询任务与目标，避免自动换 ID |
| 413 / 422 | `COMMAND_TOO_LARGE`、`INVALID_PLAN`、`STATE_LIMIT` | 核实输入、应用策略或容量，重新获取计划 |
| 503 | `RECOVERING`、`CONCURRENT_UPDATE`、`AUTH_UNAVAILABLE`、`UNAVAILABLE` | 退避后按原 ID 查询。不要把超时视为发布失败 |

步骤错误还包括 `RESOURCE_DRIFT`、`UID_CHANGED`、`OWNERSHIP_CONFLICT`、`LOCAL_NODE_COVERAGE`、`JOB_FAILED`、`HOOK_FAILED`、`HOOK_INCONCLUSIVE`、`HOOK_TIMEOUT`、`INVALID_HOOK_OUTPUT`、`STALE_HOOK_RESULT`、`TIMEOUT`、`RESULT_UNKNOWN`、`EVIDENCE_REQUIRED` 等；计划阶段还可能提示 `HOOK_TEMPLATE_INELIGIBLE`、`LOCAL_TRAFFIC_POLICY` 或 `NO_NOTIFICATION_COVERAGE`。优先按 [执行与控制权](workflows.md) 核对现场。
