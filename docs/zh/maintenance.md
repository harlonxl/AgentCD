# 长期运行与应用事件

外部 Agent 可以按应用接收事件、查看保留情况，并在发布结束后继续核对稳定版本。每个订阅独立保存进度。默认巡检模式为 `notify`，检测到异常时只记录差异并产生事件。

## 保留策略

由管理员将下面的字段合并到已有 `DeliveryApplication.spec`。应用声明和示例权限见 [catalog](../../examples/applications/catalog.yaml)。以下为默认值，可以只写需要调整的字段。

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

| 字段 | 行为 |
|---|---|
| `keepVersions` | 动态登记按登记顺序保留最近 1 至 1024 个。保护项优先，必要时可暂时超出策略数以留出一个新候选。静态声明单独最多 1024 个 |
| `versionDays` | 0 关闭按年龄轮换。1 至 3650 按登记时间计算。过期、超量或模板失配且未被引用的登记进入归档 |
| `warnPercent` | 1 至 100。动态登记相对保留数、静态声明相对上限或目标状态相对 780 KiB 上限达到阈值时，`retention_status.warning` 为真。目录从正常进入预警时产生一次事件 |
| `keepRuns` | 至少保留最近 1 至 10000 个任务。工作流、发布、修复及登记和订阅审计任务一起计算 |
| `historyDays` | 原始记录保留 1 至 3650 天。只有超出最近任务数、又达到保留天数的已结束任务才可压缩 |
| `archiveDays` | 摘要从任务结束时间起保留 1 至 3650 天，不能短于 `historyDays`。省略时取 365 和 `historyDays` 的较大值 |
| `cleanConfigs` | 默认关闭。启用时还需额外的工作负载权限和可验证的创建记录 |

主副本启动时和每隔 `AGENTCD_MAINTENANCE_INTERVAL` 检查一次，默认 1 小时。每次成功登记也会执行目录轮换。控制器保留稳定版本、上一版本、实际可回退来源、未完成发布、待恢复任务和待处理发布命令需要的引用。保护优先于数量和时间。保留目录时也要遵守状态空间和回退预算。达到 `CATALOG_FULL` 或 `STATE_LIMIT` 时检查保护引用、积压和保留策略，避免删除当前目标或手工清空绑定。

```bash
agentctl retention status shop/catalog
agentctl archive list shop/catalog --category pins --limit 30
agentctl archive list shop/catalog --category runs --limit 30
agentctl release history shop/catalog --limit 30
```

- `versions.protected` 列出保护版本。`remaining` 按策略保留数计算。`archivedIdentities` 是累计归档的唯一身份数，含后来重新激活的版本。`archive_list` 的 `pins` 页面只列当前未激活的动态登记。分页时把 `next` 原样传给 `--after`。
- 归档的版本名、原镜像摘要、配置名和展开后的制品指纹长期保存在不可变页和当前尾页中。仓库重复扫描不会重新激活归档版本。CI 可在原模板和过滤条件允许时用同一版本及同一摘要显式登记。内容变化要使用新版本。详见[接入制品](onboarding.md)。系统不会删除 OCI 仓库中的镜像。生产仓库需自行保留稳定和回退镜像。
- 任务先写 `DeliveryArchive` 摘要并复核内容，再按 UID 和资源版本删除原始 `WorkflowRun`，随后回收失去引用的 `WorkflowRevision` 与已送达的 `IncidentNotification`。原始任务摘要包括身份、时间、结果、版本和内容摘要，不包含可执行计划、完整步骤或日志。需要长期完整审计时先导出原始记录。摘要过期后 `release_history` 在保留边界标记 `truncated=true`。
- 当前任务、未决副作用、恢复锁、未送达通知、有效请求回执及稳定与回退来源会延长实际保留时间。请求 ID 窗口由 `AGENTCD_RETENTION` 单独配置，默认 720 小时。仍在窗口内的回执可以重放。归档后查原始任务返回 `RUN_ARCHIVED`。摘要不能替代原始回退快照。
- 管理数据扫描不完整时停止本轮回收。目标、策略或对象版本变化时留待下轮核实。对象数与保留的制品身份、事件积压和活跃应用数仍有关，容量规划应包括管理集群存储及[备份](resilience.md#管理数据冷备份)。

## 配置和资源绑定

仅对由 AgentCD 独占管理的版本化配置启用 `cleanConfigs`。先在目标命名空间授予[可选角色](../../deploy/rbac.yaml)，再更新应用策略。将示例中的 `shop` 替换为实际命名空间。

```bash
kubectl -n shop create rolebinding agentcd-config-retention \
  --clusterrole=agentcd-config-retention --serviceaccount=agentcd:agentcd
```

控制器只考虑已确认由受管发布直接创建的不可变 ConfigMap。先验证年龄、创建回执、绑定、当前声明、活跃登记、任务和恢复引用。再扫描同一命名空间内的 Pod、PodTemplate、ReplicationController、ReplicaSet、Deployment、StatefulSet、DaemonSet、Job 和 CronJob，包括缩至零的模板、环境变量、`envFrom`、卷和投影。首次确认无引用后至少等一小时再复核，新引用会取消待回收标记。

删除前还要核对 UID、操作标记、内容和定义摘要、资源版本与属主。只有确认对象已不存在后才释放绑定。接管的原始资源、同名替换、没有创建证据、存在终结器或归属不明的对象会保留。其他退出的绑定也要验证无引用和现场不存在。Kubernetes 不能跨对象原子检查引用和删除。自定义控制器、外部程序直接按名称读取或其他平台并发写入的配置应保持 `cleanConfigs: false`。

## 订阅与确认

单应用和跨应用均使用 [`agent_inbox`](autonomy.md#从未处理的事件开始)。待办读取与确认要求 `read` 和 `subscribe`。只重放单个目标的保留事件时可凭 `read` 传 `after=start` 或事件 ID，不传订阅名。命名订阅始终额外要求 `subscribe`。默认收件箱第一次确认时创建检查点，停用时用 `event_unsubscribe` 指定 `_inbox`。每个目标最多 64 个订阅，按调用主体和名称隔离。

```bash
agentctl event subscribe shop/catalog --subscription reviewer \
  --event-types release.waiting_decision,release.circuit_opened,release.completed,recovery.failed \
  --cursor latest
agentctl agent inbox shop/catalog --subscription reviewer --wait-seconds 20 --limit 8
```

MCP 写入工具使用嵌套目标。以下为 `event_subscribe` 的输入，去掉 `eventTypes` 可以订阅全部事件。

```json
{
  "target": {"namespace": "shop", "app": "catalog"},
  "subscription": "reviewer",
  "cursor": "latest",
  "eventTypes": ["release.waiting_decision", "release.circuit_opened", "release.completed", "recovery.failed"]
}
```

| 类型 | 处理建议 |
|---|---|
| `artifact.registered` | CI 或 OCI 动态登记后核对摘要，按需预览新版本。修改静态声明不会产生登记事件。登记不授予发布权限 |
| `release.waiting_decision` | 按 `runId` 读取 `run_context`，核对步骤、迭代、配置流量、就绪时间和决策期限。外部 Agent 自行查询观测平台，提交前刷新上下文，按返回的可用动作处理 |
| `application.drift` | 按 `digest` 关联 `Drifted` 和 `Resolved`。读取集群现场失败不会解除漂移，恢复后相同差异不会重复通知。用 `app_repair(mode=preview)` 检查稳定代次 |
| `application.health_changed` | 核对 Kubernetes 就绪状态、端点和网关。`Unknown` 表示无法确认现场。业务健康由外部 Agent 单独核实 |
| `release.circuit_opened` | 读取 `release.incident`，确认暂停或回退进度，避免重复恢复 |
| `operation.resolution_required` | 操作结果未知。核实 `operationId` 对应的原操作和外部回执，禁止直接重发 |
| `operation.completed` | 独立操作或接管期间的单次操作已结束。按 `runId` 与 `operationId` 复核结果，接管任务本身可能仍在运行 |
| `run.intervention_required` | 任务已暂停。检查阻塞项、控制权和允许的恢复位置 |
| `run.lease_expired` | 接管租约已到期。仍处于 `Draining` 时先核实在途操作 |
| `release.recovery_required` | 当前发布已进入恢复锁。核实回退游标和现场，按 `release_rollback` 提示继续 |
| `release.completed` | 本次发布执行已结束。核对 `status`、`code`、`release_history` 与线上业务目标，回退或失败也可能触发 |
| `release.hook_completed` | 核对生命周期钩子阶段、判定结果（`Passed`/`Failed`/`Inconclusive`/`Timeout`）及记录证据 |
| `recovery.failed` | 查看回退未知操作、恢复锁或 `run.repair.error`，核实现场后接管、重新审批或升级处理 |
| `application.repaired` | 核实同一稳定版本已恢复，查看业务是否回到预期 |
| `application.capacity_warning` | 查 `retention_status` 和存储容量，处理保护引用与积压 |
| `application.rollback_changed` | 复核 `rollback_readiness` 返回的来源快照、镜像和 ConfigMap。首发可能没有前序版本 |
| `run.assignment_changed` | 重查持有者、邀请、租期和控制代次，避免使用旧上下文写入 |
| `approval.requested`、`approval.reviewed` | 用 `approval_get` 核对提案范围、票数、时限和状态，批准后仍需发起者提交 |
| `run.reviewed` | 查看 `run_context.reviews` 中当前门禁的摘要、独立投票、状态和期限 |

1. `cursor` 默认 `start`，从保留窗口起点消费。`latest` 从新事件开始，也可用同一目标的事件 ID。每个目标按 `sequence` 递增。事件随对应状态提交，切主不重新生成已提交事件。消费端按集群、目标和 `id` 持久化去重。
2. `agent_inbox` 同时传 `namespace` 和 `app` 读取单个目标。默认从已确认位置开始，一次最多扫描 64 条，命中最多 8 条。显式 `after` 重放时默认 30 条、上限 100 条。长轮询可传 1 至 30 秒。处理迟到事件前先重查当前权限和现场。
3. 持久化整页处理结果后，才用 `inbox_ack` 确认 `items[].cursor`。过滤后空页也可能有进度。游标是最后扫描的事件，未必是最后一个命中的事件。空游标表示没有进展。顶层 `next` 只用于跨应用分页。确认单调前进，多个独立消费者应使用不同的订阅名。
4. 显式 `after=start` 或 `after=事件ID` 可重放，读取时不改变订阅进度。正常保留至少最近 2048 条，按 64 条一页轮换。慢订阅不阻止过期。若返回 HTTP 410 `EVENT_CURSOR_EXPIRED`，用同一订阅调用 `agent_inbox`，核对 `reconciliation` 与现场并处理当前页，再携带 `reconcileDigest` 调用 `inbox_ack`。核对前直接确认会收到 `RECONCILIATION_REQUIRED`。详见[缺口处理](autonomy.md#跨过保留窗口)。旧窗口中未消费的事件可能已经无法补齐。`EVENT_LOG_INCOMPLETE` 表示已提交页无法完整读取，停止确认并检查存储和备份。
5. 写入丢失回复时沿用同一请求 ID 和输入。检查 `commandState` 与原回执，确认应用后再继续。订阅变更使用独立审计任务，不会改变正在执行的发布。`event_unsubscribe` 仅删除当前订阅和它的进度。

```bash
# 本页无历史缺口且已经完整处理时，cursor 取该目标的非空 items[].cursor。
agentctl inbox ack shop/catalog --subscription reviewer --cursor "$cursor"
# 仅回放，不改变确认位置。
agentctl agent inbox shop/catalog --subscription reviewer --after start
# 只有明确停用该消费者时才执行下一条。
agentctl event unsubscribe shop/catalog --subscription reviewer
```

### 已确认事件与未结事项

优先使用 `agentctl agent inbox --view actionable` 获取当前身份可处理的事项，按返回的动作刷新上下文。`--view pending` 列出仍待解决的可见事项，单目标可用 `agentctl agent inbox shop/catalog --view pending`。两种视图均依据当前的应用、审批、巡检和任务状态，与事件游标相互独立。确认事件、轮换历史、切主或重新连接都不会替 Agent 解决这些事项。恢复任务结束后再核对 `outcome`、集群现场和外部业务表现。

## 通知策略与飞书投递

管理员可在 `agentcd` 命名空间声明 `NotificationPolicy`，将受管或独立目标的事件并行扇出到每个目标至多 8 个独立目的地，支持加签飞书自定义机器人（`type: feishu`，内置 `release-card` 交互卡片或 `summary` 文本模板）以及 HTTPS Webhook（`type: webhook`，`envelope` 或 `summary` 模板，支持 `Authorization: Bearer` 与 `X-Agentcd-Signature-256` HMAC-SHA256 签名）。示例见 [production-feishu.yaml](../../examples/notifications/production-feishu.yaml)。

- **确定性三级路由**。策略必须列出显式 `targets.namespaces`（禁止 `*`），可按 `apps`/`excludeApps`、`matchLabels`（匹配 `DeliveryApplication.spec.labels`）、`kinds`（`managed`/`standalone`）与 `eventTypes` 过滤。优先级严格遵循 `exact`（精确应用）> `label`（标签）> `wildcard`（`apps: ["*"]`），按 `(type, secretRef)` 去重防止重复推送。若集群配置了策略但目标未命中，在 `release_plan` 与 `app_inspect(view=diagnosis)` 中提示 `NO_NOTIFICATION_COVERAGE`。
- **加签飞书机器人与 HTTP 200 非零业务码检测**。飞书通道使用 `timestamp + "\n" + signingSecret` 计算 HMAC-SHA256 签名，内置非图灵完备卡片模板以视觉区分已核验的受管转正（绿色）与未经健康核验的独立操作（蓝色，绝不使用绿色）。针对飞书机器人返回 HTTP 200 但响应 JSON 含非零 `code` 或 `StatusCode` 的情况，控制器解析响应体并将非零业务码或非法 JSON 判定为可重试失败（`FEISHU_CODE_<n>` / `INVALID_BOT_RESPONSE`）。
- **控制面 Secret 隔离与 SSRF 防护**。通知凭据仅保存在 `agentcd` 控制面命名空间——既可使用带标签 `agentcd.io/secret-role: notification-destination` 且 `type: agentcd.io/notification-destination` 的控制面 Secret（配合 `AGENTCD_NOTIFICATION_SECRETS=1`），也可通过 `-notification-secrets-dir` 以 `os.OpenRoot` 从只读卷挂载（无需授予 Secrets API 权限）。拨号前校验全部 DNS 解析 IP，拦截回环、链路本地、云元数据（`169.254.169.254` / `fd00:ec2::254`）、私网/CGNAT、Kubernetes API 与 Pod IP；飞书默认仅允许 `open.feishu.cn` 与 `open.larksuite.com`，私有网关须配合 `-notification-allowed-hosts` 与自签 `caPEM`。
- **独立目的地状态与诊断**。每个 `(target, policy, destination)` 拥有独立的 `NotificationDelivery` 资源及 `standard`/`incident` 双通道。使用 `notification_preview`、`notification_status` 和 `notification_control` 排障，见[NotificationPolicy 诊断与分目标恢复](autonomy.md#notificationpolicy-诊断与分目标恢复)。

## Webhook 投递

管理员可配置一个独立的应用事件 HTTPS 接收端。`targets` 为 1 至 1024 个精确目标，省略 `eventTypes` 表示所有事件。`caPEM` 为受信任的 CA 证书链，`token` 可选。用受保护的本地文件生成 Secret，避免把凭据写入应用声明、Agent 参数或操作日志。以下文件引用示例路径，需替换为实际接收端与受控文件。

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
# 保留现有镜像、集群标识、仓库及其他已启用的安装选项。
bash deploy/install.sh
```

接收端收到 JSON `{cluster,target,event}` 和 `Idempotency-Key: <event.id>`，配置令牌时另带 Bearer 头。应先持久化结果，再返回 2xx。请求超时 3 秒，不跟随重定向。每个目标按通道保序投递。普通事件和事故可以交错，隔离后允许后续事件先到达。超时、非 2xx 或确认前切主会重复投递，退避从 2 秒递增至最长 5 分钟。网络调用在发布调度锁外运行。

只有事件生成时匹配的路由会进入投递队列。`retention_status.events.webhookPending` 统计尚未送达或隔离的匹配事件，`deadLetters` 单列死信。失败次数或事件年龄达到上限后将失败项隔离，`RouteUnavailable` 直接隔离。变更 URL、过滤条件或移除接收端前先核对积压。需要迁移时，用 [Webhook 处置流程](autonomy.md#webhook-失败与恢复)验证原路由和新路由的摘要，再显式提交。拉取订阅的确认与 Webhook 回执相互独立。[熔断与恢复失败](resilience.md#熔断通知)使用同一 Webhook 配置和事件 ID，投递进度独立。

## 巡检和修复

`intervalSeconds` 和 `graceSeconds` 的范围均为 5 至 86400 秒。后台仅检查拥有确认稳定版、处于 `active` 且空闲的应用。进行中任务、接管或命令尚未提交、未决副作用和恢复锁会阻止修复。检查依据是上次确认的稳定版本，不跟随仓库最新标签。

| `patrol.mode` | 后台动作 |
|---|---|
| `ignore` | 跳过后台检查，仍可主动读取现场 |
| `notify` | 默认。报告差异和健康变化，禁止写入 |
| `approval` | 由具有权限的调用方查看差异后显式确认 |
| `auto` | 同一授权范围内至少两次发现相同差异，且经过宽限期，才可自动开始。仍可显式审批 |

```bash
agentctl app repair shop/catalog --mode preview
```

检查 `stableVersion`、`stableRunId`、`generation` 和 `observedVersion`。`observedImage`、`observedConfigMap` 与 `observedReplicas` 来自 Deployment 模板。`running` 按实际 Pod 的镜像和配置分组，核对 ReplicaSet 归属，列出就绪数，超过八组时合并长尾。配置和镜像无法唯一匹配版本时不猜测版本名。配置正文和 Secret 内容不会放入差异记录。`differences` 提供资源、UID、字段、期望与实测摘要以及 `repairable` 和 `healthOnly`。`repairSteps` 展示恢复顺序。最终以 `allowed` 和 `blocked` 为准。

- 只允许修复已确认归属且仍存在的稳定资源。依次恢复 Deployment 受管字段、Service 选择器或端口、独占 HTTPRoute 的后端规则。每次只条件更新一个对象，工作负载就绪后才能切换服务，服务与网关通过检查后才能恢复路由。
- 配置引用偏离可以恢复。不可变配置内容损坏、资源缺失、UID 改变、接管基线被改写、外部控制器、未核实的后端或共享路由需要人工检查。仅健康异常时不会推测应修改的字段。配置读取和巡检不能代替业务指标验证。
- 审批主体需要 `read`、`repair` 与涉及的实际动作和资源权限。自动修复使用内部主体 `system:agentcd:repair`，必须单独为它授予相同范围。可基于[示例策略](../../examples/applications/catalog.yaml)增加规则，只保留实际要恢复的部署、服务、入口、镜像、上限及 `deploy`、`service`、`traffic` 等必要动作。未授权时仅记录阻止原因。应用副本上限、单次副本变化和变更资源数仍生效。
- 审批摘要绑定调用身份、授权、声明、稳定代次和差异。只用本次 `app_repair(mode=preview)` 返回的摘要，后台的 `lastInspection` 用于诊断。若现场改变，先重新巡检和评估。执行中再次核对领导权和授权。写入响应丢失时先读回状态。修复任务最长 5 分钟，成功不会改变稳定版本或增加代次。失败后不会自动循环重试同一摘要。

巡检不会自动将变化后的接管指纹确认为新基线。出现这类漂移时，手动预览修复在 `notify` 或 `ignore` 模式下返回 `POLICY_READ_ONLY`，在 `approval` 或 `auto` 模式下返回 `MANUAL_INTERVENTION`。若容器启动时下载程序，单凭 `observedVersion` 无法核实运行中的二进制文件。需要保留紧急更新时，逐个独立核实后端，再[重新确认已接管应用的基线](onboarding.md#重新确认已接管应用的基线)，无需调整巡检策略。

`patrol.mode=approval` 允许有权操作的调用者确认修复。后台发现可修复差异时，`CONFIRMATION_REQUIRED` 提醒消费者先调用 `app_repair(mode=preview)` 取得本身份的权限判断和摘要。此模式不要求后台巡检身份具备自动修复权限。另设 [`spec.approval`](autonomy.md#变更审批与业务门禁) 时还需遵守证据、独立审批和窗口要求。证据或独立审批模式下禁止后台无人值守修复。以下命令仅适用于没有额外凭据要求且已授权、已核对预览的修复。提交后用响应中的 `runId` 查询，等任务结束并复查实际状态。

```bash
agentctl app repair shop/catalog --mode apply --preview-digest "$preview_digest" --reason "$reason"
agentctl run context "$run_id"
agentctl app repair shop/catalog --mode preview
agentctl app inspect shop/catalog --view live
```

### 恢复已接管应用的模板

新增 `volume` 或 `volumeMount` 会改变接管指纹，即使是已审查的只读遥测挂载也一样。仅靠已记录的 UID 和摘要无法还原旧模板。`rebaseline` 权限只覆盖制品变更。

1. 暂停其他写入方。从原部署系统取出上次确认的清单，与现场 Deployment 对照，核实卷来源、挂载路径和受影响容器。对工作负载变更单独申请授权。
2. 若允许撤销挂载，用原部署系统原地恢复上次确认的模板。若需保留经核实的新制品，只在该模板上保留受支持的版本变更。保留 Deployment、Service 的 UID 和选择器。修改 Pod 模板会触发滚动更新。
3. 等所有后端就绪后，将 `agentctl app inspect shop/shipping --view live` 中的目标换成实际应用，检查现场。若仅剩制品差异，再次逐个核实后端，重新[预览并按策略审批](onboarding.md#重新确认已接管应用的基线)。

如果经授权的更新已添加启动探针或只读 Secret 挂载，且需要保留这些变化，请使用下面的独立流程。其他偏离仍须保留并交给工作负载负责人核实。禁止直接编辑管理记录或重复接管。

### 确认已审查的模板新增项

`app_reconcile_template` 允许对一条接管基线执行一次模板确认。要求镜像保持不变且制品版本已更新。主容器可以新增启动探针、一组只读 Secret 卷和挂载，或同时新增两者。已有探针或挂载不允许替换。所有新增项须一次提交。确认只更新管理记录并保留发布历史，不重建 Pod，不改工作负载、Service 或 Secret。

1. 按[制品核验流程](onboarding.md#重新确认已接管应用的基线)暂停并发写入，核对上次确认和当前提供服务的 Deployment。保留 API 填完默认值的版本。逐个后端核实实际运行文件，提供独立且不含敏感内容的证据。在受控环境审阅探针命令和 Secret 投射。AgentCD 不读取 Secret 内容，也不能证明可选的 Secret 存在。
2. 在 `rebaseline`、对应资源权限和 `propose` 之外，单独授予执行者 `reconcileTemplate`。如有新挂载，授予该动作的规则必须在 `resources.Secret` 明确列出来源 Secret 的名称，仅有通配符会被拒绝。要求 `independent` 或 `dual` 审批。先升级 CRD、两个控制器副本及客户端。
3. 由应用配置负责人填写 `spec.rebaseline.templateReview`。旧、新 Deployment 的完整 `spec.template`、新增探针、卷和对应挂载分别计算摘要。保留 API 默认值和数组顺序，按 Go `encoding/json.Marshal` 序列化非结构化对象，键名排序、转义 HTML、末尾不加换行，取小写 SHA-256。可参考[测试示例](../../test/e2e/rebaseline.py)。替换下列占位值。仅新增探针时省略三个卷相关字段，仅新增挂载时省略探针摘要。单容器使用版本变量时省略 `initContainer`。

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

回读声明。将 `work` 设为私有目录，`evidence` 设为有序证据引用，`reason` 填写变更理由。先检查预览中的两个模板摘要、全部差异、前序发布与就绪后端，再发起审批。

```bash
agentctl app reconcile-template shop/shipping --mode preview --release-version v2 \
  --evidence-refs "$evidence" > "$work/preview.json"
jq --arg reason "$reason" '{target, mode:"reconcileTemplate", releaseVersion:.proposed.version,
    previewDigest, evidenceRefs, reason:$reason}' "$work/preview.json" > "$work/proposal.json"
agentctl approval request -f "$work/proposal.json"
agentctl approval get shop/shipping
```

由独立审核人对照原清单与摘要完成[审批](autonomy.md)。将 `approval_digest` 设为获批摘要，保留相同执行身份、理由、版本和证据顺序。

```bash
jq --arg digest "$approval_digest" '.mode="apply" | .approvalDigest=$digest' \
  "$work/proposal.json" > "$work/confirmation.json"
agentctl app reconcile-template -f "$work/confirmation.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

确认 `stableVerified=true`，核对新记录与前序发布。预览过期或核验失败时保持旧基线。旧版本仅用于审计。预览不包含探针命令和 Secret 内容。控制器在私有副本上复原并核对完整旧指纹。存在其他变更、额外注入的容器或挂载、共享或可写挂载、运行中 Pod 与模板不符时，确认会停止。验收后可移除本次审查声明和额外授权。后续制品版本重确认仍保留已记录的模板检查。

## 验收

在 Linux 环境按[快速开始](quickstart.md) 准备工具与本地 Distribution 仓库二进制，执行 `AGENTCD_REGISTRY_BIN=/path/to/registry make e2e-maintenance`。脚本只操作自己创建并校验过身份的一次性 Kind 集群。测试用历史时间和合成绑定加速回收验证。发布、巡检、切主、入库、投递、删除和恢复均使用实际服务。结果见 [1.1.1 验收报告](https://github.com/SamuelSupe/AgentCD/blob/v1.1.1/docs/zh/verification.md)。
