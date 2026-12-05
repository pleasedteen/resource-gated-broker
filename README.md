# 图层变更消息服务（Layer Change Message Service）

给制图平台的**单机图层变更消息服务**，供**预览程序**与**校验程序**订阅消费。
TypeScript + Node.js 实现，持久化使用 SQLite（`better-sqlite3`，WAL + 同步 FULL）。

它不是通用消息队列，而是严格实现下面这套业务规则的小型可靠投递服务：

- 启动时配置**固定订阅名单**与**消息容量**；多个发布端可并发提交。
- 每个订阅**独立消费服务接收的全部变更**，订阅之间互不阻塞。
- 同一图层严格按**服务接收顺序**投递；同一订阅在同一图层上，**确认上一条后才能领下一条**。
- 领取返回**有时效的凭据**；凭据到期未确认，消息可被重新领取（重投）。
- 领取支持**可选长轮询等待**（`waitTimeoutMs`）：未指定时即时返回；等待期间沿用全部领取规则，
  发布 / 确认 / 交还 / 更高恢复版本 / 凭据到期都会及时唤醒相关等待，空等不轮询数据库、连接断开即取消。
- **确认**与**交还并暂挂图层**都只接受当前有效的凭据。
- 交还即把该订阅在该图层上**暂挂**；暂挂只影响「发起操作的订阅 × 对应图层」。
- 资源管理程序按图层发送**版本递增**的恢复通知；暂挂以**领取时看到的恢复版本**为基准：
  - 交还时若已有更高版本 → 交还的消息**可立即重领**；
  - 更高版本随后到达 → 暂挂解除；
  - 重复通知、乱序到达的旧通知（版本 ≤ 暂挂基准）**不能解除**基于相同或更高版本的暂挂。
- 一条消息被**全部订阅确认后立即删除并释放容量**，即使其他图层还有更早的积压；
  满额时拒绝新发布，但已有消息仍可领取、确认。
- 进程被 `SIGKILL` 强制退出并重启后，已返回成功的发布 / 确认 / 暂挂 / 恢复通知全部继续生效，
  未确认消息仍按上述规则处理。

---

## 1. 环境与安装

- Node.js ≥ 20（开发验证环境为 Node v22.23，Linux x64）
- npm（随 Node 安装）
- `better-sqlite3` 安装时会获取预编译二进制；若无预编译包则需要本机 C++ 构建工具（`python3`/`make`/`g++`）。

```bash
npm install
```

依赖只有一个运行时依赖 `better-sqlite3`；TypeScript 与类型包为开发依赖。

---

## 2. 一条命令得到可读的测试 / 演示结果（约 11 秒，上限 80 秒）

```bash
npm run verify
```

该命令会先 `tsc` 构建，然后运行 `scripts/verify.mjs`：

1. 在 `.verify-run/` 下生成独立配置与 SQLite 文件，启动**真实的服务子进程**（端口由内核分配）；
2. 并发提交 8 条本地验证数据，按 7 个阶段执行 **120+ 项断言**，输出中文可读结果；
3. 用 `SIGKILL` 强制杀死服务，再以**同一数据库文件**重启，验证持久化与规则延续；
4. 全部通过退出码 `0`，任一失败退出码非 `0` 并打印服务日志末尾。

验证覆盖：固定名单与鉴权、双发布端并发、容量满拒绝 / 确认即释放、
每订阅独立全量消费、同层顺序与确认闸门、凭据过期重投、伪造 / 过期 / 复用凭据拒绝、
交还暂挂的全部版本语义（即时重领 / 随后解除 / 重复与乱序旧通知无效）、
订阅间与图层间隔离、跨图层查找的索引游标路径、SIGKILL 重启后的状态与凭据延续。

> 脚本中凭据 TTL 配置为 8 秒（仅用于确定性验证过期路径，含一次 8.4s 等待），
> 所以整套验证约 10–15 秒；在慢机器上也远低于 80 秒。
> 验证产物（配置、`verify.db`、`server.log`）保留在 `.verify-run/`，可随时检查。

### 长轮询领取专项验证（约 10 秒）

```bash
npm run verify:wait
```

独立配置（`.verify-wait-run/`，TTL 800ms）启动真实服务，专项断言长轮询语义：
**并发等待被发布 / 确认 / 交还 / 恢复事件及时唤醒、凭据自然到期即时重投（不等后台清扫）、
连接断开与服务关闭立即取消等待、无关变更与重复/旧恢复通知不触发重查、超时返回原有状态码与结果**。

也可以用 curl 走一遍交互式演示（先启动服务，见下一节）：

```bash
# 终端 A
npm run build && npm start
# 终端 B
bash scripts/demo-curl.sh
```

---

## 3. 启动服务与配置

```bash
npm run build        # 编译到 dist/
npm start            # 等价于：node dist/server.js --config config/service.config.json
```

自定义配置：

```bash
node dist/server.js --config /path/to/your.config.json
# 或
SERVICE_CONFIG=/path/to/your.config.json node dist/server.js
```

### 配置文件 `config/service.config.json`

| 字段 | 说明 | 默认值（本仓库自带） |
| --- | --- | --- |
| `host` / `port` | 监听地址；`port: 0` 表示由内核分配端口（验证脚本使用） | `127.0.0.1` / `18080` |
| `dataFile` | SQLite 文件路径；相对路径相对于**配置文件所在目录**解析 | `../data/layer-changes.db` |
| `capacity` | 消息容量：仍有任意订阅未确认的消息条数上限，启动后固定 | `200` |
| `credentialTtlMs` | 领取凭据有效期（毫秒，最小 200） | `30000` |
| `sweepIntervalMs` | 过期凭据后台清扫周期（正确性不依赖它，领取/确认时也会惰性判定） | `1000` |
| `adminToken` | 资源管理程序上报恢复通知的管理令牌 | `local-recovery-admin-token` |
| `publishers[]` | 固定发布端名单 `{id, token}`，至少一个 | `cartography-publisher` |
| `subscribers[]` | **固定订阅名单** `{id, token, label?}`，至少一个，id 唯一 | `preview`（预览程序）、`validator`（校验程序） |

> 仓库内的 token 仅为本机演示值。正式单机部署请改成随机长令牌。
> 删除 `data/layer-changes.db*` 即可清空全部运行数据（验证数据在 `.verify-run/`，互不影响）。

启动成功时日志与标准输出会打印：

```
[时间] INFO 图层变更消息服务启动完成 {...}
SERVICE_READY {"port":18080,"host":"127.0.0.1","dataFile":"/workspace/data/layer-changes.db"}
```

停止：`Ctrl+C`（SIGINT）或 `SIGTERM`，服务会关闭 HTTP 与数据库连接后退出。

---

## 4. HTTP 调用说明

所有请求 / 响应均为 JSON。鉴权头：

- 订阅端：`X-Subscriber-Token: <subscriber.token>`；
  其中 `claim` / `state` 的订阅 id 在路径里，`ack` / `return` 还需要 `X-Subscriber-Id: <id>`。
- 发布端：`X-Publisher-Id: <publisher.id>` + `X-Publisher-Token: <publisher.token>`。
- 恢复通知 / 管理快照：`X-Admin-Token: <adminToken>`。

### 4.1 健康检查

```bash
curl -s http://127.0.0.1:18080/health
```

```json
{
  "service": "layer-change-message-service",
  "capacity": { "used": 0, "limit": 200 },
  "credentialTtlMs": 30000,
  "subscribers": [{"id": "preview", "label": "预览程序"}, {"id": "validator", "label": "校验程序"}],
  "publishers": ["cartography-publisher"]
}
```

### 4.2 发布图层变更（发布端，可并发）

```bash
curl -s -X POST http://127.0.0.1:18080/v1/publish \
  -H 'Content-Type: application/json' \
  -H 'X-Publisher-Id: cartography-publisher' \
  -H 'X-Publisher-Token: local-publisher-token' \
  -d '{"layer":"road","payload":{"tile":"r-001","action":"upsert"}}'
```

响应 `201`：

```json
{
  "ok": true,
  "message": {
    "id": 1, "seq": 1,
    "layer": "road", "layerSeq": 1,
    "payload": {"tile": "r-001", "action": "upsert"},
    "publisherId": "cartography-publisher",
    "receivedAt": 1796367775524
  }
}
```

- `id` / `seq` 是服务接收顺序的全局自增号；`layerSeq` 是该图层内的接收序号（从 1 递增）。
- `payload` 可以是任意 JSON 值。
- 容量满时返回 `409 CAPACITY_FULL`：`error.details = {capacityUsed, capacityLimit}`。

并发发布无需客户端加锁：服务在单个 SQLite 事务内完成「容量检查 + 分配序号 + 写消息 +
为每个订阅建投递/游标行」，Node 同步 SQLite 调用使事务不会交错。

### 4.3 领取下一条（订阅端）

指定图层（推荐预览 / 校验程序按自己关心的图层轮询）：

```bash
curl -s -X POST http://127.0.0.1:18080/v1/subscriptions/preview/claim \
  -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Token: local-preview-token' \
  -d '{"layer":"road"}'
```

不指定 `layer` 时，服务在该订阅的所有图层游标中选择**全局接收序最小的可领队首**：

```bash
curl -s -X POST http://127.0.0.1:18080/v1/subscriptions/preview/claim \
  -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Token: local-preview-token' \
  -d '{}'
```

**可选长轮询等待**：请求体带 `waitTimeoutMs`（1～600000 的整数毫秒）时，若当前没有可领消息，
请求会挂起等待，而不是让预览 / 校验程序反复轮询：

```bash
curl -s -X POST http://127.0.0.1:18080/v1/subscriptions/preview/claim \
  -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Token: local-preview-token' \
  -d '{"layer":"road","waitTimeoutMs":30000}'
```

- **未指定 / 为 null**：完全保持原有即时返回语义（空队列立即 `claimed:false`）。
- **等待期间沿用现有全部领取规则**：顺序闸门、同图层确认闸门、暂挂版本判定、凭据有效期一律不变；
  等待只是把“客户端反复重试同一条请求”变成服务端在事件发生时替它重放一次领取。
- **超时仍无消息**：到点后重新执行一次原有领取逻辑，返回**与即时调用完全相同的状态码和结果**
  （`200 claimed:false` 的 `NO_PENDING` / `NO_CLAIMABLE`，或 `409 OUTSTANDING_CREDENTIAL` / `LAYER_SUSPENDED`）。
- 这些事件会让相关等待**及时**继续领取（事件驱动，不轮询数据库）：
  - 发布到对应图层（指定图层等待 / 全部跨图层等待）；
  - 同订阅确认后游标推进、交还时已有更高恢复版本而可立即重领；
  - 更高恢复版本到达、暂挂解除（重复 / 乱序旧通知不推进版本，因此**不会**唤醒）；
  - 队首凭据**自然到期**：按凭据 `expiresAt` 挂到期定时器，到点即重投队首，无需等后台清扫。
- **无关变更不触发重查**：唤醒按 `(订阅, 图层)` / 订阅跨图层 / 图层广播三个精确范围索引，
  别的订阅、别的图层上的活动不会唤醒本等待。
- **额外工作量只与当前并发等待连接数相关**，不随空闲历史图层数增长；每个等待至多持有两个定时器。
- **连接断开即取消领取**：客户端中止请求或服务关闭时，等待登记与定时器立即清理、连接释放。

有消息时 `200`：

```json
{
  "ok": true,
  "claimed": true,
  "credential": "d3dde37e040136e3ba0258d5cb9b290a1b109179300fafa2",
  "expiresAt": 1796367796116,
  "message": { "id": 1, "layer": "road", "layerSeq": 1, "payload": { } },
  "recoveryVersionAtClaim": 0
}
```

- `credential` 明文只返回这一次，服务端只存 SHA-256 哈希；请在 `expiresAt` 前完成确认 / 交还。
- `recoveryVersionAtClaim` 是领取瞬间该图层已看到的最高恢复版本（无通知时为 `0`），
  它就是随后「交还暂挂」的基准版本。
- 暂无消息：`200 {"ok":true,"claimed":false,"reason":"NO_PENDING"}`（指定图层）或
  `"NO_CLAIMABLE"`（跨图层）。
- 同图层已有有效凭据未确认：`409 OUTSTANDING_CREDENTIAL`（携带 `messageId/expiresAt`）。
- 该订阅 × 该图层处于生效暂挂：`409 LAYER_SUSPENDED`，
  `error.details = {layer, suspendBaseVersion, currentVersion, resumeVersion}`。

### 4.4 确认消息

```bash
curl -s -X POST http://127.0.0.1:18080/v1/ack \
  -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: preview' \
  -H 'X-Subscriber-Token: local-preview-token' \
  -d '{"credential":"<上一步返回的 credential>"}'
```

```json
{ "ok": true, "messageId": 1, "layer": "road",
  "released": false, "capacityUsed": 2, "capacityLimit": 200 }
```

- 只接受**当前有效**凭据：不存在 / 不属于该订阅 → `401 INVALID_CREDENTIAL`；
  已过期 → `409 CREDENTIAL_EXPIRED`；已确认 / 已交还 / 被新凭据替换 → `409 CREDENTIAL_NOT_ACTIVE`。
- 确认后该订阅的图层游标推进到同层下一条（之后才能领下一条）。
- 当这条消息在**所有固定订阅**上都已确认，消息与投递记录在同一事务内删除，
  `released=true` 且 `capacityUsed` 立即减一——与其他图层是否还有积压无关。

### 4.5 交还消息并暂挂该订阅的对应图层

```bash
curl -s -X POST http://127.0.0.1:18080/v1/return \
  -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: validator' \
  -H 'X-Subscriber-Token: local-validator-token' \
  -d '{"credential":"<有效 credential>"}'
```

```json
{
  "ok": true, "returned": true, "messageId": 1, "layer": "road",
  "suspension": {
    "baseVersion": 2,
    "currentVersion": 2,
    "active": true,
    "resumeVersion": 3,
    "immediatelyReclaimable": false
  },
  "capacityUsed": 5, "capacityLimit": 200
}
```

语义要点：

- 暂挂基准 `baseVersion` 取自**领取该凭据时快照的恢复版本**（不是交还时刻的版本）。
- 是否生效只做标量比较：`currentVersion <= baseVersion` 时暂挂生效；
  `currentVersion > baseVersion` 时 `active=false, immediatelyReclaimable=true`，
  同一消息可立刻重新领取。
- 暂挂只写 `sub_layer_state` 中该 `(订阅, 图层)` 一行的基准版本；
  不影响其他订阅、也不影响该订阅的其他图层。
- 交还的消息仍是该订阅该图层的队首，解除后优先重领它。

### 4.6 资源管理程序上报图层恢复通知

```bash
curl -s -X POST http://127.0.0.1:18080/v1/layers/road/recovery \
  -H 'Content-Type: application/json' \
  -H 'X-Admin-Token: local-recovery-admin-token' \
  -d '{"version":3}'
```

```json
{ "ok": true, "layer": "road", "receivedVersion": 3, "currentVersion": 3,
  "advanced": true,
  "lifted": [{"subscriberId": "validator", "baseVersion": 2}] }
```

- 版本号必须是 ≥ 1 的整数；服务按 `max(当前, 到达)` 单调推进，
  **重复与乱序旧通知不会回退版本**，并在 `recovery_events` 留审计记录。
- 仅当通知版本严格大于暂挂基准（`version > baseVersion`）时解除该暂挂；
  因此相同版本的重复通知、以及更低版本的乱序旧通知都无法解除
  基于相同或更高版本的暂挂。
- `lifted` 列出本次通知**新解除**的暂挂；服务不重写暂挂行——解除由领取时的版本比较自然生效。

### 4.7 查询订阅状态 / 管理快照

```bash
# 某订阅在所有图层上的游标与暂挂状态
curl -s http://127.0.0.1:18080/v1/subscriptions/preview/state \
  -H 'X-Subscriber-Token: local-preview-token'

# 全量运维快照（容量、各图层当前恢复版本、全部 订阅×图层 游标行）
curl -s http://127.0.0.1:18080/v1/admin/snapshot \
  -H 'X-Admin-Token: local-recovery-admin-token'
```

### 4.8 错误码一览

| HTTP | code | 含义 |
| --- | --- | --- |
| 400 | `INVALID_REQUEST` | JSON 非法 / 字段类型错误 / layer 为空或过长 / version 非正整数 / waitTimeoutMs 非 1~600000 的整数 |
| 401 | `UNAUTHORIZED` | 发布 / 订阅 / 管理令牌缺失或不匹配 |
| 401 | `INVALID_CREDENTIAL` | 领取凭据不存在或不属于该订阅 |
| 409 | `CAPACITY_FULL` | 容量已满，拒绝新发布 |
| 409 | `OUTSTANDING_CREDENTIAL` | 同订阅同图层仍有有效凭据未确认 |
| 409 | `LAYER_SUSPENDED` | 该订阅×图层暂挂生效中 |
| 409 | `CREDENTIAL_EXPIRED` | 凭据已过有效期，消息可重领 |
| 409 | `CREDENTIAL_NOT_ACTIVE` | 凭据已确认 / 已交还 / 已被替换 |
| 404 | `NOT_FOUND` | 路径不存在或方法不支持 |
| 500 | `INTERNAL_ERROR` | 服务内部错误（详情见服务日志） |

---

## 5. 持久化与崩溃恢复

- SQLite 打开时设置 `journal_mode=WAL`、`synchronous=FULL`、`foreign_keys=ON`；
  每个业务操作在 `better-sqlite3` 同步事务内提交，**响应成功即已落盘**。
- 关键表：
  - `messages`：未被全部订阅确认的消息（`id` 全局接收序、`(layer, layer_seq)` 图层序）；
  - `deliveries`：每条消息 × 每个固定订阅的投递状态（`pending/leased/acked`）；
  - `credentials`：凭据哈希、有效期、`claim_recovery_version` 领取时版本快照、状态；
  - `layer_recovery` / `recovery_events`：每图层当前最高恢复版本与通知审计流；
  - `sub_layer_state`：每个 `(订阅, 图层)` **一行**的队首指针 `head_message_id` 与
    暂挂基准 `suspend_base_version`。
- 消息全部订阅确认后，`messages` 行在同一事务删除，`deliveries` / `credentials` 经
  `ON DELETE CASCADE` 清理，容量计数立即下降。
- 验证脚本阶段 6 以 `SIGKILL` 杀死进程（模拟强制退出 / 崩溃），重启同一数据库后断言：
  容量计数、已确认游标推进、暂挂基准、恢复版本、甚至崩溃前签发且未过期的凭据都继续有效；
  未确认消息在重启后仍按「顺序 + 凭据有效期 + 暂挂版本」规则处理。

### 为什么暂挂 / 恢复 / 查找不会逐条扫描或改写积压

- 暂挂只更新 `sub_layer_state` 的一行（O(1)）。
- 恢复通知只 upsert `layer_recovery` 一行并追加一条审计事件；不触碰任何消息或暂挂行。
- 领取靠 `head_message_id` 游标 + 索引取队首：
  - 同图层下一条：`idx_messages_layer_id(layer, id)` 范围取一条；
  - 跨图层查找：基于 `sub_layer_state` 主键 / `idx_sls_sub_head` 与 `messages` 主键 JOIN，
    再以 `ORDER BY m.id LIMIT 1` 选最小队首；`EXPLAIN QUERY PLAN` 显示不扫描图层积压。
- 暂挂是否生效只是 `当前恢复版本 > 暂挂基准` 的标量比较，因此恢复时无需批量改写暂挂状态。
- 规模 sanity：5000 条同图层积压下，2000 次跨图层查找 / 领取 / 确认约 77ms；
  5000 条顺序领取确认（每条独立事务 + FULL 同步）约 12s，符合单机可靠服务的预期。

---

## 6. 目录结构

```
/workspace
├── package.json            # 脚本：build / start / verify / verify:wait / demo / test
├── tsconfig.json
├── config/
│   └── service.config.json   # 启动配置：固定订阅名单、容量、TTL、各类令牌
├── src/
│   ├── config.ts           # 配置加载与校验、令牌常量时间比较
│   ├── errors.ts          # ApiError 与稳定错误码
│   ├── db.ts               # SQLite 连接 PRAGMA 与 schema / 索引
│   ├── store.ts            # 全部领域逻辑与事务（发布/领取/确认/交还暂挂/恢复/快照）
│   ├── waits.ts            # 长轮询等待登记表：事件驱动唤醒，不轮询数据库
│   ├── http.ts             # node:http 路由、JSON 体解析、鉴权与错误响应
│   ├── logger.ts           # 结构化控制台日志
│   └── server.ts           # 入口：启动、就绪信号、过期清扫、优雅关闭
├── scripts/
│   ├── verify.mjs          # 一条命令的端到端断言验证（120+ 项，含 SIGKILL 重启）
│   ├── verify-wait.mjs     # 长轮询专项验证（并发等待 / 到期重投 / 断开取消）
│   └── demo-curl.sh        # 对运行中服务的 curl 交互式演示
├── data/                   # 默认 SQLite 数据目录（.gitkeep；db 文件被 gitignore）
├── .verify-run/            # verify 生成的独立配置/数据库/日志（gitignore）
└── .verify-wait-run/       # verify:wait 生成的独立配置/数据库/日志（gitignore）
```

---

## 7. 常用操作

```bash
npm run typecheck     # 仅类型检查
npm run build         # 编译 TypeScript
npm run verify        # 构建 + 一键端到端验证（推荐的验收命令）
npm run verify:wait   # 构建 + 长轮询专项验证（并发等待 / 到期重投 / 断开取消）
npm start             # 用 config/service.config.json 启动正式服务
bash scripts/demo-curl.sh   # 对已启动服务跑一遍可读 curl 演示

# 清空默认运行数据（停止服务后）
rm -f data/layer-changes.db data/layer-changes.db-wal data/layer-changes.db-shm

# 自定义端口 / 容量 / TTL：复制并修改 config 后
node dist/server.js --config my.config.json
```

## 8. 设计取舍说明

- **单机、单进程**：需求明确为单机服务。Node 单线程 + `better-sqlite3` 同步事务，
  天然消除了「容量检查与写入」「游标推进与确认」之间的竞态，不需要额外锁。
- **固定订阅名单**：订阅关系来自启动配置，不提供运行时动态订阅接口；
  新增订阅需要改配置并重启（重启后历史消息对新订阅的起点为当前最新位置——
  本服务面向的预览 / 校验程序均为固定进程）。
- **凭据只存哈希、明文只返回一次**；令牌比较使用常量时间比较。
- **过期判定惰性 + 后台清扫**：即使清扫器未运行，领取 / 确认时也会按 `expires_at` 正确判定。
- **容量口径**：容量统计「尚未被全部固定订阅确认」的消息数；消息在最后一个订阅确认的事务中删除，
  因此容量释放是即时且准确的。
- **长轮询是纯内存的事件登记表，不落库**：`waits.ts` 只保存当前在等的请求（断开即清理、重启即清空），
  按 `(订阅,图层)`、订阅跨图层、图层广播三个精确范围建索引；领域事务提交后才触发唤醒，
  被唤醒的请求重放一次原有领取事务。空等不访问数据库，工作量只随并发等待数增长，
  不随空闲历史图层数增长；凭据到期用每个等待自己的定时器驱动，不依赖后台清扫节拍。
