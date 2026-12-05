/**
 * 领域服务与持久化操作。
 *
 * 所有公开方法都是同步的，并在 better-sqlite3 事务内完成“检查-写入”，
 * 因此多个发布端并发提交时，接收顺序（messages.id）与容量判定都是原子的。
 * Node 单线程 + 同步 SQLite 调用保证事务之间不会交错。
 */
import { createHash, randomBytes } from 'node:crypto';
import type { DB } from './db';
import type { ServiceConfig, SubscriberConfig, PublisherConfig } from './config';
import { safeEqual } from './config';
import {
  ApiError,
  AuthError,
  CapacityFullError,
  CredentialError,
  LayerSuspendedError,
  OutstandingClaimError,
  ValidationError,
} from './errors';
import { MAX_RECOVERY_VERSION, parseRecoveryVersion, versionToJson } from './version';
import type { JsonVersion } from './version';
import { parseJson, stringifyJson } from './json';

export interface MessageView {
  id: number;
  /** 全局接收顺序，等于 id */
  seq: number;
  layer: string;
  layerSeq: number;
  payload: unknown;
  publisherId: string;
  receivedAt: number;
}

export interface ClaimResult {
  claimed: boolean;
  reason?: 'NO_PENDING' | 'NO_CLAIMABLE';
  credential?: string;
  expiresAt?: number;
  message?: MessageView;
  /**
   * 领取瞬间该图层已看到的最高恢复版本（暂挂基准的来源）。
   * 安全整数范围内为 JSON 数字，更大时为精确十进制字符串。
   */
  recoveryVersionAtClaim?: JsonVersion;
}

export interface AckResult {
  ok: true;
  messageId: number;
  layer: string;
  /** 该消息是否因本次确认而被全部订阅确认、从而立即释放容量 */
  released: boolean;
  capacityUsed: number;
  capacityLimit: number;
}

export interface ReturnResult {
  ok: true;
  returned: true;
  messageId: number;
  layer: string;
  suspension: {
    baseVersion: JsonVersion;
    currentVersion: JsonVersion;
    active: boolean;
    /** 解除暂挂所需的最低恢复版本；基准已达 u64 最大值时为 null（不存在更高版本） */
    resumeVersion: JsonVersion | null;
    /** 交还时已有更高恢复版本：交还的消息可立即重领 */
    immediatelyReclaimable: boolean;
  };
  capacityUsed: number;
  capacityLimit: number;
}

export interface RecoveryResult {
  ok: true;
  layer: string;
  receivedVersion: JsonVersion;
  currentVersion: JsonVersion;
  advanced: boolean;
  lifted: Array<{ subscriberId: string; baseVersion: JsonVersion }>;
}

interface MessageRow {
  id: number;
  layer: string;
  layer_seq: number;
  payload: string;
  publisher_id: string;
  created_at: number;
}

interface CredentialRow {
  id: number;
  token_hash: string;
  message_id: number;
  subscriber_id: string;
  layer: string;
  /** 领取时恢复版本快照（十进制 TEXT，精确 u64） */
  claim_recovery_version: string;
  issued_at: number;
  expires_at: number;
  status: 'active' | 'acked' | 'returned' | 'expired' | 'replaced';
  closed_at: number | null;
}

interface StateRow {
  subscriber_id: string;
  layer: string;
  head_message_id: number | null;
  /** 暂挂基准版本（十进制 TEXT，精确 u64）；null 表示未暂挂 */
  suspend_base_version: string | null;
  updated_at: number;
}

interface ClaimPickRow extends StateRow {
  layer_seq: number;
  payload: string;
  publisher_id: string;
  created_at: number;
}

export function hashToken(token: string): string {
  return createHash('sha256').update(token, 'utf8').digest('hex');
}

function generateCredentialToken(): string {
  return randomBytes(24).toString('hex');
}

export function normalizeLayer(layer: unknown): string {
  if (typeof layer !== 'string') throw new ValidationError('layer 必须是字符串');
  const trimmed = layer.trim();
  if (trimmed.length === 0) throw new ValidationError('layer 不能为空');
  if (trimmed.length > 128) throw new ValidationError('layer 长度不能超过 128');
  return trimmed;
}

export class LayerChangeStore {
  constructor(
    private readonly db: DB,
    private readonly config: ServiceConfig,
    private readonly now: () => number = () => Date.now(),
  ) {}

  // ---------- 认证（固定名单来自启动配置） ----------

  authenticateSubscriber(subscriberId: unknown, token: unknown): SubscriberConfig {
    if (typeof subscriberId !== 'string' || typeof token !== 'string') throw new AuthError();
    const sub = this.config.subscribers.find((s) => s.id === subscriberId);
    if (!sub || !safeEqual(sub.token, token)) throw new AuthError('订阅身份或令牌无效');
    return sub;
  }

  authenticatePublisher(publisherId: unknown, token: unknown): PublisherConfig {
    if (typeof publisherId !== 'string' || typeof token !== 'string') throw new AuthError();
    const pub = this.config.publishers.find((p) => p.id === publisherId);
    if (!pub || !safeEqual(pub.token, token)) throw new AuthError('发布端身份或令牌无效');
    return pub;
  }

  authenticateAdmin(token: unknown): void {
    if (typeof token !== 'string' || !safeEqual(this.config.adminToken, token)) {
      throw new AuthError('管理令牌无效（恢复通知需要资源管理程序令牌）');
    }
  }

  // ---------- 容量与健康 ----------

  capacityUsed(): number {
    const row = this.db.prepare('SELECT COUNT(*) AS n FROM messages').get() as { n: number };
    return row.n;
  }

  health() {
    return {
      service: 'layer-change-message-service',
      time: this.now(),
      capacity: { used: this.capacityUsed(), limit: this.config.capacity },
      credentialTtlMs: this.config.credentialTtlMs,
      subscribers: this.config.subscribers.map((s) => ({ id: s.id, label: s.label ?? s.id })),
      publishers: this.config.publishers.map((p) => p.id),
    };
  }

  // ---------- 发布 ----------

  publish(input: { layer: unknown; payload: unknown; publisherId: string }): MessageView {
    const layer = normalizeLayer(input.layer);
    return this.db.transaction((): MessageView => {
      const now = this.now();
      const used = this.capacityUsed();
      if (used >= this.config.capacity) {
        throw new CapacityFullError(used, this.config.capacity);
      }

      const seqRow = this.db
        .prepare('SELECT COALESCE(MAX(layer_seq), 0) AS m FROM messages WHERE layer = ?')
        .get(layer) as { m: number };
      const layerSeq = seqRow.m + 1;

      const inserted = this.db
        .prepare(
          `INSERT INTO messages (layer, layer_seq, payload, publisher_id, created_at)
           VALUES (?, ?, ?, ?, ?)`,
        )
        .run(layer, layerSeq, stringifyJson(input.payload ?? null, 0), input.publisherId, now);
      const id = Number(inserted.lastInsertRowid);

      // 为固定名单中的每个订阅建立投递行与 (订阅,图层) 游标行。
      // 游标只在该图层此前没有队首（全部追平）时指向新消息，否则保持原队首。
      for (const sub of this.config.subscribers) {
        this.db
          .prepare(
            `INSERT INTO deliveries (message_id, subscriber_id, status, created_at, updated_at)
             VALUES (?, ?, 'pending', ?, ?)`,
          )
          .run(id, sub.id, now, now);

        this.db
          .prepare(
            `INSERT INTO sub_layer_state (subscriber_id, layer, head_message_id, updated_at)
             VALUES (?, ?, ?, ?)
             ON CONFLICT (subscriber_id, layer) DO UPDATE SET
               head_message_id = CASE
                 WHEN sub_layer_state.head_message_id IS NULL
                   THEN excluded.head_message_id
                 ELSE sub_layer_state.head_message_id
               END,
               updated_at = excluded.updated_at`,
          )
          .run(sub.id, layer, id, now);
      }

      const view = this.getMessageView(id);
      if (!view) throw new ApiError(500, 'PERSIST_ERROR', '发布后读取消息失败');
      return view;
    })();
  }

  // ---------- 领取 ----------

  claim(subscriberId: string, layer: string | undefined): ClaimResult {
    return this.db.transaction((): ClaimResult => {
      const now = this.now();

      if (layer !== undefined) {
        const normalized = normalizeLayer(layer);
        const state = this.getStateRow(subscriberId, normalized);
        if (!state || state.head_message_id == null) {
          return { claimed: false, reason: 'NO_PENDING' };
        }

        const currentVersion = this.currentRecoveryVersion(normalized);
        if (state.suspend_base_version != null && currentVersion <= BigInt(state.suspend_base_version)) {
          throw new LayerSuspendedError(normalized, BigInt(state.suspend_base_version), currentVersion);
        }

        const active = this.findActiveCredential(state.head_message_id, subscriberId, now);
        if (active) {
          throw new OutstandingClaimError(state.head_message_id, active.expires_at);
        }
        this.closeExpiredForHead(state.head_message_id, subscriberId, now);

        const msg = this.getMessageRow(state.head_message_id);
        if (!msg) return { claimed: false, reason: 'NO_PENDING' };
        return this.issueLease(subscriberId, msg, now);
      }

      // 不指定图层：在所有 (订阅,图层) 游标行中挑出“可领”的最小全局接收序队首。
      // 全部条件走主键/索引与游标指针，不扫描任何图层的逐条积压。
      // 暂挂判定与指定图层路径同一条规则：当前恢复版本 > 暂挂基准 才可领
      // （u64cmp 对十进制 TEXT 版本做精确数值比较，与 JS 侧 BigInt 比较语义一致）。
      const pick = this.db
        .prepare(
          `SELECT s.subscriber_id, s.layer, s.head_message_id, s.suspend_base_version, s.updated_at,
                  m.id AS id, m.layer_seq, m.payload, m.publisher_id, m.created_at
             FROM sub_layer_state s
             JOIN messages m ON m.id = s.head_message_id
             LEFT JOIN layer_recovery lr ON lr.layer = s.layer
            WHERE s.subscriber_id = ?
              AND s.head_message_id IS NOT NULL
              AND (s.suspend_base_version IS NULL OR u64cmp(COALESCE(lr.version, '0'), s.suspend_base_version) > 0)
              AND NOT EXISTS (
                SELECT 1 FROM credentials c
                 WHERE c.message_id = s.head_message_id
                   AND c.subscriber_id = s.subscriber_id
                   AND c.status = 'active'
                   AND c.expires_at > ?
              )
            ORDER BY m.id ASC
            LIMIT 1`,
        )
        .get(subscriberId, now) as (ClaimPickRow & { id: number }) | undefined;

      if (!pick) return { claimed: false, reason: 'NO_CLAIMABLE' };

      this.closeExpiredForHead(pick.head_message_id as number, subscriberId, now);
      const msg = this.getMessageRow(pick.head_message_id as number);
      if (!msg) return { claimed: false, reason: 'NO_CLAIMABLE' };
      return this.issueLease(subscriberId, msg, now);
    })();
  }

  // ---------- 确认 ----------

  ack(subscriberId: string, rawCredential: string): AckResult {
    return this.db.transaction((): AckResult => {
      const now = this.now();
      const cred = this.resolveValidCredential(subscriberId, rawCredential, now);

      this.db
        .prepare(`UPDATE credentials SET status = 'acked', closed_at = ? WHERE id = ?`)
        .run(now, cred.id);
      this.db
        .prepare(
          `UPDATE deliveries SET status = 'acked', updated_at = ?
            WHERE message_id = ? AND subscriber_id = ?`,
        )
        .run(now, cred.message_id, subscriberId);

      // 推进该 (订阅,图层) 游标到同图层下一条（索引范围取一条，不扫描积压）
      const next = this.db
        .prepare(`SELECT id FROM messages WHERE layer = ? AND id > ? ORDER BY id ASC LIMIT 1`)
        .get(cred.layer, cred.message_id) as { id: number } | undefined;
      this.db
        .prepare(
          `UPDATE sub_layer_state SET head_message_id = ?, updated_at = ?
            WHERE subscriber_id = ? AND layer = ?`,
        )
        .run(next ? next.id : null, now, subscriberId, cred.layer);

      // 一条消息经全部订阅确认后立即释放容量
      const remaining = this.db
        .prepare(`SELECT COUNT(*) AS n FROM deliveries WHERE message_id = ? AND status <> 'acked'`)
        .get(cred.message_id) as { n: number };

      let released = false;
      if (remaining.n === 0) {
        // deliveries / credentials 通过 ON DELETE CASCADE 一并清理
        this.db.prepare(`DELETE FROM messages WHERE id = ?`).run(cred.message_id);
        released = true;
      }

      return {
        ok: true,
        messageId: cred.message_id,
        layer: cred.layer,
        released,
        capacityUsed: this.capacityUsed(),
        capacityLimit: this.config.capacity,
      };
    })();
  }

  // ---------- 交还并暂挂图层（仅影响本订阅 × 本图层） ----------

  returnAndSuspend(subscriberId: string, rawCredential: string): ReturnResult {
    return this.db.transaction((): ReturnResult => {
      const now = this.now();
      const cred = this.resolveValidCredential(subscriberId, rawCredential, now);

      // 暂挂基准以“领取时看到的恢复版本”为准（凭据上的快照，精确 u64）
      const baseVersion = BigInt(cred.claim_recovery_version);
      const currentVersion = this.currentRecoveryVersion(cred.layer);

      this.db
        .prepare(`UPDATE credentials SET status = 'returned', closed_at = ? WHERE id = ?`)
        .run(now, cred.id);
      this.db
        .prepare(
          `UPDATE deliveries SET status = 'pending', credential_id = NULL, updated_at = ?
            WHERE message_id = ? AND subscriber_id = ?`,
        )
        .run(now, cred.message_id, subscriberId);

      // 只写一行状态：设置暂挂基准版本；队首仍是交还的消息。
      // 是否生效由领取时的标量比较决定，恢复流程不需要改写这里。
      this.db
        .prepare(
          `INSERT INTO sub_layer_state (subscriber_id, layer, head_message_id, suspend_base_version, updated_at)
           VALUES (?, ?, ?, ?, ?)
           ON CONFLICT (subscriber_id, layer) DO UPDATE SET
             suspend_base_version = excluded.suspend_base_version,
             updated_at = excluded.updated_at`,
        )
        .run(subscriberId, cred.layer, cred.message_id, baseVersion.toString(10), now);

      const active = currentVersion <= baseVersion;
      // 基准已到 u64 顶时不存在更高版本：resumeVersion 明确为 null
      const resume = baseVersion < MAX_RECOVERY_VERSION ? baseVersion + 1n : null;
      return {
        ok: true,
        returned: true,
        messageId: cred.message_id,
        layer: cred.layer,
        suspension: {
          baseVersion: versionToJson(baseVersion),
          currentVersion: versionToJson(currentVersion),
          active,
          resumeVersion: resume === null ? null : versionToJson(resume),
          immediatelyReclaimable: currentVersion > baseVersion,
        },
        capacityUsed: this.capacityUsed(),
        capacityLimit: this.config.capacity,
      };
    })();
  }

  // ---------- 资源管理程序：图层恢复版本通知 ----------

  reportRecovery(layerInput: unknown, versionInput: unknown): RecoveryResult {
    const layer = normalizeLayer(layerInput);
    // 版本必须是正的 64 位无符号 JSON 整数（1 .. 2^64-1）。
    // 校验在任何状态变更之前完成：非法或越界值只报请求错误，不写任何行。
    const version = parseRecoveryVersion(versionInput);
    if (version === null) {
      throw new ValidationError('version 必须是正的 64 位无符号整数（1 .. 18446744073709551615 的 JSON 整数）', {
        maxVersion: MAX_RECOVERY_VERSION.toString(10),
      });
    }
    const versionText = version.toString(10);

    return this.db.transaction((): RecoveryResult => {
      const now = this.now();
      const previous = this.currentRecoveryVersion(layer);
      const advanced = version > previous;
      const current = advanced ? version : previous;
      const currentText = current.toString(10);

      // 单调推进：重复通知与乱序到达的旧通知不会把当前版本回退
      this.db
        .prepare(
          `INSERT INTO layer_recovery (layer, version, updated_at) VALUES (?, ?, ?)
           ON CONFLICT (layer) DO UPDATE SET
             version = excluded.version,
             updated_at = excluded.updated_at`,
        )
        .run(layer, currentText, now);

      this.db
        .prepare(
          `INSERT INTO recovery_events (layer, version, received_at, advanced, current_version)
           VALUES (?, ?, ?, ?, ?)`,
        )
        .run(layer, versionText, now, advanced ? 1 : 0, currentText);

      // 只报告“本次通知新解除”的暂挂：基准版本落在 [previous, version) 区间。
      // 不更新 sub_layer_state —— 解除由版本比较自然生效，避免逐条改写积压状态。
      const lifted = advanced
        ? (
            this.db
              .prepare(
                `SELECT subscriber_id AS subscriberId, suspend_base_version AS baseVersion
                   FROM sub_layer_state
                  WHERE layer = ?
                    AND suspend_base_version IS NOT NULL
                    AND u64cmp(suspend_base_version, ?) >= 0
                    AND u64cmp(suspend_base_version, ?) < 0
                  ORDER BY subscriber_id`,
              )
              .all(layer, previous.toString(10), versionText) as Array<{
              subscriberId: string;
              baseVersion: string;
            }>
          ).map((x) => ({ subscriberId: x.subscriberId, baseVersion: versionToJson(BigInt(x.baseVersion)) }))
        : [];

      return {
        ok: true,
        layer,
        receivedVersion: versionToJson(version),
        currentVersion: versionToJson(current),
        advanced,
        lifted,
      };
    })();
  }

  // ---------- 运维快照 / 状态查询 ----------

  subscriberState(subscriberId: string) {
    const rows = this.db
      .prepare(
        `SELECT s.layer, s.head_message_id, s.suspend_base_version, s.updated_at,
                m.layer_seq AS head_layer_seq,
                c.expires_at AS active_expires_at
           FROM sub_layer_state s
           LEFT JOIN messages m ON m.id = s.head_message_id
           LEFT JOIN credentials c ON c.id = (
             SELECT c2.id FROM credentials c2
              WHERE c2.message_id = s.head_message_id
                AND c2.subscriber_id = s.subscriber_id
                AND c2.status = 'active' AND c2.expires_at > ?
              ORDER BY c2.id DESC LIMIT 1)
          WHERE s.subscriber_id = ?
          ORDER BY s.layer`,
      )
      .all(this.now(), subscriberId) as Array<{
      layer: string;
      head_message_id: number | null;
      suspend_base_version: string | null;
      updated_at: number;
      head_layer_seq: number | null;
      active_expires_at: number | null;
    }>;

    const recovery = new Map(
      (this.db.prepare('SELECT layer, version FROM layer_recovery').all() as Array<{ layer: string; version: string }>).map(
        (r) => [r.layer, BigInt(r.version)],
      ),
    );

    return rows.map((r) => {
      const cur = recovery.get(r.layer) ?? 0n;
      const suspended = r.suspend_base_version != null && cur <= BigInt(r.suspend_base_version);
      return {
        layer: r.layer,
        headMessageId: r.head_message_id,
        headLayerSeq: r.head_layer_seq,
        activeCredentialExpiresAt: r.active_expires_at,
        suspendBaseVersion: r.suspend_base_version == null ? null : versionToJson(BigInt(r.suspend_base_version)),
        currentRecoveryVersion: versionToJson(cur),
        suspended,
      };
    });
  }

  adminSnapshot() {
    const now = this.now();
    const rawRecovery = this.db
      .prepare('SELECT layer, version, updated_at FROM layer_recovery ORDER BY layer')
      .all() as Array<{ layer: string; version: string; updated_at: number }>;
    const recoveryRows = rawRecovery.map((r) => ({
      layer: r.layer,
      version: versionToJson(BigInt(r.version)),
      updated_at: r.updated_at,
    }));
    const recovery = new Map(rawRecovery.map((r) => [r.layer, BigInt(r.version)]));

    const states = this.db
      .prepare(
        `SELECT s.subscriber_id, s.layer, s.head_message_id, s.suspend_base_version, s.updated_at,
                m.layer_seq AS head_layer_seq,
                c.expires_at AS active_expires_at
           FROM sub_layer_state s
           LEFT JOIN messages m ON m.id = s.head_message_id
           LEFT JOIN credentials c ON c.id = (
             SELECT c2.id FROM credentials c2
              WHERE c2.message_id = s.head_message_id
                AND c2.subscriber_id = s.subscriber_id
                AND c2.status = 'active' AND c2.expires_at > ?
              ORDER BY c2.id DESC LIMIT 1)
          ORDER BY s.subscriber_id, s.layer`,
      )
      .all(now) as Array<{
      subscriber_id: string;
      layer: string;
      head_message_id: number | null;
      suspend_base_version: string | null;
      updated_at: number;
      head_layer_seq: number | null;
      active_expires_at: number | null;
    }>;

    const expiredActive = (
      this.db
        .prepare(`SELECT COUNT(*) AS n FROM credentials WHERE status = 'active' AND expires_at <= ?`)
        .get(now) as { n: number }
    ).n;

    return {
      now,
      capacity: { used: this.capacityUsed(), limit: this.config.capacity },
      credentialTtlMs: this.config.credentialTtlMs,
      expiredActiveCredentials: expiredActive,
      recovery: recoveryRows,
      states: states.map((s) => {
        const cur = recovery.get(s.layer) ?? 0n;
        return {
          subscriberId: s.subscriber_id,
          layer: s.layer,
          headMessageId: s.head_message_id,
          headLayerSeq: s.head_layer_seq,
          activeCredentialExpiresAt: s.active_expires_at,
          suspendBaseVersion: s.suspend_base_version == null ? null : versionToJson(BigInt(s.suspend_base_version)),
          currentRecoveryVersion: versionToJson(cur),
          suspended: s.suspend_base_version != null && cur <= BigInt(s.suspend_base_version),
          updatedAt: s.updated_at,
        };
      }),
    };
  }

  /** 周期清扫：把已过期但仍标记 active 的凭据收敛为 expired（不影响领取正确性） */
  sweepExpired(): number {
    const now = this.now();
    const result = this.db
      .prepare(`UPDATE credentials SET status = 'expired', closed_at = ?
                 WHERE status = 'active' AND expires_at <= ?`)
      .run(now, now);
    return result.changes;
  }

  close(): void {
    this.db.close();
  }

  // ---------- 内部辅助 ----------

  private getStateRow(subscriberId: string, layer: string): StateRow | undefined {
    return this.db
      .prepare(`SELECT subscriber_id, layer, head_message_id, suspend_base_version, updated_at
                  FROM sub_layer_state WHERE subscriber_id = ? AND layer = ?`)
      .get(subscriberId, layer) as StateRow | undefined;
  }

  /** 该图层当前最高恢复版本（精确 u64；无通知时为 0） */
  private currentRecoveryVersion(layer: string): bigint {
    const row = this.db.prepare(`SELECT version FROM layer_recovery WHERE layer = ?`).get(layer) as
      | { version: string }
      | undefined;
    return row ? BigInt(row.version) : 0n;
  }

  private findActiveCredential(messageId: number, subscriberId: string, now: number): CredentialRow | undefined {
    return this.db
      .prepare(
        `SELECT * FROM credentials
          WHERE message_id = ? AND subscriber_id = ? AND status = 'active' AND expires_at > ?
          ORDER BY id DESC LIMIT 1`,
      )
      .get(messageId, subscriberId, now) as CredentialRow | undefined;
  }

  private closeExpiredForHead(messageId: number, subscriberId: string, now: number): void {
    this.db
      .prepare(
        `UPDATE credentials SET status = 'expired', closed_at = ?
          WHERE message_id = ? AND subscriber_id = ? AND status = 'active' AND expires_at <= ?`,
      )
      .run(now, messageId, subscriberId, now);
  }

  private resolveValidCredential(subscriberId: string, rawCredential: string, now: number): CredentialRow {
    if (typeof rawCredential !== 'string' || rawCredential.length === 0) {
      throw new CredentialError('INVALID_CREDENTIAL', '请求体缺少 credential 字段');
    }
    const row = this.db.prepare(`SELECT * FROM credentials WHERE token_hash = ?`).get(hashToken(rawCredential)) as
      | CredentialRow
      | undefined;

    if (!row || row.subscriber_id !== subscriberId) {
      throw new CredentialError('INVALID_CREDENTIAL', '领取凭据不存在或不属于当前订阅');
    }

    if (row.status === 'active' && row.expires_at > now) return row;

    if (row.status === 'active' && row.expires_at <= now) {
      this.db.prepare(`UPDATE credentials SET status = 'expired', closed_at = ? WHERE id = ?`).run(now, row.id);
      throw new CredentialError(
        'CREDENTIAL_EXPIRED',
        '领取凭据已过有效期，该消息可重新领取（重投）',
        { expiresAt: row.expires_at, now },
      );
    }

    const reason =
      row.status === 'acked'
        ? '该凭据已用于确认'
        : row.status === 'returned'
          ? '该凭据已用于交还并暂挂图层'
          : '该凭据已失效（过期或被新凭据替换）';
    throw new CredentialError('CREDENTIAL_NOT_ACTIVE', reason, { status: row.status });
  }

  private getMessageRow(id: number): MessageRow | undefined {
    return this.db.prepare(`SELECT * FROM messages WHERE id = ?`).get(id) as MessageRow | undefined;
  }

  private getMessageView(id: number): MessageView | undefined {
    const row = this.getMessageRow(id);
    return row ? toMessageView(row) : undefined;
  }

  private issueLease(subscriberId: string, msg: MessageRow, now: number): ClaimResult {
    const ttl = this.config.credentialTtlMs;
    const expiresAt = now + ttl;
    const claimRecoveryVersion = this.currentRecoveryVersion(msg.layer);

    // 令牌哈希唯一；极端碰撞时换一个重试
    let credentialId = 0;
    let rawToken = '';
    for (let attempt = 0; attempt < 3; attempt += 1) {
      rawToken = generateCredentialToken();
      const inserted = this.db
        .prepare(
          `INSERT INTO credentials
             (token_hash, message_id, subscriber_id, layer, claim_recovery_version, issued_at, expires_at, status)
           VALUES (?, ?, ?, ?, ?, ?, ?, 'active')`,
        )
        .run(
          hashToken(rawToken),
          msg.id,
          subscriberId,
          msg.layer,
          claimRecoveryVersion.toString(10),
          now,
          expiresAt,
        );
      credentialId = Number(inserted.lastInsertRowid);
      if (credentialId > 0) break;
    }

    this.db
      .prepare(
        `UPDATE deliveries SET status = 'leased', credential_id = ?, updated_at = ?
          WHERE message_id = ? AND subscriber_id = ?`,
      )
      .run(credentialId, now, msg.id, subscriberId);

    this.db
      .prepare(`UPDATE sub_layer_state SET updated_at = ? WHERE subscriber_id = ? AND layer = ?`)
      .run(now, subscriberId, msg.layer);

    return {
      claimed: true,
      credential: rawToken,
      expiresAt,
      message: toMessageView(msg),
      recoveryVersionAtClaim: versionToJson(claimRecoveryVersion),
    };
  }
}

export function toMessageView(row: MessageRow): MessageView {
  let payload: unknown = null;
  try {
    // 与写入端 stringifyJson 对应：大整数字面量还原为 BigInt，精度不丢
    payload = parseJson(row.payload);
  } catch {
    payload = row.payload;
  }
  return {
    id: row.id,
    seq: row.id,
    layer: row.layer,
    layerSeq: row.layer_seq,
    payload,
    publisherId: row.publisher_id,
    receivedAt: row.created_at,
  };
}
