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
  /** 领取瞬间该图层已看到的最高恢复版本（暂挂基准的来源） */
  recoveryVersionAtClaim?: number;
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
    baseVersion: number;
    currentVersion: number;
    active: boolean;
    resumeVersion: number;
    /** 交还时已有更高恢复版本：交还的消息可立即重领 */
    immediatelyReclaimable: boolean;
  };
  capacityUsed: number;
  capacityLimit: number;
}

export interface RecoveryResult {
  ok: true;
  layer: string;
  receivedVersion: number;
  currentVersion: number;
  advanced: boolean;
  lifted: Array<{ subscriberId: string; baseVersion: number }>;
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
  claim_recovery_version: number;
  issued_at: number;
  expires_at: number;
  status: 'active' | 'acked' | 'returned' | 'expired' | 'replaced';
  closed_at: number | null;
}

interface StateRow {
  subscriber_id: string;
  layer: string;
  head_message_id: number | null;
  suspend_base_version: number | null;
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

export interface StoreEventHooks {
  /** 新消息发布成功（事务已提交）：唤醒该图层上的等待领取 */
  onPublished?: (layer: string) => void;
  /** 某订阅确认了某图层队首（游标已推进）：该订阅的下一条变为可领 */
  onAcked?: (subscriberId: string, layer: string) => void;
  /** 某订阅交还消息：暂挂立即失效时该队首可重领，否则等待更高恢复版本 */
  onReturned?: (subscriberId: string, layer: string, immediatelyReclaimable: boolean) => void;
  /** 恢复版本推进（重复 / 乱序旧通知不触发）：可能解除该图层上的暂挂 */
  onRecoveryAdvanced?: (layer: string) => void;
}

export class LayerChangeStore {
  constructor(
    private readonly db: DB,
    private readonly config: ServiceConfig,
    private readonly now: () => number = () => Date.now(),
    private readonly hooks: StoreEventHooks = {},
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
    const result = this.db.transaction((): MessageView => {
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
        .run(layer, layerSeq, JSON.stringify(input.payload ?? null), input.publisherId, now);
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
    // 事务提交后再通知：事件只负责唤醒长轮询，等待方被唤醒后自行重新走完整领取事务
    this.safeHook(() => this.hooks.onPublished?.(layer));
    return result;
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
        if (state.suspend_base_version != null && currentVersion <= state.suspend_base_version) {
          throw new LayerSuspendedError(
            normalized,
            state.suspend_base_version,
            currentVersion,
            state.suspend_base_version + 1,
          );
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
      const pick = this.db
        .prepare(
          `SELECT s.subscriber_id, s.layer, s.head_message_id, s.suspend_base_version, s.updated_at,
                  m.id AS id, m.layer_seq, m.payload, m.publisher_id, m.created_at
             FROM sub_layer_state s
             JOIN messages m ON m.id = s.head_message_id
             LEFT JOIN layer_recovery lr ON lr.layer = s.layer
            WHERE s.subscriber_id = ?
              AND s.head_message_id IS NOT NULL
              AND (s.suspend_base_version IS NULL OR COALESCE(lr.version, 0) > s.suspend_base_version)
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
    const result = this.db.transaction((): AckResult => {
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
    // 确认后游标推进，同订阅同图层的等待方可立即重试领取下一条
    this.safeHook(() => this.hooks.onAcked?.(subscriberId, result.layer));
    return result;
  }

  // ---------- 交还并暂挂图层（仅影响本订阅 × 本图层） ----------

  returnAndSuspend(subscriberId: string, rawCredential: string): ReturnResult {
    const result = this.db.transaction((): ReturnResult => {
      const now = this.now();
      const cred = this.resolveValidCredential(subscriberId, rawCredential, now);

      // 暂挂基准以“领取时看到的恢复版本”为准（凭据上的快照）
      const baseVersion = cred.claim_recovery_version;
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
        .run(subscriberId, cred.layer, cred.message_id, baseVersion, now);

      const active = currentVersion <= baseVersion;
      return {
        ok: true,
        returned: true,
        messageId: cred.message_id,
        layer: cred.layer,
        suspension: {
          baseVersion,
          currentVersion,
          active,
          resumeVersion: baseVersion + 1,
          immediatelyReclaimable: currentVersion > baseVersion,
        },
        capacityUsed: this.capacityUsed(),
        capacityLimit: this.config.capacity,
      };
    })();
    // 交还时已有更高恢复版本：同一消息可立即重领，钩子按 immediatelyReclaimable 决定是否唤醒；
    // 暂挂生效时不唤醒，等待更高恢复版本的通知事件。
    this.safeHook(() =>
      this.hooks.onReturned?.(subscriberId, result.layer, result.suspension.immediatelyReclaimable),
    );
    return result;
  }

  // ---------- 资源管理程序：图层恢复版本通知 ----------

  reportRecovery(layerInput: unknown, versionInput: unknown): RecoveryResult {
    const layer = normalizeLayer(layerInput);
    if (typeof versionInput !== 'number' || !Number.isInteger(versionInput) || versionInput < 1) {
      throw new ValidationError('version 必须是 >= 1 的整数版本号');
    }
    const version = versionInput;

    const result = this.db.transaction((): RecoveryResult => {
      const now = this.now();
      const previous = this.currentRecoveryVersion(layer);
      const advanced = version > previous;
      const current = Math.max(previous, version);

      // 单调推进：重复通知与乱序到达的旧通知不会把当前版本回退
      this.db
        .prepare(
          `INSERT INTO layer_recovery (layer, version, updated_at) VALUES (?, ?, ?)
           ON CONFLICT (layer) DO UPDATE SET
             version = MAX(layer_recovery.version, excluded.version),
             updated_at = excluded.updated_at`,
        )
        .run(layer, version, now);

      this.db
        .prepare(
          `INSERT INTO recovery_events (layer, version, received_at, advanced, current_version)
           VALUES (?, ?, ?, ?, ?)`,
        )
        .run(layer, version, now, advanced ? 1 : 0, current);

      // 只报告“本次通知新解除”的暂挂：基准版本落在 [previous, version) 区间。
      // 不更新 sub_layer_state —— 解除由版本比较自然生效，避免逐条改写积压状态。
      const lifted = advanced
        ? (this.db
            .prepare(
              `SELECT subscriber_id AS subscriberId, suspend_base_version AS baseVersion
                 FROM sub_layer_state
                WHERE layer = ?
                  AND suspend_base_version IS NOT NULL
                  AND suspend_base_version >= ?
                  AND suspend_base_version < ?
                ORDER BY subscriber_id`,
            )
            .all(layer, previous, version) as Array<{ subscriberId: string; baseVersion: number }>)
        : [];

      return { ok: true, layer, receivedVersion: version, currentVersion: current, advanced, lifted };
    })();
    // 只有版本真正推进才可能解除暂挂：重复 / 乱序旧通知不产生唤醒（无关变更不触发重查）
    if (result.advanced) {
      this.safeHook(() => this.hooks.onRecoveryAdvanced?.(layer));
    }
    return result;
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
      suspend_base_version: number | null;
      updated_at: number;
      head_layer_seq: number | null;
      active_expires_at: number | null;
    }>;

    const recovery = new Map(
      (this.db.prepare('SELECT layer, version FROM layer_recovery').all() as Array<{ layer: string; version: number }>).map(
        (r) => [r.layer, r.version],
      ),
    );

    return rows.map((r) => {
      const cur = recovery.get(r.layer) ?? 0;
      const suspended = r.suspend_base_version != null && cur <= r.suspend_base_version;
      return {
        layer: r.layer,
        headMessageId: r.head_message_id,
        headLayerSeq: r.head_layer_seq,
        activeCredentialExpiresAt: r.active_expires_at,
        suspendBaseVersion: r.suspend_base_version,
        currentRecoveryVersion: cur,
        suspended,
      };
    });
  }

  adminSnapshot() {
    const now = this.now();
    const recoveryRows = this.db
      .prepare('SELECT layer, version, updated_at FROM layer_recovery ORDER BY layer')
      .all() as Array<{ layer: string; version: number; updated_at: number }>;
    const recovery = new Map(recoveryRows.map((r) => [r.layer, r.version]));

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
      suspend_base_version: number | null;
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
        const cur = recovery.get(s.layer) ?? 0;
        return {
          subscriberId: s.subscriber_id,
          layer: s.layer,
          headMessageId: s.head_message_id,
          headLayerSeq: s.head_layer_seq,
          activeCredentialExpiresAt: s.active_expires_at,
          suspendBaseVersion: s.suspend_base_version,
          currentRecoveryVersion: cur,
          suspended: s.suspend_base_version != null && cur <= s.suspend_base_version,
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

  /** 事件钩子不允许影响已提交事务的结果：任何异常都被吞掉并记录不到调用方 */
  private safeHook(fn: () => void): void {
    try {
      fn();
    } catch {
      /* 长轮询唤醒失败不影响消息正确性：等待方仍会在超时时重新领取 */
    }
  }

  private getStateRow(subscriberId: string, layer: string): StateRow | undefined {
    return this.db
      .prepare(`SELECT subscriber_id, layer, head_message_id, suspend_base_version, updated_at
                  FROM sub_layer_state WHERE subscriber_id = ? AND layer = ?`)
      .get(subscriberId, layer) as StateRow | undefined;
  }

  private currentRecoveryVersion(layer: string): number {
    const row = this.db.prepare(`SELECT version FROM layer_recovery WHERE layer = ?`).get(layer) as
      | { version: number }
      | undefined;
    return row ? row.version : 0;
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
          claimRecoveryVersion,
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
      recoveryVersionAtClaim: claimRecoveryVersion,
    };
  }
}

export function toMessageView(row: MessageRow): MessageView {
  let payload: unknown = null;
  try {
    payload = JSON.parse(row.payload);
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
