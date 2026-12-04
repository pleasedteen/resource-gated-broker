/**
 * SQLite 持久化层：建表、索引与连接 PRAGMA。
 *
 * 关键设计：
 * - messages.id 为全局自增主键，即“服务接收顺序”；(layer, layer_seq) 保证图层内顺序。
 * - 容量 = messages 表行数。消息在“全部固定订阅都确认”后于同一事务内删除，立即释放容量。
 * - sub_layer_state 是每个 (订阅, 图层) 的 O(1) 游标/暂挂状态行：
 *   head_message_id 指向当前队首，suspend_base_version 记录暂挂所依据的恢复版本。
 *   暂挂是否生效只做标量比较（currentRecovery > base 即解除），恢复通知只写
 *   layer_recovery 一行，绝不逐条扫描或改写已暂挂图层的积压消息。
 * - credentials 保存领取凭据的哈希、有效期与领取时看到的恢复版本快照。
 */
import Database from 'better-sqlite3';
import type { Database as DatabaseType } from 'better-sqlite3';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

export type DB = DatabaseType;

export function openDatabase(dataFile: string): DB {
  if (dataFile !== ':memory:') {
    mkdirSync(dirname(dataFile), { recursive: true });
  }
  const db = new Database(dataFile);

  // 强制退出（SIGKILL / 掉电）后已提交事务不丢：FULL 同步 + WAL。
  db.pragma('journal_mode = WAL');
  db.pragma('synchronous = FULL');
  db.pragma('foreign_keys = ON');
  db.pragma('busy_timeout = 5000');

  migrate(db);
  return db;
}

function migrate(db: DB): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS schema_meta (
      key   TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );

    -- 已接收但尚未被“全部订阅”确认的消息；全部确认后整行删除以释放容量
    CREATE TABLE IF NOT EXISTS messages (
      id           INTEGER PRIMARY KEY AUTOINCREMENT,
      layer        TEXT NOT NULL,
      layer_seq    INTEGER NOT NULL,
      payload      TEXT NOT NULL,
      publisher_id TEXT NOT NULL,
      created_at   INTEGER NOT NULL,
      UNIQUE (layer, layer_seq)
    );
    CREATE INDEX IF NOT EXISTS idx_messages_layer_id ON messages (layer, id);

    -- 每个图层资源管理程序上报的当前最高恢复版本（单调推进，旧/重复通知不回退）
    CREATE TABLE IF NOT EXISTS layer_recovery (
      layer      TEXT PRIMARY KEY,
      version    INTEGER NOT NULL CHECK (version >= 1),
      updated_at INTEGER NOT NULL
    );

    -- 恢复通知到达审计流（含重复/乱序旧通知）
    CREATE TABLE IF NOT EXISTS recovery_events (
      id             INTEGER PRIMARY KEY AUTOINCREMENT,
      layer          TEXT NOT NULL,
      version        INTEGER NOT NULL,
      received_at    INTEGER NOT NULL,
      advanced       INTEGER NOT NULL,
      current_version INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_recovery_events_layer_id ON recovery_events (layer, id);

    -- 每条消息 × 每个固定订阅的投递状态
    CREATE TABLE IF NOT EXISTS deliveries (
      message_id    INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
      subscriber_id TEXT NOT NULL,
      status        TEXT NOT NULL CHECK (status IN ('pending', 'leased', 'acked')),
      credential_id INTEGER,
      created_at    INTEGER NOT NULL,
      updated_at    INTEGER NOT NULL,
      PRIMARY KEY (message_id, subscriber_id)
    );
    CREATE INDEX IF NOT EXISTS idx_deliveries_sub_status ON deliveries (subscriber_id, status);

    -- 领取凭据（只存 SHA-256 哈希；明文令牌仅在领取响应中返回一次）
    CREATE TABLE IF NOT EXISTS credentials (
      id                        INTEGER PRIMARY KEY AUTOINCREMENT,
      token_hash                TEXT NOT NULL UNIQUE,
      message_id                INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
      subscriber_id             TEXT NOT NULL,
      layer                     TEXT NOT NULL,
      claim_recovery_version    INTEGER NOT NULL DEFAULT 0,
      issued_at                 INTEGER NOT NULL,
      expires_at                INTEGER NOT NULL,
      status                    TEXT NOT NULL CHECK (status IN ('active', 'acked', 'returned', 'expired', 'replaced')),
      closed_at                 INTEGER
    );
    CREATE INDEX IF NOT EXISTS idx_credentials_active
      ON credentials (subscriber_id, layer, status, expires_at);
    CREATE INDEX IF NOT EXISTS idx_credentials_message ON credentials (message_id);

    -- 订阅 × 图层 的消费游标与暂挂标记（每对一行，不随积压增长）
    CREATE TABLE IF NOT EXISTS sub_layer_state (
      subscriber_id          TEXT NOT NULL,
      layer                  TEXT NOT NULL,
      head_message_id        INTEGER REFERENCES messages(id) ON DELETE SET NULL,
      suspend_base_version   INTEGER,
      updated_at             INTEGER NOT NULL,
      PRIMARY KEY (subscriber_id, layer)
    );
    CREATE INDEX IF NOT EXISTS idx_sls_sub_head ON sub_layer_state (subscriber_id, head_message_id);

    INSERT OR IGNORE INTO schema_meta(key, value) VALUES ('schema_version', '1');
  `);
}
