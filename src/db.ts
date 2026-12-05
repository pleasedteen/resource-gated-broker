/**
 * SQLite 持久化层：建表、索引、连接 PRAGMA 与 schema 迁移。
 *
 * 关键设计：
 * - messages.id 为全局自增主键，即“服务接收顺序”；(layer, layer_seq) 保证图层内顺序。
 * - 容量 = messages 表行数。消息在“全部固定订阅都确认”后于同一事务内删除，立即释放容量。
 * - sub_layer_state 是每个 (订阅, 图层) 的 O(1) 游标/暂挂状态行：
 *   head_message_id 指向当前队首，suspend_base_version 记录暂挂所依据的恢复版本。
 *   暂挂是否生效只做标量比较（currentRecovery > base 即解除），恢复通知只写
 *   layer_recovery 一行，绝不逐条扫描或改写已暂挂图层的积压消息。
 * - credentials 保存领取凭据的哈希、有效期与领取时看到的恢复版本快照。
 *
 * 恢复版本（schema v2）：版本是 64 位无符号整数（1 .. 2^64-1），超出 SQLite
 * INTEGER（有符号 64 位）与 JS Number 的精确范围，因此一律以**十进制 TEXT**
 * 存储（无前导零），SQL 中的比较通过标量函数 u64cmp(a, b) 完成
 * （先比长度再比字典序，等价于数值比较），JS 侧用 BigInt。
 *
 * 迁移 v1 -> v2：v1 把版本存为 INTEGER，且写入前已经过 JS Number ——
 * 凡 > 2^53-1 的历史值都可能已被舍入，无法确定其真实值。迁移前校验所有
 * 仍参与投递判断的版本（layer_recovery / sub_layer_state / credentials），
 * 发现可疑值即**明确拒绝升级**（抛错、不改动任何数据）；安全值则原样转为
 * 十进制 TEXT，未确认消息、在途凭据、安全版本全部直接续用。
 */
import Database from 'better-sqlite3';
import type { Database as DatabaseType } from 'better-sqlite3';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { u64Compare } from './version';

export type DB = DatabaseType;

export const SCHEMA_VERSION = '2';

/** v1 中版本列若超过该值，则可能已被 JS Number 舍入，必须拒绝自动升级 */
const MAX_SAFE_LEGACY_VERSION = BigInt(Number.MAX_SAFE_INTEGER);

/** 版本列约束：非空纯数字十进制串（u64 最长 20 位） */
const VERSION_TEXT_CHECK = `length(%s) BETWEEN 1 AND 20 AND %s NOT GLOB '*[^0-9]*'`;

function versionCheck(column: string): string {
  return VERSION_TEXT_CHECK.replace(/%s/g, column);
}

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

  // 十进制 u64 字符串比较（TEXT 版本列的数值序），供 SQL WHERE 使用
  db.function('u64cmp', { deterministic: true }, (a: unknown, b: unknown) =>
    u64Compare(a == null ? '0' : String(a), b == null ? '0' : String(b)),
  );

  migrate(db);
  return db;
}

/** v2 全量建表语句（新库直接创建；老库经 migrateV1toV2 升级到同一结构） */
function createV2Schema(db: DB): void {
  db.exec(`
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
    -- 版本为 u64，以十进制 TEXT 精确存储
    CREATE TABLE IF NOT EXISTS layer_recovery (
      layer      TEXT PRIMARY KEY,
      version    TEXT NOT NULL CHECK (${versionCheck('version')}),
      updated_at INTEGER NOT NULL
    );

    -- 恢复通知到达审计流（含重复/乱序旧通知）
    CREATE TABLE IF NOT EXISTS recovery_events (
      id             INTEGER PRIMARY KEY AUTOINCREMENT,
      layer          TEXT NOT NULL,
      version        TEXT NOT NULL CHECK (${versionCheck('version')}),
      received_at    INTEGER NOT NULL,
      advanced       INTEGER NOT NULL,
      current_version TEXT NOT NULL CHECK (${versionCheck('current_version')})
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
    -- claim_recovery_version 为领取瞬间的恢复版本快照（十进制 TEXT，'0' 表示尚无通知）
    CREATE TABLE IF NOT EXISTS credentials (
      id                        INTEGER PRIMARY KEY AUTOINCREMENT,
      token_hash                TEXT NOT NULL UNIQUE,
      message_id                INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
      subscriber_id             TEXT NOT NULL,
      layer                     TEXT NOT NULL,
      claim_recovery_version    TEXT NOT NULL DEFAULT '0' CHECK (${versionCheck('claim_recovery_version')}),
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
      suspend_base_version   TEXT CHECK (suspend_base_version IS NULL OR ${versionCheck('suspend_base_version')}),
      updated_at             INTEGER NOT NULL,
      PRIMARY KEY (subscriber_id, layer)
    );
    CREATE INDEX IF NOT EXISTS idx_sls_sub_head ON sub_layer_state (subscriber_id, head_message_id);
  `);
}

function migrate(db: DB): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS schema_meta (
      key   TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );
  `);
  const row = db.prepare(`SELECT value FROM schema_meta WHERE key = 'schema_version'`).get() as
    | { value: string }
    | undefined;

  if (row === undefined) {
    // 全新数据库：直接建立 v2 结构
    createV2Schema(db);
    db.prepare(`INSERT INTO schema_meta (key, value) VALUES ('schema_version', ?)`).run(SCHEMA_VERSION);
    return;
  }

  if (row.value === SCHEMA_VERSION) {
    // 已是最新结构；CREATE IF NOT EXISTS 兜底保证表齐全
    createV2Schema(db);
    return;
  }

  if (row.value === '1') {
    migrateV1toV2(db);
    return;
  }

  throw new Error(`无法识别的数据库 schema 版本: ${row.value}（当前服务支持 ${SCHEMA_VERSION}）`);
}

/**
 * v1 -> v2：版本列由 INTEGER 改为十进制 TEXT。
 *
 * v1 的版本值在写入前经过 JS Number：> 2^53-1 的值可能已被舍入，
 * 真实版本不可考。这些值若仍参与投递判断（当前水位、暂挂基准、在途凭据快照），
 * 直接迁移会把“可能是错的版本”继续用于版本比较 —— 因此发现即拒绝升级。
 * 审计表 recovery_events 不影响投递判断，但其值与 layer_recovery 同源，
 * 若存在可疑值，layer_recovery 必然也有，会在前面的校验中一并拒绝。
 */
function migrateV1toV2(db: DB): void {
  const offenders: string[] = [];
  const collect = (table: string, column: string): void => {
    const rows = db
      .prepare(`SELECT rowid AS rid, ${column} AS v FROM ${table} WHERE ${column} IS NOT NULL`)
      .safeIntegers(true)
      .all() as Array<{ rid: bigint; v: bigint | number }>;
    for (const r of rows) {
      // INTEGER 列读出为 BigInt；异常类型（如 REAL）一律视为不可安全迁移
      const suspect = typeof r.v === 'bigint' ? r.v > MAX_SAFE_LEGACY_VERSION || r.v < 0n : !Number.isSafeInteger(r.v);
      if (suspect) {
        offenders.push(`${table}.${column} (rowid=${r.rid.toString()}) = ${String(r.v)}`);
      }
    }
  };

  collect('layer_recovery', 'version');
  collect('sub_layer_state', 'suspend_base_version');
  collect('credentials', 'claim_recovery_version');

  if (offenders.length > 0) {
    throw new Error(
      `数据库包含可能已被舍入的历史恢复版本（超出安全整数 2^53-1），真实版本不可考，拒绝自动升级：\n` +
        offenders.map((o) => `  - ${o}`).join('\n') +
        `\n请由人工核对资源管理程序的真实版本后修正数据再启动。数据库未被修改。`,
    );
  }

  // 全部版本值均为安全整数：CAST 为十进制 TEXT 是无损转换。
  // 重建 4 张含版本列的表（SQLite INTEGER 列亲和性会把数字字符串转回 INTEGER，
  // 大版本会退化为 REAL，因此必须重建为 TEXT 列，不能仅 UPDATE）。
  db.pragma('foreign_keys = OFF');
  try {
    db.exec(`
    BEGIN;

    CREATE TABLE layer_recovery_v2 (
      layer      TEXT PRIMARY KEY,
      version    TEXT NOT NULL CHECK (${versionCheck('version')}),
      updated_at INTEGER NOT NULL
    );
    INSERT INTO layer_recovery_v2 (layer, version, updated_at)
      SELECT layer, CAST(version AS TEXT), updated_at FROM layer_recovery;
    DROP TABLE layer_recovery;
    ALTER TABLE layer_recovery_v2 RENAME TO layer_recovery;

    CREATE TABLE recovery_events_v2 (
      id             INTEGER PRIMARY KEY AUTOINCREMENT,
      layer          TEXT NOT NULL,
      version        TEXT NOT NULL CHECK (${versionCheck('version')}),
      received_at    INTEGER NOT NULL,
      advanced       INTEGER NOT NULL,
      current_version TEXT NOT NULL CHECK (${versionCheck('current_version')})
    );
    INSERT INTO recovery_events_v2 (id, layer, version, received_at, advanced, current_version)
      SELECT id, layer, CAST(version AS TEXT), received_at, advanced, CAST(current_version AS TEXT)
        FROM recovery_events;
    DROP TABLE recovery_events;
    ALTER TABLE recovery_events_v2 RENAME TO recovery_events;
    CREATE INDEX idx_recovery_events_layer_id ON recovery_events (layer, id);

    CREATE TABLE credentials_v2 (
      id                        INTEGER PRIMARY KEY AUTOINCREMENT,
      token_hash                TEXT NOT NULL UNIQUE,
      message_id                INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
      subscriber_id             TEXT NOT NULL,
      layer                     TEXT NOT NULL,
      claim_recovery_version    TEXT NOT NULL DEFAULT '0' CHECK (${versionCheck('claim_recovery_version')}),
      issued_at                 INTEGER NOT NULL,
      expires_at                INTEGER NOT NULL,
      status                    TEXT NOT NULL CHECK (status IN ('active', 'acked', 'returned', 'expired', 'replaced')),
      closed_at                 INTEGER
    );
    INSERT INTO credentials_v2
      (id, token_hash, message_id, subscriber_id, layer, claim_recovery_version, issued_at, expires_at, status, closed_at)
      SELECT id, token_hash, message_id, subscriber_id, layer, CAST(claim_recovery_version AS TEXT),
             issued_at, expires_at, status, closed_at FROM credentials;
    DROP TABLE credentials;
    ALTER TABLE credentials_v2 RENAME TO credentials;
    CREATE INDEX idx_credentials_active ON credentials (subscriber_id, layer, status, expires_at);
    CREATE INDEX idx_credentials_message ON credentials (message_id);

    CREATE TABLE sub_layer_state_v2 (
      subscriber_id          TEXT NOT NULL,
      layer                  TEXT NOT NULL,
      head_message_id        INTEGER REFERENCES messages(id) ON DELETE SET NULL,
      suspend_base_version   TEXT CHECK (suspend_base_version IS NULL OR ${versionCheck('suspend_base_version')}),
      updated_at             INTEGER NOT NULL,
      PRIMARY KEY (subscriber_id, layer)
    );
    INSERT INTO sub_layer_state_v2 (subscriber_id, layer, head_message_id, suspend_base_version, updated_at)
      SELECT subscriber_id, layer, head_message_id, CAST(suspend_base_version AS TEXT), updated_at
        FROM sub_layer_state;
    DROP TABLE sub_layer_state;
    ALTER TABLE sub_layer_state_v2 RENAME TO sub_layer_state;
    CREATE INDEX idx_sls_sub_head ON sub_layer_state (subscriber_id, head_message_id);

    UPDATE schema_meta SET value = '${SCHEMA_VERSION}' WHERE key = 'schema_version';

    COMMIT;
  `);
  } catch (err) {
    // 迁移中途失败：回滚事务，保持 v1 数据原样，便于人工处理
    try {
      db.exec('ROLLBACK;');
    } catch {
      /* 无活动事务时忽略 */
    }
    db.pragma('foreign_keys = ON');
    throw err;
  }
  db.pragma('foreign_keys = ON');
}
