/**
 * 服务配置：启动时从 JSON 配置文件加载。
 * 订阅名单（subscribers）与消息容量（capacity）在启动时固定，
 * 运行期间不提供动态增删订阅的接口。
 */

export interface SubscriberConfig {
  id: string;
  token: string;
  label?: string;
}

export interface PublisherConfig {
  id: string;
  token: string;
}

export interface ServiceConfig {
  host: string;
  port: number;
  /** SQLite 数据库文件路径；相对路径相对于配置文件所在目录解析 */
  dataFile: string;
  /** 领取凭据有效期（毫秒） */
  credentialTtlMs: number;
  /** 容量上限：仍有任意订阅未确认的消息条数 */
  capacity: number;
  /** 资源管理程序上报恢复通知所用的管理令牌 */
  adminToken: string;
  publishers: PublisherConfig[];
  subscribers: SubscriberConfig[];
  /** 过期凭据清扫周期（毫秒），仅用于状态收敛与指标，不影响正确性 */
  sweepIntervalMs: number;
}

export interface LoadConfigOptions {
  configPath: string;
}

function isNonEmptyString(v: unknown): v is string {
  return typeof v === 'string' && v.trim().length > 0;
}

/** 常量时间字符串比较，避免令牌比较的计时侧信道（本地服务仍按最佳实践处理） */
export function safeEqual(a: string, b: string): boolean {
  const ab = Buffer.from(a);
  const bb = Buffer.from(b);
  if (ab.length !== bb.length) return false;
  return require('crypto').timingSafeEqual(ab, bb);
}

export function resolveDataFile(dataFile: string, configDir: string): string {
  if (dataFile.startsWith('/') || /^[A-Za-z]:[\\/]/.test(dataFile)) return dataFile;
  return require('path').resolve(configDir, dataFile);
}

export function loadConfig(configPath: string): ServiceConfig {
  const fs = require('fs') as typeof import('fs');
  const path = require('path') as typeof import('path');

  const absPath = path.resolve(configPath);
  if (!fs.existsSync(absPath)) {
    throw new Error(`配置文件不存在: ${absPath}`);
  }
  const raw = JSON.parse(fs.readFileSync(absPath, 'utf8')) as Record<string, unknown>;

  const host = typeof raw.host === 'string' && raw.host.trim() ? raw.host.trim() : '127.0.0.1';
  const port = typeof raw.port === 'number' && Number.isInteger(raw.port) && raw.port >= 0 && raw.port <= 65535
    ? raw.port
    : 18080;

  if (!isNonEmptyString(raw.dataFile)) {
    throw new Error('配置项 dataFile 必须是非空字符串（SQLite 文件路径）');
  }

  const credentialTtlMs = typeof raw.credentialTtlMs === 'number' && Number.isFinite(raw.credentialTtlMs) && raw.credentialTtlMs >= 200
    ? Math.floor(raw.credentialTtlMs)
    : 30_000;

  const capacity = typeof raw.capacity === 'number' && Number.isInteger(raw.capacity) && raw.capacity >= 1
    ? raw.capacity
    : 200;

  if (!isNonEmptyString(raw.adminToken)) {
    throw new Error('配置项 adminToken 必须是非空字符串（恢复通知令牌）');
  }

  if (!Array.isArray(raw.publishers) || raw.publishers.length === 0) {
    throw new Error('配置项 publishers 必须是非空数组（至少一个发布端）');
  }
  const publishers: PublisherConfig[] = [];
  const pubIds = new Set<string>();
  for (const item of raw.publishers as unknown[]) {
    const p = item as Record<string, unknown>;
    if (!isNonEmptyString(p.id) || !isNonEmptyString(p.token)) {
      throw new Error('publishers 每项必须包含非空 id 与 token');
    }
    if (pubIds.has(p.id)) throw new Error(`publisher id 重复: ${p.id}`);
    pubIds.add(p.id);
    publishers.push({ id: p.id.trim(), token: p.token });
  }

  if (!Array.isArray(raw.subscribers) || raw.subscribers.length === 0) {
    throw new Error('配置项 subscribers 必须是非空数组（固定订阅名单）');
  }
  const subscribers: SubscriberConfig[] = [];
  const subIds = new Set<string>();
  for (const item of raw.subscribers as unknown[]) {
    const s = item as Record<string, unknown>;
    if (!isNonEmptyString(s.id) || !isNonEmptyString(s.token)) {
      throw new Error('subscribers 每项必须包含非空 id 与 token');
    }
    if (subIds.has(s.id)) throw new Error(`subscriber id 重复: ${s.id}`);
    subIds.add(s.id);
    subscribers.push({
      id: s.id.trim(),
      token: s.token,
      label: typeof s.label === 'string' ? s.label : undefined,
    });
  }

  const sweepIntervalMs = typeof raw.sweepIntervalMs === 'number' && raw.sweepIntervalMs >= 200
    ? Math.floor(raw.sweepIntervalMs)
    : 1000;

  return {
    host,
    port,
    dataFile: resolveDataFile(raw.dataFile, path.dirname(absPath)),
    credentialTtlMs,
    capacity,
    adminToken: raw.adminToken,
    publishers,
    subscribers,
    sweepIntervalMs,
  };
}

/** 从命令行参数中解析 --config <path>，也支持 SERVICE_CONFIG 环境变量 */
export function resolveConfigPath(argv: string[], env: NodeJS.ProcessEnv): string {
  const idx = argv.indexOf('--config');
  if (idx >= 0 && idx + 1 < argv.length) return argv[idx + 1];
  if (typeof env.SERVICE_CONFIG === 'string' && env.SERVICE_CONFIG.length > 0) return env.SERVICE_CONFIG;
  return 'config/service.config.json';
}
