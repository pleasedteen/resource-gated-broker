#!/usr/bin/env node
/**
 * 图层变更消息服务 —— 一键端到端验证 / 演示脚本。
 *
 * 前置：已执行 `npm install` 且 `npm run build`（`npm run verify` 会自动构建）。
 * 本脚本会：
 *   1. 在 .verify-run/ 下生成独立配置与 SQLite 数据文件，启动真实服务进程；
 *   2. 用并发请求构造本地验证数据，逐条校验需求中的全部语义；
 *   3. 用 SIGKILL 强制结束服务并以同一数据文件重启，校验持久化与规则延续；
 *   4. 打印可读的中文结果汇总，全部通过时退出码 0，否则非 0。
 *
 * 全程通常在 20 秒内完成（凭据 TTL 测试配置为 8 秒，含一次过期等待）。
 */
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  mkdirSync,
  writeFileSync,
  rmSync,
  createWriteStream,
  appendFileSync,
  existsSync,
  readFileSync,
} from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';
import Database from 'better-sqlite3';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const RUN_DIR = join(ROOT, '.verify-run');
const CONFIG_PATH = join(RUN_DIR, 'verify.config.json');
const DB_PATH = join(RUN_DIR, 'verify.db');
const SERVER_LOG = join(RUN_DIR, 'server.log');
const SERVER_JS = join(ROOT, 'dist', 'server.js');

const TTL_MS = 8000;
const CAPACITY = 8;

const PUBLISHERS = [
  { id: 'pub-a', token: 'verify-pub-token-a' },
  { id: 'pub-b', token: 'verify-pub-token-b' },
];
const PREVIEW = { id: 'preview', token: 'verify-preview-token' };
const VALIDATOR = { id: 'validator', token: 'verify-validator-token' };
const ADMIN_TOKEN = 'verify-admin-token';

let BASE = 'http://127.0.0.1:0';
let currentServer = null;

// ---------- 可读断言汇总 ----------
let passCount = 0;
let failCount = 0;
const failures = [];
const startedAt = Date.now();

function section(title) {
  console.log('');
  console.log('─'.repeat(72));
  console.log(`▌ ${title}`);
  console.log('─'.repeat(72));
}

function check(name, cond, detail = '') {
  if (cond) {
    passCount += 1;
    console.log(`  ✅ ${name}`);
  } else {
    failCount += 1;
    failures.push(`${name}${detail ? ` —— ${detail}` : ''}`);
    console.log(`  ❌ ${name}${detail ? `  | ${detail}` : ''}`);
  }
}

function info(msg) {
  console.log(`  · ${msg}`);
}

// ---------- HTTP 辅助 ----------
async function api(method, path, opts = {}) {
  const headers = {};
  if (opts.sub) {
    headers['x-subscriber-id'] = opts.sub.id;
    headers['x-subscriber-token'] = opts.sub.token;
  }
  if (opts.pub) {
    headers['x-publisher-id'] = opts.pub.id;
    headers['x-publisher-token'] = opts.pub.token;
  }
  if (opts.admin) headers['x-admin-token'] = ADMIN_TOKEN;
  if (opts.body !== undefined || opts.rawBody !== undefined) headers['content-type'] = 'application/json';

  // rawBody 用于发送超出 JS Number 精确范围的整数字面量（如 18446744073709551615），
  // 避免 JSON.stringify 在客户端侧就先舍入
  const payload =
    opts.rawBody !== undefined ? opts.rawBody : opts.body !== undefined ? JSON.stringify(opts.body) : undefined;

  let res;
  try {
    res = await fetch(`${BASE}${path}`, { method, headers, body: payload });
  } catch (err) {
    return { status: 0, json: null, text: `网络错误: ${err.message}` };
  }
  const text = await res.text();
  let json = null;
  try {
    json = text ? JSON.parse(text) : null;
  } catch {
    json = null;
  }
  return { status: res.status, json, text };
}

const health = () => api('GET', '/health');
const snapshot = () => api('GET', '/v1/admin/snapshot', { admin: true });
const claim = (sub, layer) =>
  api('POST', `/v1/subscriptions/${sub.id}/claim`, {
    sub,
    body: layer === undefined ? {} : { layer },
  });
const ack = (sub, credential) => api('POST', '/v1/ack', { sub, body: { credential } });
const returnSuspend = (sub, credential) => api('POST', '/v1/return', { sub, body: { credential } });
const recovery = (layer, version) =>
  api('POST', `/v1/layers/${encodeURIComponent(layer)}/recovery`, { admin: true, body: { version } });
/** 以原始 JSON 文本上报版本：大版本（>2^53-1）必须逐字发送，客户端不做任何舍入 */
const recoveryRaw = (layer, rawVersionText) =>
  api('POST', `/v1/layers/${encodeURIComponent(layer)}/recovery`, {
    admin: true,
    rawBody: `{"version":${rawVersionText}}`,
  });
const publish = (pub, layer, payload) =>
  api('POST', '/v1/publish', { pub, body: { layer, payload } });

function assertHttp(name, res, expectedStatus, expectedCode) {
  const code = res.json?.error?.code;
  const ok = res.status === expectedStatus && (expectedCode === undefined || code === expectedCode);
  check(name, ok, `期望 HTTP ${expectedStatus}${expectedCode ? `/${expectedCode}` : ''}，实际 ${res.status}/${code ?? '-'}; ${res.text.slice(0, 180)}`);
  return res;
}

/** 循环领取并立即确认某订阅在某图层的全部消息，收集 layerSeq 与严格递增性 */
async function drainLayer(sub, layer, seen) {
  let prevSeq = 0;
  for (let guard = 0; guard < 200; guard += 1) {
    const r = await claim(sub, layer);
    if (r.status === 200 && r.json?.claimed === true) {
      const seq = r.json.message.layerSeq;
      seen.push(seq);
      if (seq <= prevSeq) {
        check(`${sub.id} 图层 ${layer} 顺序严格递增`, false, `出现 layerSeq ${seq}，前一条 ${prevSeq}`);
      }
      prevSeq = seq;
      const a = await ack(sub, r.json.credential);
      if (a.status !== 200) {
        check(`${sub.id} 确认 ${layer}#${seq}`, false, a.text.slice(0, 200));
        return;
      }
      continue;
    }
    if (r.status === 200 && r.json?.claimed === false) return;
    check(`${sub.id} 排空图层 ${layer}`, false, `领取异常 ${r.status} ${r.text.slice(0, 200)}`);
    return;
  }
  check(`${sub.id} 图层 ${layer} 排空（超过保护上限）`, false);
}

// ---------- 进程管理 ----------
function startServer(configPath = CONFIG_PATH, logPath = SERVER_LOG) {
  return new Promise((resolve, reject) => {
    const logStream = createWriteStream(logPath, { flags: 'a' });
    const child = spawn(process.execPath, [SERVER_JS, '--config', configPath], {
      cwd: ROOT,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    currentServer = { child, logStream };

    let settled = false;
    let buffer = '';
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        reject(new Error('等待 SERVICE_READY 超时（15s）'));
      }
    }, 15000);
    timer.unref();

    child.stdout.on('data', (chunk) => {
      const text = chunk.toString();
      logStream.write(text);
      buffer += text;
      const marker = 'SERVICE_READY ';
      const idx = buffer.indexOf(marker);
      if (idx >= 0 && !settled) {
        const rest = buffer.slice(idx + marker.length);
        const lineEnd = rest.indexOf('\n');
        const line = (lineEnd >= 0 ? rest.slice(0, lineEnd) : rest).trim();
        try {
          const info = JSON.parse(line);
          settled = true;
          clearTimeout(timer);
          resolve({ child, port: info.port, logStream });
        } catch {
          /* 继续等待完整行 */
        }
      }
    });
    child.stderr.on('data', (chunk) => logStream.write(chunk));
    child.on('exit', (code, signal) => {
      logStream.end();
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`服务进程提前退出 code=${code} signal=${signal}，日志：${logPath}`));
      }
    });
    child.on('error', (err) => {
      if (!settled) {
        settled = true;
        reject(err);
      }
    });
  });
}

/** 启动一个**预期拒绝启动**的服务（如旧库含可疑版本）：等待进程退出并收集输出 */
function startServerExpectExit(configPath, logPath) {
  return new Promise((resolve) => {
    const logStream = createWriteStream(logPath, { flags: 'a' });
    const child = spawn(process.execPath, [SERVER_JS, '--config', configPath], {
      cwd: ROOT,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let output = '';
    child.stdout.on('data', (chunk) => {
      output += chunk.toString();
      logStream.write(chunk);
    });
    child.stderr.on('data', (chunk) => {
      output += chunk.toString();
      logStream.write(chunk);
    });
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
    }, 10000);
    timer.unref();
    child.on('exit', (code, signal) => {
      clearTimeout(timer);
      logStream.end();
      resolve({ code, signal, output });
    });
  });
}

function killServer(handle, signal = 'SIGTERM') {
  return new Promise((resolve) => {
    if (!handle || handle.child.killed) return resolve();
    handle.child.once('exit', () => resolve());
    handle.child.kill(signal);
    setTimeout(resolve, 3000).unref();
  });
}

function tailServerLog(lines = 40) {
  try {
    const content = readFileSync(SERVER_LOG, 'utf8');
    return content.split('\n').slice(-lines).join('\n');
  } catch {
    return '(无服务日志)';
  }
}

// ---------- 主流程 ----------
async function main() {
  console.log('');
  console.log('========================================================================');
  console.log('  制图平台 · 单机图层变更消息服务 —— 本地端到端验证');
  console.log('  TypeScript + Node.js + SQLite(better-sqlite3)');
  console.log(`  运行目录: ${RUN_DIR}`);
  console.log('========================================================================');

  if (!existsSync(SERVER_JS)) {
    throw new Error(`未找到 ${SERVER_JS}，请先执行 npm run build（或直接运行 npm run verify）`);
  }

  rmSync(RUN_DIR, { recursive: true, force: true });
  mkdirSync(RUN_DIR, { recursive: true });
  writeFileSync(
    CONFIG_PATH,
    JSON.stringify(
      {
        host: '127.0.0.1',
        port: 0,
        dataFile: DB_PATH,
        credentialTtlMs: TTL_MS,
        capacity: CAPACITY,
        sweepIntervalMs: 1000,
        adminToken: ADMIN_TOKEN,
        publishers: PUBLISHERS,
        subscribers: [PREVIEW, VALIDATOR].map((s) => ({ id: s.id, token: s.token, label: s.id === 'preview' ? '预览程序' : '校验程序' })),
      },
      null,
      2,
    ),
    'utf8',
  );

  // ===== 阶段 0：启动、固定名单、鉴权 =====
  section('阶段 0 · 服务启动 / 固定订阅名单 / 鉴权');
  let server = await startServer();
  BASE = `http://127.0.0.1:${server.port}`;
  info(`服务已启动: ${BASE}（数据文件 ${DB_PATH}）`);

  let r = await health();
  check('GET /health 返回 200', r.status === 200, r.text.slice(0, 200));
  check('容量配置生效 limit=8', r.json?.capacity?.limit === CAPACITY, JSON.stringify(r.json?.capacity));
  check('固定订阅名单为 preview + validator',
    Array.isArray(r.json?.subscribers) && r.json.subscribers.map((s) => s.id).join(',') === 'preview,validator',
    JSON.stringify(r.json?.subscribers));
  check('凭据 TTL 配置生效 8000ms', r.json?.credentialTtlMs === TTL_MS);

  r = await api('GET', '/');
  check('根路径返回接口说明', r.status === 200 && Array.isArray(r.json?.endpoints) && r.json.endpoints.length >= 7);

  r = await api('POST', '/v1/subscriptions/preview/claim', { body: { layer: 'road' } });
  assertHttp('无令牌领取被拒绝', r, 401, 'UNAUTHORIZED');
  r = await api('POST', '/v1/publish', { body: { layer: 'x' } });
  assertHttp('无发布令牌被拒绝', r, 401, 'UNAUTHORIZED');
  r = await api('POST', '/v1/layers/road/recovery', { body: { version: 1 } });
  assertHttp('无管理令牌上报恢复被拒绝', r, 401, 'UNAUTHORIZED');
  r = await api('GET', '/v1/admin/snapshot');
  assertHttp('无管理令牌查看快照被拒绝', r, 401, 'UNAUTHORIZED');
  r = await snapshot();
  check('管理快照可访问', r.status === 200 && Array.isArray(r.json?.states), `HTTP ${r.status}`);

  // ===== 阶段 1：并发发布、容量满拒绝、满额仍可领取确认 =====
  section('阶段 1 · 多发布端并发提交 / 容量控制 / 同层顺序');
  const BATCH = [
    { layer: 'road', tag: 'R1' }, { layer: 'road', tag: 'R2' }, { layer: 'road', tag: 'R3' },
    { layer: 'building', tag: 'B1' }, { layer: 'building', tag: 'B2' },
    { layer: 'poi', tag: 'P1' },
    { layer: 'gate', tag: 'G1' }, { layer: 'gate', tag: 'G2' },
  ];
  const assigned = {}; // layer -> [{id, layerSeq, tag}]
  const publishResults = await Promise.all(
    BATCH.map((b, i) => publish(PUBLISHERS[i % 2], b.layer, { tag: b.tag, order: i })),
  );
  const allPublished = publishResults.every((x) => x.status === 201 && x.json?.ok);
  check('8 条消息由两个发布端并发提交全部成功（HTTP 201）', allPublished,
    publishResults.map((x) => `${x.status}:${x.json?.error?.code ?? 'ok'}`).join(' '));
  const ids = publishResults.map((x) => x.json?.message?.id);
  check('全局接收 id 唯一且递增分配', new Set(ids).size === 8 && ids.every((v) => Number.isInteger(v)));
  publishResults.forEach((x, i) => {
    const m = x.json.message;
    (assigned[m.layer] ??= []).push({ id: m.id, layerSeq: m.layerSeq, tag: BATCH[i].tag });
  });
  for (const list of Object.values(assigned)) list.sort((a, b) => a.layerSeq - b.layerSeq);
  check('每个图层的 layerSeq 从 1 连续递增',
    Object.values(assigned).every((list) => list.every((m, i) => m.layerSeq === i + 1)),
    JSON.stringify(assigned, null, 1));

  r = await health();
  check('并发发布后容量已用满 8/8', r.json?.capacity?.used === 8, `used=${r.json?.capacity?.used}`);

  r = await publish(PUBLISHERS[0], 'overflow', { tag: 'O1' });
  assertHttp('满额时第 9 条发布被拒绝 CAPACITY_FULL', r, 409, 'CAPACITY_FULL');
  check('拒绝详情带回 used/limit', r.json?.error?.details?.capacityUsed === 8 && r.json?.error?.details?.capacityLimit === 8,
    JSON.stringify(r.json?.error?.details));

  // 满额状态下已有消息仍可领取
  r = await claim(PREVIEW, 'road');
  assertHttp('满额时 preview 仍可领取 road 队首', r, 200);
  check('preview 领到 road 第 1 条（R1）', r.json?.message?.layerSeq === 1 && r.json?.message?.payload?.tag === 'R1',
    r.text.slice(0, 200));
  const pR1 = r.json.credential;
  const pR1Exp = r.json.expiresAt;
  check('领取凭据带有效期（约 8000ms）', Math.abs(pR1Exp - Date.now() - TTL_MS) < 1500, `expiresAt=${pR1Exp}`);
  check('领取响应快照恢复版本为 0（road 尚无恢复通知）', r.json?.recoveryVersionAtClaim === 0);

  r = await claim(VALIDATOR, 'road');
  assertHttp('validator 独立领取同一条 R1（订阅间互不阻塞）', r, 200);
  check('validator 也领到 R1', r.json?.message?.payload?.tag === 'R1', r.text.slice(0, 160));
  const vR1 = r.json.credential;

  r = await claim(PREVIEW, 'road');
  assertHttp('同一订阅同图层持有有效凭据时重复领取被拒', r, 409, 'OUTSTANDING_CREDENTIAL');

  r = await ack(PREVIEW, 'not-a-real-credential');
  assertHttp('确认时伪造凭据被拒', r, 401, 'INVALID_CREDENTIAL');

  r = await ack(PREVIEW, pR1);
  assertHttp('preview 用有效凭据确认 R1', r, 200);
  check('仅一个订阅确认时消息不释放容量（released=false）', r.json?.released === false && r.json?.capacityUsed === 8,
    r.text.slice(0, 200));

  r = await claim(PREVIEW, 'road');
  assertHttp('确认上一条后才能领下一条：preview 领到 R2', r, 200);
  check('preview 按接收顺序领到 road#2（R2）', r.json?.message?.layerSeq === 2 && r.json?.message?.payload?.tag === 'R2',
    r.text.slice(0, 160));
  const pR2 = r.json.credential;
  const pR2Id = r.json.message.id;

  r = await ack(VALIDATOR, vR1);
  assertHttp('validator 确认 R1', r, 200);
  check('R1 经全部订阅确认后立即释放容量 released=true 且 used=7',
    r.json?.released === true && r.json?.capacityUsed === 7, r.text.slice(0, 200));

  r = await publish(PUBLISHERS[1], 'overflow', { tag: 'O1' });
  assertHttp('释放容量后新发布立即成功（O1）', r, 201);
  check('O1 写入 overflow 图层 layerSeq=1', r.json?.message?.layerSeq === 1 && r.json?.message?.payload?.tag === 'O1');
  (assigned.overflow ??= []).push({ id: r.json.message.id, layerSeq: 1, tag: 'O1' });

  // ===== 阶段 2：凭据到期与重投 =====
  section('阶段 2 · 领取凭据有效期 / 到期未确认可重投');
  info(`等待凭据过期（${TTL_MS / 1000}s + 余量）...`);
  await sleep(TTL_MS + 400);

  r = await ack(PREVIEW, pR2);
  check('过期凭据用于确认被拒绝（409，CREDENTIAL_EXPIRED/NOT_ACTIVE）',
    r.status === 409 && ['CREDENTIAL_EXPIRED', 'CREDENTIAL_NOT_ACTIVE'].includes(r.json?.error?.code),
    `实际 ${r.status}/${r.json?.error?.code}`);

  r = await claim(PREVIEW, 'road');
  assertHttp('过期后重新领取成功（重投）', r, 200);
  check('重投的仍是同一条 R2（消息 id 不变）', r.json?.claimed === true && r.json?.message?.id === pR2Id,
    `期望 id=${pR2Id}，实际 ${r.json?.message?.id}`);
  const pR2b = r.json.credential;
  check('重投签发了新凭据且有效期刷新', r.json?.credential !== pR2 && r.json?.expiresAt > Date.now() + TTL_MS - 1500);

  r = await ack(PREVIEW, pR2b);
  assertHttp('用新凭据确认 R2 成功', r, 200);

  r = await ack(PREVIEW, pR2);
  check('旧凭据再次使用仍被拒绝（不可复用）', r.status === 409 || r.status === 401, `实际 ${r.status}/${r.json?.error?.code}`);

  r = await claim(VALIDATOR, 'road');
  assertHttp('validator 继续按顺序领取 road#2（R2）', r, 200);
  check('validator 的 road 游标在 R1 确认后指向 R2', r.json?.message?.layerSeq === 2 && r.json?.message?.payload?.tag === 'R2');
  const vR2 = r.json.credential;
  r = await ack(VALIDATOR, vR2);
  check('R2 全部订阅确认后释放容量 used=7', r.json?.released === true && r.json?.capacityUsed === 7, r.text.slice(0, 160));

  // ===== 阶段 3：暂挂基准版本 + 高版本即时重领 + 后到达解除 + 隔离性 =====
  section('阶段 3 · 交还暂挂（领取时版本为准）/ 高版本语义 / 订阅与图层隔离');

  r = await recovery('gate', 1);
  assertHttp('资源程序上报 gate 恢复版本 v1', r, 200);
  check('v1 为推进通知 advanced=true current=1', r.json?.advanced === true && r.json?.currentVersion === 1);

  r = await claim(PREVIEW, 'gate');
  assertHttp('preview 领取 gate G1', r, 200);
  check('G1 = gate layerSeq 1', r.json?.message?.payload?.tag === 'G1');
  check('领取时看到的恢复版本快照=1', r.json?.recoveryVersionAtClaim === 1);
  const pG1 = r.json.credential;

  r = await recovery('gate', 2);
  check('租约期间更高版本 v2 到达（advanced=true）', r.status === 200 && r.json.advanced === true && r.json.currentVersion === 2);

  r = await returnSuspend(PREVIEW, pG1);
  assertHttp('preview 交还 G1 并暂挂 gate', r, 200);
  check('暂挂基准取领取时版本 baseVersion=1（不是交还时的 2）',
    r.json?.suspension?.baseVersion === 1, JSON.stringify(r.json?.suspension));
  check('交还时已有更高版本 v2：暂挂立即失效、可立即重领',
    r.json?.suspension?.active === false && r.json?.suspension?.immediatelyReclaimable === true
      && r.json?.suspension?.currentVersion === 2,
    JSON.stringify(r.json?.suspension));

  r = await claim(PREVIEW, 'gate');
  assertHttp('更高版本已到达 → 交还的 G1 可立即重领', r, 200);
  check('重领消息仍是 G1', r.json?.message?.payload?.tag === 'G1' && r.json?.recoveryVersionAtClaim === 2);
  const pG1b = r.json.credential;
  r = await ack(PREVIEW, pG1b);
  check('preview 确认重领的 G1', r.status === 200);

  r = await claim(VALIDATOR, 'gate');
  assertHttp('validator 独立领取 G1（其 gate 尚未消费）', r, 200);
  check('validator 领取快照版本=2', r.json?.recoveryVersionAtClaim === 2);
  const vG1 = r.json.credential;

  r = await returnSuspend(VALIDATOR, vG1);
  assertHttp('validator 交还 G1 并暂挂其 gate', r, 200);
  check('基准 base=2 且当前=2 → 暂挂生效 active=true',
    r.json?.suspension?.active === true && r.json?.suspension?.baseVersion === 2
      && r.json?.suspension?.resumeVersion === 3,
    JSON.stringify(r.json?.suspension));

  r = await claim(VALIDATOR, 'gate');
  assertHttp('暂挂生效时领取 gate 被拒 LAYER_SUSPENDED', r, 409, 'LAYER_SUSPENDED');
  check('错误详情含 base/current/resume',
    r.json?.error?.details?.suspendBaseVersion === 2
      && r.json?.error?.details?.currentVersion === 2
      && r.json?.error?.details?.resumeVersion === 3,
    JSON.stringify(r.json?.error?.details));

  // 隔离性 1：preview 的 gate 不受 validator 暂挂影响，可领 G2
  r = await claim(PREVIEW, 'gate');
  assertHttp('隔离性：preview 不受 validator 的 gate 暂挂影响，领到 G2', r, 200);
  check('preview 领到 G2（gate#2）', r.json?.message?.payload?.tag === 'G2' && r.json?.message?.layerSeq === 2);
  const pG2iso = r.json.credential;
  r = await ack(PREVIEW, pG2iso);
  check('preview 确认 G2（preview 的 gate 已追平）', r.status === 200);

  // 隔离性 2：validator 跨图层“找下一条可领”必须跳过被暂挂的 gate
  r = await claim(VALIDATOR, undefined);
  assertHttp('validator 不指定图层领取下一条可领消息', r, 200);
  check('跨图层查找跳过了被暂挂的 gate', r.json?.claimed === true && r.json?.message?.layer !== 'gate',
    `实际图层=${r.json?.message?.layer}`);
  const claimableHeads = ['R3', 'B1', 'P1', 'O1'].map((tag) => {
    const layer = { R3: 'road', B1: 'building', P1: 'poi', O1: 'overflow' }[tag];
    return assigned[layer].find((m) => m.tag === tag)?.id ?? null;
  }).filter((id) => id !== null);
  const expectedPickId = Math.min(...claimableHeads);
  check('跨图层选取的是全局接收序最小的可领队首（索引游标查询，不扫描积压）',
    r.json?.message?.id === expectedPickId, `期望 id=${expectedPickId}，实际 id=${r.json?.message?.id}`);
  const crossCred = r.json.credential;
  const crossTag = r.json.message.payload.tag;
  r = await ack(VALIDATOR, crossCred);
  check(`validator 确认跨图层领到的 ${crossTag}`, r.status === 200);

  // 重复 / 乱序旧通知不能解除基于相同版本的暂挂
  r = await recovery('gate', 2);
  assertHttp('重复通知 v2 被接收', r, 200);
  check('重复 v2 不推进版本 advanced=false', r.json?.advanced === false && r.json?.currentVersion === 2);
  r = await claim(VALIDATOR, 'gate');
  check('重复同版本通知不能解除 base=2 的暂挂', r.status === 409 && r.json?.error?.code === 'LAYER_SUSPENDED');

  r = await recovery('gate', 1);
  assertHttp('乱序旧通知 v1 被接收（审计留存）', r, 200);
  check('乱序旧 v1 不回退版本 current 仍=2', r.json?.advanced === false && r.json?.currentVersion === 2);
  r = await claim(VALIDATOR, 'gate');
  check('乱序旧通知不能解除暂挂', r.status === 409 && r.json?.error?.code === 'LAYER_SUSPENDED');

  r = await recovery('gate', 3);
  assertHttp('更高版本 v3 到达', r, 200);
  check('v3 推进并报告新解除的暂挂（validator/gate/base=2）',
    r.json?.advanced === true
      && r.json?.lifted?.some((x) => x.subscriberId === 'validator' && x.baseVersion === 2),
    JSON.stringify(r.json?.lifted));

  r = await claim(VALIDATOR, 'gate');
  assertHttp('v3 到达后暂挂解除，validator 可重领交还的 G1', r, 200);
  check('重领的仍是 G1，领取快照版本=3', r.json?.message?.payload?.tag === 'G1' && r.json?.recoveryVersionAtClaim === 3);
  const vG1b = r.json.credential;
  r = await ack(VALIDATOR, vG1b);
  check('G1 经双方确认后删除释放容量 used=6', r.json?.released === true && r.json?.capacityUsed === 6,
    r.text.slice(0, 180));

  // ===== 阶段 4：基于更高版本的暂挂，旧通知/重复同版本均不能解除 =====
  section('阶段 4 · 基于更高版本的暂挂：旧通知与重复通知均不能解除');
  r = await claim(VALIDATOR, 'gate');
  assertHttp('validator 领取 gate G2（当前版本 v3）', r, 200);
  check('G2 且领取快照=3', r.json?.message?.payload?.tag === 'G2' && r.json?.recoveryVersionAtClaim === 3);
  const vG2 = r.json.credential;

  r = await returnSuspend(VALIDATOR, vG2);
  check('validator 对 G2 暂挂 base=3/cur=3 active', r.json?.suspension?.active === true && r.json?.suspension?.baseVersion === 3);

  r = await recovery('gate', 2);
  check('旧版本 v2（乱序）不推进', r.json?.advanced === false && r.json?.currentVersion === 3);
  r = await claim(VALIDATOR, 'gate');
  check('旧 v2 不能解除基于 v3 的暂挂', r.status === 409 && r.json?.error?.code === 'LAYER_SUSPENDED');

  r = await recovery('gate', 3);
  check('重复 v3（与基准相同）不推进', r.json?.advanced === false && r.json?.currentVersion === 3);
  r = await claim(VALIDATOR, 'gate');
  check('相同版本重复通知不能解除基于同版本的暂挂', r.status === 409 && r.json?.error?.code === 'LAYER_SUSPENDED');

  r = await recovery('gate', 4);
  check('更高版本 v4 推进并解除 base=3 暂挂',
    r.json?.advanced === true && r.json?.lifted?.some((x) => x.subscriberId === 'validator' && x.baseVersion === 3));
  r = await recovery('gate', 4);
  check('v4 重复到达仍为 advanced=false（幂等）', r.json?.advanced === false && r.json?.currentVersion === 4);

  r = await claim(VALIDATOR, 'gate');
  assertHttp('v4 后 validator 重领 G2', r, 200);
  check('重领 G2 快照=4', r.json?.message?.payload?.tag === 'G2' && r.json?.recoveryVersionAtClaim === 4);
  const vG2b = r.json.credential;
  r = await ack(VALIDATOR, vG2b);
  check('G2 经双方确认后释放容量 used=5（剩 R3/B1/B2/P1/O1）',
    r.json?.released === true && r.json?.capacityUsed === 5, r.text.slice(0, 180));

  // ===== 阶段 5：排空历史积压 + 干净批次验证“每个订阅独立消费全部变更且按层有序” =====
  section('阶段 5 · 排空积压 / 每个订阅独立消费全部变更 / 同层接收序');
  for (const sub of [PREVIEW, VALIDATOR]) {
    for (const layer of ['road', 'building', 'poi', 'overflow', 'gate']) {
      const seen = [];
      await drainLayer(sub, layer, seen);
      info(`${sub.id} 排空 ${layer}: 收到 layerSeq [${seen.join(',')}]`);
    }
  }
  r = await health();
  check('历史消息全部确认后容量归零', r.json?.capacity?.used === 0, `used=${r.json?.capacity?.used}`);

  const ORDER_BATCH = [
    { layer: 'orderA', tag: 'OA1' }, { layer: 'orderA', tag: 'OA2' }, { layer: 'orderA', tag: 'OA3' },
    { layer: 'orderB', tag: 'OB1' }, { layer: 'orderB', tag: 'OB2' },
  ];
  const orderResults = await Promise.all(ORDER_BATCH.map((b, i) => publish(PUBLISHERS[i % 2], b.layer, { tag: b.tag })));
  check('干净批次 5 条并发发布成功', orderResults.every((x) => x.status === 201));

  for (const sub of [PREVIEW, VALIDATOR]) {
    const seenA = [];
    const seenB = [];
    await drainLayer(sub, 'orderA', seenA);
    await drainLayer(sub, 'orderB', seenB);
    check(`${sub.id} 独立消费 orderA 全部 3 条且顺序为 [1,2,3]`, JSON.stringify(seenA) === '[1,2,3]', `实际 [${seenA}]`);
    check(`${sub.id} 独立消费 orderB 全部 2 条且顺序为 [1,2]`, JSON.stringify(seenB) === '[1,2]', `实际 [${seenB}]`);
  }
  r = await health();
  check('干净批次双方确认后容量再次归零（容量即时释放）', r.json?.capacity?.used === 0);

  // 快照中的状态行数 = 订阅数 × 出现过的图层数（游标行 O(订阅×图层)，不随积压增长）
  r = await snapshot();
  const layerCount = new Set(r.json?.states?.map((s) => s.layer)).size;
  check('管理快照可读取全部 (订阅,图层) 游标行', r.status === 200 && Array.isArray(r.json.states));
  check(`游标状态行数固定为 2 订阅 × ${layerCount} 图层 = ${2 * layerCount}（无逐条积压扫描/改写）`,
    r.json?.states?.length === 2 * layerCount, `实际 states=${r.json?.states?.length} layers=${layerCount}`);

  // ===== 阶段 6：SIGKILL 强制退出 + 重启，持久化与规则延续 =====
  section('阶段 6 · 强制进程退出(SIGKILL)并重启 · 已成功操作持久化');
  r = await publish(PUBLISHERS[0], 'persist', { tag: 'Q1' });
  assertHttp('重启前发布 Q1 成功', r, 201);
  const q1Id = r.json.message.id;
  r = await publish(PUBLISHERS[0], 'persist', { tag: 'Q2' });
  assertHttp('重启前发布 Q2 成功', r, 201);
  const q2Id = r.json.message.id;

  // 专用图层 ackdur：preview 在重启前成功确认 A0（validator 未确认），
  // 用于直接验证“重启前已返回成功的确认”在 SIGKILL 后继续生效。
  r = await publish(PUBLISHERS[0], 'ackdur', { tag: 'A0' });
  assertHttp('重启前发布 A0（ackdur）成功', r, 201);
  const a0Id = r.json.message.id;
  r = await claim(PREVIEW, 'ackdur');
  check('重启前 preview 领取 A0', r.json?.message?.id === a0Id);
  r = await ack(PREVIEW, r.json.credential);
  assertHttp('重启前 preview 成功确认 A0（该确认将经历 SIGKILL）', r, 200);

  r = await recovery('persist', 1);
  check('重启前恢复通知 persist v1 成功', r.json?.advanced === true);

  r = await claim(PREVIEW, 'persist');
  check('preview 领取 Q1（快照版本 1）', r.json?.message?.id === q1Id && r.json?.recoveryVersionAtClaim === 1);
  const pQ1 = r.json.credential;
  r = await returnSuspend(PREVIEW, pQ1);
  check('preview 交还 Q1 并暂挂（base=1 active）',
    r.json?.suspension?.active === true && r.json?.suspension?.baseVersion === 1);

  r = await claim(VALIDATOR, 'persist');
  check('validator 领取 Q1 并持有凭据（将跨重启使用）', r.json?.message?.id === q1Id);
  const vQ1 = r.json.credential;
  const vQ1ExpiresAt = r.json.expiresAt;

  r = await snapshot();
  const beforeStates = r.json?.states?.filter((s) => s.layer === 'persist');
  check('重启前快照：容量 used=3（Q1/Q2/A0）', r.json?.capacity?.used === 3, `used=${r.json?.capacity?.used}`);
  check('重启前快照：preview/persist 暂挂 base=1 suspended=true',
    beforeStates?.some((s) => s.subscriberId === 'preview' && s.suspendBaseVersion === 1 && s.suspended === true),
    JSON.stringify(beforeStates));
  check('重启前快照：恢复版本 persist=1 已落库',
    r.json?.recovery?.some((x) => x.layer === 'persist' && x.version === 1));
  info(`validator Q1 凭据有效期至 ${new Date(vQ1ExpiresAt).toISOString()}（TTL ${TTL_MS}ms）`);

  // —— 强制杀死（模拟进程崩溃 / kill -9）——
  info('发送 SIGKILL 强制结束服务进程 ...');
  await killServer(server, 'SIGKILL');
  currentServer = null;
  await sleep(500);

  info('以同一 SQLite 数据文件重启服务 ...');
  server = await startServer();
  BASE = `http://127.0.0.1:${server.port}`;

  r = await health();
  check('重启后服务健康且容量计数保持 used=3（发布持久化）', r.status === 200 && r.json?.capacity?.used === 3,
    `实际 used=${r.json?.capacity?.used}`);

  r = await snapshot();
  check('重启后恢复通知 persist v1 仍生效', r.json?.recovery?.some((x) => x.layer === 'persist' && x.version === 1));
  const afterStates = r.json?.states?.filter((s) => s.layer === 'persist');
  check('重启后 preview 的暂挂状态仍在（base=1 suspended）',
    afterStates?.some((s) => s.subscriberId === 'preview' && s.suspendBaseVersion === 1 && s.suspended === true),
    JSON.stringify(afterStates));
  const ackDurStates = r.json?.states?.filter((s) => s.layer === 'ackdur');
  check('重启前 preview 对 A0 的确认已持久：preview/ackdur 游标已越过 A0（headMessageId=null）',
    ackDurStates?.some((s) => s.subscriberId === 'preview' && s.headMessageId === null),
    JSON.stringify(ackDurStates));
  check('重启后 validator/ackdur 队首仍是未确认的 A0（未确认消息按原规则保留）',
    ackDurStates?.some((s) => s.subscriberId === 'validator' && s.headMessageId === a0Id),
    JSON.stringify(ackDurStates));

  r = await claim(PREVIEW, 'persist');
  assertHttp('重启后暂挂规则继续执行（preview 领取仍被拒）', r, 409, 'LAYER_SUSPENDED');

  // 重启前签发、尚在有效期内的凭据重启后仍可确认（凭据持久化）
  if (Date.now() < vQ1ExpiresAt) {
    r = await ack(VALIDATOR, vQ1);
    assertHttp('跨重启的有效凭据仍可确认 Q1（确认持久化）', r, 200);
    check('validator 确认 Q1 后 Q1 尚未全订阅确认（preview 未确认）released=false',
      r.json?.released === false && r.json?.messageId === q1Id, r.text.slice(0, 180));
  } else {
    check('跨重启凭据仍在有效期内（时间预算充足）', false, '重启耗时超过 TTL');
  }

  r = await recovery('persist', 2);
  check('重启后上报更高版本 v2 成功并解除旧暂挂',
    r.json?.advanced === true && r.json?.lifted?.some((x) => x.subscriberId === 'preview' && x.baseVersion === 1));

  r = await claim(PREVIEW, 'persist');
  assertHttp('v2 后 preview 可立即重领交还的 Q1', r, 200);
  check('重领的仍是 Q1（id 不变）且快照版本=2', r.json?.message?.id === q1Id && r.json?.recoveryVersionAtClaim === 2);
  const pQ1b = r.json.credential;
  r = await ack(PREVIEW, pQ1b);
  check('preview 确认 Q1 时与 validator 的跨重启确认汇合 → Q1 释放 released=true used=2（Q2/A0 在）',
    r.json?.released === true && r.json?.capacityUsed === 2, r.text.slice(0, 180));

  r = await claim(VALIDATOR, 'persist');
  assertHttp('validator 重启后游标延续：领到 Q2（而非重新领 Q1）', r, 200);
  check('validator 领到 Q2 id 匹配', r.json?.message?.id === q2Id);
  const vQ2 = r.json.credential;
  r = await claim(PREVIEW, 'persist');
  assertHttp('preview 游标延续：领到 Q2', r, 200);
  check('preview 领到 Q2 id 匹配', r.json?.message?.id === q2Id);
  const pQ2 = r.json.credential;

  r = await ack(VALIDATOR, vQ2);
  check('validator 确认 Q2（released=false，等 preview）', r.json?.released === false);
  r = await ack(PREVIEW, pQ2);
  check('preview 确认 Q2 → Q2 释放，仅剩重启前遗留的 A0（used=1）',
    r.json?.released === true && r.json?.capacityUsed === 1, r.text.slice(0, 180));

  // validator 消费重启前遗留、尚未确认的 A0（preview 早在重启前已确认）
  const ackDurSeen = [];
  await drainLayer(VALIDATOR, 'ackdur', ackDurSeen);
  check('重启后 validator 按规则领取并确认 A0，ackdur 序列为 [1]',
    JSON.stringify(ackDurSeen) === '[1]', `实际 [${ackDurSeen}]`);

  r = await health();
  check('重启恢复场景结束后容量 0', r.json?.capacity?.used === 0);

  // ===== 阶段 7：64 位无符号大恢复版本（相邻大版本 / 最大版本 / 非法值 / 重启延续） =====
  // 大版本（> 2^53-1）在 JS Number 中会被舍入：历史上相邻大版本被当成同一个，
  // 导致「当前版本 > 暂挂基准」永不成立、校验订阅卡在暂挂。本阶段逐字发送
  // 大版本 JSON 整数，验证全链路精确处理。
  section('阶段 7 · 64 位无符号恢复版本：相邻大版本推进 / 最大版本 / 非法值拒绝');
  const V0 = '9007199254740992'; // 2^53：Number 无法精确表示 +1 的起点
  const V1 = '9007199254740993'; // 2^53 + 1（与 V0 相邻，旧实现会舍入成同一个）
  const V2 = '9007199254740994';
  const V3 = '9007199254740995';
  const U64_MAX = '18446744073709551615'; // 2^64 - 1
  const U64_MAX_MINUS_1 = '18446744073709551614';
  const U64_OVERFLOW = '18446744073709551616'; // 2^64：越界

  // —— 7a 相邻大版本能推进水位并解挂；指定图层与跨图层领取判断一致 ——
  r = await recoveryRaw('bigadj', V0);
  assertHttp('上报大版本 V0=2^53 成功', r, 200);
  check('大版本在响应中以精确十进制字符串返回',
    r.json?.currentVersion === V0 && r.json?.receivedVersion === V0
      && typeof r.json?.currentVersion === 'string',
    JSON.stringify(r.json));
  check('大版本推进标记 advanced=true', r.json?.advanced === true);

  r = await publish(PUBLISHERS[0], 'bigadj', { tag: 'BIG1' });
  assertHttp('发布 BIG1（bigadj）', r, 201);

  r = await claim(VALIDATOR, 'bigadj');
  assertHttp('validator 领取 BIG1', r, 200);
  check('领取快照为大版本字符串 V0', r.json?.recoveryVersionAtClaim === V0, r.text.slice(0, 200));
  const vBIG1 = r.json.credential;

  r = await returnSuspend(VALIDATOR, vBIG1);
  assertHttp('validator 交还 BIG1 并暂挂（基准 V0）', r, 200);
  check('暂挂基准/当前版本均为大版本字符串，resumeVersion=V0+1 精确 +1',
    r.json?.suspension?.baseVersion === V0 && r.json?.suspension?.currentVersion === V0
      && r.json?.suspension?.active === true && r.json?.suspension?.resumeVersion === V1,
    JSON.stringify(r.json?.suspension));

  r = await claim(VALIDATOR, 'bigadj');
  assertHttp('指定图层领取被暂挂拒绝', r, 409, 'LAYER_SUSPENDED');
  check('暂挂报错中的大版本也是精确字符串（base/current/resume）',
    r.json?.error?.details?.suspendBaseVersion === V0 && r.json?.error?.details?.currentVersion === V0
      && r.json?.error?.details?.resumeVersion === V1,
    JSON.stringify(r.json?.error?.details));

  r = await claim(VALIDATOR, undefined);
  check('跨图层领取对同一暂挂判断一致（跳过 bigadj，无可领消息）',
    r.status === 200 && r.json?.claimed === false && r.json?.reason === 'NO_CLAIMABLE',
    r.text.slice(0, 200));

  r = await recoveryRaw('bigadj', V1);
  assertHttp('上报相邻大版本 V1=V0+1', r, 200);
  check('相邻大版本被区分为两个版本：V1 推进水位（旧实现的缺陷点）',
    r.json?.advanced === true && r.json?.currentVersion === V1, JSON.stringify(r.json));
  check('V1 解除基于 V0 的暂挂（lifted 报告 validator）',
    r.json?.lifted?.some((x) => x.subscriberId === 'validator' && x.baseVersion === V0),
    JSON.stringify(r.json?.lifted));

  r = await claim(VALIDATOR, 'bigadj');
  assertHttp('解挂后 validator 重领 BIG1', r, 200);
  check('重领快照版本=V1', r.json?.message?.payload?.tag === 'BIG1' && r.json?.recoveryVersionAtClaim === V1);
  r = await ack(VALIDATOR, r.json.credential);
  check('validator 确认 BIG1', r.status === 200 && r.json?.released === false);
  r = await claim(PREVIEW, 'bigadj');
  check('preview 领取 BIG1（快照 V1）', r.json?.message?.payload?.tag === 'BIG1' && r.json?.recoveryVersionAtClaim === V1);
  r = await ack(PREVIEW, r.json.credential);
  check('BIG1 双方确认后释放容量', r.json?.released === true && r.json?.capacityUsed === 0, r.text.slice(0, 160));

  // —— 7b 大版本下重复与乱序旧通知仍不能解挂 ——
  r = await recoveryRaw('bigadj', V2);
  check('上报 V2 推进', r.json?.advanced === true && r.json?.currentVersion === V2);
  r = await publish(PUBLISHERS[1], 'bigadj', { tag: 'BIG2' });
  r = await claim(VALIDATOR, 'bigadj');
  check('validator 领取 BIG2（快照 V2）', r.json?.recoveryVersionAtClaim === V2);
  const vBIG2 = r.json.credential;
  r = await returnSuspend(VALIDATOR, vBIG2);
  check('暂挂 BIG2 基准=V2 生效', r.json?.suspension?.active === true && r.json?.suspension?.baseVersion === V2);

  r = await recoveryRaw('bigadj', V1);
  check('乱序旧大版本 V1 不推进', r.json?.advanced === false && r.json?.currentVersion === V2);
  r = await claim(VALIDATOR, 'bigadj');
  check('乱序旧大版本不能解挂', r.status === 409 && r.json?.error?.code === 'LAYER_SUSPENDED');

  r = await recoveryRaw('bigadj', V2);
  check('重复同版本 V2 不推进', r.json?.advanced === false && r.json?.currentVersion === V2);
  r = await claim(VALIDATOR, 'bigadj');
  check('重复同版本通知不能解挂', r.status === 409 && r.json?.error?.code === 'LAYER_SUSPENDED');

  r = await recoveryRaw('bigadj', V3);
  check('更高版本 V3 推进并解挂',
    r.json?.advanced === true && r.json?.lifted?.some((x) => x.subscriberId === 'validator' && x.baseVersion === V2),
    JSON.stringify(r.json));
  r = await claim(VALIDATOR, 'bigadj');
  check('解挂后重领 BIG2', r.json?.message?.payload?.tag === 'BIG2' && r.json?.recoveryVersionAtClaim === V3);
  r = await ack(VALIDATOR, r.json.credential);
  r = await claim(PREVIEW, 'bigadj');
  r = await ack(PREVIEW, r.json.credential);
  check('BIG2 双方确认后释放容量', r.json?.released === true && r.json?.capacityUsed === 0);

  // —— 7c 最大版本（2^64-1）可上报、参与暂挂判断，基准到顶时明确无更高版本 ——
  r = await recoveryRaw('bigmax', U64_MAX);
  assertHttp('上报最大版本 2^64-1 成功', r, 200);
  check('最大版本精确落库并返回', r.json?.advanced === true && r.json?.currentVersion === U64_MAX);
  r = await recoveryRaw('bigmax', U64_MAX);
  check('最大版本重复上报幂等（advanced=false，不回退）',
    r.json?.advanced === false && r.json?.currentVersion === U64_MAX);

  r = await publish(PUBLISHERS[0], 'bigmax', { tag: 'BIGM' });
  r = await claim(VALIDATOR, 'bigmax');
  check('validator 领取 BIGM（快照为最大版本字符串）', r.json?.recoveryVersionAtClaim === U64_MAX);
  const vBIGM = r.json.credential;
  r = await returnSuspend(VALIDATOR, vBIGM);
  check('基准=最大版本时暂挂生效且 resumeVersion=null（不存在更高版本）',
    r.json?.suspension?.active === true && r.json?.suspension?.baseVersion === U64_MAX
      && r.json?.suspension?.resumeVersion === null,
    JSON.stringify(r.json?.suspension));
  r = await claim(VALIDATOR, 'bigmax');
  check('基准到顶的暂挂在报错中同样明确 resumeVersion=null',
    r.status === 409 && r.json?.error?.code === 'LAYER_SUSPENDED'
      && r.json?.error?.details?.resumeVersion === null
      && r.json?.error?.details?.suspendBaseVersion === U64_MAX,
    JSON.stringify(r.json?.error?.details));
  r = await claim(PREVIEW, 'bigmax');
  check('隔离性：preview 不受 validator 最大版本暂挂影响，领到 BIGM', r.json?.message?.payload?.tag === 'BIGM');
  r = await ack(PREVIEW, r.json.credential);
  check('preview 确认 BIGM（validator 的暂挂不可解除，消息留存）', r.status === 200 && r.json?.released === false);

  // —— 7d 非法 / 越界版本：一律 400 且不改图层状态 ——
  const invalidVersions = [
    ['0', '零'], ['-1', '负数'], ['1.5', '小数'], ['"5"', '字符串'],
    ['true', '布尔值'], ['null', 'null'], ['{}', '对象'],
    [U64_OVERFLOW, '2^64 越界'], ['9007199254740993.5', '大数带小数'],
  ];
  for (const [raw, label] of invalidVersions) {
    r = await api('POST', '/v1/layers/bigerr/recovery', { admin: true, rawBody: `{"version":${raw}}` });
    check(`非法版本（${label}）报 400 INVALID_REQUEST`, r.status === 400 && r.json?.error?.code === 'INVALID_REQUEST',
      `实际 ${r.status}/${r.json?.error?.code}`);
  }
  r = await recovery('bigerr', 3);
  check('非法上报未改变图层状态：首个合法版本 v3 仍为 advanced=true current=3',
    r.json?.advanced === true && r.json?.currentVersion === 3, JSON.stringify(r.json));
  check('安全版本仍以 JSON 数字返回（非字符串）',
    typeof r.json?.currentVersion === 'number' && typeof r.json?.receivedVersion === 'number');

  r = await api('POST', '/v1/layers/bigadj/recovery', { admin: true, rawBody: `{"version":${U64_OVERFLOW}}` });
  check('已有图层上的越界值同样 400', r.status === 400 && r.json?.error?.code === 'INVALID_REQUEST');
  r = await recoveryRaw('bigadj', V3);
  check('越界上报未改变已有图层水位（重复 V3 仍 advanced=false）',
    r.json?.advanced === false && r.json?.currentVersion === V3);

  // —— 7e SIGKILL 重启后：交还仍按凭据中保存的领取时版本判断能否立即再领 ——
  r = await recoveryRaw('bigrestart', U64_MAX_MINUS_1);
  check('bigrestart 上报 MAX-1', r.json?.advanced === true && r.json?.currentVersion === U64_MAX_MINUS_1);
  r = await publish(PUBLISHERS[0], 'bigrestart', { tag: 'BIGR' });
  r = await claim(VALIDATOR, 'bigrestart');
  check('validator 领取 BIGR（快照 MAX-1，凭据将跨重启）', r.json?.recoveryVersionAtClaim === U64_MAX_MINUS_1);
  const vBIGR = r.json.credential;
  const vBIGRExp = r.json.expiresAt;

  info('发送 SIGKILL 强制结束服务进程（大版本场景）...');
  await killServer(server, 'SIGKILL');
  currentServer = null;
  await sleep(500);
  info('以同一 SQLite 数据文件重启服务 ...');
  server = await startServer();
  BASE = `http://127.0.0.1:${server.port}`;

  r = await snapshot();
  check('重启后大版本水位精确保持（bigadj=…995 / bigmax / bigrestart=MAX-1 均为字符串）',
    r.json?.recovery?.some((x) => x.layer === 'bigadj' && x.version === V3)
      && r.json?.recovery?.some((x) => x.layer === 'bigmax' && x.version === U64_MAX)
      && r.json?.recovery?.some((x) => x.layer === 'bigrestart' && x.version === U64_MAX_MINUS_1),
    JSON.stringify(r.json?.recovery));

  r = await recoveryRaw('bigrestart', U64_MAX);
  check('重启后上报相邻大版本 MAX（MAX-1 → MAX）推进成功',
    r.json?.advanced === true && r.json?.currentVersion === U64_MAX);

  if (Date.now() < vBIGRExp) {
    r = await returnSuspend(VALIDATOR, vBIGR);
    assertHttp('重启后交还跨重启签发的凭据', r, 200);
    check('交还按凭据保存的领取时版本（MAX-1）判断：已有更高版本 → 可立即再领',
      r.json?.suspension?.baseVersion === U64_MAX_MINUS_1
        && r.json?.suspension?.currentVersion === U64_MAX
        && r.json?.suspension?.active === false
        && r.json?.suspension?.immediatelyReclaimable === true,
      JSON.stringify(r.json?.suspension));
  } else {
    check('跨重启凭据仍在有效期内（时间预算充足）', false, '重启耗时超过 TTL');
  }
  r = await claim(VALIDATOR, 'bigrestart');
  check('validator 立即重领 BIGR（快照 MAX）', r.json?.message?.payload?.tag === 'BIGR' && r.json?.recoveryVersionAtClaim === U64_MAX);
  r = await ack(VALIDATOR, r.json.credential);
  check('validator 确认 BIGR', r.status === 200);
  r = await claim(PREVIEW, 'bigrestart');
  check('preview 领取 BIGR（快照 MAX）', r.json?.recoveryVersionAtClaim === U64_MAX);
  const pBIGR = r.json.credential;
  r = await returnSuspend(PREVIEW, pBIGR);
  check('preview 在最大版本上暂挂：resumeVersion=null（重启后语义不变）',
    r.json?.suspension?.active === true && r.json?.suspension?.resumeVersion === null);

  r = await health();
  check('阶段 7 结束容量为 2（BIGM/BIGR 各有一订阅在最大版本上暂挂，消息按规则留存）',
    r.json?.capacity?.used === 2, `used=${r.json?.capacity?.used}`);

  // ===== 阶段 8：旧版（v1）数据库迁移 —— 安全数据直接续用 / 可疑版本拒绝升级 =====
  section('阶段 8 · 旧库（schema v1）迁移：安全版本续用 / 可能已舍入版本拒绝升级');
  await killServer(server, 'SIGTERM');
  currentServer = null;

  const V1_DDL = `
    CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT, layer TEXT NOT NULL, layer_seq INTEGER NOT NULL, payload TEXT NOT NULL, publisher_id TEXT NOT NULL, created_at INTEGER NOT NULL, UNIQUE (layer, layer_seq));
    CREATE INDEX idx_messages_layer_id ON messages (layer, id);
    CREATE TABLE layer_recovery (layer TEXT PRIMARY KEY, version INTEGER NOT NULL CHECK (version >= 1), updated_at INTEGER NOT NULL);
    CREATE TABLE recovery_events (id INTEGER PRIMARY KEY AUTOINCREMENT, layer TEXT NOT NULL, version INTEGER NOT NULL, received_at INTEGER NOT NULL, advanced INTEGER NOT NULL, current_version INTEGER NOT NULL);
    CREATE INDEX idx_recovery_events_layer_id ON recovery_events (layer, id);
    CREATE TABLE deliveries (message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE, subscriber_id TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('pending','leased','acked')), credential_id INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (message_id, subscriber_id));
    CREATE INDEX idx_deliveries_sub_status ON deliveries (subscriber_id, status);
    CREATE TABLE credentials (id INTEGER PRIMARY KEY AUTOINCREMENT, token_hash TEXT NOT NULL UNIQUE, message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE, subscriber_id TEXT NOT NULL, layer TEXT NOT NULL, claim_recovery_version INTEGER NOT NULL DEFAULT 0, issued_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, status TEXT NOT NULL CHECK (status IN ('active','acked','returned','expired','replaced')), closed_at INTEGER);
    CREATE INDEX idx_credentials_active ON credentials (subscriber_id, layer, status, expires_at);
    CREATE INDEX idx_credentials_message ON credentials (message_id);
    CREATE TABLE sub_layer_state (subscriber_id TEXT NOT NULL, layer TEXT NOT NULL, head_message_id INTEGER REFERENCES messages(id) ON DELETE SET NULL, suspend_base_version INTEGER, updated_at INTEGER NOT NULL, PRIMARY KEY (subscriber_id, layer));
    CREATE INDEX idx_sls_sub_head ON sub_layer_state (subscriber_id, head_message_id);
    INSERT INTO schema_meta VALUES ('schema_version','1');
  `;
  const writeLegacyConfig = (name) => {
    const p = join(RUN_DIR, `${name}.config.json`);
    writeFileSync(
      p,
      JSON.stringify({
        host: '127.0.0.1',
        port: 0,
        dataFile: join(RUN_DIR, `${name}.db`),
        credentialTtlMs: TTL_MS,
        capacity: CAPACITY,
        sweepIntervalMs: 1000,
        adminToken: ADMIN_TOKEN,
        publishers: PUBLISHERS,
        subscribers: [PREVIEW, VALIDATOR],
      }),
      'utf8',
    );
    return p;
  };

  // —— 8a 安全的旧库：未确认消息、在途凭据、安全版本全部直接续用 ——
  const LEGACY_SAFE = join(RUN_DIR, 'legacy-safe.db');
  {
    const db = new Database(LEGACY_SAFE);
    db.pragma('journal_mode = WAL');
    db.exec(V1_DDL);
    const now = Date.now();
    const insMsg = db.prepare('INSERT INTO messages (layer, layer_seq, payload, publisher_id, created_at) VALUES (?,?,?,?,?)');
    insMsg.run('legacy', 1, '{"tag":"L1"}', 'legacy-pub', now);
    insMsg.run('legacy', 2, '{"tag":"L2"}', 'legacy-pub', now);
    db.prepare('INSERT INTO layer_recovery VALUES (?,?,?)').run('legacy', 2, now);
    db.prepare('INSERT INTO recovery_events (layer, version, received_at, advanced, current_version) VALUES (?,?,?,?,?)').run('legacy', 1, now, 1, 1);
    db.prepare('INSERT INTO recovery_events (layer, version, received_at, advanced, current_version) VALUES (?,?,?,?,?)').run('legacy', 2, now, 1, 2);
    const insDel = db.prepare('INSERT INTO deliveries (message_id, subscriber_id, status, created_at, updated_at) VALUES (?,?,?,?,?)');
    for (const mid of [1, 2]) for (const sub of [PREVIEW, VALIDATOR]) insDel.run(mid, sub.id, 'pending', now, now);
    db.prepare('INSERT INTO sub_layer_state VALUES (?,?,?,?,?)').run(PREVIEW.id, 'legacy', 1, null, now);
    db.prepare('INSERT INTO sub_layer_state VALUES (?,?,?,?,?)').run(VALIDATOR.id, 'legacy', 1, 2, now);
    // 在途凭据：validator 持有消息 L1 的有效租约（领取时版本快照 2）
    const inflightHash = createHash('sha256').update('legacy-inflight-token').digest('hex');
    db.prepare('INSERT INTO credentials (token_hash, message_id, subscriber_id, layer, claim_recovery_version, issued_at, expires_at, status) VALUES (?,?,?,?,?,?,?,?)')
      .run(inflightHash, 1, VALIDATOR.id, 'legacy', 2, now, now + 3600_000, 'active');
    db.prepare(`UPDATE deliveries SET status = 'leased', credential_id = 1, updated_at = ? WHERE message_id = 1 AND subscriber_id = ?`).run(now, VALIDATOR.id);
    db.close();
  }

  const legacyConfig = writeLegacyConfig('legacy-safe');
  server = await startServer(legacyConfig, join(RUN_DIR, 'legacy-safe.log'));
  BASE = `http://127.0.0.1:${server.port}`;
  info('旧库（v1，含安全版本/未确认消息/在途凭据）启动成功，已自动迁移');

  r = await health();
  check('旧库未确认消息直接续用：容量 used=2', r.json?.capacity?.used === 2, `used=${r.json?.capacity?.used}`);
  r = await snapshot();
  check('旧库安全版本 2 原样续用（JSON 数字）',
    r.json?.recovery?.some((x) => x.layer === 'legacy' && x.version === 2), JSON.stringify(r.json?.recovery));
  check('旧库暂挂状态续用：validator/legacy base=2 suspended=true',
    r.json?.states?.some((s) => s.subscriberId === 'validator' && s.layer === 'legacy' && s.suspendBaseVersion === 2 && s.suspended === true),
    JSON.stringify(r.json?.states?.filter((s) => s.layer === 'legacy')));

  r = await claim(VALIDATOR, 'legacy');
  assertHttp('迁移后暂挂判断继续生效（validator 领取被拒）', r, 409, 'LAYER_SUSPENDED');
  r = await recovery('legacy', 3);
  check('安全版本区间比较正确：v3 解除旧库遗留暂挂（lifted base=2 为数字）',
    r.json?.advanced === true && r.json?.lifted?.some((x) => x.subscriberId === 'validator' && x.baseVersion === 2),
    JSON.stringify(r.json?.lifted));

  r = await claim(VALIDATOR, 'legacy');
  assertHttp('解挂后领取撞上旧库遗留的在途凭据（OUTSTANDING）', r, 409, 'OUTSTANDING_CREDENTIAL');
  r = await ack(VALIDATOR, 'legacy-inflight-token');
  assertHttp('旧库在途凭据直接续用：确认 L1 成功', r, 200);
  check('确认的是旧库消息 L1', r.json?.messageId === 1 && r.json?.layer === 'legacy');

  r = await claim(VALIDATOR, 'legacy');
  check('validator 游标推进到 L2', r.json?.message?.payload?.tag === 'L2' && r.json?.recoveryVersionAtClaim === 3);
  r = await ack(VALIDATOR, r.json.credential);
  check('validator 确认 L2', r.status === 200);
  r = await claim(PREVIEW, 'legacy');
  check('preview 领取旧库消息 L1', r.json?.message?.payload?.tag === 'L1');
  r = await ack(PREVIEW, r.json.credential);
  r = await claim(PREVIEW, 'legacy');
  r = await ack(PREVIEW, r.json.credential);
  check('旧库消息全部确认后释放容量 used=0', r.json?.released === true && r.json?.capacityUsed === 0, r.text.slice(0, 160));
  await killServer(server, 'SIGTERM');
  currentServer = null;

  // —— 8b 含可能已舍入版本的旧库：明确拒绝升级且不改库 ——
  const UNSAFE_BIG = 9007199254740992; // 2^53：超出安全整数，写入时可能已被舍入
  const unsafeCases = [
    ['layer_recovery', (db, now) => db.prepare('INSERT INTO layer_recovery VALUES (?,?,?)').run('risky', UNSAFE_BIG, now)],
    ['sub_layer_state', (db, now) => db.prepare('INSERT INTO sub_layer_state VALUES (?,?,?,?,?)').run(VALIDATOR.id, 'risky', null, UNSAFE_BIG, now)],
    ['credentials', (db, now) => {
      db.prepare('INSERT INTO messages (layer, layer_seq, payload, publisher_id, created_at) VALUES (?,?,?,?,?)').run('risky', 1, '{}', 'legacy-pub', now);
      db.prepare('INSERT INTO credentials (token_hash, message_id, subscriber_id, layer, claim_recovery_version, issued_at, expires_at, status) VALUES (?,?,?,?,?,?,?,?)')
        .run('ab'.repeat(32), 1, VALIDATOR.id, 'risky', UNSAFE_BIG, now, now + 3600_000, 'active');
    }],
  ];
  for (const [table, seed] of unsafeCases) {
    const name = `legacy-unsafe-${table}`;
    const dbPath = join(RUN_DIR, `${name}.db`);
    const db = new Database(dbPath);
    db.pragma('journal_mode = WAL');
    db.exec(V1_DDL);
    seed(db, Date.now());
    db.close();

    const cfg = writeLegacyConfig(name);
    const logPath = join(RUN_DIR, `${name}.log`);
    const outcome = await startServerExpectExit(cfg, logPath);
    check(`旧库 ${table} 含可疑大版本 → 服务拒绝启动（退出码非 0）`,
      outcome.code !== 0 && outcome.code !== null, `code=${outcome.code} signal=${outcome.signal}`);
    check(`拒绝原因明确（${table}：可能已舍入、拒绝自动升级）`,
      outcome.output.includes('拒绝自动升级') && outcome.output.includes(table),
      outcome.output.split('\n').filter((l) => l.includes('拒绝')).join(' | ').slice(0, 200));
    const raw = new Database(dbPath, { readonly: true });
    const v = raw.prepare("SELECT value FROM schema_meta WHERE key='schema_version'").get()?.value;
    raw.close();
    check('拒绝升级后数据库保持 v1 原样未被修改', v === '1', `schema_version=${v}`);
  }

  // ===== 汇总 =====

  const elapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
  console.log('');
  console.log('========================================================================');
  console.log(`  验证结果：通过 ${passCount} 项，失败 ${failCount} 项，耗时 ${elapsed}s（上限 80s）`);
  console.log('========================================================================');
  if (failCount > 0) {
    console.log('\n失败项：');
    for (const f of failures) console.log(`  - ${f}`);
    console.log(`\n服务日志末尾（完整日志：${SERVER_LOG}）：\n`);
    console.log(tailServerLog(50));
    process.exit(1);
  }
  console.log('');
  console.log('  🎉 全部语义验证通过：');
  console.log('   · 固定订阅名单 + 多发布端并发 + 容量满拒绝/确认即释放');
  console.log('   · 每订阅独立消费全部变更，同图层严格按服务接收序、确认后才领下一条');
  console.log('   · 凭据有效期与到期重投，确认/交还只接受当前有效凭据');
  console.log('   · 交还即按领取时版本暂挂（仅本订阅×本图层），高版本即时/随后解除');
  console.log('   · 重复/乱序旧通知不能解除相同或更高版本基准的暂挂');
  console.log('   · 恢复版本按 64 位无符号整数精确处理：相邻大版本可推进解挂、最大版本可上报、');
  console.log('     基准到顶时 resumeVersion=null、非法/越界值 400 且不改状态、大版本以精确字符串返回');
  console.log('   · 指定图层与跨图层领取的暂挂判断一致，暂挂/恢复/查找均无积压逐条扫描或改写');
  console.log('   · SIGKILL 重启后发布/确认/暂挂/恢复（含大版本）全部持久生效，未确认消息按原规则处理');
  console.log('   · 旧库（v1）安全版本/未确认消息/在途凭据直接续用；可能已舍入的历史版本明确拒绝升级');
  console.log('');
  console.log(`  验证产物保留在: ${RUN_DIR}（verify.config.json / verify.db / server.log）`);
  console.log('  启动正式服务: npm start （配置 config/service.config.json，端口 18080）');
  process.exit(0);
}

main().catch(async (err) => {
  console.error('\n💥 验证脚本异常中断：', err);
  if (currentServer) await killServer(currentServer, 'SIGKILL');
  console.log(`\n服务日志末尾（${SERVER_LOG}）：\n`);
  console.log(tailServerLog(60));
  process.exit(1);
});
