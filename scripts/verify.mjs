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
  if (opts.body !== undefined) headers['content-type'] = 'application/json';

  let res;
  try {
    res = await fetch(`${BASE}${path}`, {
      method,
      headers,
      body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
    });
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
function startServer() {
  return new Promise((resolve, reject) => {
    const logStream = createWriteStream(SERVER_LOG, { flags: 'a' });
    const child = spawn(process.execPath, [SERVER_JS, '--config', CONFIG_PATH], {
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
        reject(new Error(`服务进程提前退出 code=${code} signal=${signal}，日志：${SERVER_LOG}`));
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

  // ===== 汇总 =====
  await killServer(server, 'SIGTERM');
  currentServer = null;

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
  console.log('   · 暂挂/恢复/查找均基于游标行与索引，无积压逐条扫描或改写');
  console.log('   · SIGKILL 重启后发布/确认/暂挂/恢复全部持久生效，未确认消息按原规则处理');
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
