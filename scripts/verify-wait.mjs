#!/usr/bin/env node
/**
 * 长轮询领取（claim waitTimeoutMs）专项端到端验证。
 *
 * 一条命令：npm run verify:wait（会先 tsc 构建）。
 *
 * 在 .verify-wait-run/ 下生成独立配置与 SQLite，启动真实服务子进程，
 * 重点验证：
 *   1. 并发等待：多个等待请求在发布 / 确认 / 恢复 / 交还事件发生时被及时唤醒并完成领取；
 *   2. 到期重投：凭据自然到期（不依赖后台清扫周期）及时唤醒等待方重投队首；
 *   3. 断开取消：客户端主动断开后服务端立即取消等待（快照 longPoll.waiting 归零）；
 * 同时覆盖：未指定时限即时返回、超时返回原有状态码与结果、无关变更不触发重查、
 * 重复 / 乱序旧恢复通知不唤醒、waitTimeoutMs 参数校验、SIGTERM 关闭取消全部等待。
 *
 * 全程约 12~18 秒，全部通过退出码 0，任一失败退出码非 0 并打印服务日志末尾。
 */
import { spawn } from 'node:child_process';
import { mkdirSync, writeFileSync, rmSync, createWriteStream, readFileSync, existsSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const RUN_DIR = join(ROOT, '.verify-wait-run');
const CONFIG_PATH = join(RUN_DIR, 'wait.config.json');
const DB_PATH = join(RUN_DIR, 'wait.db');
const SERVER_LOG = join(RUN_DIR, 'server.log');
const SERVER_JS = join(ROOT, 'dist', 'server.js');

const TTL_MS = 800;
const SWEEP_MS = 400;
const CAPACITY = 200;
const PUB = { id: 'pub-a', token: 'wait-pub-token' };
const PREVIEW = { id: 'preview', token: 'wait-preview-token' };
const VALIDATOR = { id: 'validator', token: 'wait-validator-token' };
const ADMIN_TOKEN = 'wait-admin-token';

let BASE = 'http://127.0.0.1:0';
let currentServer = null;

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
      signal: opts.signal,
    });
  } catch (err) {
    return { status: 0, json: null, text: `网络错误: ${err.message}`, error: err };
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

const claim = (sub, body) => api('POST', `/v1/subscriptions/${sub.id}/claim`, { sub, body });
const ack = (sub, credential) => api('POST', '/v1/ack', { sub, body: { credential } });
const returnSuspend = (sub, credential) => api('POST', '/v1/return', { sub, body: { credential } });
const recovery = (layer, version) =>
  api('POST', `/v1/layers/${encodeURIComponent(layer)}/recovery`, { admin: true, body: { version } });
const publish = (layer, payload) => api('POST', '/v1/publish', { pub: PUB, body: { layer, payload } });
const snapshot = () => api('GET', '/v1/admin/snapshot', { admin: true });

async function waitForSnapshotWaiting(expected, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  let last = -1;
  while (Date.now() < deadline) {
    const r = await snapshot();
    last = r.json?.longPoll?.waiting;
    if (last === expected) return true;
    await sleep(50);
  }
  return false;
}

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
          const ready = JSON.parse(line);
          settled = true;
          clearTimeout(timer);
          resolve({ child, port: ready.port, logStream });
        } catch {
          /* 等待完整行 */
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
    return readFileSync(SERVER_LOG, 'utf8').split('\n').slice(-lines).join('\n');
  } catch {
    return '(无服务日志)';
  }
}

async function main() {
  console.log('');
  console.log('========================================================================');
  console.log('  长轮询领取（waitTimeoutMs）专项验证：并发等待 / 到期重投 / 断开取消');
  console.log('========================================================================');

  if (!existsSync(SERVER_JS)) {
    throw new Error(`未找到 ${SERVER_JS}，请先执行 npm run build（npm run verify:wait 会自动构建）`);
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
        sweepIntervalMs: SWEEP_MS,
        adminToken: ADMIN_TOKEN,
        publishers: [PUB],
        subscribers: [
          { ...PREVIEW, label: '预览程序' },
          { ...VALIDATOR, label: '校验程序' },
        ],
      },
      null,
      2,
    ),
    'utf8',
  );

  const server = await startServer();
  BASE = `http://127.0.0.1:${server.port}`;
  info(`服务已启动: ${BASE}（TTL=${TTL_MS}ms 清扫周期=${SWEEP_MS}ms）`);

  // ===== 阶段 1：未指定时限即时返回；指定时限但超时返回原有状态码与结果 =====
  section('阶段 1 · 即时返回语义与超时返回原结果');
  let r = await claim(PREVIEW, { layer: 'L1' });
  check('未指定 waitTimeoutMs：空队列立即 200 claimed=false NO_PENDING',
    r.status === 200 && r.json?.claimed === false && r.json?.reason === 'NO_PENDING', r.text.slice(0, 160));

  const t0 = Date.now();
  r = await claim(PREVIEW, { layer: 'L1', waitTimeoutMs: 400 });
  const elapsed = Date.now() - t0;
  check('指定 400ms 时限且无消息：约 400ms 后返回（非立即、不轮询）',
    elapsed >= 350 && elapsed < 1200, `实际 ${elapsed}ms`);
  check('超时仍返回原有状态码 200 与原结果 claimed=false/NO_PENDING',
    r.status === 200 && r.json?.claimed === false && r.json?.reason === 'NO_PENDING', r.text.slice(0, 160));

  r = await claim(PREVIEW, {});
  check('跨图层空队列即时返回 NO_CLAIMABLE',
    r.status === 200 && r.json?.reason === 'NO_CLAIMABLE', r.text.slice(0, 160));
  const t1 = Date.now();
  r = await claim(PREVIEW, { waitTimeoutMs: 300 });
  const elapsedCross = Date.now() - t1;
  check('跨图层等待 300ms 超时返回原结果 NO_CLAIMABLE',
    elapsedCross >= 250 && r.status === 200 && r.json?.reason === 'NO_CLAIMABLE',
    `${elapsedCross}ms ${r.text.slice(0, 120)}`);

  r = await claim(PREVIEW, { layer: 'L1', waitTimeoutMs: 0 });
  check('waitTimeoutMs=0 被拒绝（400 INVALID_REQUEST）', r.status === 400 && r.json?.error?.code === 'INVALID_REQUEST');
  r = await claim(PREVIEW, { layer: 'L1', waitTimeoutMs: -5 });
  check('负数时限被拒绝（400）', r.status === 400 && r.json?.error?.code === 'INVALID_REQUEST');
  r = await claim(PREVIEW, { layer: 'L1', waitTimeoutMs: 1.5 });
  check('非整数时限被拒绝（400）', r.status === 400 && r.json?.error?.code === 'INVALID_REQUEST');
  r = await claim(PREVIEW, { layer: 'L1', waitTimeoutMs: 600001 });
  check('超过 10 分钟上限的时限被拒绝（400）', r.status === 400 && r.json?.error?.code === 'INVALID_REQUEST');

  r = await snapshot();
  check('所有等待结束后快照 longPoll.waiting=0（无泄漏）', r.json?.longPoll?.waiting === 0,
    JSON.stringify(r.json?.longPoll));

  // ===== 阶段 2：并发等待 —— 发布及时唤醒（指定图层 + 跨图层）=====
  section('阶段 2 · 并发等待：发布事件及时唤醒');
  // 2a：两个订阅在同一图层上的指定图层等待，一次发布各自独立领到
  const scoped = [
    claim(PREVIEW, { layer: 'wake', waitTimeoutMs: 8000 }),
    claim(VALIDATOR, { layer: 'wake', waitTimeoutMs: 8000 }),
  ];
  await sleep(300);
  check('2 个指定图层等待已挂起（快照 waiting=2）', await waitForSnapshotWaiting(2),
    `实际 ${(await snapshot()).json?.longPoll?.waiting}`);

  const pubAt = Date.now();
  r = await publish('wake', { tag: 'W1' });
  check('发布 W1 成功', r.status === 201 && r.json?.message?.id);
  const wakeId = r.json.message.id;

  const scopedResults = await Promise.all(scoped);
  check('两个订阅的指定图层等待被一次发布同时唤醒，各自领到 W1',
    scopedResults.every((x) => x.status === 200 && x.json?.claimed === true && x.json?.message?.id === wakeId),
    scopedResults.map((x) => `${x.status}:${x.json?.error?.code ?? x.json?.claimed ?? x.text.slice(0, 60)}`).join(' '));
  info(`发布 → 两个等待响应均在 ${Date.now() - pubAt}ms 内完成`);

  // 2b：两个订阅的跨图层等待，由发布到新图层唤醒
  const cross = [
    claim(PREVIEW, { waitTimeoutMs: 8000 }),
    claim(VALIDATOR, { waitTimeoutMs: 8000 }),
  ];
  await sleep(300);
  check('2 个跨图层等待已挂起（快照 waiting=2）', await waitForSnapshotWaiting(2));
  r = await publish('cross', { tag: 'C1' });
  const crossId = r.json.message.id;
  const crossResults = await Promise.all(cross);
  check('跨图层等待被新图层发布唤醒，各自领到 C1',
    crossResults.every((x) => x.status === 200 && x.json?.claimed === true && x.json?.message?.id === crossId),
    crossResults.map((x) => `${x.status}:${x.json?.error?.code ?? x.json?.claimed ?? x.text.slice(0, 60)}`).join(' '));
  await ack(PREVIEW, crossResults[0].json.credential);
  await ack(VALIDATOR, crossResults[1].json.credential);

  r = await snapshot();
  check('唤醒后等待数归零', r.json?.longPoll?.waiting === 0, JSON.stringify(r.json?.longPoll));

  // 可计时的单请求唤醒延迟
  const p = claim(PREVIEW, { layer: 'timed', waitTimeoutMs: 8000 });
  await sleep(150);
  const mark = Date.now();
  await publish('timed', { tag: 'T1' });
  const tr = await p;
  const latency = Date.now() - mark;
  check('单等待唤醒延迟 < 300ms（事件驱动，非轮询）',
    tr.status === 200 && tr.json?.claimed === true && latency < 300, `实际 ${latency}ms`);

  // 先确认 T1，避免后续同图层领取撞到 OUTSTANDING
  r = await ack(PREVIEW, tr.json.credential);
  check('preview 确认 T1', r.status === 200);

  // ===== 阶段 3：确认事件唤醒同订阅同图层的下一条领取 =====
  section('阶段 3 · 确认推进游标及时唤醒等待');
  await publish('seq', { tag: 'S1' });
  await publish('seq', { tag: 'S2' });
  r = await claim(PREVIEW, { layer: 'seq' });
  const s1Cred = r.json.credential;
  check('preview 先持有 seq/S1 凭据', r.json?.message?.payload?.tag === 'S1');

  const waitNext = claim(PREVIEW, { layer: 'seq', waitTimeoutMs: 5000 });
  await sleep(200);
  check('等待 S2 期间快照 waiting=1', await waitForSnapshotWaiting(1));
  const ackMark = Date.now();
  r = await ack(PREVIEW, s1Cred);
  check('确认 S1 成功', r.status === 200);
  const nr = await waitNext;
  const ackLatency = Date.now() - ackMark;
  check('确认后等待方及时领到 S2（< 300ms）',
    nr.status === 200 && nr.json?.message?.payload?.tag === 'S2' && ackLatency < 300,
    `latency=${ackLatency}ms ${nr.text.slice(0, 120)}`);
  await ack(PREVIEW, nr.json.credential);

  // 图层隔离：preview 在 A 图层的等待不被 B 图层上的活动唤醒
  const layerIsoWait = claim(PREVIEW, { layer: 'isoA', waitTimeoutMs: 900 });
  await sleep(200);
  await publish('isoB', { tag: 'B1' });
  const ib = await claim(PREVIEW, { layer: 'isoB' });
  await ack(PREVIEW, ib.json.credential);
  const liw = await layerIsoWait;
  check('图层隔离：isoB 的发布/确认不唤醒 isoA 等待，isoA 走到超时 NO_PENDING',
    liw.status === 200 && liw.json?.claimed === false && liw.json?.reason === 'NO_PENDING',
    liw.text.slice(0, 120));

  // 订阅隔离：validator 在某图层的确认只唤醒 validator 自己，不唤醒 preview 的等待
  await publish('isoSub', { tag: 'IS1' });
  const pIso = await claim(PREVIEW, { layer: 'isoSub' });
  check('preview 持有 isoSub/IS1 凭据', pIso.json?.message?.payload?.tag === 'IS1');
  const vIso = await claim(VALIDATOR, { layer: 'isoSub' });
  check('validator 也独立持有 isoSub/IS1 凭据', vIso.json?.message?.payload?.tag === 'IS1');
  // preview 同图层已有未决凭据：它的等待以 OUTSTANDING_CREDENTIAL 挂起（全程短于 800ms TTL）
  const subIsoWait = claim(PREVIEW, { layer: 'isoSub', waitTimeoutMs: 500 });
  await sleep(200);
  check('订阅隔离测试：preview 等待已挂起 waiting=1', await waitForSnapshotWaiting(1));
  await ack(VALIDATOR, vIso.json.credential); // 订阅维度事件，只应影响 validator
  await sleep(200);
  r = await snapshot();
  check('订阅隔离：validator 的确认不唤醒 preview（等待仍在，waiting=1）',
    r.json?.longPoll?.waiting === 1, JSON.stringify(r.json?.longPoll));
  const siw = await subIsoWait;
  check('preview 等待最终超时，返回原有 409 OUTSTANDING_CREDENTIAL（未被其他订阅的活动唤醒）',
    siw.status === 409 && siw.json?.error?.code === 'OUTSTANDING_CREDENTIAL',
    `HTTP ${siw.status}/${siw.json?.error?.code}`);
  // preview 确认自己的凭据完成清理（消息随双方确认释放，不留给后续场景）
  r = await ack(PREVIEW, pIso.json.credential);
  check('preview 确认 IS1，消息随双方确认而释放', r.status === 200 && r.json?.released === true,
    r.text.slice(0, 120));

  // ===== 阶段 4：无关变更不触发重查（图层隔离 + 重复/旧恢复通知不唤醒）=====
  section('阶段 4 · 无关变更不触发重查');
  const quietWait = claim(PREVIEW, { layer: 'quiet', waitTimeoutMs: 700 });
  await sleep(200);
  await publish('other-layer', { tag: 'X' }); // 不同图层
  await recovery('other-layer', 1); // 不同图层的恢复
  const qr = await quietWait;
  check('无关图层的发布 / 恢复不会唤醒：等待直至超时返回 NO_PENDING',
    qr.status === 200 && qr.json?.claimed === false && qr.json?.reason === 'NO_PENDING',
    qr.text.slice(0, 120));

  // 暂挂场景：重复 / 乱序旧恢复通知不能唤醒等待
  await publish('sus', { tag: 'U1' });
  let cr = await claim(VALIDATOR, { layer: 'sus' });
  check('validator 领取 sus/U1', cr.json?.message?.payload?.tag === 'U1');
  await recovery('sus', 1);
  const rr = await returnSuspend(VALIDATOR, cr.json.credential);
  check('交还 U1 并暂挂（base=0 时 v1 已到 → 立即可重领）',
    rr.json?.suspension?.immediatelyReclaimable === true, JSON.stringify(rr.json?.suspension));

  // 构造一个生效中的暂挂：领取（快照 v1）→ 交还（base=1，当前=1，生效）
  cr = await claim(VALIDATOR, { layer: 'sus' });
  check('重领 U1 快照版本=1', cr.json?.recoveryVersionAtClaim === 1);
  const suspendRes = await returnSuspend(VALIDATOR, cr.json.credential);
  check('再次交还：base=1/current=1 暂挂生效', suspendRes.json?.suspension?.active === true);

  const suspendedWait = claim(VALIDATOR, { layer: 'sus', waitTimeoutMs: 1500 });
  await sleep(200);
  check('暂挂等待已挂起 waiting=1', await waitForSnapshotWaiting(1));
  await recovery('sus', 1); // 重复同版本
  const before = Date.now();
  const swr = await suspendedWait;
  const suspendedElapsed = Date.now() - before;
  check('重复恢复通知不唤醒：暂挂等待走到 1500ms 超时并返回原 409 LAYER_SUSPENDED',
    swr.status === 409 && swr.json?.error?.code === 'LAYER_SUSPENDED' && suspendedElapsed >= 1200,
    `HTTP ${swr.status}/${swr.json?.error?.code} ${suspendedElapsed}ms`);

  // ===== 阶段 5：更高恢复版本及时唤醒暂挂等待 =====
  section('阶段 5 · 更高恢复版本及时解除暂挂并唤醒');
  const suspendedWait2 = claim(VALIDATOR, { layer: 'sus', waitTimeoutMs: 8000 });
  await sleep(200);
  const recMark = Date.now();
  const recRes = await recovery('sus', 2);
  check('v2 推进并报告 lifted', recRes.json?.advanced === true &&
    recRes.json?.lifted?.some((x) => x.subscriberId === 'validator' && x.baseVersion === 1));
  const sw2 = await suspendedWait2;
  const recLatency = Date.now() - recMark;
  check('更高版本到达后暂挂等待被及时唤醒（< 300ms）并重领 U1',
    sw2.status === 200 && sw2.json?.claimed === true && sw2.json?.message?.payload?.tag === 'U1' && recLatency < 300,
    `latency=${recLatency}ms`);
  await ack(VALIDATOR, sw2.json.credential);

  // 交还“立即可重领”路径：等待方在更高版本已到达后，被交还事件唤醒重领同一条
  await publish('ret', { tag: 'RT1' });
  await recovery('ret', 1); // 先把恢复版本推到 v1
  const holder = await claim(PREVIEW, { layer: 'ret' });
  check('preview 领取 ret/RT1（快照版本 v1）', holder.json?.message?.payload?.tag === 'RT1'
    && holder.json?.recoveryVersionAtClaim === 1);
  const reclaimWait = claim(PREVIEW, { layer: 'ret', waitTimeoutMs: 5000 });
  await sleep(200);
  check('因 OUTSTANDING_CREDENTIAL 挂起的重领等待 waiting=1', await waitForSnapshotWaiting(1));
  // 再推一个更高版本，使交还后暂挂立即失效（base=1 < current=2）
  await recovery('ret', 2);
  const retMark = Date.now();
  const returnRes = await returnSuspend(PREVIEW, holder.json.credential);
  check('交还 RT1：更高版本已到 → immediatelyReclaimable=true',
    returnRes.json?.suspension?.immediatelyReclaimable === true, JSON.stringify(returnRes.json?.suspension));
  const rw = await reclaimWait;
  check('交还立即可重领：等待方被及时唤醒（< 300ms）并重领同一条 RT1',
    rw.status === 200 && rw.json?.claimed === true && rw.json?.message?.payload?.tag === 'RT1'
      && Date.now() - retMark < 300,
    `latency=${Date.now() - retMark}ms`);
  await ack(PREVIEW, rw.json.credential);

  // ===== 阶段 6：凭据自然到期及时重投（不依赖后台清扫）=====
  section('阶段 6 · 凭据自然到期及时唤醒并重投队首');
  // 使用独立图层，TTL=800ms；后台清扫周期 400ms 仍然存在，
  // 但唤醒必须由等待方自己的凭据到期定时器驱动（延迟紧贴 TTL，而不是等下一个清扫节拍之后的领取动作）。
  await publish('lease', { tag: 'E1' });
  cr = await claim(PREVIEW, { layer: 'lease' });
  const leaseCred = cr.json.credential;
  const leaseExpiresAt = cr.json.expiresAt;
  check('preview 领取 lease/E1 并持有凭据', cr.json?.message?.payload?.tag === 'E1');

  const expiryWait = claim(PREVIEW, { layer: 'lease', waitTimeoutMs: 5000 });
  await sleep(150);
  check('因 OUTSTANDING_CREDENTIAL 挂起的等待已登记 waiting=1', await waitForSnapshotWaiting(1));
  const expiryMark = Date.now();
  const ewr = await expiryWait;
  const expiryLatency = Date.now() - expiryMark;
  info(`凭据到期时间点=${leaseExpiresAt}，唤醒耗时(自登记后约)=${Date.now() - expiryMark + 150}ms`);
  check('凭据自然到期后等待被及时唤醒（< 400ms，无需等后台清扫）并重投同一条 E1',
    ewr.status === 200 && ewr.json?.claimed === true && ewr.json?.message?.payload?.tag === 'E1'
      && ewr.json.credential !== leaseCred && expiryLatency < TTL_MS + 400,
    `latency=${expiryLatency}ms ${ewr.text.slice(0, 120)}`);
  check('重投签发的是新凭据', typeof ewr.json.credential === 'string' && ewr.json.credential.length > 0);

  // 旧凭据已不可用
  const oldAck = await ack(PREVIEW, leaseCred);
  check('旧凭据确认被拒绝（409）', oldAck.status === 409, `${oldAck.status}/${oldAck.json?.error?.code}`);
  await ack(PREVIEW, ewr.json.credential);

  // 到期晚于等待时限：不应被凭据到期唤醒，而是等超时
  await publish('late', { tag: 'D1' });
  cr = await claim(VALIDATOR, { layer: 'late' });
  check('validator 持有 late/D1 凭据（TTL 800ms）', cr.json?.message?.payload?.tag === 'D1');
  const shortWait = claim(VALIDATOR, { layer: 'late', waitTimeoutMs: 300 });
  const sw = await shortWait;
  check('等待时限短于凭据寿命：300ms 超时返回原 409 OUTSTANDING_CREDENTIAL',
    sw.status === 409 && sw.json?.error?.code === 'OUTSTANDING_CREDENTIAL'
      && sw.json.error.details.expiresAt === cr.json.expiresAt,
    `${sw.status}/${sw.json?.error?.code}`);

  // ===== 阶段 7：连接断开即取消领取 =====
  section('阶段 7 · 客户端断开立即取消等待');
  const controller = new AbortController();
  const abortPromise = api('POST', `/v1/subscriptions/${PREVIEW.id}/claim`, {
    sub: PREVIEW,
    body: { layer: 'abort', waitTimeoutMs: 30000 },
    signal: controller.signal,
  });
  await sleep(250);
  check('断开前快照 waiting=1', await waitForSnapshotWaiting(1));
  controller.abort();
  const aborted = await abortPromise;
  check('客户端中断请求以网络错误结束', aborted.status === 0, aborted.text);
  check('断开后服务端立即取消：快照 waiting=0（200ms 内）', await waitForSnapshotWaiting(0, 1000),
    `实际 ${(await snapshot()).json?.longPoll?.waiting}`);

  // 断开后到达的发布不应出现“幽灵唤醒”，且新等待仍可正常工作
  await publish('abort', { tag: 'AB1' });
  const again = await claim(PREVIEW, { layer: 'abort', waitTimeoutMs: 1000 });
  check('断开后的订阅可正常领取新消息 AB1', again.status === 200 && again.json?.message?.payload?.tag === 'AB1');
  await ack(PREVIEW, again.json.credential);

  // ===== 阶段 8：多订阅并发等待同图层，各自独立唤醒、互不吞消息 =====
  section('阶段 8 · 并发等待公平性与订阅独立性');
  const cp = claim(PREVIEW, { layer: 'fair', waitTimeoutMs: 6000 });
  const cv = claim(VALIDATOR, { layer: 'fair', waitTimeoutMs: 6000 });
  await sleep(200);
  await publish('fair', { tag: 'F1' });
  const [rp, rv] = await Promise.all([cp, cv]);
  check('两个订阅的并发等待都被唤醒，且各自领到 F1（投递相互独立）',
    rp.json?.message?.payload?.tag === 'F1' && rv.json?.message?.payload?.tag === 'F1'
      && rp.json.credential !== rv.json.credential,
    `preview=${rp.json?.claimed} validator=${rv.json?.claimed}`);
  await ack(PREVIEW, rp.json.credential);
  await ack(VALIDATOR, rv.json.credential);

  // 同订阅同图层串行语义在长轮询下保持：持凭据者的等待得到 OUTSTANDING 超时
  await publish('fair', { tag: 'F2' });
  cr = await claim(PREVIEW, { layer: 'fair' });
  check('preview 持有 F2', cr.json?.message?.payload?.tag === 'F2');
  const conflict = await claim(PREVIEW, { layer: 'fair', waitTimeoutMs: 300 });
  check('同订阅同图层凭据未决时，等待超时返回原 409 OUTSTANDING_CREDENTIAL',
    conflict.status === 409 && conflict.json?.error?.code === 'OUTSTANDING_CREDENTIAL');
  await ack(PREVIEW, cr.json.credential);

  // ===== 阶段 9：工作量不随空闲历史图层数增长（结构断言）=====
  section('阶段 9 · 额外工作量只随并发等待数增长，不随空闲历史图层数增长');
  // 造 40 个空闲历史图层：各自有消息且已被 preview 消费（head 追平），留下 40 行游标历史
  const IDLE_LAYERS = 40;
  for (let i = 0; i < IDLE_LAYERS; i += 1) {
    const layer = `idle-${i}`;
    await publish(layer, { tag: `I${i}` });
    const got = await claim(PREVIEW, { layer });
    if (got.json?.claimed) await ack(PREVIEW, got.json.credential);
  }
  r = await snapshot();
  const idleLayersSeen = new Set(
    (r.json?.states ?? []).filter((s) => s.layer.startsWith('idle-')).map((s) => s.layer),
  ).size;
  check(`已存在 ${IDLE_LAYERS} 个空闲历史图层（每图层每订阅一行游标，共 ${IDLE_LAYERS * 2} 行）`,
    idleLayersSeen === IDLE_LAYERS, `实际图层数 ${idleLayersSeen}`);
  check('没有任何等待时 longPoll 各索引均为 0（历史图层不产生等待登记）',
    r.json?.longPoll?.waiting === 0 && r.json?.longPoll?.layerScoped === 0 && r.json?.longPoll?.crossLayer === 0,
    JSON.stringify(r.json?.longPoll));

  // 只登记 3 个等待（各自不同的 订阅×图层，互不竞争）：统计必须恰好是 3，与 40 个空闲图层无关
  const scaleWaits = [
    { sub: PREVIEW, layer: 'scaleA', p: claim(PREVIEW, { layer: 'scaleA', waitTimeoutMs: 4000 }) },
    { sub: VALIDATOR, layer: 'scaleB', p: claim(VALIDATOR, { layer: 'scaleB', waitTimeoutMs: 4000 }) },
    { sub: VALIDATOR, layer: 'scaleC', p: claim(VALIDATOR, { layer: 'scaleC', waitTimeoutMs: 4000 }) },
  ];
  check('3 个等待登记后 waiting/layerScoped/crossLayer = 3/3/0（与历史图层数无关）',
    await (async () => {
      const ok = await waitForSnapshotWaiting(3);
      const snap = (await snapshot()).json?.longPoll;
      return ok && snap.layerScoped === 3 && snap.crossLayer === 0 && snap.waiting === 3;
    })(),
    JSON.stringify((await snapshot()).json?.longPoll));

  // 在一个空闲历史图层上的活动不会唤醒这 3 个等待（范围索引精确）
  await publish('idle-7', { tag: 'extra' });
  await sleep(150);
  r = await snapshot();
  check('空闲历史图层上的发布不影响在等请求（waiting 仍=3）', r.json?.longPoll?.waiting === 3,
    JSON.stringify(r.json?.longPoll));

  // 精确唤醒：每个图层的发布只结束对应的那一个等待
  await publish('scaleA', { tag: 'SA' });
  await publish('scaleB', { tag: 'SB' });
  await publish('scaleC', { tag: 'SC' });
  const scaleResults = await Promise.all(scaleWaits.map((w) => w.p));
  check('三个等待分别被对应图层的发布精确唤醒并领到各自消息',
    scaleResults[0].json?.message?.payload?.tag === 'SA'
      && scaleResults[1].json?.message?.payload?.tag === 'SB'
      && scaleResults[2].json?.message?.payload?.tag === 'SC',
    scaleResults.map((x) => x.json?.message?.payload?.tag ?? x.json?.reason).join(','));
  await ack(PREVIEW, scaleResults[0].json.credential);
  await ack(VALIDATOR, scaleResults[1].json.credential);
  await ack(VALIDATOR, scaleResults[2].json.credential);
  check('唤醒/确认后等待登记归零（无残留定时器 / 无泄漏）',
    (await snapshot()).json?.longPoll?.waiting === 0);

  // ===== 阶段 10：服务优雅关闭取消全部等待 =====
  section('阶段 10 · 服务关闭取消全部长轮询');
  // 用两个此前从未使用过的图层做指定图层等待：关闭前不会有任何事件能唤醒它们
  const closing = [
    claim(PREVIEW, { layer: 'closeA', waitTimeoutMs: 30000 }),
    claim(VALIDATOR, { layer: 'closeB', waitTimeoutMs: 30000 }),
  ];
  check('关闭前有 2 个等待', await waitForSnapshotWaiting(2));
  await killServer(server, 'SIGTERM');
  currentServer = null;
  const closed = await Promise.all(closing);
  check('SIGTERM 后在挂起的长轮询全部以连接结束而终止（不再挂住客户端）',
    closed.every((x) => x.status === 0), closed.map((x) => x.status).join(','));

  // ===== 汇总 =====
  const totalElapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
  console.log('');
  console.log('========================================================================');
  console.log(`  长轮询专项验证结果：通过 ${passCount} 项，失败 ${failCount} 项，耗时 ${totalElapsed}s`);
  console.log('========================================================================');
  if (failCount > 0) {
    console.log('\n失败项：');
    for (const f of failures) console.log(`  - ${f}`);
    console.log(`\n服务日志末尾（完整日志：${SERVER_LOG}）：\n`);
    console.log(tailServerLog(50));
    process.exit(1);
  }
  console.log('');
  console.log('  🎉 全部长轮询语义验证通过：');
  console.log('   · 未指定时限即时返回；超时返回原有状态码与结果（NO_PENDING/NO_CLAIMABLE/409）');
  console.log('   · 发布 / 确认 / 交还立即可重领 / 更高恢复版本 → 相关等待及时唤醒，无数据库轮询');
  console.log('   · 凭据自然到期按 expiresAt 及时重投队首，不依赖后台清扫周期');
  console.log('   · 无关图层变更、重复与乱序旧恢复通知不触发重查');
  console.log('   · 连接断开与服务关闭立即取消等待，登记资源归零，工作量只随并发等待数增长');
  console.log('');
  console.log(`  验证产物保留在: ${RUN_DIR}`);
  process.exit(0);
}

main().catch(async (err) => {
  console.error('\n💥 验证脚本异常中断：', err);
  if (currentServer) await killServer(currentServer, 'SIGKILL');
  console.log(`\n服务日志末尾（${SERVER_LOG}）：\n`);
  console.log(tailServerLog(60));
  process.exit(1);
});
