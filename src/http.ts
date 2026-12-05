/**
 * HTTP 接口层（node:http，无第三方 Web 框架）。
 *
 * 鉴权约定（本地单机服务，令牌在启动配置中固定）：
 *   订阅端：X-Subscriber-Token（订阅 id 来自路径 /v1/subscriptions/:subId/...）
 *   发布端：X-Publisher-Id + X-Publisher-Token
 *   资源管理程序恢复通知：X-Admin-Token
 */
import http from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { ServiceConfig } from './config';
import { ApiError, AuthError, NotFoundError, ValidationError } from './errors';
import type { LayerChangeStore } from './store';
import type { Logger } from './logger';
import type { ClaimWaiterManager, Waiter } from './waits';

const MAX_BODY_BYTES = 2 * 1024 * 1024;
/** 单次长轮询等待上限（10 分钟），防止客户端传入超大时限长期占用连接 */
const MAX_WAIT_MS = 600_000;

type Handler = (req: IncomingMessage, res: ServerResponse, params: Record<string, string>, body: any) => Promise<unknown> | unknown;

interface Route {
  method: string;
  pattern: RegExp;
  keys: string[];
  handler: Handler;
  auth?: 'subscriber' | 'publisher' | 'admin';
}

function headerString(req: IncomingMessage, name: string): string | undefined {
  const v = req.headers[name.toLowerCase()];
  if (Array.isArray(v)) return v[0];
  return v;
}

export function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const body = JSON.stringify(payload, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  res.end(body);
}

/** 写响应时连接可能刚好被对端关闭：吞掉写入异常，避免冒出未处理错误 */
function sendJsonSafe(res: ServerResponse, status: number, payload: unknown, log: Logger): void {
  try {
    sendJson(res, status, payload);
  } catch (err) {
    log.info('写响应失败（连接已断开）', { error: (err as Error).message });
  }
}

function readJsonBody(req: IncomingMessage): Promise<any> {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks: Buffer[] = [];
    let settled = false;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        if (!settled) {
          settled = true;
          reject(new ValidationError(`请求体超过 ${MAX_BODY_BYTES} 字节上限`));
        }
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (settled) return;
      if (chunks.length === 0) return resolve({});
      const text = Buffer.concat(chunks).toString('utf8');
      if (text.trim().length === 0) return resolve({});
      try {
        resolve(JSON.parse(text));
      } catch {
        reject(new ValidationError('请求体不是合法 JSON'));
      }
    });
    req.on('error', (err) => {
      if (!settled) {
        settled = true;
        reject(err);
      }
    });
  });
}

/**
 * 解析可选的长轮询等待时限 waitTimeoutMs：
 * - 缺省 / null 表示不等待（保持原有即时返回语义），返回 0；
 * - 必须是 [1, MAX_WAIT_MS] 的整数毫秒，否则 400。
 */
function parseWaitTimeout(raw: unknown): number {
  if (raw === undefined || raw === null) return 0;
  if (typeof raw !== 'number' || !Number.isInteger(raw) || raw < 1 || raw > MAX_WAIT_MS) {
    throw new ValidationError(`waitTimeoutMs 必须是 1~${MAX_WAIT_MS} 之间的整数毫秒值（缺省则即时返回）`);
  }
  return raw;
}

function buildRoutes(config: ServiceConfig, store: LayerChangeStore, log: Logger, waits: ClaimWaiterManager): Route[] {
  const subAuth = (req: IncomingMessage, subId: string): void => {
    const token = headerString(req, 'x-subscriber-token');
    const headerId = headerString(req, 'x-subscriber-id');
    if (headerId && headerId !== subId) throw new AuthError('路径中的订阅 id 与 X-Subscriber-Id 不一致');
    store.authenticateSubscriber(subId, token);
  };

  return [
    {
      method: 'GET',
      pattern: /^\/$/,
      keys: [],
      handler: () => ({
        service: 'layer-change-message-service',
        description: '制图平台单机图层变更消息服务',
        endpoints: [
          'GET  /health',
          'POST /v1/publish            (X-Publisher-Id, X-Publisher-Token)',
          'POST /v1/subscriptions/:id/claim   body: {"layer":"可选","waitTimeoutMs":"可选，毫秒"}',
          'POST /v1/ack                body: {"credential":"..."}',
          'POST /v1/return             body: {"credential":"..."}  交还并暂挂该订阅的对应图层',
          'GET  /v1/subscriptions/:id/state',
          'POST /v1/layers/:layer/recovery    body: {"version":123}  (X-Admin-Token)',
          'GET  /v1/admin/snapshot     (X-Admin-Token)',
        ],
        config: {
          host: config.host,
          port: config.port,
          capacity: config.capacity,
          credentialTtlMs: config.credentialTtlMs,
          subscribers: config.subscribers.map((s) => ({ id: s.id, label: s.label ?? s.id })),
        },
      }),
    },
    {
      method: 'GET',
      pattern: /^\/health$/,
      keys: [],
      handler: () => store.health(),
    },
    {
      method: 'GET',
      pattern: /^\/v1\/admin\/snapshot$/,
      keys: [],
      auth: 'admin',
      handler: () => ({ ...store.adminSnapshot(), longPoll: waits.stats() }),
    },
    {
      method: 'POST',
      pattern: /^\/v1\/publish$/,
      keys: [],
      auth: 'publisher',
      handler: (req, _res, _params, body) => {
        const publisherId = headerString(req, 'x-publisher-id') as string;
        const publisher = store.authenticatePublisher(publisherId, headerString(req, 'x-publisher-token'));
        const message = store.publish({ layer: body?.layer, payload: body?.payload, publisherId: publisher.id });
        log.info('消息发布', {
          publisher: publisher.id,
          messageId: message.id,
          layer: message.layer,
          layerSeq: message.layerSeq,
        });
        return { ok: true, message };
      },
    },
    {
      method: 'POST',
      pattern: /^\/v1\/subscriptions\/([^/]+)\/claim$/,
      keys: ['subId'],
      auth: 'subscriber',
      handler: async (req, res, params, body) => {
        subAuth(req, params.subId);
        const layer = body && Object.prototype.hasOwnProperty.call(body, 'layer') ? body.layer : undefined;
        const waitMs = parseWaitTimeout(body?.waitTimeoutMs);

        // 一次即时领取尝试：完全沿用原有领取规则与错误码。
        // 返回“可立即回答”的结果（领到 / 400 / 401 等）时直接结束；
        // 仅当结果是“现在还不可领”（空队列 / 暂挂生效 / 有效凭据未确认）且调用方给了等待时限时，才进入长轮询。
        const attempt = (): { status: number; payload: unknown; park?: { credentialExpiresAt?: number } } => {
          try {
            const result = store.claim(params.subId, layer);
            if (result.claimed && result.message) {
              log.info('领取消息', {
                subscriber: params.subId,
                messageId: result.message.id,
                layer: result.message.layer,
                layerSeq: result.message.layerSeq,
                claimRecoveryVersion: result.recoveryVersionAtClaim,
                expiresAt: result.expiresAt,
              });
              // 已领到：立即返回，绝不进入等待（否则会丢弃已签发凭据并重试出 OUTSTANDING）
              return { status: 200, payload: { ok: true, ...result } };
            }
            log.info('领取无消息', { subscriber: params.subId, reason: result.reason });
            // 空队列（NO_PENDING / NO_CLAIMABLE）：给了时限才等待，否则即时返回原结果
            return { status: 200, payload: { ok: true, ...result }, park: waitMs > 0 ? {} : undefined };
          } catch (err) {
            if (err instanceof ApiError) {
              // 暂挂生效 / 有效凭据未确认：属于“等待后可能变得可领”的情形
              const parkable = waitMs > 0 && (err.code === 'LAYER_SUSPENDED' || err.code === 'OUTSTANDING_CREDENTIAL');
              const park = parkable
                ? {
                    credentialExpiresAt:
                      err.code === 'OUTSTANDING_CREDENTIAL' && typeof err.details?.expiresAt === 'number'
                        ? (err.details.expiresAt as number)
                        : undefined,
                  }
                : undefined;
              return {
                status: err.status,
                payload: { ok: false, error: { code: err.code, message: err.message, details: err.details } },
                park,
              };
            }
            throw err;
          }
        };

        let outcome = attempt();
        if (!outcome.park || res.writableEnded) {
          sendJson(res, outcome.status, outcome.payload);
          return;
        }

        // —— 长轮询等待 ——
        // 先登记等待方再重新执行一次领取，消除“检查-登记”之间事件已发生的竞态：
        // 事件钩子只会唤醒已登记的等待方，而重放领取保证登记前发生的事件也不会被漏掉。
        const startedAt = Date.now();
        let waiter: Waiter | undefined;
        let disconnected = false;
        // 注意不能用 req 的 close 事件：POST 请求体读取完毕后 IncomingMessage 会 autoDestroy，
        // req 'close' 在登记等待前就已触发。响应对象 res 的 close 才会在“连接提前断开”时到达。
        const onClose = (): void => {
          disconnected = true;
          if (waiter) waits.cancel(waiter);
        };
        res.once('close', onClose);
        // 服务关闭（cancelAll）时主动销毁仍在等待的响应流：让 server.close 能立即收尾
        const onCancel = (): void => {
          if (!disconnected && !res.writableEnded) {
            try {
              res.destroy();
            } catch {
              /* 连接可能已关闭 */
            }
          }
        };

        let iterations = 0;
        try {
          while (outcome.park && !res.writableEnded && !disconnected) {
            // 整个请求共享一个绝对截止时刻：被事件唤醒后只登记“剩余时间”，
            // 多次事件也不会让总等待超出调用方给定的时限。
            const remaining = waitMs - (Date.now() - startedAt);
            if (remaining <= 0) {
              outcome = attempt();
              break;
            }
            const registered = waits.register(
              { subscriberId: params.subId, layer },
              remaining,
              {
                credentialExpiresAt: outcome.park.credentialExpiresAt,
                onCancel,
              },
            );
            waiter = registered.waiter;

            // 登记后立即重放：登记前已发生的发布 / 确认 / 恢复 / 到期会在这里被领取到
            outcome = attempt();
            if (!outcome.park) {
              // 正常结束：只释放登记，不能走 cancel（否则 onCancel 会误销毁健康响应）
              waits.release(waiter);
              break;
            }
            // 仍然不可领：挂起，直到相关事件 / 凭据到期 / 超时 / 断开
            const reason = await registered.promise;
            waits.release(waiter);
            if (reason === 'cancelled') break;
            if (reason === 'timeout') {
              // 超时仍无消息：重新执行一次原领取，返回“原有状态码和结果”
              outcome = attempt();
              break;
            }
            // reason === 'event'：相关变更发生，循环重放领取；仍不可领则按剩余时间重新登记继续等
            iterations += 1;
          }
        } finally {
          res.removeListener('close', onClose);
          // 兜底：任何路径（含重放领取抛错）退出时都释放等待登记，release 幂等且不碰健康连接
          if (waiter) waits.release(waiter);
        }

        if (disconnected || res.writableEnded || res.destroyed) return;
        log.info('长轮询领取结束', {
          subscriber: params.subId,
          layer: layer ?? '(cross-layer)',
          waitedMs: Date.now() - startedAt,
          replays: iterations,
          status: outcome.status,
          code: (outcome.payload as { error?: { code?: string } })?.error?.code ?? 'OK',
        });
        sendJsonSafe(res, outcome.status, outcome.payload, log);
      },
    },
    {
      method: 'POST',
      pattern: /^\/v1\/ack$/,
      keys: [],
      auth: 'subscriber',
      handler: (req, _res, _params, body) => {
        const subId = headerString(req, 'x-subscriber-id');
        // 以凭据归属为准：订阅身份仍需通过请求头认证；若只给了 token 头没有 id，
        // 则凭据校验会在 store 内按 token_hash 找到的 subscriber 与认证身份比对。
        if (!subId) throw new ValidationError('需要 X-Subscriber-Id 头');
        store.authenticateSubscriber(subId, headerString(req, 'x-subscriber-token'));
        const result = store.ack(subId, body?.credential);
        log.info('确认消息', {
          subscriber: subId,
          messageId: result.messageId,
          layer: result.layer,
          released: result.released,
          capacityUsed: result.capacityUsed,
        });
        return result;
      },
    },
    {
      method: 'POST',
      pattern: /^\/v1\/return$/,
      keys: [],
      auth: 'subscriber',
      handler: (req, _res, _params, body) => {
        const subId = headerString(req, 'x-subscriber-id');
        if (!subId) throw new ValidationError('需要 X-Subscriber-Id 头');
        store.authenticateSubscriber(subId, headerString(req, 'x-subscriber-token'));
        const result = store.returnAndSuspend(subId, body?.credential);
        log.info('交还并暂挂图层', {
          subscriber: subId,
          messageId: result.messageId,
          layer: result.layer,
          suspension: result.suspension,
        });
        return result;
      },
    },
    {
      method: 'GET',
      pattern: /^\/v1\/subscriptions\/([^/]+)\/state$/,
      keys: ['subId'],
      auth: 'subscriber',
      handler: (req, _res, params) => {
        subAuth(req, params.subId);
        return { ok: true, subscriberId: params.subId, layers: store.subscriberState(params.subId) };
      },
    },
    {
      method: 'POST',
      pattern: /^\/v1\/layers\/([^/]+)\/recovery$/,
      keys: ['layer'],
      auth: 'admin',
      handler: (_req, _res, params, body) => {
        const layer = decodeURIComponent(params.layer);
        const result = store.reportRecovery(layer, body?.version);
        log.info('恢复通知', {
          layer: result.layer,
          receivedVersion: result.receivedVersion,
          currentVersion: result.currentVersion,
          advanced: result.advanced,
          lifted: result.lifted,
        });
        return result;
      },
    },
  ];
}

export function createApp(config: ServiceConfig, store: LayerChangeStore, log: Logger, waits: ClaimWaiterManager): http.Server {
  const routes = buildRoutes(config, store, log, waits);

  const server = http.createServer(async (req, res) => {
    const startedAt = Date.now();
    try {
      const url = new URL(req.url ?? '/', 'http://localhost');
      const pathname = url.pathname;
      const method = req.method ?? 'GET';

      const route = routes.find((r) => r.method === method && r.pattern.test(pathname));
      if (!route) {
        // 区分“路径存在但方法不对”与真正 404
        const pathExists = routes.some((r) => r.pattern.test(pathname));
        throw new NotFoundError(
          pathExists ? `路径 ${pathname} 不支持 ${method} 方法` : `路径不存在: ${method} ${pathname}`,
        );
      }

      const match = pathname.match(route.pattern);
      const params: Record<string, string> = {};
      route.keys.forEach((key, i) => {
        params[key] = decodeURIComponent(match![i + 1]);
      });

      // 鉴权（在读取 body 前完成，失败立即返回）
      if (route.auth === 'admin') {
        store.authenticateAdmin(headerString(req, 'x-admin-token'));
      } else if (route.auth === 'publisher') {
        // 实际身份在 handler 内与 body 一起校验（需要 header id）
        const pubId = headerString(req, 'x-publisher-id');
        store.authenticatePublisher(pubId, headerString(req, 'x-publisher-token'));
      } else if (route.auth === 'subscriber') {
        // claim/state 的 id 在路径中；ack/return 的 id 在 X-Subscriber-Id 头中，
        // 具体校验在各 handler 内完成。这里不做统一拦截。
      }

      const body = method === 'POST' ? await readJsonBody(req) : {};
      const result = await route.handler(req, res, params, body);

      // 长轮询处理器在等待结束后自行写响应。
      // 注意：请求体读取结束后 IncomingMessage 会 autoDestroy（req.destroyed=true），
      // 但 keep-alive 下底层 socket 仍然存活，因此这里只能用响应流自身的状态判断能否写入。
      if (!res.writableEnded && !res.destroyed) {
        const status = req.method === 'POST' && pathname === '/v1/publish' ? 201 : 200;
        sendJson(res, status, result);
      }
      log.info(`${method} ${pathname} -> ${res.statusCode}`, { ms: Date.now() - startedAt });
    } catch (err) {
      if (res.writableEnded || res.destroyed) {
        log.info('响应无法发送（连接已结束）', { error: (err as Error).message });
        return;
      }
      if (err instanceof ApiError) {
        sendJsonSafe(res, err.status, {
          ok: false,
          error: {
            code: err.code,
            message: err.message,
            details: err.details,
          },
        }, log);
        if (err.status >= 500) log.error('API 错误', { code: err.code, message: err.message });
      } else {
        log.error('未处理异常', { error: (err as Error).message, stack: (err as Error).stack });
        sendJsonSafe(res, 500, { ok: false, error: { code: 'INTERNAL_ERROR', message: '服务内部错误' } }, log);
      }
    }
  });

  return server;
}
