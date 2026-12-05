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
import { JsonSyntaxError, parseJson, stringifyJson } from './json';
import type { LayerChangeStore } from './store';
import type { Logger } from './logger';

const MAX_BODY_BYTES = 2 * 1024 * 1024;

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

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  // stringifyJson 支持 BigInt（输出原始数字字面量），其余与 JSON.stringify(.., 2) 一致
  const body = stringifyJson(payload, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  res.end(body);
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
        // 精确解析：超出安全整数范围的整数字面量（如 64 位恢复版本）解析为 BigInt，
        // 不会像 JSON.parse 那样静默舍入
        resolve(parseJson(text));
      } catch (err) {
        if (err instanceof JsonSyntaxError) {
          reject(new ValidationError('请求体不是合法 JSON', { reason: err.message }));
        } else {
          reject(err);
        }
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

function buildRoutes(config: ServiceConfig, store: LayerChangeStore, log: Logger): Route[] {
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
          'POST /v1/subscriptions/:id/claim   body: {"layer":"可选"}',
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
      handler: () => store.adminSnapshot(),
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
      handler: (req, _res, params, body) => {
        subAuth(req, params.subId);
        const layer = body && Object.prototype.hasOwnProperty.call(body, 'layer') ? body.layer : undefined;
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
        } else {
          log.info('领取无消息', { subscriber: params.subId, reason: result.reason });
        }
        return { ok: true, ...result };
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

export function createApp(config: ServiceConfig, store: LayerChangeStore, log: Logger): http.Server {
  const routes = buildRoutes(config, store, log);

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

      if (!res.writableEnded) {
        const status = req.method === 'POST' && pathname === '/v1/publish' ? 201 : 200;
        sendJson(res, status, result);
      }
      log.info(`${method} ${pathname} -> ${res.statusCode}`, { ms: Date.now() - startedAt });
    } catch (err) {
      if (res.writableEnded) {
        log.error('响应已发送后发生错误', { error: (err as Error).message });
        return;
      }
      if (err instanceof ApiError) {
        sendJson(res, err.status, {
          ok: false,
          error: {
            code: err.code,
            message: err.message,
            details: err.details,
          },
        });
        if (err.status >= 500) log.error('API 错误', { code: err.code, message: err.message });
      } else {
        log.error('未处理异常', { error: (err as Error).message, stack: (err as Error).stack });
        sendJson(res, 500, { ok: false, error: { code: 'INTERNAL_ERROR', message: '服务内部错误' } });
      }
    }
  });

  return server;
}
