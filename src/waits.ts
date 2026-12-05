/**
 * 领取长轮询等待登记表（纯内存，不持久化）。
 *
 * 设计目标（对应长轮询需求）：
 * - 空等期间不轮询数据库：等待方只在事件发生时被唤醒，唤醒后重新执行一次原有领取逻辑；
 * - 无关变更不触发重查：登记表按 (订阅, 图层) / 订阅跨图层 / 图层广播 三类范围建索引，
 *   事件只唤醒真正相关的等待方；
 * - 额外工作量不随空闲历史图层数增长：所有结构只保存“当前在等的请求”，
 *   图层广播只做一次 Map.get + 唤醒该图层的等待方与跨图层等待方，不遍历图层；
 * - 连接断开 / 服务关闭即取消：cancel 一次性清理索引与全部定时器；
 * - 凭据自然到期及时重投：因“有效凭据未确认”而等待的请求按凭据 expiresAt 挂一个到期定时器，
 *   不依赖后台清扫周期。
 *
 * 每个等待方至多持有两个定时器（等待时限 + 可选的凭据到期），定时器全部 unref()，
 * 不会阻止进程退出。等待方数量上限就是并发长轮询请求数。
 */
import type { Logger } from './logger';

export interface WaitScope {
  subscriberId: string;
  /** undefined 表示不指定图层的跨图层领取 */
  layer: string | undefined;
}

export type WaitOutcome = 'event' | 'timeout' | 'cancelled';

export interface RegisterOptions {
  /** 队首被该订阅的有效凭据占据时，该凭据的自然到期时间（毫秒时间戳） */
  credentialExpiresAt?: number;
  /** 等待被取消（连接断开 / 服务关闭）时的回调，用于关闭底层连接 */
  onCancel?: () => void;
}

export interface Waiter {
  id: number;
  scope: WaitScope;
  deadline: number;
  timers: Set<NodeJS.Timeout>;
  settled: boolean;
  resolve: (outcome: WaitOutcome) => void;
  onCancel?: () => void;
}

export interface Waiter {
  id: number;
  scope: WaitScope;
  deadline: number;
  timers: Set<NodeJS.Timeout>;
  settled: boolean;
  resolve: (outcome: WaitOutcome) => void;
}

function explicitKey(subscriberId: string, layer: string): string {
  return `${subscriberId} ${layer}`;
}

export class ClaimWaiterManager {
  private seq = 0;
  /** 全部存活等待方，便于关闭时一次性取消与统计 */
  private readonly all = new Set<Waiter>();
  /** 指定图层等待：explicitKey(subscriberId, layer) -> waiters（订阅维度事件） */
  private readonly explicitBySubLayer = new Map<string, Set<Waiter>>();
  /** 跨图层等待：subscriberId -> waiters（订阅维度事件） */
  private readonly crossBySubscriber = new Map<string, Set<Waiter>>();
  /** 图层广播索引：layer -> 该图层上的全部指定图层等待方（任意订阅） */
  private readonly explicitByLayer = new Map<string, Set<Waiter>>();

  constructor(private readonly log?: Logger) {}

  /**
   * 登记一个等待方，等待 waitMs 毫秒；opts.credentialExpiresAt 落在等待窗口内时，
   * 额外挂一个凭据到期定时器（到期按事件唤醒以重投队首）。
   */
  register(scope: WaitScope, waitMs: number, opts: RegisterOptions = {}): {
    waiter: Waiter;
    promise: Promise<WaitOutcome>;
  } {
    const now = Date.now();
    const waiter: Waiter = {
      id: ++this.seq,
      scope,
      deadline: now + waitMs,
      timers: new Set(),
      settled: false,
      resolve: () => undefined,
      onCancel: opts.onCancel,
    };
    const promise = new Promise<WaitOutcome>((resolve) => {
      waiter.resolve = resolve;
    });

    this.arm(waiter, Math.max(0, waitMs), () => this.finish(waiter, 'timeout'));
    if (typeof opts.credentialExpiresAt === 'number') {
      const delta = opts.credentialExpiresAt - now;
      // 凭据在等待窗口内才会自然到期；晚于超时则无需挂定时器
      if (delta > 0 && delta < waitMs) {
        this.arm(waiter, delta, () => this.finish(waiter, 'event'));
      }
    }

    this.all.add(waiter);
    if (scope.layer === undefined) {
      addTo(this.crossBySubscriber, scope.subscriberId, waiter);
    } else {
      addTo(this.explicitBySubLayer, explicitKey(scope.subscriberId, scope.layer), waiter);
      addTo(this.explicitByLayer, scope.layer, waiter);
    }
    return { waiter, promise };
  }

  /**
   * 外部取消（连接断开 / 服务关闭）：以 'cancelled' 结束并触发 onCancel，
   * 以便关闭仍在等待的底层连接。幂等。
   */
  cancel(waiter: Waiter): void {
    this.finish(waiter, 'cancelled');
  }

  /**
   * 处理器内部清理：领取成功 / 正常退出等待循环时释放登记。
   * 与 cancel 的区别：不触发 onCancel（连接是健康的，不能销毁响应流）。幂等。
   */
  release(waiter: Waiter): void {
    if (waiter.settled) return;
    waiter.settled = true;
    for (const timer of waiter.timers) clearTimeout(timer);
    waiter.timers.clear();
    this.removeFromIndexes(waiter);
    this.all.delete(waiter);
    waiter.resolve('cancelled');
  }

  /** 服务关闭：取消全部等待，让长轮询请求立即结束、不阻塞 server.close。 */
  cancelAll(): void {
    for (const waiter of [...this.all]) this.finish(waiter, 'cancelled');
  }

  /**
   * 订阅维度事件：某订阅在某图层的队首可能变为可领（确认 / 交还立即可重领 / 凭据到期）。
   * 只唤醒该订阅在该图层的指定图层等待，以及该订阅的跨图层等待。
   */
  wakeSubscriberLayer(subscriberId: string, layer: string): void {
    const targeted = this.explicitBySubLayer.get(explicitKey(subscriberId, layer));
    if (targeted) for (const waiter of [...targeted]) this.finish(waiter, 'event');
    const cross = this.crossBySubscriber.get(subscriberId);
    if (cross) for (const waiter of [...cross]) this.finish(waiter, 'event');
  }

  /**
   * 图层广播事件：新消息发布到该图层，或更高恢复版本到达（暂挂可能解除）。
   * 唤醒该图层上的全部指定图层等待方，以及所有订阅的跨图层等待方。
   */
  wakeLayer(layer: string): void {
    const onLayer = this.explicitByLayer.get(layer);
    if (onLayer) for (const waiter of [...onLayer]) this.finish(waiter, 'event');
    for (const crossSet of this.crossBySubscriber.values()) {
      for (const waiter of [...crossSet]) this.finish(waiter, 'event');
    }
  }

  stats(): { waiting: number; layerScoped: number; crossLayer: number } {
    let layerScoped = 0;
    for (const set of this.explicitBySubLayer.values()) layerScoped += set.size;
    let crossLayer = 0;
    for (const set of this.crossBySubscriber.values()) crossLayer += set.size;
    return { waiting: this.all.size, layerScoped, crossLayer };
  }

  // ---------- 内部 ----------

  private arm(waiter: Waiter, delayMs: number, fire: () => void): void {
    const timer = setTimeout(() => {
      waiter.timers.delete(timer);
      try {
        fire();
      } catch (err) {
        this.log?.error('长轮询定时器回调异常', { error: (err as Error).message });
      }
    }, delayMs);
    timer.unref?.();
    waiter.timers.add(timer);
  }

  private finish(waiter: Waiter, outcome: WaitOutcome): void {
    if (waiter.settled) return;
    waiter.settled = true;
    for (const timer of waiter.timers) clearTimeout(timer);
    waiter.timers.clear();
    this.removeFromIndexes(waiter);
    this.all.delete(waiter);
    waiter.resolve(outcome);
    if (outcome === 'cancelled') {
      try {
        waiter.onCancel?.();
      } catch (err) {
        this.log?.error('等待取消回调异常', { error: (err as Error).message });
      }
    }
  }

  private removeFromIndexes(waiter: Waiter): void {
    if (waiter.scope.layer === undefined) {
      removeFrom(this.crossBySubscriber, waiter.scope.subscriberId, waiter);
      return;
    }
    removeFrom(this.explicitBySubLayer, explicitKey(waiter.scope.subscriberId, waiter.scope.layer), waiter);
    removeFrom(this.explicitByLayer, waiter.scope.layer, waiter);
  }
}

function addTo<K>(map: Map<K, Set<Waiter>>, key: K, waiter: Waiter): void {
  let set = map.get(key);
  if (!set) {
    set = new Set();
    map.set(key, set);
  }
  set.add(waiter);
}

function removeFrom<K>(map: Map<K, Set<Waiter>>, key: K, waiter: Waiter): void {
  const set = map.get(key);
  if (!set) return;
  set.delete(waiter);
  if (set.size === 0) map.delete(key);
}
