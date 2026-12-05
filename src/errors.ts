/**
 * 带 HTTP 状态码与稳定错误码的领域错误。
 * 错误码同时供验证脚本与调用方做程序化判断。
 */
import { MAX_RECOVERY_VERSION, versionToJson } from './version';

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details: Record<string, unknown>;

  constructor(status: number, code: string, message: string, details: Record<string, unknown> = {}) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export class ValidationError extends ApiError {
  constructor(message: string, details: Record<string, unknown> = {}) {
    super(400, 'INVALID_REQUEST', message, details);
  }
}

export class AuthError extends ApiError {
  constructor(message = '认证失败：令牌无效或与订阅/发布身份不匹配') {
    super(401, 'UNAUTHORIZED', message);
  }
}

export class CapacityFullError extends ApiError {
  constructor(used: number, limit: number) {
    super(
      409,
      'CAPACITY_FULL',
      `消息容量已满（${used}/${limit}）：请等待订阅确认释放容量后再发布`,
      { capacityUsed: used, capacityLimit: limit },
    );
  }
}

export class CredentialError extends ApiError {
  constructor(code: 'INVALID_CREDENTIAL' | 'CREDENTIAL_EXPIRED' | 'CREDENTIAL_NOT_ACTIVE', message: string, details: Record<string, unknown> = {}) {
    const status = code === 'INVALID_CREDENTIAL' ? 401 : 409;
    super(status, code, message, details);
  }
}

export class OutstandingClaimError extends ApiError {
  constructor(messageId: number, expiresAt: number) {
    super(
      409,
      'OUTSTANDING_CREDENTIAL',
      '该订阅在同一图层上尚有未确认的有效领取凭据，确认或交还后才能领取下一条',
      { messageId, expiresAt },
    );
  }
}

export class LayerSuspendedError extends ApiError {
  /**
   * @param baseVersion 暂挂基准版本（精确 u64，BigInt）
   * @param currentVersion 当前恢复版本（精确 u64，BigInt）
   */
  constructor(layer: string, baseVersion: bigint, currentVersion: bigint) {
    // 基准已到 u64 顶时不存在更高版本：resumeVersion 明确为 null
    const resume = baseVersion < MAX_RECOVERY_VERSION ? baseVersion + 1n : null;
    const hint =
      resume === null
        ? '基准版本已是 64 位无符号整数最大值，不存在更高版本，暂挂无法通过恢复通知解除'
        : `收到版本不低于 ${resume.toString(10)} 的恢复通知后解除`;
    super(
      409,
      'LAYER_SUSPENDED',
      `订阅在图层 ${layer} 上的暂挂仍有效（暂挂基准版本 ${baseVersion.toString(10)}，当前恢复版本 ${currentVersion.toString(10)}）；${hint}`,
      {
        layer,
        suspendBaseVersion: versionToJson(baseVersion),
        currentVersion: versionToJson(currentVersion),
        resumeVersion: resume === null ? null : versionToJson(resume),
      },
    );
  }
}

export class NotFoundError extends ApiError {
  constructor(message: string) {
    super(404, 'NOT_FOUND', message);
  }
}
