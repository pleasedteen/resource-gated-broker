/**
 * 带 HTTP 状态码与稳定错误码的领域错误。
 * 错误码同时供验证脚本与调用方做程序化判断。
 */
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
  constructor(layer: string, baseVersion: number, currentVersion: number, resumeVersion: number) {
    super(
      409,
      'LAYER_SUSPENDED',
      `订阅在图层 ${layer} 上的暂挂仍有效（暂挂基准版本 ${baseVersion}，当前恢复版本 ${currentVersion}）；收到版本不低于 ${resumeVersion} 的恢复通知后解除`,
      { layer, suspendBaseVersion: baseVersion, currentVersion, resumeVersion },
    );
  }
}

export class NotFoundError extends ApiError {
  constructor(message: string) {
    super(404, 'NOT_FOUND', message);
  }
}
