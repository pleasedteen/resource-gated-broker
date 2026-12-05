/**
 * 恢复版本的精确 64 位无符号整数（u64）语义。
 *
 * 背景：恢复版本是资源管理程序单调递增的 u64 整数（1 .. 2^64-1）。
 * JS Number（IEEE 754 双精度）只能精确表示 ≤ 2^53-1 的整数，
 * 历史上把版本当 number 处理时，相邻的大版本（如 2^53 与 2^53+1）
 * 会被舍入成同一个值，导致「当前版本 > 暂挂基准」永远为假、暂挂无法解除。
 *
 * 约定：
 * - 服务内部一律用 BigInt 表示版本，比较全部走 BigInt，绝不经过 Number；
 * - SQLite 中以**十进制 TEXT** 存储（无前导零），排序/比较用 u64cmp
 *   （先比长度再比字典序，等价于数值比较）；
 * - JSON 边界上：安全整数（≤ 2^53-1）仍以 JSON 数字返回，
 *   更大的版本以精确十进制字符串返回，调用方不会丢失精度。
 */

/** 64 位无符号整数最大值 2^64 - 1 */
export const MAX_RECOVERY_VERSION: bigint = (1n << 64n) - 1n;

/** JSON 数字可精确表示的最大安全整数 2^53 - 1 */
const MAX_SAFE_JSON_INTEGER: bigint = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * 版本在 JSON 响应中的表示：
 * 安全版本 → JSON 数字；大版本 → 精确十进制字符串。
 */
export type JsonVersion = number | string;

export function versionToJson(version: bigint): JsonVersion {
  return version <= MAX_SAFE_JSON_INTEGER ? Number(version) : version.toString(10);
}

/**
 * 比较两个十进制 u64 字符串（允许 '0'，不允许前导零之外的形式）。
 * 先比较长度，再比较字典序 —— 与数值比较等价。
 * 该函数同时被注册为 SQLite 标量函数 u64cmp，供 SQL WHERE 子句使用。
 */
export function u64Compare(a: string, b: string): number {
  if (a.length !== b.length) return a.length < b.length ? -1 : 1;
  if (a === b) return 0;
  return a < b ? -1 : 1;
}

/**
 * 把请求中的 version 字段解析为精确的 BigInt。
 * 接受：JSON 整数（number，安全整数范围内）或 BigInt（由精确 JSON 解析器
 * 为超出安全范围的整数字面量生成）。其余一律返回 null（调用方报 400）。
 */
export function parseRecoveryVersion(input: unknown): bigint | null {
  let value: bigint;
  if (typeof input === 'bigint') {
    value = input;
  } else if (typeof input === 'number') {
    // 只接受精确的安全整数；浮点/非安全整数无法保证精确，拒绝
    if (!Number.isSafeInteger(input)) return null;
    value = BigInt(input);
  } else {
    return null;
  }
  if (value < 1n || value > MAX_RECOVERY_VERSION) return null;
  return value;
}
