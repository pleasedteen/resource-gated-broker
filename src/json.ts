/**
 * 精确 JSON 解析与序列化。
 *
 * 为什么不用原生 JSON.parse：恢复版本是 64 位无符号整数，客户端会以
 * JSON 数字字面量上报（如 {"version":18446744073709551615}）。原生
 * JSON.parse 把它解析成 IEEE 754 双精度时会**静默舍入**，相邻的大版本
 * 变成同一个数。这里的解析器对「超出安全整数范围的整数字面量」返回
 * BigInt，保证精度不丢失；安全整数、小数、指数形式仍返回 number。
 *
 * 序列化端：BigInt 输出为原始数字字面量（与其来源形式一致），其余类型
 * 与 JSON.stringify(value, null, indent) 行为一致。
 */

export class JsonSyntaxError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'JsonSyntaxError';
  }
}

function isDigit(ch: string | undefined): boolean {
  return ch !== undefined && ch >= '0' && ch <= '9';
}

/**
 * 解析 JSON 文本。整数字面量超出安全整数范围时返回 BigInt，其余同 JSON.parse。
 * 语法错误抛出 JsonSyntaxError。
 */
export function parseJson(text: string): unknown {
  let pos = 0;
  const len = text.length;

  function fail(detail: string): never {
    throw new JsonSyntaxError(`第 ${pos + 1} 个字符附近：${detail}`);
  }

  function skipWhitespace(): void {
    while (pos < len) {
      const code = text.charCodeAt(pos);
      // JSON 仅允许这四种空白
      if (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d) pos += 1;
      else return;
    }
  }

  function expectLiteral(literal: string): void {
    if (text.startsWith(literal, pos)) {
      pos += literal.length;
    } else {
      fail(`期望字面量 ${literal}`);
    }
  }

  function parseString(): string {
    // 调用时 text[pos] === '"'
    pos += 1;
    let out = '';
    while (pos < len) {
      const ch = text[pos];
      if (ch === '"') {
        pos += 1;
        return out;
      }
      if (ch === '\\') {
        pos += 1;
        if (pos >= len) fail('转义序列不完整');
        const esc = text[pos];
        pos += 1;
        switch (esc) {
          case '"': out += '"'; break;
          case '\\': out += '\\'; break;
          case '/': out += '/'; break;
          case 'b': out += '\b'; break;
          case 'f': out += '\f'; break;
          case 'n': out += '\n'; break;
          case 'r': out += '\r'; break;
          case 't': out += '\t'; break;
          case 'u': {
            const hex = text.slice(pos, pos + 4);
            if (!/^[0-9a-fA-F]{4}$/.test(hex)) fail('非法 \\u 转义');
            out += String.fromCharCode(parseInt(hex, 16));
            pos += 4;
            break;
          }
          default:
            fail(`非法转义字符 \\${esc}`);
        }
        continue;
      }
      if (ch.charCodeAt(0) < 0x20) fail('字符串包含未转义的控制字符');
      out += ch;
      pos += 1;
    }
    fail('字符串未闭合');
  }

  function parseNumber(): number | bigint {
    const start = pos;
    if (text[pos] === '-') pos += 1;
    if (text[pos] === '0') {
      pos += 1;
    } else if (isDigit(text[pos])) {
      while (isDigit(text[pos])) pos += 1;
    } else {
      fail('非法数字');
    }
    let isIntegerLiteral = true;
    if (text[pos] === '.') {
      isIntegerLiteral = false;
      pos += 1;
      if (!isDigit(text[pos])) fail('小数点后缺少数字');
      while (isDigit(text[pos])) pos += 1;
    }
    if (text[pos] === 'e' || text[pos] === 'E') {
      isIntegerLiteral = false;
      pos += 1;
      if (text[pos] === '+' || text[pos] === '-') pos += 1;
      if (!isDigit(text[pos])) fail('指数部分缺少数字');
      while (isDigit(text[pos])) pos += 1;
    }
    const token = text.slice(start, pos);
    if (!isIntegerLiteral) return Number(token);
    const asNumber = Number(token);
    // 安全整数范围内 number 即精确值；超出则用 BigInt 保留全部精度
    if (Number.isSafeInteger(asNumber)) return asNumber;
    return BigInt(token);
  }

  function parseArray(): unknown[] {
    // 调用时 text[pos] === '['
    pos += 1;
    const items: unknown[] = [];
    skipWhitespace();
    if (text[pos] === ']') {
      pos += 1;
      return items;
    }
    for (;;) {
      items.push(parseValue());
      skipWhitespace();
      if (text[pos] === ',') {
        pos += 1;
        continue;
      }
      if (text[pos] === ']') {
        pos += 1;
        return items;
      }
      fail("数组中期望 ',' 或 ']'");
    }
  }

  function parseObject(): Record<string, unknown> {
    // 调用时 text[pos] === '{'
    pos += 1;
    const obj: Record<string, unknown> = {};
    skipWhitespace();
    if (text[pos] === '}') {
      pos += 1;
      return obj;
    }
    for (;;) {
      skipWhitespace();
      if (text[pos] !== '"') fail('对象键必须是字符串');
      const key = parseString();
      skipWhitespace();
      if (text[pos] !== ':') fail("对象键后期望 ':'");
      pos += 1;
      obj[key] = parseValue();
      skipWhitespace();
      if (text[pos] === ',') {
        pos += 1;
        continue;
      }
      if (text[pos] === '}') {
        pos += 1;
        return obj;
      }
      fail("对象后期望 ',' 或 '}'");
    }
  }

  function parseValue(): unknown {
    skipWhitespace();
    if (pos >= len) fail('意外的输入结束');
    const ch = text[pos];
    if (ch === '{') return parseObject();
    if (ch === '[') return parseArray();
    if (ch === '"') return parseString();
    if (ch === 't') {
      expectLiteral('true');
      return true;
    }
    if (ch === 'f') {
      expectLiteral('false');
      return false;
    }
    if (ch === 'n') {
      expectLiteral('null');
      return null;
    }
    if (ch === '-' || isDigit(ch)) return parseNumber();
    fail(`非法字符 '${ch}'`);
  }

  const value = parseValue();
  skipWhitespace();
  if (pos !== len) fail('JSON 文本存在多余内容');
  return value;
}

/**
 * 序列化为 JSON 文本（indent > 0 时与 JSON.stringify(value, null, indent) 输出一致，
 * indent = 0 时与 JSON.stringify(value) 紧凑输出一致），
 * 额外支持 BigInt —— 输出为原始数字字面量，保持精度。
 */
export function stringifyJson(value: unknown, indent = 2): string {
  const nl = indent > 0 ? '\n' : '';
  const pad = (depth: number): string => ' '.repeat(depth * indent);

  function render(v: unknown, depth: number): string {
    if (typeof v === 'bigint') return v.toString(10);
    if (v === null || typeof v === 'boolean' || typeof v === 'number' || typeof v === 'string') {
      // 非有限数字（NaN/Infinity）由 JSON.stringify 输出为 null，与原生行为一致
      return JSON.stringify(v) ?? 'null';
    }
    if (Array.isArray(v)) {
      if (v.length === 0) return '[]';
      const items = v.map((item) => {
        const normalized = item === undefined || typeof item === 'function' || typeof item === 'symbol' ? null : item;
        return `${pad(depth + 1)}${render(normalized, depth + 1)}`;
      });
      return `[${nl}${items.join(`,${nl}`)}${nl}${pad(depth)}]`;
    }
    if (typeof v === 'object') {
      const entries = Object.entries(v as Record<string, unknown>).filter(
        ([, val]) => val !== undefined && typeof val !== 'function' && typeof val !== 'symbol',
      );
      if (entries.length === 0) return '{}';
      const sep = indent > 0 ? ': ' : ':';
      const items = entries.map(
        ([key, val]) => `${pad(depth + 1)}${JSON.stringify(key)}${sep}${render(val, depth + 1)}`,
      );
      return `{${nl}${items.join(`,${nl}`)}${nl}${pad(depth)}}`;
    }
    // undefined / function / symbol 出现在顶层时按 null 处理
    return 'null';
  }

  return render(value, 0);
}
