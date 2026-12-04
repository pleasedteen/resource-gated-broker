/** 极简结构化控制台日志（带时间戳与级别） */
export interface Logger {
  info(message: string, meta?: Record<string, unknown>): void;
  warn(message: string, meta?: Record<string, unknown>): void;
  error(message: string, meta?: Record<string, unknown>): void;
}

function emit(level: 'INFO' | 'WARN' | 'ERROR', message: string, meta?: Record<string, unknown>): void {
  const ts = new Date().toISOString();
  const base = `[${ts}] ${level} ${message}`;
  if (level === 'ERROR') {
    if (meta) console.error(base, meta);
    else console.error(base);
  } else {
    if (meta) console.log(base, JSON.stringify(meta));
    else console.log(base);
  }
}

export const consoleLogger: Logger = {
  info: (m, meta) => emit('INFO', m, meta),
  warn: (m, meta) => emit('WARN', m, meta),
  error: (m, meta) => emit('ERROR', m, meta),
};
