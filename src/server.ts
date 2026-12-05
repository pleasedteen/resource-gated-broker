/**
 * 服务入口：加载配置 -> 打开 SQLite -> 组装存储与 HTTP 应用 -> 监听。
 *
 * 用法：
 *   node dist/server.js --config config/service.config.json
 *   SERVICE_CONFIG=/path/to/config.json node dist/server.js
 */
import { loadConfig, resolveConfigPath } from './config';
import { openDatabase } from './db';
import { LayerChangeStore } from './store';
import { createApp } from './http';
import { consoleLogger } from './logger';

function main(): void {
  const configPath = resolveConfigPath(process.argv.slice(2), process.env);
  const config = loadConfig(configPath);

  const db = openDatabase(config.dataFile);
  const store = new LayerChangeStore(db, config);
  const log = consoleLogger;

  const server = createApp(config, store, log);

  server.on('error', (err) => {
    log.error('HTTP 服务器错误', { error: (err as Error).message, stack: (err as Error).stack });
    process.exit(1);
  });

  server.listen(config.port, config.host, () => {
    const address = server.address();
    const actualPort = typeof address === 'object' && address ? address.port : config.port;
    log.info('图层变更消息服务启动完成', {
      host: config.host,
      port: actualPort,
      config: configPath,
      dataFile: config.dataFile,
      capacity: config.capacity,
      credentialTtlMs: config.credentialTtlMs,
      subscribers: config.subscribers.map((s) => `${s.id}(${s.label ?? s.id})`),
      publishers: config.publishers.map((p) => p.id),
    });
    // 验证脚本通过该行解析实际端口（配置 port=0 时由内核分配）
    console.log(`SERVICE_READY ${JSON.stringify({ port: actualPort, host: config.host, dataFile: config.dataFile })}`);
  });

  // 周期收敛过期凭据（正确性不依赖它：领取/确认时也会惰性判定）
  const sweeper = setInterval(() => {
    try {
      const n = store.sweepExpired();
      if (n > 0) log.info('过期凭据清扫完成', { expired: n });
    } catch (err) {
      log.error('凭据清扫失败', { error: (err as Error).message });
    }
  }, config.sweepIntervalMs);
  sweeper.unref();

  let shuttingDown = false;
  const shutdown = (signal: string): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    log.info(`收到 ${signal} 信号，开始优雅关闭`);
    clearInterval(sweeper);
    server.close(() => {
      try {
        store.close();
      } catch {
        /* ignore */
      }
      log.info('已关闭，进程退出');
      process.exit(0);
    });
    // 兜底：3 秒内未关闭则强制退出
    setTimeout(() => {
      try {
        store.close();
      } catch {
        /* ignore */
      }
      process.exit(1);
    }, 3000).unref();
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('uncaughtException', (err) => {
    log.error('uncaughtException', { error: err.message, stack: err.stack });
  });
  process.on('unhandledRejection', (reason) => {
    log.error('unhandledRejection', { reason: String(reason) });
  });
}

try {
  main();
} catch (err) {
  // 启动失败（如数据库含可能已舍入的历史版本而拒绝升级）：明确报错并以非 0 退出
  consoleLogger.error('服务启动失败', { error: (err as Error).message });
  process.exit(1);
}
