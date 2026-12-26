import pino, { type Logger, type LoggerOptions } from 'pino';
import { getCorrelationId } from './correlation';

export function loggerOptions(service: string, level = process.env.LOG_LEVEL || 'info'): LoggerOptions {
  return {
    level,
    base: { service },
    timestamp: pino.stdTimeFunctions.isoTime,
    formatters: {
      level(label) {
        return { level: label };
      },
    },
    mixin() {
      const id = getCorrelationId();
      return id ? { correlation_id: id } : {};
    },
    redact: {
      paths: [
        'req.headers.authorization',
        'req.headers["x-internal-token"]',
        'req.headers["x-signature"]',
        'headers.authorization',
        'headers["x-internal-token"]',
        'headers["x-signature"]',
        'token',
        'secret',
        'rawBody',
        '*.token',
        '*.secret',
      ],
      censor: '[REDACTED]',
    },
  };
}

export function createLogger(service: string, level?: string): Logger {
  return pino(loggerOptions(service, level));
}
