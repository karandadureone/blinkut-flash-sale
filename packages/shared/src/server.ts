import { randomUUID } from 'node:crypto';
import Fastify, { type FastifyError, type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import { ZodError } from 'zod';
import { normalizeCorrelationId, setCorrelation } from './correlation';
import { AppError, errorBody, isAppError } from './errors';
import { createLogger } from './logger';
import {
  httpErrorsTotal,
  httpRequestDuration,
  httpRequestsTotal,
  metricsContentType,
  metricsText,
} from './metrics';
import './types';

export interface CreateAppOptions {
  service: string;
  readyCheck?: () => Promise<boolean>;
  logLevel?: string;
}

function routeLabel(request: FastifyRequest): string {
  const route = (request as FastifyRequest & { routeOptions?: { url?: string } }).routeOptions;
  return route?.url ?? 'unmatched';
}

function extractFastifyValidationMessage(error: FastifyError): string {
  return error.validation ? error.message : '';
}

export function createApp(opts: CreateAppOptions): FastifyInstance {
  const { service } = opts;
  const logger = createLogger(service, opts.logLevel);
  const app = Fastify({
    loggerInstance: logger,
    genReqId: (req) => normalizeCorrelationId(req.headers['x-correlation-id']) ?? randomUUID(),
    disableRequestLogging: true,
    trustProxy: true,
    bodyLimit: 1024 * 1024,
    requestTimeout: 20_000,
  });

  app.addHook('onRequest', async (request: FastifyRequest, reply: FastifyReply) => {
    const id = String(request.id);
    setCorrelation(id);
    reply.header('x-correlation-id', id);
    (request as FastifyRequest & { _startHr?: bigint })._startHr = process.hrtime.bigint();
  });

  app.addHook('onResponse', async (request: FastifyRequest, reply: FastifyReply) => {
    const id = String(request.id);
    setCorrelation(id);
    const start = (request as FastifyRequest & { _startHr?: bigint })._startHr ?? process.hrtime.bigint();
    const seconds = Number(process.hrtime.bigint() - start) / 1e9;
    const route = routeLabel(request);
    const status = String(reply.statusCode);
    const labels = { service, method: request.method, route, status };
    httpRequestsTotal.inc(labels);
    httpRequestDuration.observe(labels, seconds);
    if (reply.statusCode >= 400) httpErrorsTotal.inc(labels);

    if (route === '/metrics' || route === '/healthz' || route === '/readyz') return;
    const fields = {
      method: request.method,
      route,
      status: reply.statusCode,
      latency_ms: Math.round(seconds * 1000 * 100) / 100,
      user_id: request.userId,
    };
    if (reply.statusCode >= 500) request.log.error(fields, 'request completed with server error');
    else request.log.info(fields, 'request completed');
  });

  app.get('/healthz', async () => ({ status: 'ok', service }));
  app.get('/readyz', async (_request, reply) => {
    if (!opts.readyCheck) return { status: 'ready', service };
    try {
      const ready = await opts.readyCheck();
      if (!ready) return reply.code(503).send({ status: 'not_ready', service });
      return { status: 'ready', service };
    } catch {
      return reply.code(503).send({ status: 'not_ready', service });
    }
  });
  app.get('/metrics', async (_request, reply) => {
    reply.header('content-type', metricsContentType());
    return metricsText();
  });

  app.setNotFoundHandler((request, reply) => {
    setCorrelation(String(request.id));
    void reply.code(404).send(errorBody('NOT_FOUND', `Route ${request.method} ${request.url} not found`));
  });

  app.setErrorHandler((error: FastifyError | AppError | ZodError | Error, request, reply) => {
    setCorrelation(String(request.id));
    if (isAppError(error)) {
      if (error.retryAfterSeconds !== undefined) {
        reply.header('Retry-After', String(Math.max(1, Math.ceil(error.retryAfterSeconds))));
      }
      void reply
        .code(error.statusCode)
        .send(errorBody(error.code, error.message, error.details));
      return;
    }
    if (error instanceof ZodError) {
      void reply.code(400).send(
        errorBody(
          'VALIDATION_ERROR',
          'Request validation failed',
          error.issues.map((i) => ({ path: i.path.join('.'), message: i.message })),
        ),
      );
      return;
    }
    const fastifyError = error as FastifyError;
    if (fastifyError.validation) {
      void reply
        .code(400)
        .send(errorBody('VALIDATION_ERROR', extractFastifyValidationMessage(fastifyError) || 'Request validation failed'));
      return;
    }
    const code = (fastifyError as FastifyError & { code?: string }).code;
    if (
      fastifyError.statusCode === 400 ||
      code === 'FST_ERR_CTP_INVALID_JSON_BODY' ||
      code === 'FST_ERR_CTP_EMPTY_JSON_BODY' ||
      code === 'FST_ERR_CTP_INVALID_CONTENT_LENGTH'
    ) {
      void reply.code(400).send(errorBody('VALIDATION_ERROR', 'Malformed request body'));
      return;
    }
    request.log.error({ err: { name: error.name, message: error.message, code } }, 'unhandled request error');
    void reply.code(500).send(errorBody('INTERNAL_ERROR', 'Unexpected internal error'));
  });

  return app as unknown as FastifyInstance;
}

export async function startApp(app: FastifyInstance, port: number, host = '0.0.0.0'): Promise<void> {
  await app.listen({ port, host });
}
