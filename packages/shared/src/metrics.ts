import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';

export const registry = new Registry();

collectDefaultMetrics({ register: registry, prefix: 'blinkut_' });

function counter(name: string, help: string, labelNames: string[]): Counter<string> {
  return new Counter({ name, help, labelNames, registers: [registry] });
}

function gauge(name: string, help: string, labelNames: string[]): Gauge<string> {
  return new Gauge({ name, help, labelNames, registers: [registry] });
}

export const httpRequestsTotal = counter('http_requests_total', 'HTTP requests by service, route and status', [
  'service',
  'method',
  'route',
  'status',
]);
export const httpRequestDuration = new Histogram({
  name: 'http_request_duration_seconds',
  help: 'HTTP request latency in seconds',
  labelNames: ['service', 'method', 'route', 'status'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2, 5],
  registers: [registry],
});
export const httpErrorsTotal = counter('http_errors_total', 'HTTP error responses (status >= 400)', [
  'service',
  'method',
  'route',
  'status',
]);

export const domain = {
  reservationsCreated: counter('reservations_created_total', 'Reservations successfully created', ['service']),
  reservationsRejected: counter('reservations_rejected_total', 'Reserve requests rejected', ['service', 'reason']),
  reservationTransitions: counter('reservation_transitions_total', 'Reservation state transitions', [
    'service',
    'status',
    'reason',
  ]),
  orderTransitions: counter('order_transitions_total', 'Order state transitions', ['service', 'status', 'reason']),
  webhookEvents: counter('webhook_events_total', 'Payment webhook handling outcomes', ['service', 'result']),
  sagaErrors: counter('saga_errors_total', 'Checkout saga step errors', ['service', 'reason']),
  outboxPublished: counter('outbox_published_total', 'Outbox events published', ['service', 'topic']),
  outboxUnpublished: gauge('outbox_unpublished', 'Unpublished outbox rows', ['service']),
  outboxLagSeconds: gauge('outbox_lag_seconds', 'Age in seconds of oldest unpublished outbox row', ['service']),
  eventsProcessed: counter('events_processed_total', 'Consumer event handling outcomes', ['service', 'topic', 'result']),
  dlqEvents: counter('dlq_events_total', 'Events routed to a dead-letter topic', ['service', 'topic']),
  rateLimited: counter('rate_limited_total', 'Requests rejected by spike protection', ['service', 'reason']),
  circuitBreakerTransitions: counter('circuit_breaker_transitions_total', 'Dependency circuit breaker state transitions', [
    'service',
    'dependency',
    'state',
  ]),
  waitingRoom: counter('waiting_room_requests_total', 'Waiting-room admission decisions', ['service', 'result']),
  cacheRequests: counter('catalog_cache_requests_total', 'Catalog cache outcomes', ['service', 'result']),
  pspIntents: counter('psp_payment_intents_total', 'Mock PSP intents created', ['service', 'outcome']),
  pspWebhookDeliveries: counter('psp_webhook_deliveries_total', 'Mock PSP webhook delivery attempts', [
    'service',
    'result',
  ]),
  notifications: counter('notifications_created_total', 'Notifications created', ['service', 'type']),
  dbPoolConnections: gauge('db_pool_connections', 'Postgres pool connections by state', ['service', 'state']),
};

export async function metricsText(): Promise<string> {
  return registry.metrics();
}

export function metricsContentType(): string {
  return registry.contentType;
}
