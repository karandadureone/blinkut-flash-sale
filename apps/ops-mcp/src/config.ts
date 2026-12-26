export function opsConfig() {
  return {
    prometheusUrl: (process.env.PROMETHEUS_URL || 'http://localhost:59090').replace(/\/$/, ''),
    lokiUrl: (process.env.LOKI_URL || 'http://localhost:53100').replace(/\/$/, ''),
    displayTimezone: process.env.DISPLAY_TIMEZONE || 'Asia/Kolkata',
    internalToken: process.env.INTERNAL_TOKEN || 'dev-internal-token-change-me',
    services: {
      catalog: (process.env.CATALOG_BASE_URL || 'http://localhost:53002').replace(/\/$/, ''),
      inventory: (process.env.INVENTORY_BASE_URL || 'http://localhost:53001').replace(/\/$/, ''),
      checkout: (process.env.CHECKOUT_BASE_URL || 'http://localhost:53003').replace(/\/$/, ''),
      notification: (process.env.NOTIFICATION_BASE_URL || 'http://localhost:53004').replace(/\/$/, ''),
      'mock-psp': (process.env.MOCK_PSP_BASE_URL || 'http://localhost:53006').replace(/\/$/, ''),
    } as Record<string, string>,
  };
}
