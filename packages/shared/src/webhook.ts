import { createHmac, timingSafeEqual } from 'node:crypto';

export interface WebhookVerification {
  valid: boolean;
  reason?: 'missing_header' | 'malformed_header' | 'timestamp_out_of_tolerance' | 'signature_mismatch';
  timestamp?: number;
}

export function webhookSignature(secret: string, timestamp: number | string, rawBody: string | Buffer): string {
  return createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
}

export function signWebhook(secret: string, rawBody: string | Buffer, timestamp = Math.floor(Date.now() / 1000)): string {
  return `t=${timestamp},v1=${webhookSignature(secret, timestamp, rawBody)}`;
}

export function parseSignatureHeader(header: string): { timestamp?: number; signatures: string[] } {
  let timestamp: number | undefined;
  const signatures: string[] = [];
  for (const part of header.split(',')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    const value = part.slice(idx + 1).trim();
    if (key === 't' && /^\d+$/.test(value)) timestamp = Number.parseInt(value, 10);
    if (key === 'v1' && /^[0-9a-fA-F]+$/.test(value)) signatures.push(value.toLowerCase());
  }
  return { timestamp, signatures };
}

export function verifyWebhookSignature(
  header: string | undefined | null,
  rawBody: string | Buffer,
  secret: string,
  opts: { toleranceSeconds?: number; nowSeconds?: number } = {},
): WebhookVerification {
  if (!header) return { valid: false, reason: 'missing_header' };
  const { timestamp, signatures } = parseSignatureHeader(header);
  if (timestamp === undefined || signatures.length === 0) return { valid: false, reason: 'malformed_header' };

  const tolerance = opts.toleranceSeconds ?? 300;
  const now = opts.nowSeconds ?? Math.floor(Date.now() / 1000);
  if (Math.abs(now - timestamp) > tolerance) {
    return { valid: false, reason: 'timestamp_out_of_tolerance', timestamp };
  }

  const expected = Buffer.from(webhookSignature(secret, timestamp, rawBody), 'hex');
  for (const sig of signatures) {
    const candidate = Buffer.from(sig, 'hex');
    if (candidate.length === expected.length && timingSafeEqual(candidate, expected)) {
      return { valid: true, timestamp };
    }
  }
  return { valid: false, reason: 'signature_mismatch', timestamp };
}
