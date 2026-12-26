import { timingSafeEqual } from 'node:crypto';
import type { FastifyReply, FastifyRequest } from 'fastify';
import jwt from 'jsonwebtoken';
import { AppError } from './errors';

export interface UserTokenPayload {
  sub: string;
  typ: 'user';
}

export interface AdmissionTokenPayload {
  sub: string;
  typ: 'admission';
  store_id: string;
  product_id: string;
}

export function signUserToken(userId: string, secret: string, ttlSeconds = 86_400): string {
  return jwt.sign({ sub: userId, typ: 'user' }, secret, {
    algorithm: 'HS256',
    audience: 'blinkut-user',
    expiresIn: ttlSeconds,
  });
}

export function verifyUserToken(token: string, secret: string): UserTokenPayload {
  try {
    const payload = jwt.verify(token, secret, { algorithms: ['HS256'], audience: 'blinkut-user' });
    if (typeof payload === 'string' || payload.typ !== 'user' || typeof payload.sub !== 'string') {
      throw new Error('Malformed user token');
    }
    return { sub: payload.sub, typ: 'user' };
  } catch {
    throw new AppError(401, 'UNAUTHORIZED', 'Missing or invalid bearer token');
  }
}

export function signAdmissionToken(payload: Omit<AdmissionTokenPayload, 'typ'>, secret: string, ttlSeconds: number): string {
  return jwt.sign({ ...payload, typ: 'admission' }, secret, {
    algorithm: 'HS256',
    audience: 'blinkut-admission',
    expiresIn: ttlSeconds,
  });
}

export function verifyAdmissionToken(token: string, secret: string): AdmissionTokenPayload {
  try {
    const payload = jwt.verify(token, secret, { algorithms: ['HS256'], audience: 'blinkut-admission' });
    if (typeof payload === 'string' || payload.typ !== 'admission' || typeof payload.sub !== 'string') {
      throw new Error('Malformed admission token');
    }
    return {
      sub: payload.sub,
      typ: 'admission',
      store_id: String(payload.store_id),
      product_id: String(payload.product_id),
    };
  } catch {
    throw new AppError(401, 'WAITING_ROOM_INVALID_TOKEN', 'Missing or invalid waiting-room admission token');
  }
}

export function makeUserAuth(secret: string): (request: FastifyRequest, reply: FastifyReply) => Promise<void> {
  return async (request: FastifyRequest, _reply: FastifyReply) => {
    const header = request.headers.authorization;
    if (!header || !header.startsWith('Bearer ')) {
      throw new AppError(401, 'UNAUTHORIZED', 'Missing Authorization: Bearer <token> header');
    }
    const token = header.slice('Bearer '.length).trim();
    const payload = verifyUserToken(token, secret);
    request.userId = payload.sub;
  };
}

export function constantTimeEquals(a: string, b: string): boolean {
  const ba = Buffer.from(a);
  const bb = Buffer.from(b);
  if (ba.length !== bb.length) return false;
  return timingSafeEqual(ba, bb);
}

export function requireInternal(request: FastifyRequest, expectedToken: string): void {
  const provided = request.headers['x-internal-token'];
  const token = Array.isArray(provided) ? provided[0] : provided;
  if (!token || !constantTimeEquals(token, expectedToken)) {
    throw new AppError(401, 'UNAUTHORIZED', 'Missing or invalid internal service token');
  }
}

export function requireUserId(request: FastifyRequest): string {
  if (!request.userId) throw new AppError(401, 'UNAUTHORIZED', 'Authentication required');
  return request.userId;
}

export function headerString(request: FastifyRequest, name: string): string | undefined {
  const value = request.headers[name.toLowerCase()];
  if (Array.isArray(value)) return value[0];
  return typeof value === 'string' ? value : undefined;
}
