import { getCorrelationId } from './correlation';

export type ErrorCode =
  | 'VALIDATION_ERROR'
  | 'UNAUTHORIZED'
  | 'FORBIDDEN'
  | 'NOT_FOUND'
  | 'IDEMPOTENCY_KEY_REQUIRED'
  | 'IDEMPOTENCY_CONFLICT'
  | 'PRODUCT_NOT_FOUND'
  | 'STORE_NOT_FOUND'
  | 'SOLD_OUT'
  | 'RESERVATION_NOT_FOUND'
  | 'RESERVATION_EXPIRED'
  | 'RESERVATION_NOT_ACTIVE'
  | 'RESERVATION_ALREADY_USED'
  | 'ORDER_NOT_FOUND'
  | 'RATE_LIMITED'
  | 'LOAD_SHED'
  | 'WAITING_ROOM_REQUIRED'
  | 'WAITING_ROOM_INVALID_TOKEN'
  | 'PAYMENT_AMOUNT_MISMATCH'
  | 'UNKNOWN_PAYMENT'
  | 'DEPENDENCY_UNAVAILABLE'
  | 'INTERNAL_ERROR';

export class AppError extends Error {
  readonly statusCode: number;
  readonly code: ErrorCode | string;
  readonly retryAfterSeconds?: number;
  readonly details?: unknown;

  constructor(
    statusCode: number,
    code: ErrorCode | string,
    message: string,
    opts: { retryAfterSeconds?: number; details?: unknown } = {},
  ) {
    super(message);
    this.name = 'AppError';
    this.statusCode = statusCode;
    this.code = code;
    this.retryAfterSeconds = opts.retryAfterSeconds;
    this.details = opts.details;
  }
}

export interface ErrorBody {
  error: {
    code: string;
    message: string;
    correlation_id: string;
    details?: unknown;
  };
}

export function errorBody(code: string, message: string, details?: unknown): ErrorBody {
  return {
    error: {
      code,
      message,
      correlation_id: getCorrelationId() ?? 'unknown',
      ...(details !== undefined ? { details } : {}),
    },
  };
}

export function isAppError(err: unknown): err is AppError {
  return err instanceof AppError;
}
