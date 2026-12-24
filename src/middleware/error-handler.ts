import type { NextFunction, Request, Response } from 'express';
import { config } from '../config.js';

interface HttpError extends Error {
  status?: number;
  type?: string;
}

export function notFoundHandler(_req: Request, res: Response): void {
  res.status(404).json({ error: 'Route not found' });
}

export function errorHandler(
  err: HttpError,
  _req: Request,
  res: Response,
  _next: NextFunction
): void {
  // Handle malformed JSON payloads from express.json() cleanly as 400
  if (err.type === 'entity.parse.failed' || err instanceof SyntaxError) {
    res.status(400).json({
      error: 'Invalid JSON request body',
    });
    return;
  }

  console.error('Unhandled API error:', err);

  const statusCode = err.status && err.status >= 400 && err.status < 600 ? err.status : 500;
  res.status(statusCode).json({
    error: statusCode === 500 ? 'Internal server error' : err.message,
    ...(config.NODE_ENV === 'development' && statusCode === 500
      ? { details: err.message }
      : {}),
  });
}
