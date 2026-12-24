import { Request, Response, NextFunction } from 'express';
import { env } from '../config/env.js';

export const errorHandler = (
  err: any,
  req: Request,
  res: Response,
  next: NextFunction
): void => {
  // ioredis command timeouts mean Redis is unreachable: report unavailability, not a bug.
  const redisDown = typeof err.message === 'string' && err.message.includes('Command timed out');
  // KafkaJS errors carry no HTTP status. A broker we cannot reach means the event was
  // NOT accepted: tell the client to retry rather than report a server bug.
  const brokerDown = typeof err.name === 'string' && err.name.startsWith('KafkaJS');
  const statusCode = redisDown || brokerDown ? 503 : err.status || err.statusCode || 500;
  if (brokerDown) res.setHeader('Retry-After', '5');
  const isProd = env.NODE_ENV === 'production';

  // Log the error (we can update this later to structured JSON logging)
  console.error('💥 Unhandled Error:', {
    message: err.message,
    stack: isProd ? undefined : err.stack,
    path: req.path,
    method: req.method,
  });

  res.status(statusCode).json({
    status: 'error',
    message: err.message || 'Internal Server Error',
    ...(isProd ? {} : { stack: err.stack }),
  });
};
