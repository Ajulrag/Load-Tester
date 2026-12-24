import express, { type Express } from 'express';
import { config } from './config.js';
import { pool } from './db.js';
import { errorHandler, notFoundHandler } from './middleware/error-handler.js';
import { submissionsRouter } from './routes/submissions.routes.js';

/**
 * Creates the Express application without binding a port so it can be reused
 * cleanly by tests or custom entrypoints.
 */
export function createApp(): Express {
  const app = express();

  app.disable('x-powered-by');
  app.use(express.json({ limit: '100kb' }));

  // Optional lightweight request logger (disabled by default so stdout does
  // not become a bottleneck during the 100k load test).
  if (config.REQUEST_LOG) {
    app.use((req, res, next) => {
      const start = Date.now();
      res.on('finish', () => {
        console.log(`${req.method} ${req.originalUrl} -> ${res.statusCode} (${Date.now() - start}ms)`);
      });
      next();
    });
  }

  // Liveness + DB readiness probe
  app.get('/health', async (_req, res) => {
    try {
      await pool.query('SELECT 1');
      res.status(200).json({ status: 'ok', database: 'connected' });
    } catch {
      res.status(503).json({ status: 'degraded', database: 'disconnected' });
    }
  });

  app.use(submissionsRouter);
  app.use(notFoundHandler);
  app.use(errorHandler);

  return app;
}
