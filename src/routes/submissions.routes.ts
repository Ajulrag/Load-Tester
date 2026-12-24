import { Router, type Request, type Response, type NextFunction } from 'express';
import {
  createSubmissionSchema,
  formIdParamSchema,
  paginationQuerySchema,
} from '../schemas.js';
import {
  createSubmission,
  getFormHourlyStats,
  getFormSubmissions,
} from '../services/submission.service.js';

export const submissionsRouter = Router();

/**
 * Wraps async Express 4 handlers so rejected promises flow cleanly into the
 * centralized error middleware instead of crashing the process.
 */
function asyncHandler(
  fn: (req: Request, res: Response, next: NextFunction) => Promise<void>
) {
  return (req: Request, res: Response, next: NextFunction): void => {
    void fn(req, res, next).catch(next);
  };
}

/**
 * POST /submissions
 * - Validates input with Zod (400 on failure)
 * - Inserts atomically into MySQL (UNIQUE idempotency_key)
 * - New record  -> 201 Created + publishes event to Kafka topic `submissions`
 * - Duplicate   -> 200 OK + X-Duplicate: true + { duplicate: true, ... } (no Kafka publish)
 */
submissionsRouter.post(
  '/submissions',
  asyncHandler(async (req, res) => {
    const parsed = createSubmissionSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: 'Validation failed',
        details: parsed.error.flatten().fieldErrors,
      });
      return;
    }

    const result = await createSubmission(parsed.data);

    if (result.duplicate) {
      res.setHeader('X-Duplicate', 'true');
      res.status(200).json({
        duplicate: true,
        ...result.submission,
      });
      return;
    }

    res.setHeader('X-Duplicate', 'false');
    res.status(201).json({
      duplicate: false,
      ...result.submission,
    });
  })
);

/**
 * GET /forms/:form_id/submissions?page=1
 * Returns submissions paginated at 10 per page, newest first.
 */
submissionsRouter.get(
  '/forms/:form_id/submissions',
  asyncHandler(async (req, res) => {
    const params = formIdParamSchema.safeParse(req.params);
    if (!params.success) {
      res.status(400).json({
        error: 'Invalid form_id',
        details: params.error.flatten().fieldErrors,
      });
      return;
    }

    const query = paginationQuerySchema.safeParse(req.query);
    if (!query.success) {
      res.status(400).json({
        error: 'Invalid query parameters',
        details: query.error.flatten().fieldErrors,
      });
      return;
    }

    const paginated = await getFormSubmissions(params.data.form_id, query.data.page);
    res.status(200).json(paginated);
  })
);

/**
 * GET /forms/:form_id/stats
 * Bonus demo endpoint reading live hourly aggregations written by Apache Flink.
 */
submissionsRouter.get(
  '/forms/:form_id/stats',
  asyncHandler(async (req, res) => {
    const params = formIdParamSchema.safeParse(req.params);
    if (!params.success) {
      res.status(400).json({
        error: 'Invalid form_id',
        details: params.error.flatten().fieldErrors,
      });
      return;
    }

    const stats = await getFormHourlyStats(params.data.form_id);
    res.status(200).json(stats);
  })
);
