import { z } from 'zod';

/**
 * Validation schema for POST /submissions.
 * Trims string fields so whitespace-only values are rejected as empty.
 */
export const createSubmissionSchema = z.object({
  form_id: z
    .string({ required_error: 'form_id is required' })
    .trim()
    .min(1, 'form_id must not be empty')
    .max(128, 'form_id must be at most 128 characters'),
  idempotency_key: z
    .string({ required_error: 'idempotency_key is required' })
    .trim()
    .min(1, 'idempotency_key must not be empty')
    .max(255, 'idempotency_key must be at most 255 characters'),
  email: z
    .string({ required_error: 'email is required' })
    .trim()
    .email('email must be a valid email address')
    .max(320, 'email must be at most 320 characters'),
  data: z.record(z.unknown()).optional().default({}),
});

export const formIdParamSchema = z.object({
  form_id: z.string().trim().min(1, 'form_id is required').max(128),
});

export const paginationQuerySchema = z.object({
  page: z.coerce
    .number()
    .int('page must be an integer')
    .min(1, 'page must be >= 1')
    .default(1),
});

export type CreateSubmissionInput = z.infer<typeof createSubmissionSchema>;
