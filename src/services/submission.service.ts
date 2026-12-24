import { config } from '../config.js';
import { publishSubmissionEvent } from '../kafka.js';
import {
  getHourlyStatsByForm,
  insertSubmissionIdempotent,
  listSubmissionsByForm,
} from '../repositories/submission.repo.js';
import type { CreateSubmissionInput } from '../schemas.js';
import type {
  CreateSubmissionResult,
  HourlyFormStat,
  PaginatedResponse,
  SubmissionRecord,
} from '../types.js';

/**
 * Handles submission creation with concurrency-safe deduplication and
 * conditional event publishing.
 *
 * Production note (Dual-Write Problem):
 *   Here we commit to MySQL and then publish to Redpanda/Kafka. If the process
 *   crashes right between those two calls, the row exists in MySQL but no event
 *   reaches Flink. In a strict production environment, solve this with the
 *   Transactional Outbox pattern (insert row + outbox event in one MySQL
 *   transaction, then relay via Debezium CDC or a polling worker).
 */
export async function createSubmission(
  input: CreateSubmissionInput
): Promise<CreateSubmissionResult> {
  const result = await insertSubmissionIdempotent(input);

  // CRITICAL: Only publish newly created submissions to Kafka so duplicate
  // retries never inflate Flink's hourly submission counts.
  if (result.inserted) {
    await publishSubmissionEvent({
      form_id: result.submission.form_id,
      idempotency_key: result.submission.idempotency_key,
      email: result.submission.email,
      created_at: result.submission.created_at,
    });
  }

  return {
    duplicate: !result.inserted,
    submission: result.submission,
  };
}

export async function getFormSubmissions(
  formId: string,
  page: number
): Promise<PaginatedResponse<SubmissionRecord>> {
  return listSubmissionsByForm(formId, page, config.DEFAULT_PAGE_SIZE);
}

export async function getFormHourlyStats(formId: string): Promise<{
  form_id: string;
  total_counted: number;
  windows: HourlyFormStat[];
}> {
  const windows = await getHourlyStatsByForm(formId);
  const totalCounted = windows.reduce((sum, w) => sum + w.submission_count, 0);

  return {
    form_id: formId,
    total_counted: totalCounted,
    windows,
  };
}
