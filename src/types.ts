/**
 * Shared TypeScript domain and response types.
 */

export interface SubmissionRecord {
  id: number;
  form_id: string;
  idempotency_key: string;
  email: string;
  data: Record<string, unknown> | null;
  /** ISO-8601 UTC timestamp string (e.g. "2026-12-24T07:00:00.123Z") */
  created_at: string;
}

/**
 * JSON event published to the `submissions` Kafka/Redpanda topic.
 * Intentionally excludes arbitrary `data` payload to keep the stream compact
 * and fast for downstream aggregations.
 */
export interface SubmissionEvent {
  form_id: string;
  idempotency_key: string;
  email: string;
  created_at: string;
}

export interface CreateSubmissionResult {
  duplicate: boolean;
  submission: SubmissionRecord;
}

export interface PaginatedResponse<T> {
  page: number;
  pageSize: number;
  total: number;
  totalPages: number;
  data: T[];
}

export interface HourlyFormStat {
  form_id: string;
  window_start: string;
  window_end: string;
  submission_count: number;
  updated_at: string;
}
