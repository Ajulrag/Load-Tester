import type { ResultSetHeader, RowDataPacket } from 'mysql2/promise';
import { pool } from '../db.js';
import type { CreateSubmissionInput } from '../schemas.js';
import type { HourlyFormStat, PaginatedResponse, SubmissionRecord } from '../types.js';

interface SubmissionRow extends RowDataPacket {
  id: number;
  form_id: string;
  idempotency_key: string;
  email: string;
  data: Record<string, unknown> | string | null;
  created_at: Date | string;
}

interface CountRow extends RowDataPacket {
  total: number;
}

interface HourlyStatRow extends RowDataPacket {
  form_id: string;
  window_start: Date | string;
  window_end: Date | string;
  submission_count: number;
  updated_at: Date | string;
}

interface MySqlErrorLike {
  code?: string;
  errno?: number;
}

function isDuplicateKeyError(err: unknown): boolean {
  if (typeof err !== 'object' || err === null) return false;
  const mysqlErr = err as MySqlErrorLike;
  return mysqlErr.code === 'ER_DUP_ENTRY' || mysqlErr.errno === 1062;
}

function toIsoUtc(value: Date | string): string {
  if (value instanceof Date) return value.toISOString();
  // MySQL DATETIME(3) string without zone ("YYYY-MM-DD HH:mm:ss.SSS") -> UTC ISO
  const normalized = value.includes('T') ? value : value.replace(' ', 'T');
  return normalized.endsWith('Z') ? normalized : `${normalized}Z`;
}

function parseJsonColumn(value: Record<string, unknown> | string | null): Record<string, unknown> | null {
  if (value === null) return null;
  if (typeof value === 'string') {
    try {
      return JSON.parse(value) as Record<string, unknown>;
    } catch {
      return null;
    }
  }
  return value;
}

function mapSubmissionRow(row: SubmissionRow): SubmissionRecord {
  return {
    id: Number(row.id),
    form_id: row.form_id,
    idempotency_key: row.idempotency_key,
    email: row.email,
    data: parseJsonColumn(row.data),
    created_at: toIsoUtc(row.created_at),
  };
}

/**
 * Formats a JS Date into MySQL DATETIME(3) UTC format: "YYYY-MM-DD HH:mm:ss.SSS".
 */
function toMySqlDateTimeUtc(date: Date): string {
  return date.toISOString().slice(0, 23).replace('T', ' ');
}

export type InsertResult =
  | { inserted: true; submission: SubmissionRecord }
  | { inserted: false; submission: SubmissionRecord };

/**
 * Concurrency-safe insert using MySQL's UNIQUE index on `idempotency_key`.
 *
 * Why NOT SELECT-then-INSERT?
 *   Under concurrent requests carrying the same key, two workers can both see
 *   0 rows in SELECT and then race into INSERT (classic TOCTOU bug). Inserting
 *   directly lets InnoDB's unique-index lock arbitrate atomically in a single
 *   round trip for the common (new submission) path.
 */
export async function insertSubmissionIdempotent(
  input: CreateSubmissionInput
): Promise<InsertResult> {
  const now = new Date();
  const createdAtSql = toMySqlDateTimeUtc(now);
  const createdAtIso = now.toISOString();
  const payloadJson = JSON.stringify(input.data ?? {});

  try {
    const [result] = await pool.execute<ResultSetHeader>(
      `INSERT INTO submissions (form_id, idempotency_key, email, data, created_at)
       VALUES (?, ?, ?, ?, ?)`,
      [input.form_id, input.idempotency_key, input.email, payloadJson, createdAtSql]
    );

    return {
      inserted: true,
      submission: {
        id: Number(result.insertId),
        form_id: input.form_id,
        idempotency_key: input.idempotency_key,
        email: input.email,
        data: input.data ?? {},
        created_at: createdAtIso,
      },
    };
  } catch (err) {
    if (!isDuplicateKeyError(err)) {
      throw err;
    }

    const existing = await findByIdempotencyKey(input.idempotency_key);
    if (!existing) {
      // Virtually impossible unless the winning row was concurrently deleted.
      throw new Error(
        `Duplicate key conflict for "${input.idempotency_key}", but existing row was not found`
      );
    }

    return {
      inserted: false,
      submission: existing,
    };
  }
}

export async function findByIdempotencyKey(
  idempotencyKey: string
): Promise<SubmissionRecord | null> {
  const [rows] = await pool.execute<SubmissionRow[]>(
    `SELECT id, form_id, idempotency_key, email, data, created_at
     FROM submissions
     WHERE idempotency_key = ?
     LIMIT 1`,
    [idempotencyKey]
  );

  const row = rows[0];
  return row ? mapSubmissionRow(row) : null;
}

/**
 * Returns newest-first submissions for a form using the composite index
 * (form_id, created_at DESC, id DESC) so MySQL avoids filesorts.
 */
export async function listSubmissionsByForm(
  formId: string,
  page: number,
  pageSize: number
): Promise<PaginatedResponse<SubmissionRecord>> {
  const offset = (page - 1) * pageSize;

  // NOTE: LIMIT and OFFSET are passed as integer literals after Zod validation
  // because some MySQL 8 prepared-statement versions reject bound LIMIT/OFFSET
  // parameters inside `pool.execute`.
  const safeLimit = Math.trunc(pageSize);
  const safeOffset = Math.trunc(offset);

  const [[countRows], [rows]] = await Promise.all([
    pool.execute<CountRow[]>(
      `SELECT COUNT(*) AS total
       FROM submissions
       WHERE form_id = ?`,
      [formId]
    ),
    pool.execute<SubmissionRow[]>(
      `SELECT id, form_id, idempotency_key, email, data, created_at
       FROM submissions
       WHERE form_id = ?
       ORDER BY created_at DESC, id DESC
       LIMIT ${safeLimit} OFFSET ${safeOffset}`,
      [formId]
    ),
  ]);

  const total = Number(countRows[0]?.total ?? 0);
  const totalPages = total === 0 ? 0 : Math.ceil(total / pageSize);

  return {
    page,
    pageSize,
    total,
    totalPages,
    data: rows.map(mapSubmissionRow),
  };
}

/**
 * Reads live hourly rollup counts produced by Apache Flink from MySQL.
 */
export async function getHourlyStatsByForm(formId: string): Promise<HourlyFormStat[]> {
  const [rows] = await pool.execute<HourlyStatRow[]>(
    `SELECT form_id, window_start, window_end, submission_count, updated_at
     FROM form_hourly_counts
     WHERE form_id = ?
     ORDER BY window_start DESC
     LIMIT 168`,
    [formId]
  );

  return rows.map((row) => ({
    form_id: row.form_id,
    window_start: toIsoUtc(row.window_start),
    window_end: toIsoUtc(row.window_end),
    submission_count: Number(row.submission_count),
    updated_at: toIsoUtc(row.updated_at),
  }));
}
