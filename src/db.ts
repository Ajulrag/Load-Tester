import mysql from 'mysql2/promise';
import { config } from './config.js';

/**
 * Shared MySQL connection pool.
 *
 * Key settings:
 * - timezone: 'Z' ensures DATETIME(3) values are read/written strictly as UTC,
 *   matching Flink's `table.local-time-zone = 'UTC'` window boundaries.
 * - waitForConnections + queueLimit: queues bursts gracefully during the 100k
 *   load test instead of immediately failing requests.
 */
export const pool = mysql.createPool({
  host: config.DB_HOST,
  port: config.DB_PORT,
  user: config.DB_USER,
  password: config.DB_PASSWORD,
  database: config.DB_NAME,
  connectionLimit: config.DB_POOL_LIMIT,
  waitForConnections: true,
  queueLimit: 0,
  timezone: 'Z',
  decimalNumbers: true,
});

export async function verifyDatabaseConnection(): Promise<void> {
  const conn = await pool.getConnection();
  try {
    await conn.ping();
  } finally {
    conn.release();
  }
}

export async function closeDatabase(): Promise<void> {
  await pool.end();
}
