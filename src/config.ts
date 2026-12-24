import dotenv from 'dotenv';
import { z } from 'zod';

dotenv.config();

const envSchema = z.object({
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
  REQUEST_LOG: z
    .string()
    .optional()
    .transform((v) => v === 'true'),

  // MySQL connection pool
  DB_HOST: z.string().min(1).default('127.0.0.1'),
  DB_PORT: z.coerce.number().int().min(1).max(65535).default(3306),
  DB_USER: z.string().min(1).default('appuser'),
  DB_PASSWORD: z.string().default('apppassword'),
  DB_NAME: z.string().min(1).default('submissions_db'),
  DB_POOL_LIMIT: z.coerce.number().int().min(1).max(200).default(30),

  // Redpanda / Kafka
  KAFKA_BROKERS: z
    .string()
    .min(1)
    .default('localhost:9092')
    .transform((raw) =>
      raw
        .split(',')
        .map((b) => b.trim())
        .filter(Boolean)
    ),
  KAFKA_CLIENT_ID: z.string().min(1).default('submissions-api'),
  KAFKA_TOPIC: z.string().min(1).default('submissions'),

  // API defaults
  DEFAULT_PAGE_SIZE: z.coerce.number().int().min(1).max(100).default(10),
});

const parsed = envSchema.safeParse(process.env);

if (!parsed.success) {
  console.error('Invalid environment configuration:', parsed.error.flatten().fieldErrors);
  process.exit(1);
}

export const config = parsed.data;
