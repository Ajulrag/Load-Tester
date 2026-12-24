/**
 * Standalone high-concurrency load test for POST /submissions.
 *
 * Defaults:
 *   - 100,000 total requests
 *   -  80,000 unique idempotency_keys
 *   -  20,000 duplicate idempotency_keys (reused from the unique batch & shuffled
 *             to deliberately trigger concurrent ER_DUP_ENTRY races)
 *   -      64 concurrent workers with pooled HTTP keep-alive connections
 *
 * Usage:
 *   npm run load-test
 *   npm run load-test -- --total 10000 --unique 8000 --concurrency 50
 *   API_URL=http://127.0.0.1:3000 LOAD_CONCURRENCY=100 npm run load-test
 */

import { performance } from 'node:perf_hooks';
import { Agent, fetch } from 'undici';

interface LoadConfig {
  apiUrl: string;
  total: number;
  unique: number;
  concurrency: number;
}

interface RequestItem {
  form_id: string;
  idempotency_key: string;
  email: string;
  data: { name: string; message: string; seq: number };
}

const FORMS = [
  { id: 'contact-form', weight: 0.5 },
  { id: 'signup-form', weight: 0.3 },
  { id: 'feedback-form', weight: 0.2 },
] as const;

function parsePositiveInt(raw: string | undefined, fallback: number, name: string): number {
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0) {
    throw new Error(`Invalid ${name}: "${raw}" (expected a positive integer)`);
  }
  return n;
}

function parseConfig(): LoadConfig {
  const args = process.argv.slice(2);
  const flagMap = new Map<string, string>();

  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (!arg?.startsWith('--')) continue;
    const eqIdx = arg.indexOf('=');
    if (eqIdx !== -1) {
      flagMap.set(arg.slice(2, eqIdx), arg.slice(eqIdx + 1));
    } else {
      const next = args[i + 1];
      if (next !== undefined && !next.startsWith('--')) {
        flagMap.set(arg.slice(2), next);
        i += 1;
      }
    }
  }

  const apiUrl = (flagMap.get('url') ?? process.env.API_URL ?? 'http://127.0.0.1:3000').replace(
    /\/+$/,
    ''
  );
  const total = parsePositiveInt(
    flagMap.get('total') ?? process.env.LOAD_TOTAL,
    100_000,
    'total'
  );
  const unique = parsePositiveInt(
    flagMap.get('unique') ?? process.env.LOAD_UNIQUE,
    Math.min(80_000, total),
    'unique'
  );
  const concurrency = parsePositiveInt(
    flagMap.get('concurrency') ?? process.env.LOAD_CONCURRENCY,
    64,
    'concurrency'
  );

  if (unique > total) {
    throw new Error(`unique (${unique}) cannot exceed total (${total})`);
  }

  return { apiUrl, total, unique, concurrency };
}

function pickFormId(index: number): string {
  // Deterministic weighted distribution across forms so every run looks rich
  const bucket = (index % 10) / 10;
  let cumulative = 0;
  for (const form of FORMS) {
    cumulative += form.weight;
    if (bucket < cumulative) return form.id;
  }
  return FORMS[0].id;
}

/**
 * Generates the exact request list (unique + duplicates) and Fisher-Yates
 * shuffles it so duplicate keys frequently arrive concurrently with their
 * first attempt, stress-testing MySQL's UNIQUE index locking.
 */
function buildWorkload(cfg: LoadConfig, runId: string): RequestItem[] {
  const uniqueItems: RequestItem[] = new Array(cfg.unique);
  for (let i = 0; i < cfg.unique; i += 1) {
    const formId = pickFormId(i);
    uniqueItems[i] = {
      form_id: formId,
      idempotency_key: `${runId}-${formId}-${i}`,
      email: `user${i}@example.com`,
      data: {
        name: `User ${i}`,
        message: `Load test submission #${i}`,
        seq: i,
      },
    };
  }

  const dupCount = cfg.total - cfg.unique;
  const allItems: RequestItem[] = new Array(cfg.total);
  for (let i = 0; i < cfg.unique; i += 1) {
    allItems[i] = uniqueItems[i]!;
  }
  for (let i = 0; i < dupCount; i += 1) {
    const sourceIndex = Math.floor(Math.random() * cfg.unique);
    allItems[cfg.unique + i] = uniqueItems[sourceIndex]!;
  }

  // Fisher-Yates shuffle
  for (let i = allItems.length - 1; i > 0; i -= 1) {
    const j = Math.floor(Math.random() * (i + 1));
    const tmp = allItems[i]!;
    allItems[i] = allItems[j]!;
    allItems[j] = tmp;
  }

  return allItems;
}

function percentile(sorted: Float64Array, p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[idx] ?? 0;
}

async function main(): Promise<void> {
  const cfg = parseConfig();
  const dupExpected = cfg.total - cfg.unique;
  const runId = `lt-${Date.now()}`;

  console.log('============================================================');
  console.log(' Submission API Load Test');
  console.log('============================================================');
  console.log(` Target URL    : ${cfg.apiUrl}/submissions`);
  console.log(` Run ID        : ${runId}`);
  console.log(` Total         : ${cfg.total.toLocaleString()}`);
  console.log(` Unique keys   : ${cfg.unique.toLocaleString()}`);
  console.log(` Duplicates    : ${dupExpected.toLocaleString()}`);
  console.log(` Concurrency   : ${cfg.concurrency}`);
  console.log('============================================================');

  // Verify the API is reachable before launching the burst
  const healthRes = await fetch(`${cfg.apiUrl}/health`);
  if (!healthRes.ok) {
    throw new Error(`Health check failed with HTTP ${healthRes.status}`);
  }
  await healthRes.text();

  console.log('Generating shuffled workload...');
  const workload = buildWorkload(cfg, runId);
  const serializedPayloads = workload.map((item) => JSON.stringify(item));

  // Dedicated pooled HTTP keep-alive agent avoids ephemeral port exhaustion
  const dispatcher = new Agent({
    connections: cfg.concurrency,
    pipelining: 1,
    keepAliveTimeout: 30_000,
    keepAliveMaxTimeout: 60_000,
  });

  const latencies = new Float64Array(cfg.total);
  const createdByForm = new Map<string, number>();

  let nextIndex = 0;
  let completed = 0;
  let createdCount = 0;
  let duplicateCount = 0;
  let errorCount = 0;
  const sampleErrors: string[] = [];

  const progressInterval = Math.max(1_000, Math.floor(cfg.total / 20));
  const startedAt = performance.now();

  const endpoint = `${cfg.apiUrl}/submissions`;

  async function worker(): Promise<void> {
    while (true) {
      const idx = nextIndex;
      if (idx >= cfg.total) return;
      nextIndex = idx + 1;

      const body = serializedPayloads[idx]!;
      const item = workload[idx]!;
      const t0 = performance.now();

      try {
        const res = await fetch(endpoint, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body,
          dispatcher,
        });

        // Drain body so undici immediately returns the socket to the pool
        const text = await res.text();
        latencies[idx] = performance.now() - t0;

        if (res.status === 201) {
          createdCount += 1;
          createdByForm.set(item.form_id, (createdByForm.get(item.form_id) ?? 0) + 1);
        } else if (res.status === 200) {
          const isDupHeader = res.headers.get('x-duplicate') === 'true';
          let isDupBody = false;
          if (!isDupHeader) {
            try {
              const parsed = JSON.parse(text) as { duplicate?: boolean };
              isDupBody = parsed.duplicate === true;
            } catch {
              isDupBody = false;
            }
          }

          if (isDupHeader || isDupBody) {
            duplicateCount += 1;
          } else {
            errorCount += 1;
            if (sampleErrors.length < 5) {
              sampleErrors.push(`Unexpected 200 without duplicate flag: ${text.slice(0, 120)}`);
            }
          }
        } else {
          errorCount += 1;
          if (sampleErrors.length < 5) {
            sampleErrors.push(`HTTP ${res.status}: ${text.slice(0, 120)}`);
          }
        }
      } catch (err) {
        latencies[idx] = performance.now() - t0;
        errorCount += 1;
        if (sampleErrors.length < 5) {
          sampleErrors.push(err instanceof Error ? err.message : String(err));
        }
      }

      completed += 1;
      if (completed % progressInterval === 0 || completed === cfg.total) {
        const elapsedSec = (performance.now() - startedAt) / 1000;
        const rps = Math.round(completed / Math.max(elapsedSec, 0.001));
        const pct = ((completed / cfg.total) * 100).toFixed(1);
        console.log(
          `[${pct.padStart(5)}%] ${completed.toLocaleString()} / ${cfg.total.toLocaleString()} ` +
            `| 201: ${createdCount.toLocaleString()} | 200(dup): ${duplicateCount.toLocaleString()} ` +
            `| err: ${errorCount} | ${rps.toLocaleString()} req/s`
        );
      }
    }
  }

  const workers: Promise<void>[] = [];
  for (let w = 0; w < cfg.concurrency; w += 1) {
    workers.push(worker());
  }
  await Promise.all(workers);

  const totalSec = (performance.now() - startedAt) / 1000;
  const throughput = cfg.total / Math.max(totalSec, 0.001);

  await dispatcher.close();

  latencies.sort();

  const passed =
    createdCount === cfg.unique &&
    duplicateCount === dupExpected &&
    errorCount === 0;

  console.log('\n============================================================');
  console.log(' Final Report');
  console.log('============================================================');
  console.log(` Stored in MySQL (201 Created)      : ${createdCount.toLocaleString()} (expected ${cfg.unique.toLocaleString()})`);
  console.log(` Duplicates rejected (200 OK dup)   : ${duplicateCount.toLocaleString()} (expected ${dupExpected.toLocaleString()})`);
  console.log(` Errors                             : ${errorCount.toLocaleString()}`);
  console.log(` Total time                         : ${totalSec.toFixed(2)} s`);
  console.log(` Throughput                         : ${throughput.toFixed(0)} req/s`);
  console.log(` Latency p50 / p95 / p99            : ${percentile(latencies, 50).toFixed(1)} ms / ${percentile(latencies, 95).toFixed(1)} ms / ${percentile(latencies, 99).toFixed(1)} ms`);
  console.log('------------------------------------------------------------');
  console.log(' Stored breakdown by form_id:');
  for (const [formId, count] of [...createdByForm.entries()].sort()) {
    console.log(`   - ${formId.padEnd(16)}: ${count.toLocaleString()}`);
  }
  console.log('------------------------------------------------------------');
  console.log(` Verification Result: ${passed ? 'PASS' : 'FAIL'}`);
  console.log('============================================================');

  if (sampleErrors.length > 0) {
    console.error('\nSample errors:');
    for (const msg of sampleErrors) {
      console.error(`  - ${msg}`);
    }
  }

  console.log('\nNext step: Check live Flink hourly counts via:');
  for (const form of FORMS) {
    console.log(`  GET ${cfg.apiUrl}/forms/${form.id}/stats`);
  }

  process.exit(passed ? 0 : 1);
}

main().catch((err) => {
  console.error('Load test failed:', err);
  process.exit(1);
});
