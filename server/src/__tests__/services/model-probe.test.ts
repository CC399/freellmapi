// model-probe tests (#1438 PR 1): candidate selection (stalest-first, fresh
// real-traffic skip), label recording, per-pass budget, restart stagger +
// first-sighting scheduling, failed-probe backoff, transport-error
// inconclusiveness (verdict preserved), and the kill switch.

import { describe, it, expect, beforeAll, beforeEach, vi } from 'vitest';
import { initDb, getDb } from '../../db/index.js';
import {
  selectProbeCandidates,
  probeModel,
  recordProbeResult,
  runModelProbePass,
  resetModelProbeState,
  startModelProbe,
  stopModelProbe,
  MODEL_PROBE_STALE_MS,
} from '../../services/model-probe.js';
import type { ProbeCandidate } from '../../services/model-probe.js';

beforeAll(() => {
  process.env.ENCRYPTION_KEY = '0'.repeat(64);
  initDb(':memory:');
});

beforeEach(() => {
  resetModelProbeState();
  const db = getDb();
  db.prepare('DELETE FROM model_probe_status').run();
  db.prepare('DELETE FROM fallback_config').run();
  db.prepare('DELETE FROM profile_models').run();
  db.prepare('DELETE FROM api_keys').run();
  db.prepare('DELETE FROM models').run();
  // Fresh healthy key the models can hang off.
  db.prepare(`INSERT INTO api_keys (id, platform, label, encrypted_key, iv, auth_tag, status, enabled)
              VALUES (1, 'google', '', '', '', '', 'healthy', 1)`).run();
});

function addModel(id: number, modelId: string, opts: { enabled?: number; platform?: string } = {}): void {
  getDb().prepare(`INSERT INTO models (id, platform, model_id, display_name, intelligence_rank, speed_rank, endpoint_scope, enabled)
                   VALUES (?, ?, ?, ?, 0, 0, '', ?)`).run(id, opts.platform ?? 'google', modelId, modelId, opts.enabled ?? 1);
}

const candidate = (over: Partial<ProbeCandidate> = {}): ProbeCandidate => ({
  keyId: 1,
  platform: 'google',
  modelId: 'm1',
  modelDbId: 1,
  endpointScope: '',
  ...over,
});

// Seed one pass' worth of candidates so stagger/backoff choreography is
// deterministic: first sighting schedules (no probe), next pass probes.
function seedCandidates(n: number): ProbeCandidate[] {
  const out: ProbeCandidate[] = [];
  for (let i = 1; i <= n; i++) {
    addModel(i, `m${i}`);
    out.push(candidate({ modelId: `m${i}`, modelDbId: i }));
  }
  return out;
}

const selectFrom = (list: ProbeCandidate[]) => (limit: number) => list.slice(0, limit);
const chatOk = () => vi.fn(async () => ({}));
const chatFail = (message: string) => vi.fn(async () => { throw new Error(message); });
const noJitter = () => 0;

describe('candidate selection', () => {
  it('probes never-probed models before stale evidence across providers', () => {
    const db = getDb();
    db.prepare(`INSERT INTO api_keys (id, platform, label, encrypted_key, iv, auth_tag, status, enabled)
                VALUES (2, 'groq', '', '', '', '', 'healthy', 1)`).run();
    addModel(1, 'old', { platform: 'groq' });
    addModel(2, 'fresh');
    addModel(3, 'never');
    recordProbeResult(db, candidate({ keyId: 2, platform: 'groq', modelId: 'old', modelDbId: 1 }),
      { status: 'working', latencyMs: 5 }, new Date(Date.now() - MODEL_PROBE_STALE_MS - 1000));
    recordProbeResult(db, candidate({ modelId: 'fresh', modelDbId: 2 }),
      { status: 'working', latencyMs: 5 }, new Date());
    const picked = selectProbeCandidates(db, 10);
    expect(picked.map(p => p.modelId)).toEqual(['never', 'old']);
  });

  it('skips models with fresh evidence (staleness window)', () => {
    const db = getDb();
    addModel(1, 'fresh');
    recordProbeResult(db, candidate({ modelId: 'fresh', modelDbId: 1 }),
      { status: 'working', latencyMs: 5 }, new Date());
    expect(selectProbeCandidates(db, 10)).toEqual([]);
  });

  it('selects at most one candidate per allowed provider and excludes other providers', () => {
    const db = getDb();

    for (const [id, platform] of [[2, 'groq'], [3, 'openrouter'], [4, 'aihorde']] as const) {
      db.prepare(`INSERT INTO api_keys (id, platform, label, encrypted_key, iv, auth_tag, status, enabled)
                  VALUES (?, ?, '', '', '', '', 'healthy', 1)`).run(id, platform);
    }

    addModel(1, 'google-a');
    addModel(2, 'google-b');
    addModel(3, 'groq-a', { platform: 'groq' });
    addModel(4, 'groq-b', { platform: 'groq' });
    addModel(5, 'openrouter-a', { platform: 'openrouter' });
    addModel(6, 'openrouter-b', { platform: 'openrouter' });
    addModel(7, 'aihorde-a', { platform: 'aihorde' });

    const picked = selectProbeCandidates(db, 10);
    expect(picked).toHaveLength(3);
    expect(picked.map(p => p.platform).sort()).toEqual(['google', 'groq', 'openrouter']);
    expect(new Set(picked.map(p => p.platform)).size).toBe(3);
  });

  it('ignores disabled models and disabled/invalid keys', () => {
    const db = getDb();
    addModel(1, 'off-model', { enabled: 0 });
    addModel(2, 'bad-key-model');
    db.prepare("UPDATE api_keys SET status = 'invalid' WHERE id = 1").run();
    expect(selectProbeCandidates(db, 10)).toEqual([]);
  });
});

describe('probe outcome classification', () => {
  it('a successful chat is working with latency', async () => {
    const outcome = await probeModel(candidate(), { chat: chatOk() });
    expect(outcome.status).toBe('working');
    expect(outcome.latencyMs).toBeGreaterThanOrEqual(0);
  });

  it('a provider rejection is unavailable and carries the sanitized error', async () => {
    const outcome = await probeModel(candidate(), { chat: chatFail('403: quota exhausted upstream') });
    expect(outcome.status).toBe('unavailable');
    expect(outcome.error).toContain('403');
  });

  it('a transport error is inconclusive (error), never unavailable', async () => {
    const outcome = await probeModel(candidate(), { chat: chatFail('fetch failed: getaddrinfo ENOTFOUND api.example.com') });
    expect(outcome.status).toBe('error');
  });

  it('a 429 rate limit is inconclusive, not model unavailability', async () => {
    const outcome = await probeModel(candidate(), { chat: chatFail('OpenRouter API error 429: Provider returned error') });
    expect(outcome.status).toBe('error');
    expect(outcome.error).toContain('429');
  });
});

describe('recording', () => {
  it('writes working with latency and clears prior errors', () => {
    const db = getDb();
    recordProbeResult(db, candidate(), { status: 'unavailable', error: '403' });
    recordProbeResult(db, candidate(), { status: 'working', latencyMs: 42 });
    const row = db.prepare('SELECT * FROM model_probe_status').get() as any;
    expect(row.status).toBe('working');
    expect(row.latency_ms).toBe(42);
    expect(row.last_error).toBeNull();
  });

  it('an inconclusive probe preserves the previous verdict', () => {
    const db = getDb();
    recordProbeResult(db, candidate(), { status: 'working', latencyMs: 10 });
    recordProbeResult(db, candidate(), { status: 'error', error: 'fetch failed' });
    const row = db.prepare('SELECT * FROM model_probe_status').get() as any;
    expect(row.status).toBe('working');
    expect(row.last_error).toBe('fetch failed');
  });

  it('persists unavailable diagnostics instead of clearing them', () => {
    const db = getDb();
    recordProbeResult(db, candidate(), { status: 'unavailable', error: 'HTTP 404 model unavailable' });
    const row = db.prepare('SELECT * FROM model_probe_status').get() as any;
    expect(row.status).toBe('unavailable');
    expect(row.last_error).toBe('HTTP 404 model unavailable');
  });

  it('records a first inconclusive probe as unknown with its diagnostic', () => {
    const db = getDb();
    recordProbeResult(db, candidate(), { status: 'error', error: 'HTTP 429 rate limited' });
    const row = db.prepare('SELECT * FROM model_probe_status').get() as any;
    expect(row.status).toBe('unknown');
    expect(row.last_error).toBe('HTTP 429 rate limited');
  });
});

describe('probe pass', () => {
  it('probes first sighting immediately within the per-pass budget', async () => {
    const list = seedCandidates(5);
    const chat = chatOk();
    const pass1 = await runModelProbePass({ chat, jitter: noJitter, maxProbes: 3, select: selectFrom(list) });
    expect(pass1.probed).toHaveLength(3);
    expect(chat).toHaveBeenCalledTimes(3);
  });

  it('a working probe clears pacing so the model is not re-probed until stale', async () => {
    const list = seedCandidates(1);
    const chat = chatOk;
    await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list) });
    await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list) });
    // Third pass: the single candidate just worked; nothing is probeable.
    const pass3 = await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list) });
    expect(pass3.probed).toEqual([]);
  });

  it('an unavailable probe backs off instead of re-probing every pass', async () => {
    const list = seedCandidates(1);
    const chat = chatFail('403 quota');
    // First pass probes immediately; unavailable sets a 30m backoff.
    const pass1 = await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list) });
    expect(pass1.probed).toHaveLength(1);
    // Immediate retry is blocked by the backoff.
    const pass2 = await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list) });
    expect(pass2.probed).toEqual([]);
    // Past the first backoff step (30m), it probes again.
    const later = Date.now() + 31 * 60_000;
    const pass3 = await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list), now: later });
    expect(pass3.probed).toHaveLength(1);
  });

  it('an inconclusive probe backs off and does not become a successful verdict', async () => {
    const list = seedCandidates(1);
    const chat = chatFail('429 Too Many Requests');
    const pass1 = await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list) });
    expect(pass1.outcomes[0].outcome.status).toBe('error');

    const pass2 = await runModelProbePass({ chat, jitter: noJitter, select: selectFrom(list) });
    expect(pass2.probed).toEqual([]);

    const row = getDb().prepare('SELECT status, last_error FROM model_probe_status').get() as any;
    expect(row.status).toBe('unknown');
    expect(row.last_error).toContain('429');
  });

  it('never exceeds the hard limit of three probes per pass', async () => {
    const list = seedCandidates(5);
    const chat = chatOk();
    const pass = await runModelProbePass({ chat, jitter: noJitter, maxProbes: 10, select: selectFrom(list) });
    expect(pass.probed).toHaveLength(3);
    expect(chat).toHaveBeenCalledTimes(3);
  });

  it('records outcomes in the table', async () => {
    const list = seedCandidates(2);
    await runModelProbePass({ chat: chatOk(), jitter: noJitter, select: selectFrom(list) });
    await runModelProbePass({ chat: chatOk(), jitter: noJitter, select: selectFrom(list) });
    const rows = getDb().prepare('SELECT model_id, status FROM model_probe_status ORDER BY model_id').all() as any[];
    expect(rows).toEqual([
      { model_id: 'm1', status: 'working' },
      { model_id: 'm2', status: 'working' },
    ]);
  });
});

describe('kill switch and lifecycle', () => {
  it('is off by default: the scheduler does not start without MODEL_PROBE_ENABLED=1', () => {
    delete process.env.MODEL_PROBE_ENABLED;
    const scheduler = { every: vi.fn(() => () => undefined) };
    startModelProbe(scheduler as any);
    expect(scheduler.every).not.toHaveBeenCalled();
    stopModelProbe();
  });

  it('MODEL_PROBE_ENABLED=1 schedules the job on the 6h cadence', () => {
    process.env.MODEL_PROBE_ENABLED = '1';
    const scheduler = { every: vi.fn(() => () => undefined) };
    startModelProbe(scheduler as any);
    expect(scheduler.every).toHaveBeenCalledTimes(1);
    expect(scheduler.every.mock.calls[0][0]).toBe(6 * 60 * 60 * 1000);
    delete process.env.MODEL_PROBE_ENABLED;
    stopModelProbe();
  });
});
