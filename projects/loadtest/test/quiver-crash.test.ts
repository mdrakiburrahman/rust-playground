import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { test } from 'node:test';

import { QUIVER_RECOVERY_FILE, quiverRecoveryFailures, quiverRecoveryMetrics, runQuiverCrash, selectQuiverMetrics } from '../src/quiver-crash.js';

function exposition(values: Record<string, number>): string {
  return Object.entries(values).map(([name, value]) => `# TYPE ${name} counter\n${name} ${value}`).join('\n');
}
interface FakeDataflow { phase: 'running' | 'killed' | 'restarted'; events: string[] }
function fakeScrape(state: FakeDataflow, replay: boolean): (endpoint: string) => Promise<string> {
  return async () => {
    if (state.phase === 'killed') throw new Error('connection refused');
    const restarted = state.phase === 'restarted';
    return exposition({
      [quiverRecoveryMetrics.dataflow.persisted]: restarted ? 1 : 30,
      [quiverRecoveryMetrics.dataflow.backlog]: restarted ? 0 : 4,
      [quiverRecoveryMetrics.dataflow.recovered]: restarted && replay ? 4 : 0,
    });
  };
}
function crashOptions(results: string, state: FakeDataflow, replay: boolean, loadEnded = new AbortController().signal) {
  return {
    crashAfterSeconds: 0.01, dataflowAdmin: 'http://dataflow', results,
    kill: async () => { state.phase = 'killed'; state.events.push('kill'); },
    restart: async () => { state.phase = 'restarted'; state.events.push('restart'); },
    log: (message: string) => { state.events.push(`log:${message}`); },
    loadEnded, checkRunning: () => undefined, scrape: fakeScrape(state, replay),
    pollIntervalMs: 1, startTimeoutMs: 1_000, recoveryTimeoutMs: 50,
  };
}
test('crash demo restarts Dataflow and records Quiver replay', async () => {
  const results = mkdtempSync(path.join(tmpdir(), 'quiver-crash-'));
  try {
    const state: FakeDataflow = { phase: 'running', events: [] };
    const evidence = await runQuiverCrash(crashOptions(results, state, true));
    assert.deepEqual(state.events.filter(event => !event.startsWith('log:')), ['kill', 'restart']);
    assert.equal(evidence.passed, true);
    assert.deepEqual(evidence.recovered, { dataflow: true });
    assert.equal(evidence.beforeCrash.dataflow.backlog, 4);
    assert.equal(evidence.afterRecovery.dataflow.recovered, 4);
    assert.equal(JSON.parse(readFileSync(path.join(results, QUIVER_RECOVERY_FILE), 'utf8')).passed, true);
  } finally { rmSync(results, { recursive: true, force: true }); }
});
test('crash demo fails when restarted Dataflow replays nothing', async () => {
  const results = mkdtempSync(path.join(tmpdir(), 'quiver-crash-'));
  try {
    const state: FakeDataflow = { phase: 'running', events: [] };
    await assert.rejects(runQuiverCrash(crashOptions(results, state, false)), /Dataflow did not replay any Quiver batch/u);
    const written = JSON.parse(readFileSync(path.join(results, QUIVER_RECOVERY_FILE), 'utf8'));
    assert.equal(written.passed, false); assert.equal(written.recoveredAt, undefined);
  } finally { rmSync(results, { recursive: true, force: true }); }
});
test('crash demo waits for outstanding work after the delay instead of killing a drained collector', async () => {
  const results = mkdtempSync(path.join(tmpdir(), 'quiver-crash-'));
  try {
    const state: FakeDataflow = { phase: 'running', events: [] };
    const options = crashOptions(results, state, true);
    let waiting = false, waitingSamples = 0;
    const evidence = await runQuiverCrash({
      ...options,
      log: message => { if (message.startsWith('Waiting for an outstanding')) waiting = true; },
      scrape: async endpoint => {
        if (state.phase === 'restarted') return options.scrape(endpoint);
        const backlog = waiting && ++waitingSamples >= 3 ? 4 : 0;
        return exposition({
          [quiverRecoveryMetrics.dataflow.persisted]: 30,
          [quiverRecoveryMetrics.dataflow.released]: 30 - backlog,
          [quiverRecoveryMetrics.dataflow.backlog]: backlog,
        });
      },
      kill: async () => {
        assert.ok(waitingSamples >= 3, 'must not kill while persisted work is already released');
        await options.kill();
      },
    });
    assert.equal(evidence.beforeCrash.dataflow.backlog, 4);
    assert.equal(evidence.passed, true);
  } finally { rmSync(results, { recursive: true, force: true }); }
});
test('crash demo refuses to kill when historical persistence never becomes outstanding work', async () => {
  const results = mkdtempSync(path.join(tmpdir(), 'quiver-crash-'));
  try {
    const state: FakeDataflow = { phase: 'running', events: [] };
    await assert.rejects(runQuiverCrash({
      ...crashOptions(results, state, true),
      crashAfterSeconds: 0, startTimeoutMs: 15,
      scrape: async () => exposition({
        [quiverRecoveryMetrics.dataflow.persisted]: 30,
        [quiverRecoveryMetrics.dataflow.released]: 30,
        [quiverRecoveryMetrics.dataflow.backlog]: 0,
      }),
    }), /refusing a crash with nothing to replay/u);
    assert.equal(state.phase, 'running');
    assert.ok(!state.events.includes('kill'));
  } finally { rmSync(results, { recursive: true, force: true }); }
});
test('crash demo stops waiting for a backlog when live load ends', async () => {
  const results = mkdtempSync(path.join(tmpdir(), 'quiver-crash-'));
  try {
    const state: FakeDataflow = { phase: 'running', events: [] };
    const ended = new AbortController();
    let samples = 0;
    await assert.rejects(runQuiverCrash({
      ...crashOptions(results, state, true, ended.signal),
      crashAfterSeconds: 0,
      scrape: async () => {
        if (++samples === 2) ended.abort();
        return exposition({
          [quiverRecoveryMetrics.dataflow.persisted]: 30,
          [quiverRecoveryMetrics.dataflow.backlog]: 0,
        });
      },
    }), /ended before the Quiver crash/u);
    assert.equal(state.phase, 'running');
    assert.ok(!state.events.includes('kill'));
  } finally { rmSync(results, { recursive: true, force: true }); }
});
test('crash demo refuses to crash after load generation has ended', async () => {
  const results = mkdtempSync(path.join(tmpdir(), 'quiver-crash-'));
  try {
    const state: FakeDataflow = { phase: 'running', events: [] };
    const ended = new AbortController(); ended.abort();
    await assert.rejects(runQuiverCrash(crashOptions(results, state, true, ended.signal)), /ended before the Quiver crash/u);
    assert.deepEqual(state.events, []);
  } finally { rmSync(results, { recursive: true, force: true }); }
});
test('recovery verdict requires replay from Dataflow', () => {
  const recovered = { dataflow: selectQuiverMetrics('dataflow', {}) };
  assert.deepEqual(quiverRecoveryFailures(recovered), ['Dataflow did not replay any Quiver batch after the crash']);
});
