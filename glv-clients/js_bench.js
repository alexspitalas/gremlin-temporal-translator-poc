'use strict';

/**
 * JavaScript / Node.js GLV (gremlin-javascript) Cross-Language Temporal Benchmark & Parity Verification.
 * Connects over WebSocket + GraphBinary v1 to the live T-TinkerPop Gremlin Server and
 * executes the exact 6 temporal queries (20 warmups + median of 15 timed runs),
 * asserting 100% result parity against the embedded Java ground truth.
 */
const fs = require('fs');
const gremlin = require('/home/alex/Downloads/Διδακτορικο/T-tinkerpop/gremlin-javascript/src/main/javascript/gremlin-javascript/index');

const {
  traversal,
  statics: __,
  Lifetime,
  TemporalP,
  temporal,
  temporalPathTarget,
} = gremlin.process;
const { DriverRemoteConnection } = gremlin.driver;

async function main() {
  const paramsPath = process.argv[2] || 'target/glv_params.json';
  const cfg = JSON.parse(fs.readFileSync(paramsPath, 'utf8'));
  const url = `ws://127.0.0.1:${cfg.port}/gremlin`;

  const connG = new DriverRemoteConnection(url, { traversalSource: 'g', maxPayload: 67108864 });
  const connGIdx = new DriverRemoteConnection(url, { traversalSource: 'gIdx', maxPayload: 67108864 });
  try {
    const g = traversal().withRemote(connG);
    const gIdx = traversal().withRemote(connGIdx);

    const refLt = Lifetime.from(cfg.refStart, cfg.refEnd);
    const { winStart, winEnd, hubCode, t0, warmup, iters, expected } = cfg;

    const queries = [
      ['Q1_Before', expected.Q1, async () => Number((await g.E().hasLabel('flight').temporalBefore(refLt).with_('ANY').count().next()).value)],
      ['Q2_IdxOverlaps', expected.Q2, async () => Number((await gIdx.E().hasLabel('flight').temporalOverlaps(refLt).with_('ANY').count().next()).value)],
      ['Q3_LigozatBetween', expected.Q3, async () => Number((await g.E().hasLabel('flight').has('temporalIntervals', TemporalP.between(temporal.precedes, temporal.overlaps, refLt).any()).count().next()).value)],
      ['Q4_Window', expected.Q4, async () => Number((await g.V().window(winStart, winEnd).out('flight').count().next()).value)],
      ['Q5_SeqPath', expected.Q5, async () => Number((await g.V().has('Airport', 'code', hubCode).repeat(__.sequentialPath('flight')).times(2).limit(1000).path().count().next()).value)],
      ['Q6_tBFS', expected.Q6, async () => {
        const res = (await g.V().has('Airport', 'code', hubCode).tbfs(temporalPathTarget.EARLIEST_ARRIVAL, t0).next()).value;
        return res instanceof Map ? res.size : Object.keys(res).length;
      }],
    ];

    for (const [name, expVal, fn] of queries) {
      const actual = await fn();
      if (actual !== expVal) {
        throw new Error(`JS-GLV parity mismatch on ${name}: got ${actual}, expected ${expVal}`);
      }
      for (let w = 0; w < warmup; w++) {
        await fn();
      }
      const samples = [];
      for (let i = 0; i < iters; i++) {
        const s = process.hrtime.bigint();
        await fn();
        samples.push(Number(process.hrtime.bigint() - s) / 1e6);
      }
      samples.sort((a, b) => a - b);
      const med = samples[Math.floor(iters / 2)];
      const relIqr = ((samples[Math.floor((3 * iters) / 4)] - samples[Math.floor(iters / 4)]) / Math.max(med, 1e-6)) * 100.0;
      console.log(`GLV|JavaScript-GLV|${name}|count=${actual}|median=${med.toFixed(2)} ms|relIQR=${relIqr.toFixed(1)}%`);
    }
  } finally {
    await connG.close();
    await connGIdx.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
