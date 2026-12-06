'use strict';

const fs = require('node:fs');
const path = require('node:path');

const DEFAULT_TARGET_URL = 'http://localhost:8080/api/work?ms=150';
const SCALER_STATE_PATH = path.resolve(__dirname, '..', 'scaler', 'state.json');

function parseArgs(argv) {
  const opts = {
    url: process.env.TARGET_URL || null,
    concurrency: Number(process.env.CONCURRENCY || 12),
    durationSec: Number(process.env.DURATION_SEC || 28),
    watchSec: Number(process.env.WATCH_SEC || 0),
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--url' && argv[i + 1]) {
      opts.url = argv[++i];
    } else if (arg === '--concurrency' && argv[i + 1]) {
      opts.concurrency = Math.max(1, Number(argv[++i]));
    } else if (arg === '--duration' && argv[i + 1]) {
      opts.durationSec = Math.max(1, Number(argv[++i]));
    } else if (arg === '--watch' && argv[i + 1]) {
      opts.watchSec = Math.max(0, Number(argv[++i]));
    }
  }

  return opts;
}

function resolveTargetUrl(explicitUrl) {
  if (explicitUrl) {
    return { url: explicitUrl, fallbackNotice: null };
  }

  try {
    const raw = fs.readFileSync(SCALER_STATE_PATH, 'utf8');
    const state = JSON.parse(raw);
    if (state && Number.isFinite(Number(state.nginxPort)) && Number(state.nginxPort) !== 8080) {
      const fallbackUrl = `http://localhost:${state.nginxPort}/api/work?ms=150`;
      return {
        url: fallbackUrl,
        fallbackNotice: `Note: Detected active balancer on fallback port ${state.nginxPort} (8080 was busy); targeting ${fallbackUrl}`,
      };
    }
  } catch {
    // No active scaler state file; use default localhost:8080
  }

  return { url: DEFAULT_TARGET_URL, fallbackNotice: null };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function percentile(sortedNums, p) {
  if (sortedNums.length === 0) return 0;
  const idx = Math.min(sortedNums.length - 1, Math.floor((p / 100) * sortedNums.length));
  return sortedNums[idx];
}

async function fetchClusterInfo(origin) {
  try {
    const res = await fetch(`${origin}/api/cluster`, {
      signal: AbortSignal.timeout(1000),
    });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  }
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const { url, fallbackNotice } = resolveTargetUrl(opts.url);
  const targetOrigin = new URL(url).origin;

  if (fallbackNotice) {
    console.log(fallbackNotice);
  }
  console.log(
    `Starting load test: url=${url} concurrency=${opts.concurrency} duration=${opts.durationSec}s`
  );

  let stopRequested = false;
  process.on('SIGINT', () => {
    console.log('\nStopping load generator early (SIGINT)...');
    stopRequested = true;
  });

  const startedAt = Date.now();
  const stopAt = startedAt + opts.durationSec * 1000;

  let okCount = 0;
  let errorCount = 0;
  const latencies = [];
  const perInstance = new Map();
  let peakInstances = 0;

  const progressTimer = setInterval(async () => {
    const elapsedSec = ((Date.now() - startedAt) / 1000).toFixed(1);
    const total = okCount + errorCount;
    const rps = (total / Math.max(0.5, (Date.now() - startedAt) / 1000)).toFixed(1);
    const cluster = await fetchClusterInfo(targetOrigin);
    const activeInstances = cluster ? cluster.activeInstances : '?';
    if (typeof activeInstances === 'number' && activeInstances > peakInstances) {
      peakInstances = activeInstances;
    }
    const dist = [...perInstance.entries()]
      .sort((a, b) => a[0].localeCompare(b[0]))
      .map(([id, count]) => `${id}:${count}`)
      .join(' ');
    console.log(
      `[t=${elapsedSec}s] sent=${total} ok=${okCount} err=${errorCount} rps=${rps} activeInstances=${activeInstances} [${dist || 'waiting'}]`
    );
  }, 2000);

  async function workerLoop() {
    while (!stopRequested && Date.now() < stopAt) {
      const reqStart = performance.now();
      try {
        const res = await fetch(url, {
          headers: { 'Cache-Control': 'no-store' },
          signal: AbortSignal.timeout(8000),
        });
        const elapsed = performance.now() - reqStart;
        if (res.ok) {
          const data = await res.json();
          okCount += 1;
          latencies.push(elapsed);
          const id = data.instanceId || res.headers.get('x-instance-id') || 'unknown';
          perInstance.set(id, (perInstance.get(id) || 0) + 1);
        } else {
          errorCount += 1;
        }
      } catch {
        errorCount += 1;
      }
    }
  }

  await Promise.all(Array.from({ length: opts.concurrency }, () => workerLoop()));
  clearInterval(progressTimer);

  const finalCluster = await fetchClusterInfo(targetOrigin);
  if (finalCluster && typeof finalCluster.activeInstances === 'number') {
    peakInstances = Math.max(peakInstances, finalCluster.activeInstances);
  }

  const totalSec = ((Date.now() - startedAt) / 1000).toFixed(2);
  const sortedLat = [...latencies].sort((a, b) => a - b);
  const avgLat =
    sortedLat.length > 0
      ? (sortedLat.reduce((acc, v) => acc + v, 0) / sortedLat.length).toFixed(1)
      : '0.0';
  const p95Lat = percentile(sortedLat, 95).toFixed(1);

  console.log('\n=== Load Test Complete (Traffic Stopped) ===');
  console.log(`Duration:        ${totalSec}s`);
  console.log(`Requests OK:     ${okCount}`);
  console.log(`Requests Failed: ${errorCount}`);
  console.log(`Throughput:      ${((okCount + errorCount) / Math.max(0.1, Number(totalSec))).toFixed(1)} req/s`);
  console.log(`Latency Avg/P95: ${avgLat} ms / ${p95Lat} ms`);
  console.log(`Peak Instances:  ${peakInstances || (finalCluster ? finalCluster.activeInstances : 'unknown')}`);
  console.log('Per-instance distribution:');
  for (const [id, count] of [...perInstance.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
    const pct = okCount > 0 ? ((count / okCount) * 100).toFixed(1) : '0.0';
    console.log(`  - ${id}: ${count} (${pct}%)`);
  }

  if (opts.watchSec > 0) {
    console.log(`\nWatching scale-in for ${opts.watchSec}s (no load sent)...`);
    const watchEnd = Date.now() + opts.watchSec * 1000;
    while (!stopRequested && Date.now() < watchEnd) {
      const info = await fetchClusterInfo(targetOrigin);
      if (info) {
        console.log(
          `[watch] activeInstances=${info.activeInstances}/${info.maxInstances} state=${info.scalingState} rps=${info.metrics?.rps ?? 0}`
        );
      }
      await sleep(2000);
    }
  } else {
    console.log(
      `\nLoad stopped. Keep watching the dashboard (${targetOrigin}) or scaler logs to observe scale-in back to minInstances.`
    );
  }

  if (okCount === 0 && errorCount > 0) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error(`Load test failed: ${err.message}`);
  process.exitCode = 1;
});
