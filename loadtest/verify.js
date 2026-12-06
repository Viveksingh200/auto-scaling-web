'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { parseWorkDelay } = require('../app/server');
const { AutoScaler } = require('../scaler/index');
const { loadConfig } = require('../scaler/config');
const { sleep } = require('../scaler/nginx-manager');

async function waitForCondition(checkFn, timeoutMs, intervalMs = 400, label = 'condition') {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await checkFn();
    if (result) return result;
    await sleep(intervalMs);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

async function runTests() {
  console.log('1) Checking stateless work delay parser...');
  assert.deepEqual(parseWorkDelay(undefined), { ok: true, value: 150 });
  assert.deepEqual(parseWorkDelay(''), { ok: true, value: 150 });
  assert.deepEqual(parseWorkDelay('0'), { ok: true, value: 0 });
  assert.deepEqual(parseWorkDelay('250'), { ok: true, value: 250 });
  assert.deepEqual(parseWorkDelay('99999'), { ok: true, value: 10000 });
  assert.equal(parseWorkDelay('-5').ok, false);
  assert.equal(parseWorkDelay('abc').ok, false);

  const baseConfig = loadConfig();
  const isolatedRuntimeDir = fs.mkdtempSync(path.join(os.tmpdir(), 'autoscaler-verify-'));
  const scaler = new AutoScaler({
    ...baseConfig,
    preferredNginxPort: 8091,
    preferredTelemetryPort: 9095,
    baseWorkerPort: 3101,
    runtimeDir: isolatedRuntimeDir,
    stateFilePath: path.join(isolatedRuntimeDir, 'state.json'),
    isolated: true,
    pollIntervalMs: 1000,
    metricsWindowMs: 4000,
    scaleOutCooldownMs: 2500,
    scaleInCooldownMs: 3000,
    scaleInConsecutivePolls: 2,
    drainGraceMs: 400,
    healthFailThreshold: 2,
  });

  try {
    console.log('2) Starting AutoScaler + Nginx + initial minInstances=2...');
    await scaler.start();
    const baseUrl = `http://localhost:${scaler.nginx.activePort}`;
    console.log(`   Cluster listening on ${baseUrl}`);

    // Verify GET / and compiled Tailwind stylesheet /styles.css
    const dashRes = await fetch(`${baseUrl}/`);
    assert.equal(dashRes.status, 200);
    const dashHtml = await dashRes.text();
    assert.ok(dashHtml.includes('Auto-Scaling Web Cluster'), 'Dashboard HTML should render title');
    assert.ok(dashHtml.includes('/styles.css'), 'Dashboard HTML should reference compiled styles.css');

    const cssRes = await fetch(`${baseUrl}/styles.css`);
    assert.equal(cssRes.status, 200);
    const cssText = await cssRes.text();
    assert.ok(cssText.includes('#fafafa') && cssText.includes('#171717'), 'Expected Geist theme tokens in styles.css');

    // Verify GET /health
    const healthRes = await fetch(`${baseUrl}/health`);
    assert.equal(healthRes.status, 200);
    const healthJson = await healthRes.json();
    assert.ok(healthJson.instanceId, 'health response missing instanceId');
    assert.ok(healthJson.hostname, 'health response missing hostname');
    assert.equal(typeof healthJson.pid, 'number');
    assert.equal(typeof healthJson.uptimeSec, 'number');

    // Verify GET /api/work?ms=150 & forwarded headers
    const workRes = await fetch(`${baseUrl}/api/work?ms=150`);
    assert.equal(workRes.status, 200);
    const workJson = await workRes.json();
    assert.ok(workJson.instanceId, 'work response missing instanceId');
    assert.equal(workJson.requestedMs, 150);
    assert.ok(workJson.responseTimeMs >= 130, `expected >= 130ms, got ${workJson.responseTimeMs}`);
    assert.ok(workJson.forwardedFor, 'expected X-Forwarded-For header to be forwarded by Nginx');
    assert.ok(workJson.realIp, 'expected X-Real-IP header to be forwarded by Nginx');

    console.log('3) Verifying round-robin distribution across initial 2 instances...');
    const rrCounts = new Map();
    for (let i = 0; i < 16; i += 1) {
      const res = await fetch(`${baseUrl}/api/work?ms=10`);
      assert.equal(res.status, 200);
      const body = await res.json();
      rrCounts.set(body.instanceId, (rrCounts.get(body.instanceId) || 0) + 1);
    }
    console.log('   Distribution:', Object.fromEntries(rrCounts));
    assert.equal(rrCounts.size, 2, 'Expected both initial instances to serve requests');
    for (const count of rrCounts.values()) {
      assert.ok(count >= 6, `Expected near-even round-robin share, got ${count}/16`);
    }

    console.log('4) Verifying Nginx failover & scaler self-healing on worker crash...');
    const firstWorker = [...scaler.instances.values()][0];
    const killedPid = firstWorker.pid;
    process.kill(killedPid);

    const failoverResults = await Promise.all(
      Array.from({ length: 6 }, () => fetch(`${baseUrl}/api/work?ms=20`).then((r) => r.status))
    );
    assert.ok(
      failoverResults.every((status) => status === 200),
      `Expected 200 across all failover requests, got ${failoverResults.join(',')}`
    );

    await waitForCondition(
      () => {
        const snap = scaler.getClusterSnapshot();
        const healthy = snap.instances.filter((i) => i.status === 'healthy');
        const oldGone = !snap.instances.some((i) => i.pid === killedPid);
        return healthy.length === 2 && oldGone;
      },
      10000,
      300,
      'scaler self-healing replacement'
    );
    console.log('   Failover succeeded with 0 dropped requests and scaler restored 2 healthy workers.');

    console.log('5) Triggering scale-out with concurrent load...');
    let stopLoad = false;
    let loadErrors = 0;
    const loadWorkers = Promise.all(
      Array.from({ length: 12 }, async () => {
        while (!stopLoad) {
          try {
            const res = await fetch(`${baseUrl}/api/work?ms=140`);
            if (res.status !== 200) {
              loadErrors += 1;
            } else {
              await res.json();
            }
          } catch {
            loadErrors += 1;
          }
        }
      })
    );

    const scaledSnapshot = await waitForCondition(
      () => {
        const snap = scaler.getClusterSnapshot();
        return snap.activeInstances >= 4 ? snap : null;
      },
      25000,
      400,
      'scale-out to >= 4 instances'
    );
    console.log(
      `   Scaled out to ${scaledSnapshot.activeInstances} active instances (rps=${scaledSnapshot.metrics.rps}, loadErrors=${loadErrors})`
    );

    stopLoad = true;
    await loadWorkers;
    assert.equal(loadErrors, 0, `Expected 0 errors during live scale-out/reloads, got ${loadErrors}`);

    // Verify new instances receive traffic after Nginx reload
    const postScaleCounts = new Map();
    for (let i = 0; i < 24; i += 1) {
      const res = await fetch(`${baseUrl}/api/work?ms=15`);
      assert.equal(res.status, 200);
      const data = await res.json();
      postScaleCounts.set(data.instanceId, (postScaleCounts.get(data.instanceId) || 0) + 1);
    }
    console.log('   Post-scale distribution:', Object.fromEntries(postScaleCounts));
    assert.ok(
      postScaleCounts.size >= 3,
      `Expected >= 3 distinct instances serving traffic after scale-out, got ${postScaleCounts.size}`
    );

    console.log('6) Stopping load and verifying scale-in back to minInstances=2...');
    const scaledInSnapshot = await waitForCondition(
      () => {
        const snap = scaler.getClusterSnapshot();
        return snap.activeInstances === 2 && snap.instances.every((i) => i.status === 'healthy')
          ? snap
          : null;
      },
      30000,
      500,
      'scale-in back to 2 instances'
    );
    console.log(
      `   Scaled back in cleanly to ${scaledInSnapshot.activeInstances} instances (state=${scaledInSnapshot.scalingState}).`
    );

    console.log('\nALL VERIFICATION CHECKS PASSED!');
  } finally {
    await scaler.stop();
    await fs.promises.rm(isolatedRuntimeDir, { recursive: true, force: true }).catch(() => {});
  }
}

runTests().catch((err) => {
  console.error('\nVERIFICATION FAILED:', err);
  process.exitCode = 1;
});
