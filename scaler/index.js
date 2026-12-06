'use strict';

const fs = require('node:fs');
const http = require('node:http');
const { spawn } = require('node:child_process');
const { loadConfig } = require('./config');
const { NginxManager, findAvailablePort, atomicWriteFile, sleep } = require('./nginx-manager');

function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

class AutoScaler {
  constructor(config = loadConfig()) {
    this.config = config;
    this.nginx = new NginxManager(config.balancerDir, config.runtimeDir || config.balancerDir);
    this.telemetryServer = null;
    this.telemetryPort = config.preferredTelemetryPort;
    this.ownsStateFile = false;

    this.instances = new Map();
    this.addrToInstanceId = new Map();
    this.nextInstanceSeq = 1;

    this.windowSamples = [];
    this.totalRequests = 0;
    this.recentRequests = [];
    this.timeline = [];
    this.events = [];

    this.startedAtMs = Date.now();
    this.lastScaleAt = 0;
    this.scaleOutCooldownUntil = 0;
    this.scaleInCooldownUntil = 0;
    this.lowLoadStreak = 0;
    this.scalingState = 'starting';
    this.lastScalingReason = 'Initializing cluster';

    this.pollTimer = null;
    this.tickInProgress = false;
    this.shuttingDown = false;
  }

  addEvent(type, message) {
    const entry = {
      timestamp: new Date().toISOString(),
      type,
      message,
    };
    this.events.unshift(entry);
    if (this.events.length > 50) {
      this.events.length = 50;
    }
    console.log(`[scaler][${entry.timestamp}] [${type.toUpperCase()}] ${message}`);
  }

  getUsedPortsSet() {
    const used = new Set([this.nginx.activePort, this.telemetryPort]);
    for (const inst of this.instances.values()) {
      used.add(inst.port);
    }
    return used;
  }

  async spawnWorker({ reloadNginx = false } = {}) {
    const port = await findAvailablePort(this.config.baseWorkerPort, 50, this.getUsedPortsSet());
    const instanceId = `app-${this.nextInstanceSeq}`;
    this.nextInstanceSeq += 1;
    const upstreamAddr = `127.0.0.1:${port}`;

    const child = spawn(process.execPath, [this.config.appEntry], {
      cwd: this.config.rootDir,
      env: {
        ...process.env,
        HOST: '127.0.0.1',
        PORT: String(port),
        INSTANCE_ID: instanceId,
        SCALER_TELEMETRY_URL: `http://127.0.0.1:${this.telemetryPort}/api/cluster`,
      },
      stdio: ['ignore', 'pipe', 'pipe'],
      windowsHide: true,
    });

    const record = {
      instanceId,
      host: '127.0.0.1',
      port,
      upstreamAddr,
      pid: child.pid,
      child,
      exited: false,
      exitCode: null,
      status: 'starting',
      startedAt: new Date().toISOString(),
      uptimeSec: 0,
      consecutiveFailures: 0,
      lastHealthCheckAt: null,
      lastHealthLatencyMs: null,
      requestCount: 0,
      totalLatencyMs: 0,
      avgResponseTimeMs: 0,
      failoverCount: 0,
    };

    child.stdout.on('data', (buf) => {
      const msg = buf.toString().trim();
      if (msg) console.log(msg);
    });
    child.stderr.on('data', (buf) => {
      const msg = buf.toString().trim();
      if (msg) console.error(`[${instanceId}][err] ${msg}`);
    });
    child.once('exit', (code) => {
      record.exited = true;
      record.exitCode = code;
      if (!this.shuttingDown && record.status !== 'draining') {
        record.status = 'unhealthy';
      }
    });

    this.instances.set(instanceId, record);
    this.addrToInstanceId.set(upstreamAddr, instanceId);

    const ready = await this.waitForWorkerReady(record);
    if (!ready) {
      this.instances.delete(instanceId);
      await this.terminateWorkerProcess(record);
      throw new Error(`Worker ${instanceId} on port ${port} failed startup health check`);
    }

    if (reloadNginx) {
      try {
        await this.nginx.updateUpstreamAndReload([...this.instances.values()]);
      } catch (err) {
        this.instances.delete(instanceId);
        await this.terminateWorkerProcess(record);
        throw err;
      }
    }

    return record;
  }

  async waitForWorkerReady(record) {
    const deadline = Date.now() + this.config.startupReadyTimeoutMs;
    while (Date.now() < deadline) {
      if (record.exited) return false;
      const ok = await this.probeInstanceHealth(record);
      if (ok) {
        record.status = 'healthy';
        return true;
      }
      await sleep(150);
    }
    return false;
  }

  async probeInstanceHealth(record) {
    if (record.exited) {
      record.consecutiveFailures += 1;
      return false;
    }
    const startNs = process.hrtime.bigint();
    try {
      const res = await fetch(`http://${record.host}:${record.port}/health`, {
        signal: AbortSignal.timeout(this.config.healthTimeoutMs),
      });
      const latencyMs = Number((Number(process.hrtime.bigint() - startNs) / 1e6).toFixed(2));
      record.lastHealthCheckAt = new Date().toISOString();
      record.lastHealthLatencyMs = latencyMs;
      if (!res.ok) {
        record.consecutiveFailures += 1;
        return false;
      }
      const payload = await res.json();
      record.pid = payload.pid ?? record.pid;
      record.uptimeSec = Number(payload.uptimeSec ?? 0);
      record.consecutiveFailures = 0;
      if (record.status !== 'draining') {
        record.status = 'healthy';
      }
      return true;
    } catch {
      record.lastHealthCheckAt = new Date().toISOString();
      record.consecutiveFailures += 1;
      return false;
    }
  }

  async terminateWorkerProcess(record) {
    if (!record.child || record.exited) return;
    try {
      record.child.kill('SIGTERM');
    } catch {
      return;
    }
    const exitedCleanly = await Promise.race([
      new Promise((resolve) => record.child.once('exit', () => resolve(true))),
      sleep(2000).then(() => false),
    ]);
    if (!exitedCleanly && !record.exited) {
      try {
        record.child.kill('SIGKILL');
      } catch {
        // Ignore already dead process
      }
    }
  }

  async removeWorkerGracefully(record, reason) {
    record.status = 'draining';
    await this.nginx.updateUpstreamAndReload([...this.instances.values()]);
    if (this.config.drainGraceMs > 0) {
      await sleep(this.config.drainGraceMs);
    }
    this.instances.delete(record.instanceId);
    await this.terminateWorkerProcess(record);
    this.addEvent('scale_in', `Removed ${record.instanceId} (:${record.port}) — ${reason}`);
  }

  async checkAllInstancesHealth() {
    const current = [...this.instances.values()].filter((inst) => inst.status !== 'draining');
    await Promise.all(current.map((inst) => this.probeInstanceHealth(inst)));

    const dead = [];
    for (const inst of current) {
      if (inst.exited || inst.consecutiveFailures >= this.config.healthFailThreshold) {
        inst.status = 'unhealthy';
        dead.push(inst);
      }
    }

    if (dead.length > 0) {
      for (const inst of dead) {
        this.instances.delete(inst.instanceId);
        this.addEvent(
          'health',
          `Instance ${inst.instanceId} (:${inst.port}) became unhealthy (${inst.exited ? `exited code=${inst.exitCode}` : `${inst.consecutiveFailures} failed probes`}); removing from upstream`
        );
      }
      await this.nginx.updateUpstreamAndReload([...this.instances.values()]);
      await Promise.all(dead.map((inst) => this.terminateWorkerProcess(inst)));
    }
  }

  async ingestLogs() {
    const entries = await this.nginx.readNewAccessLogEntries();
    const now = Date.now();
    const cutoff = now - this.config.metricsWindowMs;

    for (const entry of entries) {
      const uri = String(entry.uri || '');
      if (uri === '/api/cluster' || uri === '/favicon.ico' || uri === '/styles.css') continue;

      const addrs = String(entry.upstreamAddr || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
      const statuses = String(entry.upstreamStatus || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
      const rts = String(entry.upstreamResponseTime || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);

      // Record any intermediate failover attempts
      for (let i = 0; i < addrs.length - 1; i += 1) {
        const failedId = this.addrToInstanceId.get(addrs[i]);
        const failedInst = failedId ? this.instances.get(failedId) : null;
        if (failedInst) {
          failedInst.failoverCount += 1;
        }
      }

      const finalAddr = addrs[addrs.length - 1] || '-';
      const finalStatus = Number(statuses[statuses.length - 1] || entry.status || 0);
      const parsedRtSec = Number.parseFloat(rts[rts.length - 1]);
      const responseTimeMs = Number.isFinite(parsedRtSec)
        ? Number((parsedRtSec * 1000).toFixed(2))
        : Number((Number(entry.requestTime || 0) * 1000).toFixed(2));

      const instanceId = this.addrToInstanceId.get(finalAddr) || finalAddr;
      const inst = this.instances.get(instanceId);
      if (inst) {
        inst.requestCount += 1;
        inst.totalLatencyMs += responseTimeMs;
        inst.avgResponseTimeMs = Number((inst.totalLatencyMs / inst.requestCount).toFixed(2));
      }

      const tsMs = Number(entry.msec) ? Math.round(Number(entry.msec) * 1000) : now;
      this.totalRequests += 1;

      if (tsMs >= cutoff) {
        this.windowSamples.push({
          tsMs,
          durationMs: responseTimeMs,
          status: finalStatus || Number(entry.status || 200),
          instanceId,
        });
      }

      this.recentRequests.unshift({
        timestamp: new Date(tsMs).toISOString(),
        method: entry.method || 'GET',
        uri,
        status: Number(entry.status || finalStatus || 200),
        instanceId,
        upstreamAddr: finalAddr,
        responseTimeMs,
      });
      if (this.recentRequests.length > 25) {
        this.recentRequests.length = 25;
      }
    }

    this.windowSamples = this.windowSamples.filter((s) => s.tsMs >= cutoff);
  }

  computeMetrics(now = Date.now()) {
    const cutoff = now - this.config.metricsWindowMs;
    this.windowSamples = this.windowSamples.filter((s) => s.tsMs >= cutoff);

    const healthyCount = [...this.instances.values()].filter((i) => i.status === 'healthy').length;
    const effectiveWindowSec = Math.max(
      1,
      Math.min(this.config.metricsWindowMs, now - this.startedAtMs) / 1000
    );
    const rps = Number((this.windowSamples.length / effectiveWindowSec).toFixed(2));
    const rpsPerInstance =
      healthyCount > 0 ? Number((rps / healthyCount).toFixed(2)) : rps;

    const avgResponseTimeMs =
      this.windowSamples.length > 0
        ? Number(
            (
              this.windowSamples.reduce((acc, s) => acc + s.durationMs, 0) /
              this.windowSamples.length
            ).toFixed(2)
          )
        : 0;

    return {
      rps,
      rpsPerInstance,
      avgResponseTimeMs,
      windowSampleCount: this.windowSamples.length,
      windowSec: Number((this.config.metricsWindowMs / 1000).toFixed(1)),
      totalRequests: this.totalRequests,
      healthyCount,
    };
  }

  async ensureMinimumInstances() {
    let added = false;
    while (this.instances.size < this.config.minInstances) {
      const worker = await this.spawnWorker({ reloadNginx: false });
      this.addEvent(
        'info',
        `Spawned replacement worker ${worker.instanceId} (127.0.0.1:${worker.port}, pid=${worker.pid}) to maintain minInstances=${this.config.minInstances}`
      );
      added = true;
    }
    if (added) {
      await this.nginx.updateUpstreamAndReload([...this.instances.values()]);
    }
  }

  async evaluateScaling(metrics, now) {
    const activeCount = this.instances.size;
    const scaleOutInCooldown = now < this.scaleOutCooldownUntil;
    const scaleInInCooldown = now < this.scaleInCooldownUntil;

    const highRps = metrics.rpsPerInstance >= this.config.scaleOutRpsPerInstance;
    const highLatency =
      metrics.windowSampleCount >= this.config.minSamplesForLatency &&
      metrics.avgResponseTimeMs >= this.config.scaleOutLatencyMs;
    const lowLoad =
      metrics.rpsPerInstance <= this.config.scaleInRpsPerInstance && !highLatency;

    if (highRps || highLatency) {
      this.lowLoadStreak = 0;
      const reason = highRps
        ? `RPS/instance ${metrics.rpsPerInstance} >= ${this.config.scaleOutRpsPerInstance}`
        : `Avg latency ${metrics.avgResponseTimeMs} ms >= ${this.config.scaleOutLatencyMs} ms`;

      if (activeCount >= this.config.maxInstances) {
        this.scalingState = 'steady';
        this.lastScalingReason = `At maxInstances=${this.config.maxInstances} (${reason})`;
        return;
      }

      if (scaleOutInCooldown) {
        this.scalingState = 'cooldown';
        this.lastScalingReason = `Scale-out waiting on cooldown (${reason})`;
        return;
      }

      this.scalingState = 'scaling_out';
      this.lastScalingReason = `Scaling out ${activeCount} -> ${activeCount + 1} (${reason})`;
      const worker = await this.spawnWorker({ reloadNginx: true });
      this.lastScaleAt = Date.now();
      this.scaleOutCooldownUntil = this.lastScaleAt + this.config.scaleOutCooldownMs;
      this.scaleInCooldownUntil = this.lastScaleAt + this.config.scaleInCooldownMs;
      this.addEvent(
        'scale_out',
        `Scaled OUT ${activeCount} -> ${this.instances.size}: added ${worker.instanceId} (:${worker.port}) [${reason}], Nginx reloaded`
      );
      this.scalingState = 'cooldown';
      return;
    }

    if (lowLoad && activeCount > this.config.minInstances) {
      this.lowLoadStreak += 1;
      const reason = `Low traffic (${metrics.rpsPerInstance} rps/inst <= ${this.config.scaleInRpsPerInstance})`;

      if (scaleInInCooldown) {
        this.scalingState = 'cooldown';
        this.lastScalingReason = `Scale-in waiting on cooldown (${reason})`;
        return;
      }

      if (this.lowLoadStreak < this.config.scaleInConsecutivePolls) {
        this.scalingState = 'steady';
        this.lastScalingReason = `Observing low traffic (${this.lowLoadStreak}/${this.config.scaleInConsecutivePolls} checks)`;
        return;
      }

      // Remove the most recently added (highest-numbered) instance first
      const candidates = [...this.instances.values()].sort((a, b) => b.port - a.port);
      const target = candidates[0];
      if (!target) return;

      this.scalingState = 'scaling_in';
      this.lastScalingReason = `Scaling in ${activeCount} -> ${activeCount - 1} (${reason})`;
      await this.removeWorkerGracefully(target, reason);
      this.lowLoadStreak = 0;
      this.lastScaleAt = Date.now();
      this.scaleOutCooldownUntil = this.lastScaleAt + this.config.scaleOutCooldownMs;
      this.scaleInCooldownUntil = this.lastScaleAt + this.config.scaleInCooldownMs;
      this.scalingState = this.instances.size > this.config.minInstances ? 'cooldown' : 'steady';
      return;
    }

    this.lowLoadStreak = 0;
    const anyCooldown =
      (activeCount < this.config.maxInstances && scaleOutInCooldown) ||
      (activeCount > this.config.minInstances && scaleInInCooldown);

    if (anyCooldown) {
      this.scalingState = 'cooldown';
    } else if (metrics.healthyCount < this.instances.size) {
      this.scalingState = 'degraded';
      this.lastScalingReason = 'One or more instances degraded; checking health';
    } else {
      this.scalingState = 'steady';
      this.lastScalingReason = `Steady at ${this.instances.size} instance${this.instances.size === 1 ? '' : 's'}`;
    }
  }

  getClusterSnapshot() {
    const now = Date.now();
    const metrics = this.computeMetrics(now);
    const activeCount = this.instances.size;
    const remainingScaleOutMs =
      activeCount < this.config.maxInstances ? Math.max(0, this.scaleOutCooldownUntil - now) : 0;
    const remainingScaleInMs =
      activeCount > this.config.minInstances ? Math.max(0, this.scaleInCooldownUntil - now) : 0;
    const remainingCooldownMs = Math.max(remainingScaleOutMs, remainingScaleInMs);

    const instances = [...this.instances.values()]
      .sort((a, b) => a.port - b.port)
      .map((inst) => ({
        instanceId: inst.instanceId,
        host: inst.host,
        port: inst.port,
        pid: inst.pid,
        status: inst.status,
        startedAt: inst.startedAt,
        uptimeSec: inst.uptimeSec,
        requestCount: inst.requestCount,
        avgResponseTimeMs: inst.avgResponseTimeMs,
        failoverCount: inst.failoverCount,
        lastHealthCheckAt: inst.lastHealthCheckAt,
        lastHealthLatencyMs: inst.lastHealthLatencyMs,
      }));

    return {
      mode: 'cluster',
      nginxPort: this.nginx.activePort,
      preferredNginxPort: this.config.preferredNginxPort,
      telemetryPort: this.telemetryPort,
      url: `http://localhost:${this.nginx.activePort}`,
      scalingState: this.scalingState,
      lastScalingReason: this.lastScalingReason,
      activeInstances: instances.length,
      minInstances: this.config.minInstances,
      maxInstances: this.config.maxInstances,
      cooldown: {
        active: remainingCooldownMs > 0,
        remainingMs: remainingCooldownMs,
        remainingSec: Number((remainingCooldownMs / 1000).toFixed(1)),
      },
      thresholds: {
        scaleOutRpsPerInstance: this.config.scaleOutRpsPerInstance,
        scaleInRpsPerInstance: this.config.scaleInRpsPerInstance,
        scaleOutLatencyMs: this.config.scaleOutLatencyMs,
        scaleOutCooldownSec: this.config.scaleOutCooldownMs / 1000,
        scaleInCooldownSec: this.config.scaleInCooldownMs / 1000,
      },
      metrics,
      instances,
      history: this.timeline,
      events: this.events,
      recentRequests: this.recentRequests,
      timestamp: new Date(now).toISOString(),
    };
  }

  async persistState() {
    const payload = {
      nginxPort: this.nginx.activePort,
      telemetryPort: this.telemetryPort,
      url: `http://localhost:${this.nginx.activePort}`,
      activeInstances: this.instances.size,
      minInstances: this.config.minInstances,
      maxInstances: this.config.maxInstances,
      scalingState: this.scalingState,
      pid: process.pid,
      updatedAt: new Date().toISOString(),
    };
    await atomicWriteFile(this.config.stateFilePath, JSON.stringify(payload, null, 2));
    this.ownsStateFile = true;
  }

  async tick() {
    if (this.tickInProgress || this.shuttingDown) return;
    this.tickInProgress = true;
    try {
      await this.ingestLogs();
      await this.checkAllInstancesHealth();
      await this.ensureMinimumInstances();

      const now = Date.now();
      const metrics = this.computeMetrics(now);
      this.timeline.push({
        timestamp: new Date(now).toISOString(),
        rps: metrics.rps,
        avgResponseTimeMs: metrics.avgResponseTimeMs,
        instances: metrics.healthyCount,
      });
      if (this.timeline.length > 45) {
        this.timeline.shift();
      }

      await this.evaluateScaling(metrics, now);
      await this.persistState();
    } catch (err) {
      this.addEvent('health', `Control loop error: ${err.message}`);
    } finally {
      this.tickInProgress = false;
    }
  }

  async startTelemetryServer() {
    this.telemetryPort = await findAvailablePort(this.config.preferredTelemetryPort, 20);
    this.telemetryServer = http.createServer((req, res) => {
      if (req.url && req.url.startsWith('/api/cluster')) {
        const snapshot = this.getClusterSnapshot();
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Cache-Control': 'no-store',
        });
        res.end(JSON.stringify(snapshot));
        return;
      }

      if (req.url && req.url.startsWith('/health')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ status: 'ok', role: 'scaler', pid: process.pid }));
        return;
      }

      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Not Found' }));
    });

    await new Promise((resolve, reject) => {
      this.telemetryServer.once('error', reject);
      this.telemetryServer.listen(this.telemetryPort, '127.0.0.1', resolve);
    });
  }

  async ensureNoDuplicateInstance() {
    if (this.config.isolated) return;
    let state;
    try {
      const raw = await fs.promises.readFile(this.config.stateFilePath, 'utf8');
      state = JSON.parse(raw);
    } catch {
      return;
    }

    if (!state || !isPidAlive(Number(state.pid))) return;

    try {
      const res = await fetch(`http://127.0.0.1:${state.telemetryPort}/health`, {
        signal: AbortSignal.timeout(800),
      });
      if (res.ok) {
        throw new Error(
          `Another AutoScaler instance is already running (pid=${state.pid}, url=${state.url}). Stop it before starting a second instance.`
        );
      }
    } catch (err) {
      if (err.message.startsWith('Another AutoScaler')) throw err;
    }
  }

  async start() {
    await this.ensureNoDuplicateInstance();
    await this.startTelemetryServer();
    const nginxInfo = await this.nginx.init(this.config.preferredNginxPort, this.telemetryPort);

    if (nginxInfo.usedFallbackPort) {
      this.addEvent(
        'info',
        `Port ${nginxInfo.preferredPort} is already in use on this machine; Nginx fell back to port ${nginxInfo.activePort}`
      );
    }

    for (let i = 0; i < this.config.minInstances; i += 1) {
      const worker = await this.spawnWorker({ reloadNginx: false });
      this.addEvent(
        'info',
        `Started initial worker ${worker.instanceId} (127.0.0.1:${worker.port}, pid=${worker.pid})`
      );
    }

    await this.nginx.start([...this.instances.values()]);
    this.scalingState = 'steady';
    this.lastScalingReason = `Initialized ${this.instances.size} healthy instances`;
    this.addEvent(
      'info',
      `Nginx reverse proxy listening on http://localhost:${this.nginx.activePort} (telemetry on :${this.telemetryPort})`
    );

    await this.persistState();
    this.pollTimer = setInterval(() => {
      this.tick();
    }, this.config.pollIntervalMs);
  }

  async stop() {
    if (this.shuttingDown) return;
    this.shuttingDown = true;
    console.log('\n[scaler] Shutting down Nginx and worker instances...');

    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }

    // Wait briefly if an active poll/scale tick is finishing so Nginx reload doesn't race shutdown
    const waitDeadline = Date.now() + 2500;
    while (this.tickInProgress && Date.now() < waitDeadline) {
      await sleep(50);
    }

    await this.nginx.stop();

    const workers = [...this.instances.values()];
    this.instances.clear();
    await Promise.all(workers.map((w) => this.terminateWorkerProcess(w)));

    if (this.telemetryServer) {
      await new Promise((resolve) => this.telemetryServer.close(() => resolve()));
      this.telemetryServer = null;
    }

    if (this.ownsStateFile) {
      await fs.promises.rm(this.config.stateFilePath, { force: true }).catch(() => {});
      this.ownsStateFile = false;
    }
    console.log('[scaler] Shutdown complete.');
  }
}

if (require.main === module) {
  const scaler = new AutoScaler();

  const handleSignal = async (signal) => {
    console.log(`[scaler] Received ${signal}`);
    await scaler.stop();
    process.exit(0);
  };

  process.on('SIGINT', () => handleSignal('SIGINT'));
  process.on('SIGTERM', () => handleSignal('SIGTERM'));

  scaler.start().catch(async (err) => {
    console.error(`[scaler] Failed to start: ${err.message}`);
    await scaler.stop();
    process.exit(1);
  });
}

module.exports = { AutoScaler };
