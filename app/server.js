'use strict';

const os = require('node:os');
const path = require('node:path');
const express = require('express');

const PORT = Number(process.env.PORT || 3001);
const HOST = process.env.HOST || '127.0.0.1';
const INSTANCE_ID = process.env.INSTANCE_ID || `app-${PORT}`;
const SCALER_TELEMETRY_URL = process.env.SCALER_TELEMETRY_URL || 'http://127.0.0.1:9090/api/cluster';
const PUBLIC_DIR = path.join(__dirname, 'public');
const MAX_WORK_MS = 10000;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseWorkDelay(rawMs) {
  if (rawMs === undefined || rawMs === '') {
    return { ok: true, value: 150 };
  }
  const parsed = Number(rawMs);
  if (!Number.isFinite(parsed) || parsed < 0) {
    return { ok: false, error: 'Query parameter "ms" must be a non-negative number.' };
  }
  return { ok: true, value: Math.min(Math.round(parsed), MAX_WORK_MS) };
}

function createApp() {
  const app = express();
  app.set('trust proxy', true);
  app.disable('x-powered-by');

  app.use((_req, res, next) => {
    res.setHeader('X-Instance-Id', INSTANCE_ID);
    next();
  });

  app.get('/health', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.status(200).json({
      status: 'ok',
      instanceId: INSTANCE_ID,
      hostname: os.hostname(),
      pid: process.pid,
      port: PORT,
      uptimeSec: Number(process.uptime().toFixed(2)),
      timestamp: new Date().toISOString(),
    });
  });

  app.get('/api/work', async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const parsed = parseWorkDelay(req.query.ms);
    if (!parsed.ok) {
      res.status(400).json({ ok: false, error: parsed.error, instanceId: INSTANCE_ID });
      return;
    }

    const startedAtNs = process.hrtime.bigint();
    if (parsed.value > 0) {
      await sleep(parsed.value);
    }
    const elapsedMs = Number((Number(process.hrtime.bigint() - startedAtNs) / 1e6).toFixed(2));

    res.setHeader('X-Response-Time-Ms', String(elapsedMs));
    res.status(200).json({
      ok: true,
      instanceId: INSTANCE_ID,
      hostname: os.hostname(),
      pid: process.pid,
      port: PORT,
      requestedMs: parsed.value,
      responseTimeMs: elapsedMs,
      forwardedFor: req.get('x-forwarded-for') || null,
      realIp: req.get('x-real-ip') || null,
      timestamp: new Date().toISOString(),
    });
  });

  // Stateless pass-through when accessing an app instance directly without Nginx
  app.get('/api/cluster', async (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const upstream = await fetch(SCALER_TELEMETRY_URL, {
        signal: AbortSignal.timeout(1200),
      });
      if (!upstream.ok) {
        throw new Error(`Scaler responded with HTTP ${upstream.status}`);
      }
      const data = await upstream.json();
      res.status(200).json({ ...data, servedByInstanceId: INSTANCE_ID });
    } catch {
      res.status(200).json({
        mode: 'standalone',
        scalingState: 'standalone',
        desiredInstances: 1,
        activeInstances: 1,
        minInstances: 1,
        maxInstances: 1,
        servedByInstanceId: INSTANCE_ID,
        metrics: {
          rps: 0,
          avgResponseTimeMs: 0,
          totalRequests: 0,
          windowSec: 0,
        },
        instances: [
          {
            instanceId: INSTANCE_ID,
            host: HOST,
            port: PORT,
            pid: process.pid,
            status: 'healthy',
            uptimeSec: Number(process.uptime().toFixed(2)),
            requestCount: 0,
            avgResponseTimeMs: 0,
          },
        ],
        events: [],
        recentRequests: [],
        timestamp: new Date().toISOString(),
      });
    }
  });

  app.use(express.static(PUBLIC_DIR, { index: false }));

  app.get('/', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.sendFile(path.join(PUBLIC_DIR, 'index.html'));
  });

  return app;
}

if (require.main === module) {
  const app = createApp();
  const server = app.listen(PORT, HOST, () => {
    console.log(`[${INSTANCE_ID}] listening on http://${HOST}:${PORT} (pid=${process.pid})`);
  });

  function shutdown(signal) {
    console.log(`[${INSTANCE_ID}] received ${signal}, closing HTTP server gracefully...`);
    server.close(() => {
      process.exit(0);
    });
    setTimeout(() => process.exit(0), 2500).unref();
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

module.exports = { createApp, parseWorkDelay };
