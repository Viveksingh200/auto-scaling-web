'use strict';

const path = require('node:path');

const ROOT_DIR = path.resolve(__dirname, '..');
const APP_ENTRY = path.join(ROOT_DIR, 'app', 'server.js');
const BALANCER_DIR = path.join(ROOT_DIR, 'balancer');
const SCALER_STATE_PATH = path.join(__dirname, 'state.json');

function envNum(name, fallback, min = 0) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < min) return fallback;
  return parsed;
}

function loadConfig() {
  const minInstances = Math.max(1, Math.floor(envNum('MIN_INSTANCES', 2, 1)));
  const maxInstances = Math.max(minInstances, Math.floor(envNum('MAX_INSTANCES', 6, 1)));

  return {
    rootDir: ROOT_DIR,
    appEntry: APP_ENTRY,
    balancerDir: BALANCER_DIR,
    stateFilePath: SCALER_STATE_PATH,

    minInstances,
    maxInstances,
    baseWorkerPort: Math.floor(envNum('BASE_PORT', 3001, 1024)),
    preferredNginxPort: Math.floor(envNum('NGINX_PORT', envNum('PORT', 8080, 1024), 1024)),
    preferredTelemetryPort: Math.floor(envNum('SCALER_PORT', 9090, 1024)),

    pollIntervalMs: envNum('POLL_INTERVAL_MS', 2000, 500),
    metricsWindowMs: envNum('METRICS_WINDOW_MS', 8000, 2000),

    scaleOutRpsPerInstance: envNum('SCALE_OUT_RPS_PER_INSTANCE', 5, 0.1),
    scaleInRpsPerInstance: envNum('SCALE_IN_RPS_PER_INSTANCE', 1.0, 0),
    scaleOutLatencyMs: envNum('SCALE_OUT_LATENCY_MS', 350, 10),
    minSamplesForLatency: Math.floor(envNum('MIN_LATENCY_SAMPLES', 4, 1)),

    scaleOutCooldownMs: envNum('SCALE_OUT_COOLDOWN_MS', 6000, 0),
    scaleInCooldownMs: envNum('SCALE_IN_COOLDOWN_MS', 8000, 0),
    scaleInConsecutivePolls: Math.floor(envNum('SCALE_IN_CONSECUTIVE_POLLS', 2, 1)),

    healthFailThreshold: Math.floor(envNum('HEALTH_FAIL_THRESHOLD', 3, 1)),
    healthTimeoutMs: envNum('HEALTH_TIMEOUT_MS', 1500, 200),
    startupReadyTimeoutMs: envNum('STARTUP_READY_TIMEOUT_MS', 8000, 1000),
    drainGraceMs: envNum('DRAIN_GRACE_MS', 1000, 0),
  };
}

module.exports = { loadConfig };
