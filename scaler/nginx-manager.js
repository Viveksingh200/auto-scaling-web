'use strict';

const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const { spawn, execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { ensureNginx } = require('../balancer/setup-nginx');

const execFileAsync = promisify(execFile);

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function canBindAddress(port, host) {
  return new Promise((resolve) => {
    const server = net.createServer();
    server.unref();
    server.once('error', () => resolve(false));
    server.once('listening', () => {
      server.close(() => resolve(true));
    });
    server.listen({ port, host, exclusive: true });
  });
}

function isPortAcceptingConnections(port, host) {
  return new Promise((resolve) => {
    const socket = net.createConnection({ port, host });
    socket.setTimeout(250);
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('timeout', () => {
      socket.destroy();
      resolve(false);
    });
    socket.once('error', () => {
      socket.destroy();
      resolve(false);
    });
  });
}

async function isPortAvailable(port) {
  if (await isPortAcceptingConnections(port, '127.0.0.1')) return false;
  if (await isPortAcceptingConnections(port, '::1')) return false;
  const okAny = await canBindAddress(port, '0.0.0.0');
  if (!okAny) return false;
  const okLoopback = await canBindAddress(port, '127.0.0.1');
  return okLoopback;
}

async function findAvailablePort(preferredPort, maxScan = 30, reservedPorts = new Set()) {
  for (let offset = 0; offset <= maxScan; offset += 1) {
    const candidate = preferredPort + offset;
    if (reservedPorts.has(candidate)) continue;
    if (await isPortAvailable(candidate)) {
      return candidate;
    }
  }
  throw new Error(`No open TCP port found starting at ${preferredPort}`);
}

async function atomicWriteFile(filePath, content) {
  const tmpPath = `${filePath}.${process.pid}.tmp`;
  await fs.promises.writeFile(tmpPath, content, 'utf8');
  let lastErr = null;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    try {
      await fs.promises.rename(tmpPath, filePath);
      return;
    } catch (err) {
      lastErr = err;
      await sleep(40 * (attempt + 1));
    }
  }
  await fs.promises.rm(tmpPath, { force: true }).catch(() => {});
  throw lastErr;
}

class NginxManager {
  constructor(balancerDir, runtimeDir = balancerDir) {
    this.balancerDir = balancerDir;
    this.runtimeDir = runtimeDir;
    this.logsDir = path.join(runtimeDir, 'logs');
    this.tempDir = path.join(runtimeDir, 'temp');
    this.templateConfigPath = path.join(balancerDir, 'nginx.conf');
    this.runtimeConfigPath = path.join(runtimeDir, 'runtime.nginx.conf');
    this.upstreamPath = path.join(runtimeDir, 'upstream.conf');
    this.accessLogPath = path.join(this.logsDir, 'access.log');
    this.errorLogPath = path.join(this.logsDir, 'error.log');
    this.pidPath = path.join(this.logsDir, 'nginx.pid');

    this.nginxBin = null;
    this.nginxProcess = null;
    this.startedByUs = false;
    this.activePort = 8080;
    this.telemetryPort = 9090;
    this.logOffset = 0;
    this.partialLine = '';
    this.reloadQueue = Promise.resolve();
  }

  async init(preferredPort, telemetryPort) {
    this.nginxBin = await ensureNginx();
    this.telemetryPort = telemetryPort;

    const dirs = [
      this.logsDir,
      this.tempDir,
      path.join(this.tempDir, 'client_body'),
      path.join(this.tempDir, 'proxy'),
      path.join(this.tempDir, 'fastcgi'),
      path.join(this.tempDir, 'uwsgi'),
      path.join(this.tempDir, 'scgi'),
    ];
    for (const dir of dirs) {
      await fs.promises.mkdir(dir, { recursive: true });
      if (process.platform !== 'win32') {
        // Ensure dropped-privilege Nginx workers (e.g. www-data on Linux) can write temp/logs
        await fs.promises.chmod(dir, 0o777).catch(() => {});
      }
    }

    // Truncate logs at clean boot so stale records from prior sessions do not skew metrics
    await fs.promises.writeFile(this.accessLogPath, '', 'utf8');
    await fs.promises.writeFile(this.errorLogPath, '', 'utf8');
    this.logOffset = 0;
    this.partialLine = '';

    this.activePort = await findAvailablePort(preferredPort, 30);
    await this.writeRuntimeConfig();

    return {
      nginxBin: this.nginxBin,
      preferredPort,
      activePort: this.activePort,
      usedFallbackPort: this.activePort !== preferredPort,
    };
  }

  async writeRuntimeConfig() {
    const baseConfig = await fs.promises.readFile(this.templateConfigPath, 'utf8');
    let updated = baseConfig
      .replace(/listen\s+\d+;/, `listen ${this.activePort};`)
      .replace(
        /proxy_pass\s+http:\/\/127\.0\.0\.1:\d+\/api\/cluster;/,
        `proxy_pass http://127.0.0.1:${this.telemetryPort}/api/cluster;`
      );

    if (process.platform !== 'win32' && !/^\s*daemon\s+/m.test(updated)) {
      updated = `daemon off;\n${updated}`;
    }

    await atomicWriteFile(this.runtimeConfigPath, updated);
  }

  async writeUpstreamConfig(instances) {
    const active = instances.filter((inst) => inst.status !== 'draining' && inst.status !== 'stopped');
    const serverLines = active.map(
      (inst) => `    server 127.0.0.1:${inst.port} max_fails=2 fail_timeout=10s; # ${inst.instanceId}`
    );

    const content = [
      '# Dynamically managed by scaler/index.js — changes trigger nginx -s reload',
      'upstream app_cluster {',
      ...serverLines,
      '}',
      '',
    ].join('\n');

    await atomicWriteFile(this.upstreamPath, content);
  }

  async testConfig() {
    if (!fs.existsSync(this.runtimeConfigPath)) {
      await this.writeRuntimeConfig();
    }
    await execFileAsync(
      this.nginxBin,
      ['-p', this.runtimeDir, '-c', this.runtimeConfigPath, '-t'],
      { cwd: this.runtimeDir, windowsHide: true }
    );
  }

  async start(instances) {
    await this.writeUpstreamConfig(instances);
    await this.testConfig();

    this.nginxProcess = spawn(
      this.nginxBin,
      ['-p', this.runtimeDir, '-c', this.runtimeConfigPath],
      {
        cwd: this.runtimeDir,
        stdio: ['ignore', 'pipe', 'pipe'],
        windowsHide: true,
      }
    );
    this.startedByUs = true;

    let stderrBuf = '';
    this.nginxProcess.stderr.on('data', (chunk) => {
      stderrBuf += chunk.toString();
    });

    // Wait briefly to ensure Nginx did not exit immediately due to bind/config failure
    const exitedEarly = await Promise.race([
      new Promise((resolve) => this.nginxProcess.once('exit', (code) => resolve({ exited: true, code }))),
      sleep(450).then(() => ({ exited: false })),
    ]);

    if (exitedEarly.exited) {
      throw new Error(
        `Nginx exited immediately with code ${exitedEarly.code}${stderrBuf ? `: ${stderrBuf.trim()}` : ''}`
      );
    }

    // Wait until Nginx port accepts TCP connections
    const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      if (this.nginxProcess.exitCode !== null) {
        throw new Error(`Nginx exited with code ${this.nginxProcess.exitCode}`);
      }
      if (await isPortAcceptingConnections(this.activePort, '127.0.0.1')) return;
      await sleep(100);
    }

    throw new Error(`Nginx did not begin listening on 127.0.0.1:${this.activePort} within 3000ms`);
  }

  updateUpstreamAndReload(instances) {
    const task = this.reloadQueue.then(async () => {
      await this.writeUpstreamConfig(instances);
      await this.testConfig();
      await execFileAsync(
        this.nginxBin,
        ['-p', this.runtimeDir, '-c', this.runtimeConfigPath, '-s', 'reload'],
        { cwd: this.runtimeDir, windowsHide: true }
      );
    });
    this.reloadQueue = task.catch(() => {});
    return task;
  }

  async readNewAccessLogEntries() {
    let stat;
    try {
      stat = await fs.promises.stat(this.accessLogPath);
    } catch {
      return [];
    }

    if (stat.size < this.logOffset) {
      this.logOffset = 0;
      this.partialLine = '';
    }
    if (stat.size === this.logOffset) {
      return [];
    }

    const bytesToRead = stat.size - this.logOffset;
    const fh = await fs.promises.open(this.accessLogPath, 'r');
    const buffer = Buffer.allocUnsafe(bytesToRead);
    try {
      const { bytesRead } = await fh.read(buffer, 0, bytesToRead, this.logOffset);
      this.logOffset += bytesRead;
      const chunk = this.partialLine + buffer.subarray(0, bytesRead).toString('utf8');
      const lines = chunk.split(/\r?\n/);
      this.partialLine = lines.pop() ?? '';

      const entries = [];
      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          entries.push(JSON.parse(line));
        } catch {
          // Ignore malformed log line
        }
      }
      return entries;
    } finally {
      await fh.close();
    }
  }

  async stop() {
    if (!this.nginxBin || !this.startedByUs) return;

    if (fs.existsSync(this.pidPath)) {
      try {
        await execFileAsync(
          this.nginxBin,
          ['-p', this.runtimeDir, '-c', this.runtimeConfigPath, '-s', 'quit'],
          { cwd: this.runtimeDir, windowsHide: true, timeout: 3000 }
        );
      } catch {
        // Fallback to -s stop below if needed
      }
    }

    if (this.nginxProcess && !this.nginxProcess.killed) {
      const exited = await Promise.race([
        new Promise((resolve) => this.nginxProcess.once('exit', () => resolve(true))),
        sleep(1500).then(() => false),
      ]);
      if (!exited) {
        try {
          await execFileAsync(
            this.nginxBin,
            ['-p', this.runtimeDir, '-c', this.runtimeConfigPath, '-s', 'stop'],
            { cwd: this.runtimeDir, windowsHide: true, timeout: 2000 }
          );
        } catch {
          // Force kill if still running
        }
        try {
          this.nginxProcess.kill('SIGKILL');
        } catch {
          // Already dead
        }
      }
    }

    this.startedByUs = false;
    await fs.promises.rm(this.runtimeConfigPath, { force: true }).catch(() => {});
  }
}

module.exports = {
  NginxManager,
  findAvailablePort,
  isPortAvailable,
  atomicWriteFile,
  sleep,
};
