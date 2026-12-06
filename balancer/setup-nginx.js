'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { Readable } = require('node:stream');
const { finished } = require('node:stream/promises');

const BALANCER_DIR = __dirname;
const LOCAL_NGINX_DIR = path.join(BALANCER_DIR, '.nginx');
const LOCAL_NGINX_EXE = path.join(LOCAL_NGINX_DIR, process.platform === 'win32' ? 'nginx.exe' : 'nginx');
const DEFAULT_NGINX_VERSION = process.env.NGINX_VERSION || '1.30.8';

function resolveExistingNginx() {
  if (process.env.NGINX_BIN && fs.existsSync(process.env.NGINX_BIN)) {
    return process.env.NGINX_BIN;
  }

  if (fs.existsSync(LOCAL_NGINX_EXE)) {
    return LOCAL_NGINX_EXE;
  }

  const lookupCmd = process.platform === 'win32' ? 'where.exe' : 'which';
  try {
    const out = execFileSync(lookupCmd, ['nginx'], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim();
    const first = out.split(/\r?\n/).find(Boolean);
    if (first && fs.existsSync(first)) {
      return first;
    }
  } catch {
    // Not on PATH
  }

  return null;
}

async function downloadFile(url, destPath) {
  const res = await fetch(url, { redirect: 'follow' });
  if (!res.ok || !res.body) {
    throw new Error(`HTTP ${res.status} ${res.statusText} fetching ${url}`);
  }
  await fs.promises.mkdir(path.dirname(destPath), { recursive: true });
  const fileStream = fs.createWriteStream(destPath);
  await finished(Readable.fromWeb(res.body).pipe(fileStream));
}

async function installLocalWindowsNginx() {
  const versions = [DEFAULT_NGINX_VERSION, '1.28.0', '1.26.3'];
  const tempRoot = path.join(BALANCER_DIR, '.nginx-download-tmp');
  const zipPath = path.join(tempRoot, 'nginx.zip');
  const extractDir = path.join(tempRoot, 'extracted');

  await fs.promises.rm(tempRoot, { recursive: true, force: true });
  await fs.promises.mkdir(extractDir, { recursive: true });

  let downloadedVersion = null;
  let lastErr = null;

  for (const version of versions) {
    const url = `https://nginx.org/download/nginx-${version}.zip`;
    console.log(`Downloading official Nginx for Windows (${url})...`);
    try {
      await downloadFile(url, zipPath);
      downloadedVersion = version;
      break;
    } catch (err) {
      lastErr = err;
      console.warn(`Failed to download nginx-${version}.zip: ${err.message}`);
    }
  }

  if (!downloadedVersion) {
    throw new Error(`Unable to download Nginx for Windows: ${lastErr ? lastErr.message : 'unknown error'}`);
  }

  execFileSync(
    'powershell.exe',
    [
      '-NoProfile',
      '-NonInteractive',
      '-Command',
      `Expand-Archive -LiteralPath '${zipPath.replace(/'/g, "''")}' -DestinationPath '${extractDir.replace(/'/g, "''")}' -Force`,
    ],
    { stdio: 'inherit' }
  );

  const entries = await fs.promises.readdir(extractDir, { withFileTypes: true });
  const innerDir = entries.find((entry) => entry.isDirectory() && entry.name.startsWith('nginx-'));
  if (!innerDir) {
    throw new Error('Extracted archive did not contain an expected nginx-* directory.');
  }

  const sourceDir = path.join(extractDir, innerDir.name);
  await fs.promises.rm(LOCAL_NGINX_DIR, { recursive: true, force: true });
  await fs.promises.cp(sourceDir, LOCAL_NGINX_DIR, { recursive: true });
  await fs.promises.rm(tempRoot, { recursive: true, force: true });

  if (!fs.existsSync(LOCAL_NGINX_EXE)) {
    throw new Error(`Expected nginx binary missing at ${LOCAL_NGINX_EXE}`);
  }

  console.log(`Installed Nginx ${downloadedVersion} locally at ${LOCAL_NGINX_EXE}`);
  return LOCAL_NGINX_EXE;
}

async function ensureNginx() {
  const existing = resolveExistingNginx();
  if (existing) {
    return existing;
  }

  if (process.platform === 'win32') {
    return installLocalWindowsNginx();
  }

  throw new Error(
    'Nginx binary not found on PATH. Install Nginx (e.g., `brew install nginx` or `sudo apt install nginx`) or set NGINX_BIN.'
  );
}

if (require.main === module) {
  ensureNginx()
    .then((binPath) => {
      console.log(`Using Nginx binary: ${binPath}`);
      try {
        execFileSync(binPath, ['-v'], { stdio: 'inherit' });
      } catch {
        // nginx -v writes to stderr; stdio inherit already prints it
      }
    })
    .catch((err) => {
      console.error(`Nginx setup failed: ${err.message}`);
      process.exitCode = 1;
    });
}

module.exports = {
  BALANCER_DIR,
  LOCAL_NGINX_DIR,
  LOCAL_NGINX_EXE,
  resolveExistingNginx,
  ensureNginx,
};
