# Auto-Scaling Web App with Nginx Load Balancing

A local, runnable Node.js + Nginx mini project demonstrating **stateless horizontal scaling**, **Nginx reverse-proxy load balancing**, **automatic failover**, **active health checks**, **cooldown-protected scale-out / scale-in**, and a **live light-themed cluster dashboard**.

## Project Structure

```text
mini-project/
├── app/
│   ├── server.js               # Stateless Express service (/health, /api/work, /)
│   └── public/
│       └── index.html          # Light-themed real-time cluster dashboard UI
├── balancer/
│   ├── nginx.conf              # Nginx reverse proxy config (port 8080, failover, forwarded headers)
│   ├── upstream.conf           # Dynamic upstream server list updated by scaler
│   └── setup-nginx.js          # Resolves Nginx or downloads official portable Windows Nginx
├── scaler/
│   ├── config.js               # Thresholds, min/max instances, cooldown & health check settings
│   ├── nginx-manager.js        # Nginx lifecycle, atomic upstream updates, -t validation, log tailing
│   └── index.js                # Auto-scaler controller & telemetry endpoint (:9090)
├── loadtest/
│   ├── index.js                # Concurrent load generator to trigger scale-out, then stop
│   └── verify.js               # End-to-end verification suite
├── package.json
└── README.md
```

## Architecture Overview

1. **Stateless Web App (`app/server.js`)**:
   - Exposes `GET /health` returning HTTP `200` with `{ status, instanceId, hostname, pid, port, uptimeSec, timestamp }`.
   - Exposes `GET /api/work?ms=150` simulating async delay and returning `{ ok, instanceId, hostname, pid, port, requestedMs, responseTimeMs, forwardedFor, realIp, timestamp }`.
   - Exposes `GET /` serving the light-themed dashboard UI (`app/public/index.html`).
   - Maintains zero cross-request state across worker processes.

2. **Nginx Load Balancer (`balancer/nginx.conf` + `balancer/upstream.conf`)**:
   - Listens on port `8080` (if port `8080` is already bound on the host, the scaler automatically falls back to the next open port starting at `8081` and records the active port in `scaler/state.json`).
   - Routes requests across `app_cluster` using round-robin with `max_fails=2 fail_timeout=10s` and `proxy_next_upstream error timeout invalid_header http_502 http_503 http_504`.
   - Forwards `Host`, `X-Real-IP`, `X-Forwarded-For`, and `X-Forwarded-Proto` headers.
   - Emits JSON access logs (`cluster_json`) and routes `/api/cluster` to the scaler telemetry server (`127.0.0.1:9090`) with `access_log off;` so dashboard polling does not skew traffic metrics.

3. **Auto-Scaler Controller (`scaler/index.js`)**:
   - Boots `minInstances=2` workers (`app-1`, `app-2`, ...), writes `balancer/upstream.conf`, validates with `nginx -t`, and starts Nginx.
   - Polls worker `/health` endpoints and tails `balancer/logs/access.log` every `2000ms` over an `8000ms` sliding window.
   - Scales dynamically between `minInstances=2` and `maxInstances=6`:
     - **Scale Out (+1)**: when `RPS/instance >= 5` or `avgLatency >= 350 ms` (with `>= 4` samples), enforcing `scaleOutCooldownMs = 6000ms`. Starts the new worker, verifies `/health`, updates `upstream.conf`, validates via `nginx -t`, and reloads Nginx cleanly (`nginx -s reload`).
     - **Scale In (-1)**: when `RPS/instance <= 1.0` for `2` consecutive checks and outside `scaleInCooldownMs = 8000ms`. Removes the worker from `upstream.conf` and reloads Nginx first, waits `1000ms` drain grace, then stops the worker cleanly.
     - **Self-Healing**: if a worker exits or fails `3` consecutive health probes, removes it from Nginx upstream and spawns a replacement to maintain at least `minInstances`.

## Setup

Install Node.js dependencies and verify/download local Nginx (on Windows, this downloads the official stable `nginx` zip into `balancer/.nginx/` if `nginx` is not already in `PATH`):

```powershell
npm.cmd install
npm.cmd run setup:nginx
```

*(In Command Prompt or macOS/Linux bash, use `npm install` and `npm run setup:nginx`.)*

## Running the Demo

### 1. Start the Auto-Scaler, Load Balancer, and Initial Workers

```powershell
npm.cmd start
```

Watch the console output for the active URL (normally `http://localhost:8080`, or e.g. `http://localhost:8081` if `8080` is occupied on your machine). Open that URL in your browser to view the live dashboard.

### 2. Test Endpoints Directly

```powershell
# Health metadata
curl.exe -s http://localhost:8080/health

# Simulated 150ms async work & load balancing headers
curl.exe -i http://localhost:8080/api/work?ms=150
```

*(Replace `8080` with the active fallback port if the scaler logged one.)*

### 3. Trigger Scale-Out and Observe Scale-In

In a second terminal, run the load generator:

```powershell
npm.cmd run loadtest
```

Default options: `--concurrency 12 --duration 28` (targets `http://localhost:8080/api/work?ms=150`, or auto-detects a fallback port from `scaler/state.json`).

You can also customize parameters or passively watch scale-in in the terminal after load stops:

```powershell
node loadtest/index.js --concurrency 14 --duration 30 --watch 45
```

Observe:
- Worker count climbs from `2` up toward `6` as Nginx reloads dynamically.
- Requests distribute evenly across active instances on the dashboard.
- After load stops, sliding-window RPS drops and the scaler gracefully drains instances back down to `minInstances=2`.

### 4. Stop the Demo

Press `Ctrl+C` in the terminal running `npm.cmd start` (`scaler/index.js`). It will gracefully stop Nginx (`nginx -s quit`) and terminate all managed Node.js worker processes.

## Running Automated Verification

Run the end-to-end verification suite (tests endpoints, forwarded headers, round-robin balance, worker crash failover/self-healing, scale-out, and scale-in):

```powershell
npm.cmd test
```

## Configuration Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `MIN_INSTANCES` | `2` | Minimum worker instances |
| `MAX_INSTANCES` | `6` | Maximum worker instances |
| `BASE_PORT` | `3001` | Starting port for backend workers |
| `NGINX_PORT` | `PORT` or `8080` | Preferred Nginx port (uses `NGINX_PORT`, then `PORT`, else `8080`; falls back if busy) |
| `SCALER_PORT` | `9090` | Preferred scaler telemetry port |
| `POLL_INTERVAL_MS` | `2000` | Health and metrics poll interval |
| `METRICS_WINDOW_MS` | `8000` | Sliding window for RPS and latency |
| `SCALE_OUT_RPS_PER_INSTANCE` | `5` | Per-instance RPS threshold for scale-out |
| `SCALE_IN_RPS_PER_INSTANCE` | `1.0` | Per-instance RPS threshold for scale-in |
| `SCALE_OUT_LATENCY_MS` | `350` | Avg response latency threshold (ms) for scale-out |
| `SCALE_OUT_COOLDOWN_MS` | `6000` | Cooldown after scaling before next scale-out |
| `SCALE_IN_COOLDOWN_MS` | `8000` | Cooldown after scaling before next scale-in |

## Deploying on Render (Docker)

This repository includes a `Dockerfile`, `.dockerignore`, and `render.yaml` Blueprint for running Nginx, the Node.js auto-scaler, and worker processes together inside a single Linux container.

### Option A: Deploy via Render Blueprint (`render.yaml`)

1. Push the repository to GitHub or GitLab.
2. In the Render dashboard, select **New +** -> **Blueprint** and connect the repository.
3. Render automatically reads `render.yaml` (`runtime: docker`, `plan: free`, `healthCheckPath: /health`, `MIN_INSTANCES=2`, `MAX_INSTANCES=4`).

### Option B: Manual Docker Web Service

1. In Render, select **New +** -> **Web Service** and connect the repository.
2. Choose **Docker** as the language/runtime.
3. Set **Health Check Path** to `/health`.
4. Add environment variables as needed (recommended on Free 512 MB RAM tier: `MIN_INSTANCES=2`, `MAX_INSTANCES=4`).

Render injects `PORT` dynamically at runtime. `scaler/config.js` binds Nginx to `PORT` (when `NGINX_PORT` is unset), while worker processes listen internally on `127.0.0.1:3001+` and Nginx runs in foreground mode (`daemon off;`) on Linux.

Once live, point the local load generator at your deployed URL to observe scale-out and scale-in on the live dashboard:

```powershell
node loadtest/index.js --url https://<your-service>.onrender.com/api/work?ms=150 --concurrency 12 --duration 25 --watch 35
```

