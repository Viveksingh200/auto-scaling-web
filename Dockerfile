FROM node:22-bookworm-slim

# Install system Nginx for reverse proxy & dynamic upstream reloads on Linux
RUN apt-get update \
  && apt-get install -y --no-install-recommends nginx \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install full dependencies first so Tailwind CSS v4 CLI can compile styles
COPY package.json package-lock.json ./
RUN npm ci

# Copy application source (node_modules and Windows .nginx binaries excluded via .dockerignore)
COPY . .

# Build production CSS and strip devDependencies for a smaller runtime image
RUN npm run build:css \
  && npm prune --omit=dev \
  && mkdir -p balancer/logs balancer/temp/client_body balancer/temp/proxy balancer/temp/fastcgi balancer/temp/uwsgi balancer/temp/scgi \
  && chmod -R 777 balancer/logs balancer/temp

ENV NODE_ENV=production
EXPOSE 10000

CMD ["node", "scaler/index.js"]
