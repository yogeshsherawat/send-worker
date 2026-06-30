FROM node:22-slim

WORKDIR /app

# Install dependencies first for better layer caching.
COPY package.json package-lock.json* ./
RUN npm install --no-audit --no-fund

COPY tsconfig.json ./
COPY src ./src

# Run TypeScript directly via the tsx loader as a SINGLE process so SIGTERM (docker stop)
# reaches the worker for graceful shutdown. `tsx <file>` would fork a child node and
# swallow the signal.
CMD ["node", "--import", "tsx", "src/index.ts"]
