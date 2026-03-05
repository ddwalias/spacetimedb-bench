FROM oven/bun:1.3-slim AS builder
WORKDIR /app
COPY package.json ./
RUN bun install --production

FROM oven/bun:1.3-slim
WORKDIR /app
COPY --from=builder /app/node_modules ./node_modules
COPY server.ts ./
CMD ["bun", "run", "server.ts"]
