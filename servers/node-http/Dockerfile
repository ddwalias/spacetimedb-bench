FROM node:24-slim AS builder
WORKDIR /app
COPY package.json ./
RUN npm install --production

FROM node:24-slim
WORKDIR /app
COPY --from=builder /app/node_modules ./node_modules
COPY server.ts ./
CMD ["node", "--experimental-strip-types", "server.ts"]
