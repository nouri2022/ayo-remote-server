# Production lightweight container for AYO Remote Signaling Server + Technician Web Dashboard
FROM node:20-alpine

WORKDIR /app

# Install production dependencies first for Docker layer caching
COPY package*.json ./
RUN npm ci --omit=dev

# Copy signaling server and static Technician Web Dashboard
COPY server.js ./
COPY public ./public

ENV NODE_ENV=production
ENV PORT=3000

EXPOSE 3000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:${PORT}/health || exit 1

CMD ["node", "server.js"]
