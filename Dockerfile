FROM node:22-alpine
LABEL org.opencontainers.image.source=https://github.com/okneigres/reverse-proxy-tunnel

WORKDIR /app
ENV NODE_ENV=production

COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

COPY src ./src
COPY public /srv/static

USER node
EXPOSE 8080
ENV PORT=8080 STATIC_DIR=/srv/static

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s \
  CMD wget -qO- "http://127.0.0.1:${PORT}/_tunnel/health" >/dev/null || exit 1

ENTRYPOINT ["node", "src/cli.js"]
# "server" (default) or "client"
CMD ["server"]
