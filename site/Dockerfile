# The site as a container, from the root of the repository: docker build -f site/Dockerfile .
# It serves plain HTTP on port 80, behind a proxy that has the certificate (Coolify's, for one).
FROM node:24-bookworm-slim AS build
WORKDIR /raft
COPY package.json ./
COPY src src
COPY sim sim
COPY viz viz
COPY scripts scripts
COPY site site
COPY python python
RUN node --no-warnings scripts/build-site.ts --out /dist

FROM caddy:2-alpine
COPY site/Caddyfile /etc/caddy/Caddyfile
COPY --from=build /dist /srv
USER 65534
EXPOSE 80
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 CMD wget -q -O /dev/null http://127.0.0.1/ || exit 1
