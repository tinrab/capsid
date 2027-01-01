# `just build-database-image` replaces the first two stages with the SDKs of
# the checkout.
FROM python:3.13-alpine AS python
RUN pip install --no-cache-dir --target / capsidpy

FROM node:24-alpine AS typescript
RUN npm pack @capsidjs/sdk && tar -xzf capsidjs-sdk-*.tgz --strip-components=1

FROM python:3.13-alpine
RUN apk add --no-cache curl nodejs
COPY keys.ts kv.ts quorum.py search.py sql.py store.py /app/
COPY --from=python capsidpy /app/capsidpy
COPY --from=typescript package.json /app/node_modules/@capsidjs/sdk/package.json
COPY --from=typescript dist /app/node_modules/@capsidjs/sdk/dist
