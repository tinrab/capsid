FROM python:3.13-alpine
RUN apk add --no-cache curl nodejs
COPY kv.ts sql.py /app/
COPY --from=python capsid /app/capsid
COPY --from=typescript package.json /app/node_modules/@capsidjs/sdk/package.json
COPY --from=typescript dist /app/node_modules/@capsidjs/sdk/dist
