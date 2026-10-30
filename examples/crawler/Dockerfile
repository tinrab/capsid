FROM python:3.13-alpine
RUN apk add --no-cache chromium
COPY crawler.py /app/
COPY --from=guest cell.py /app/
