# `just build-ledger-image` replaces this stage with the SDK of the checkout.
FROM python:3.13-alpine AS python
RUN pip install --no-cache-dir --target / capsidpy

FROM python:3.13-alpine
RUN pip install --no-cache-dir anthropic==0.40.0
COPY agents.py session.py supervise.py swarm.py /app/
COPY --from=python capsidpy /app/capsidpy
