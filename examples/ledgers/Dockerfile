FROM python:3.13-alpine
RUN pip install --no-cache-dir anthropic==0.40.0
COPY agents.py kv.py session.py supervise.py swarm.py /app/
COPY --from=sdk capsid /app/capsid
