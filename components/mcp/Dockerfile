FROM python:3.12-slim
WORKDIR /srv
RUN pip install --no-cache-dir mcp==1.30.0
COPY server.py guide.md ./
# ponytail: one process, no auth: it listens on loopback only (compose) and only calls the read-only endpoint.
CMD ["python", "server.py"]
