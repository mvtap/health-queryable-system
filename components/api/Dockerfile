FROM python:3.12-slim
WORKDIR /srv
RUN pip install --no-cache-dir fastapi==0.115.6 uvicorn==0.34.0 trino==0.333.0 pyyaml==6.0.2
COPY app ./app
# ponytail: one uvicorn process, no workers; queries wait on Trino, not on the CPU.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
