# Generator + Kafka producer in one image: runs generate.py and sends each event to the topic, keyed by user_id.
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.16.2 tzdata
COPY generator/generate.py .
COPY components/replay/replay.py .
CMD ["python", "replay.py"]
