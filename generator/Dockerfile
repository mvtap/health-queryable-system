FROM python:3.12-slim
RUN pip install --no-cache-dir tzdata
WORKDIR /app
COPY generate.py .
ENTRYPOINT ["python", "generate.py"]
