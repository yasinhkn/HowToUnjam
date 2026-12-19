FROM python:3.11-slim
RUN pip install --no-cache-dir confluent-kafka clickhouse-connect
WORKDIR /app
COPY events_sink.py /app/events_sink.py
CMD ["python", "-u", "/app/events_sink.py"]
