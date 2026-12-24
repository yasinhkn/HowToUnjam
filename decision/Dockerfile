FROM python:3.11-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2 PyYAML==6.0.4
WORKDIR /app
COPY decision/__init__.py decision/logic.py decision/service.py decision/config.yaml /app/decision/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "decision.service"]
