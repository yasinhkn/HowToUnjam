FROM python:3.11-slim
RUN pip install --no-cache-dir eclipse-sumo==1.29.0 traci==1.29.0 sumolib==1.29.0 \
    confluent-kafka==2.16.2 PyYAML==6.0.4
RUN apt-get update && apt-get install -y --no-install-recommends \
    libfox-1.6-0 libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf /usr/lib/x86_64-linux-gnu/libFOX-1.6.so.0 /usr/lib/x86_64-linux-gnu/libFOX-1-2aae7c49.6.so.0.0.59 \
    && ldconfig \
    && /usr/local/lib/python3.11/site-packages/sumo/bin/sumo --version
WORKDIR /app
COPY bridge/ /app/bridge/
COPY common/ /app/common/
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "bridge.main"]
