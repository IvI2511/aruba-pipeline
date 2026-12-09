# Imagen del pipeline: Python 3.12 + Java 17 (Spark) + cliente de MySQL.
#   docker compose -f docker-compose.pipeline.yml run --rm pipeline incremental
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless default-mysql-client \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pipeline/ pipeline/
COPY scripts/ scripts/
COPY sql/ sql/
COPY tests/ tests/
COPY web/vuelos.js web/vuelos.js
ENTRYPOINT ["python", "-m", "pipeline"]
CMD ["incremental"]
