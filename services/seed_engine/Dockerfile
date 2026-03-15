# AiOL Seed Engine Dockerfile
FROM python:3.12-slim-bookworm

WORKDIR /app

# Install system deps for ONNX and hiredis
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential && \
    rm -rf /var/lib/apt/lists/*

COPY services/seed_engine/pyproject.toml ./
RUN pip install --no-cache-dir .

COPY services/seed_engine/ ./

EXPOSE 50054
CMD ["python", "engine.py"]
