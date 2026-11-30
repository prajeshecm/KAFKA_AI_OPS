# Small official Python image; 3.12 has ready-made confluent-kafka wheels
FROM python:3.12-slim

WORKDIR /app

# Install dependencies first so Docker caches this layer between code changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Then copy the server code
COPY kafka_server.py .

# Run as a non-root user (least privilege)
RUN useradd --create-home mcp
USER 10001

# Settings for running inside Docker
ENV MCP_TRANSPORT=http \
    MCP_HOST=0.0.0.0 \
    MCP_PORT=8000 \
    KAFKA_BOOTSTRAP=kafka:29092 \
    PYTHONUNBUFFERED=1

EXPOSE 8000
CMD ["python", "kafka_server.py"]
