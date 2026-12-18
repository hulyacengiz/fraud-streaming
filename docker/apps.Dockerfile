# Lightweight image for the Python services that talk to Kafka: producer + archiver (Group B)
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# The project code is NOT copied into the image: docker-compose mounts the project folder at /app
WORKDIR /app
