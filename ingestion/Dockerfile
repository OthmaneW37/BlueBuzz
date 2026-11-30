# Producteur Jetstream -> Kafka (volet 1)
FROM python:3.13.5-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY ingestion/requirements.txt /app/ingestion/requirements.txt
RUN pip install --no-cache-dir -r /app/ingestion/requirements.txt
COPY ingestion /app/ingestion
RUN useradd -u 10001 -m bluebuzz && mkdir -p /state && chown bluebuzz /state
USER bluebuzz
EXPOSE 9108
# exec form : le processus Python reçoit SIGTERM directement (flush à l'arrêt)
CMD ["python", "-m", "ingestion.producer"]
