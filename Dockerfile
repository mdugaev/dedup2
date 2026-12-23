FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PORT=9000

COPY app/ /app/

EXPOSE 9000
VOLUME ["/config"]

# Запускатор выбирает код в томе (обновления из UI) либо встроенную копию;
# поэтому образ пересобирается один раз, дальше обновления — в томе
CMD ["python", "/app/launcher.py"]
