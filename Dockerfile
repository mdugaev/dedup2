FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PORT=9000

COPY app/ /app/

EXPOSE 9000
VOLUME ["/config"]

CMD ["python", "/app/server.py"]
