FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# HTTP API / Swagger UI
EXPOSE 8000/tcp
# QUIC server + the two local UDP relay paths (documented; used inside the container)
EXPOSE 9100/udp 9101/udp 9102/udp

ENV DRILL_HOST=127.0.0.1 \
    DRILL_QUIC_PORT=9100 \
    DRILL_RELAY_A_PORT=9101 \
    DRILL_RELAY_B_PORT=9102 \
    DRILL_DATA_DIR=/app/data

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
