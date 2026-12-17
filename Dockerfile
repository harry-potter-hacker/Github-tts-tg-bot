FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tts_engine.py bot_server.py ./

CMD ["sh", "-c", "uvicorn bot_server:app --host 0.0.0.0 --port ${PORT:-10000}"]
