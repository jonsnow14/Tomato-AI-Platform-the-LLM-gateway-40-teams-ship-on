FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY gateway ./gateway
COPY control ./control
COPY worker ./worker
COPY eval_runner ./eval_runner
COPY agent ./agent
COPY admin ./admin
COPY shared ./shared
COPY migrations ./migrations

RUN useradd --create-home --uid 10001 tomato \
    && chown -R tomato:tomato /app
USER tomato

CMD ["python", "-m", "gateway"]
