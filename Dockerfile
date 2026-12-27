FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    FASTEMBED_CACHE_PATH=/opt/fastembed \
    CACHE_EMBED=fastembed

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && mkdir -p /opt/fastembed \
    && python -c "from fastembed import TextEmbedding; TextEmbedding(model_name='sentence-transformers/all-MiniLM-L6-v2', cache_dir='/opt/fastembed')"

COPY gateway ./gateway
COPY control ./control
COPY worker ./worker
COPY eval_runner ./eval_runner
COPY agent ./agent
COPY admin ./admin
COPY scripts ./scripts
COPY mcp_spend ./mcp_spend
COPY shared ./shared
COPY migrations ./migrations

RUN useradd --create-home --uid 10001 tomato \
    && chown -R tomato:tomato /app /opt/fastembed
USER tomato

CMD ["python", "-m", "gateway"]
