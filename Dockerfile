FROM python:3.11-slim
WORKDIR /srv
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY scripts ./scripts
# ROLE=api (default) serves HTTP; ROLE=worker runs the dispatch queue worker
CMD ["sh", "-c", "if [ \"$ROLE\" = \"worker\" ]; then exec arq app.worker.WorkerSettings; else exec gunicorn app.main:app -k uvicorn.workers.UvicornWorker -w ${WEB_CONCURRENCY:-2} -b 0.0.0.0:${PORT:-8000}; fi"]
