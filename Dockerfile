FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    OMP_NUM_THREADS=1 \
    ORT_LOGGING_LEVEL=3 \
    ENABLE_LOCAL_SETUP=0

WORKDIR /app

# libgomp1 is needed by onnxruntime (mb-capcha-ocr) on Debian slim
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY store.py mb_client.py app.py ./

# Single worker is mandatory so polling + outbox stay deterministic and RAM stays ~120-180 MB on Render Free (512 MB).
CMD ["sh", "-c", "uvicorn app:create_app --factory --host 0.0.0.0 --port ${PORT:-3000} --workers 1"]
