FROM python:3.12-slim

WORKDIR /app
COPY scripts/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY scripts/ ./scripts/

ENTRYPOINT ["python", "scripts/ingest.py"]
