# Same Python version as the Codespace
FROM python:3.14-slim

WORKDIR /app

# Install dependencies first: this layer is cached and only rebuilds when requirements.txt changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Then copy the code, which changes often
COPY ingest.py .

# Arguments after the image name (e.g. --start 2025-01-08) are passed to ingest.py
ENTRYPOINT ["python", "ingest.py"]
