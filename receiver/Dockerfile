FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    H2DEMO_SENDER_HOST=sender \
    H2DEMO_SENDER_PORT=8080 \
    H2DEMO_WEB_HOST=0.0.0.0 \
    H2DEMO_WEB_PORT=5000 \
    H2DEMO_DOWNLOAD_DIR=/tmp/h2demo-downloads

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

EXPOSE 5000
CMD ["python", "app.py"]
