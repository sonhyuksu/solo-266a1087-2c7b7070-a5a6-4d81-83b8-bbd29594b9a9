FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    H2DEMO_DATA_DIR=/data \
    H2DEMO_SENDER_HOST=0.0.0.0 \
    H2DEMO_SENDER_PORT=8080

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

# 构建期生成两份 > 64 KiB 的内置文件及 SHA-256 清单
RUN mkdir -p /data && python generate_files.py

EXPOSE 8080
CMD ["python", "h2_server.py"]
