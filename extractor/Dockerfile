FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY vitaldb_producer.py .
CMD ["python", "vitaldb_producer.py"]
