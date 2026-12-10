FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]>=3.2"
COPY durable/ durable/
COPY workloads/ workloads/
CMD ["python", "-m", "durable.worker"]
