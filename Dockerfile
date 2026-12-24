FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY metrics_service ./metrics_service
COPY scripts ./scripts
USER nobody
EXPOSE 8000
CMD ["uvicorn", "metrics_service.main:app", "--host", "0.0.0.0", "--port", "8000"]
