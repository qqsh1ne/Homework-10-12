FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY service-a/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY storage.py messaging.py test_delivery.py service-a/main.py ./

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
