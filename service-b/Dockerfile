FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY service-b/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY storage.py messaging.py service-b/main.py ./

CMD ["python", "main.py"]
