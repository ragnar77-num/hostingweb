FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY app.py index.html /app/

RUN pip install --no-cache-dir flask

EXPOSE 10000

CMD ["python", "app.py"]
