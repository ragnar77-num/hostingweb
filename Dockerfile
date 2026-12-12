FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY app.py index.html /app/

RUN mkdir -p /app/hosted_bots /app/persistent_data

EXPOSE 10000

CMD ["python", "app.py"]
