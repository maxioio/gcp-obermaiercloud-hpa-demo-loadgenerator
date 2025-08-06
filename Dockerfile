FROM python:3.12-slim
WORKDIR /app
COPY pubsub_worker.py .
RUN pip install google-cloud-pubsub==2.22.0
CMD ["python", "pubsub_worker.py"]