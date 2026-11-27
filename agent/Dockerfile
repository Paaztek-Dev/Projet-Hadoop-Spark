FROM python:3.12-slim
RUN pip install --no-cache-dir pymongo==4.10.1 requests==2.32.3
COPY agent.py /app/agent.py
WORKDIR /app
ENTRYPOINT ["python", "/app/agent.py"]
