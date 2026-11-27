FROM python:3.10-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY hetero_node_agent.py .
EXPOSE 8000

CMD ["python", "-m", "uvicorn", "hetero_node_agent:app", "--host", "0.0.0.0", "--port", "8000"]
