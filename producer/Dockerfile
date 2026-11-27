FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

# Corre sin privilegios de root
RUN useradd --create-home appuser
USER appuser

CMD ["python", "-u", "producer.py"]
