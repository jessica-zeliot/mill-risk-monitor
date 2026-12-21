# One image for every role; Condense's ENVs panel sets APP (see app/main.py).
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ /app/
COPY config/ /config/
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app MILLS_FILE=/config/mills.json
EXPOSE 8080
CMD ["python", "main.py"]
