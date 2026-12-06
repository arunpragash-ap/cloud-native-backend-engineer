FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --create-home fulfillment
COPY app app
COPY db db
USER fulfillment
CMD ["uvicorn", "app.api:app", "--host", "0.0.0.0", "--port", "8000"]
