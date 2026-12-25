FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY pyproject.toml ./
COPY src ./src
COPY migrations ./migrations
RUN pip install --no-cache-dir --no-deps .
ENV MIGRATIONS_DIR=/app/migrations
CMD ["uvicorn", "adjacent.app:app", "--host", "0.0.0.0", "--port", "8000"]
