FROM python:3.12-slim-bookworm AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
RUN useradd --no-create-home --uid 10001 webhook
COPY pyproject.toml .
COPY app ./app
COPY alembic.ini .
COPY migrations ./migrations


FROM base AS test
RUN pip install --no-cache-dir '.[dev]'
COPY tests ./tests
USER webhook
CMD ["python", "-m", "pytest", "-p", "no:cacheprovider", "-m", "integration"]

FROM base AS runtime
RUN install -d -o webhook -g webhook /var/lib/webhook-demo
RUN pip install --no-cache-dir .
USER webhook
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
