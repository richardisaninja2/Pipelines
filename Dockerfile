# Incremental Orders Load Pipeline - FastAPI service
# Same image runs locally (docker run / compose), on Cloud Run, or on Kubernetes.

# Debian slim, not Alpine: pandas and psycopg2 ship prebuilt wheels for glibc,
# so installs are fast and need no compiler.
FROM python:3.12-slim

# Unbuffered logs so Cloud Run / kubectl logs show output immediately;
# no .pyc files in the image.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PORT=8080 \
    OUTPUT_DIR=/tmp

WORKDIR /app

# Dependencies first: this layer is cached and only rebuilt when
# requirements.txt changes, not on every code edit.
COPY requirements.txt .
RUN pip install -r requirements.txt

# Application code
COPY incremental_load.py main.py ./

# Run as a non-root user
RUN useradd --create-home --uid 10001 appuser
USER appuser

EXPOSE 8080

# Cloud Run sets $PORT; default to 8080 everywhere else.
# `exec` makes uvicorn PID 1 so it receives SIGTERM and shuts down cleanly.
# One worker on purpose: staging tables have fixed names, so loads must not overlap.
CMD ["sh", "-c", "exec uvicorn main:app --host 0.0.0.0 --port ${PORT} --workers 1"]
