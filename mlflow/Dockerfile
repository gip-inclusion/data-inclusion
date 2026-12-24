FROM ghcr.io/mlflow/mlflow:v3.19.0-full@sha256:12f5b73739987707dd1aad93c2d8b7d6cac0a12afd3562d183ecfc38ac4b216b

# extra dependencies of mlflow[auth], installed at build time rather than at startup
COPY requirements.txt requirements.txt
RUN pip install --no-cache-dir --no-deps --require-hashes -r requirements.txt \
    && pip check
