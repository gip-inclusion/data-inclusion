FROM ghcr.io/mlflow/mlflow:v3.18.1-full@sha256:ed4e82fb823d9c3c9c99ceeb94c4d5cfcca2d07e968d4b5e29919ee7a8132faf

# extra dependencies of mlflow[auth], installed at build time rather than at startup
COPY requirements.txt requirements.txt
RUN pip install --no-cache-dir --no-deps --require-hashes -r requirements.txt \
    && pip check
