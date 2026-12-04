# syntax=docker/dockerfile:1.7
# MLflow tracking server and UI (modbus ADR-027, D3). There is no official image with the PostgreSQL driver and pinned
# dependencies, so the platform builds its own: Python 3.12 slim + MLflow and its whole dependency tree, pinned by
# version and sha256 (requirements.txt). Nothing is installed when the pod starts, so the pod needs no internet access.
# Built and scanned by .github/workflows/images.yml; deployed by digest in platform/k8s/mlflow.
FROM python:3.12-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --no-deps --require-hashes -r /tmp/requirements.txt \
 && rm -f /tmp/requirements.txt \
 && useradd --uid 1000 --create-home --shell /usr/sbin/nologin mlflow
USER 1000
WORKDIR /home/mlflow
EXPOSE 5000
ENTRYPOINT ["mlflow"]
