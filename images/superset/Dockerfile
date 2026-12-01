# syntax=docker/dockerfile:1.7
# Superset for the BI dashboards (modbus ADR-026 §8, option S3): the official image plus the PostgreSQL driver, which
# the official image does not ship (checked 2026-12-01: no psycopg2). Installed at BUILD time, pinned by version and
# sha256 (requirements.txt), so nothing is installed when the pod starts and the pod needs no internet access.
# Built and scanned by .github/workflows/images.yml; deployed by digest in platform/k8s/superset.
FROM apache/superset:6.1.0@sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88

USER root
COPY requirements.txt /tmp/requirements.txt
RUN uv pip install --python /app/.venv/bin/python --no-cache --require-hashes -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt
USER superset
