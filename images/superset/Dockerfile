# syntax=docker/dockerfile:1.7
# Superset for the BI dashboards (modbus ADR-026 §8, option S3): the official image (its Python 3.12 variant) plus the
# PostgreSQL driver, which the official image does not ship (checked 2026-12-01: no psycopg2). Installed at BUILD
# time, pinned by version and sha256 (requirements.txt), so nothing is installed when the pod starts and the pod needs
# no internet access. Built and scanned by .github/workflows/images.yml; deployed by digest in platform/k8s/superset.
FROM apache/superset:6.1.0-py312@sha256:477b16cf3c28bf573e6686605564bf1c680b5febac50c036d49566f5e59c4ca9

USER root
COPY requirements.txt /tmp/requirements.txt
# The official image had 16 CRITICAL findings with a fix (Trivy, 2026-12-01); all are fixed here, none accepted:
# - Debian: the fixed brotli and perl of bookworm; the kernel headers (linux-libc-dev, and libc6-dev that needs them)
#   removed: they only serve to compile C, and every package here comes as a built wheel;
# - Python: the fixed Pillow, PyJWT, brotli and certifi, with the driver (requirements.txt);
# - uv uninstalled after use: it is a pip package of the system Python (deleting only its binary left its metadata,
#   which Trivy still reports); it is only a build tool here, and its copy carries a CRITICAL finding of its own.
RUN apt-get update \
 && apt-get install -y --no-install-recommends --only-upgrade libbrotli1 perl-base \
 && apt-get purge -y --auto-remove libc6-dev linux-libc-dev \
 && rm -rf /var/lib/apt/lists/* \
 && uv pip install --python /app/.venv/bin/python --no-cache --require-hashes -r /tmp/requirements.txt \
 && /usr/local/bin/pip uninstall -y -q uv \
 && rm -f /tmp/requirements.txt
USER superset
