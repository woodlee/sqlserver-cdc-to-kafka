# syntax=docker/dockerfile:1
# Pin by digest in your build pipeline (e.g. python:3.12-slim-trixie@sha256:...) for reproducible builds.
FROM python:3.12-slim-trixie AS builder

WORKDIR /srv

RUN apt-get update \
  && apt-get install -y --no-install-recommends unixodbc-dev python3-dev freetds-dev build-essential gcc g++ \
  && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml .
RUN python -m venv /opt/venv \
  && /opt/venv/bin/pip install --no-cache-dir --upgrade pip \
  && /opt/venv/bin/pip install --no-cache-dir '.[replayer]'


FROM python:3.12-slim-trixie

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

WORKDIR /srv

# The Microsoft apt repo is added via its signing key (checked by apt) rather than an unverified .deb.
RUN apt-get update \
  && apt-get install -y --no-install-recommends curl gnupg ca-certificates \
  && . /etc/os-release \
  && DEB_MAJOR="${VERSION_ID%%.*}" \
  && ARCH="$(dpkg --print-architecture)" \
  && curl -fsSL https://packages.microsoft.com/keys/microsoft-2025.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
  && echo "deb [arch=${ARCH} signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/${DEB_MAJOR}/prod ${VERSION_CODENAME} main" \
       > /etc/apt/sources.list.d/mssql-release.list \
  && apt-get update \
  && ACCEPT_EULA=Y apt-get install -y --no-install-recommends unixodbc msodbcsql18 libct4 libsybdb5 dumb-init \
  && apt-get purge -y --auto-remove curl gnupg \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

# The app runs from the venv; the base image's own build tooling is not needed at runtime (and setuptools in the
# base image has carried CVEs).
RUN pip uninstall -y setuptools wheel

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

RUN groupadd --system --gid 10001 app && useradd --system --uid 10001 --gid app --no-create-home app

COPY --chown=app:app cdc_kafka cdc_kafka
COPY --chown=app:app replayer replayer

USER 10001:10001

ENTRYPOINT ["dumb-init", "--rewrite", "15:2", "--"]
CMD ["python", "-m", "cdc_kafka"]
