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
  && /opt/venv/bin/pip install --no-cache-dir .[replayer]


FROM python:3.12-slim-trixie

WORKDIR /srv

# The Microsoft apt repo is added via its signing key (checked by apt) rather than an unverified .deb.
RUN apt-get update \
  && apt-get install -y --no-install-recommends curl gnupg \
  && curl -sSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
  && echo "deb [arch=$(dpkg --print-architecture) signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/$(grep VERSION_ID /etc/os-release | cut -d '"' -f 2 | cut -d '.' -f 1)/prod $(. /etc/os-release && echo $VERSION_CODENAME) main" \
       > /etc/apt/sources.list.d/mssql-release.list \
  && apt-get update \
  && ACCEPT_EULA=Y apt-get install -y --no-install-recommends unixodbc msodbcsql18 freetds-bin libct4 dumb-init \
  && apt-get purge -y --auto-remove curl gnupg \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

RUN groupadd --system --gid 10001 app && useradd --system --uid 10001 --gid app --no-create-home app

COPY --chown=app:app cdc_kafka cdc_kafka
COPY --chown=app:app replayer replayer

USER app

ENTRYPOINT ["dumb-init", "--rewrite", "15:2", "--"]
CMD ["python", "-m", "cdc_kafka"]
