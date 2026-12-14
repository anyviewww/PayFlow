FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN --mount=type=secret,id=ca if [ -f /run/secrets/ca ]; then export PIP_CERT=/run/secrets/ca; fi && pip install --no-cache-dir -r requirements.txt
COPY --chown=10001:10001 alembic.ini .
COPY --chown=10001:10001 migrations migrations
COPY --chown=10001:10001 payflow payflow
USER 10001
