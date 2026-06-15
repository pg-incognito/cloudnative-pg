ARG POSTGRES_IMAGE=ghcr.io/cloudnative-pg/postgresql:17.5
FROM ${POSTGRES_IMAGE}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates pgbackrest \
    && rm -rf /var/lib/apt/lists/*

USER postgres
