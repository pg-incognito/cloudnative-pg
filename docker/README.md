# Docker Images

This fork needs two images:

- A patched CloudNativePG operator image, built from the repository root Dockerfile.
- A PostgreSQL image with `pgbackrest` installed, built from `docker/postgres-pgbackrest.Dockerfile`.

Build and push the operator image:

```sh
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  -t quay.io/<namespace>/cloudnative-pg:pgbackrest-main \
  --push .
```

Build and push the PostgreSQL image:

```sh
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  --build-arg POSTGRES_IMAGE=ghcr.io/cloudnative-pg/postgresql:17.5 \
  -t quay.io/<namespace>/postgresql-pgbackrest:17.5 \
  -f docker/postgres-pgbackrest.Dockerfile \
  --push .
```

The operator image provides the patched `/manager` binary. The PostgreSQL image provides the `pgbackrest` executable used by the custom archive and backup commands.
