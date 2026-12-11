# Test-only native qualification. Build nexus-test.Dockerfile first when this base is absent.
# No harness credentials, operator homes, runtime sockets, or user-manager mounts are required.
ARG NEXUS_TEST_BASE=egregore-nexus-test:local
FROM ${NEXUS_TEST_BASE}
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-gi \
    && rm -rf /var/lib/apt/lists/*
ENV NEXUS_NO_SYSTEMD_SCOPE=1
