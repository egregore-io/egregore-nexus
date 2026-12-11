# Test-only runtime for Ubuntu 24.04 remotely compiled native qualification binaries.
# No compiler, harness package, provider credential, operator home, or user manager.
FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        coreutils \
        dbus-daemon \
        gir1.2-glib-2.0 \
        libssl3t64 \
        libstdc++6 \
        python3-gi \
    && rm -rf /var/lib/apt/lists/*
ENV NEXUS_NO_SYSTEMD_SCOPE=1
