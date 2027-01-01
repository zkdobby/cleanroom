# A C and C++ toolchain image for build actions: Ubuntu 24.04 with GCC 13, the same paths as an
# Ubuntu 24.04 workstation, so Bazel's detected local toolchain also works inside the machines.
FROM ubuntu:24.04
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      build-essential python3 zip unzip ca-certificates \
 && rm -rf /var/lib/apt/lists/*
