FROM rust:1.89-slim-bookworm
# The image already has this version. Without this, every run downloads it again.
ENV RUSTUP_TOOLCHAIN=1.89.0
RUN apt-get update \
    && apt-get install -y --no-install-recommends dmsetup e2fsprogs gcc libc6-dev protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
