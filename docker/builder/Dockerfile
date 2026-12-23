# Build environment for samplez: Rust, clang and libclang for bindgen, a
# Release build of libmxl installed under /opt/mxl, and the
# tools of the RT gates.
FROM debian:trixie-20261218@sha256:db311a288aef4e4e0a3c2c1de9a948150774c7a16ac449fc117c899faff8902c AS libmxl

SHELL ["/bin/bash", "-euo", "pipefail", "-c"]

# renovate: datasource=github-tags depName=dmf-mxl/mxl tag=v1.1.0
ARG MXL_SHA=8f3f1096e804bfb822eb959cdf2fc23199a7d15d
# vcpkg tool and registry checkout. Port versions follow the
# builtin-baseline and minimum versions in libmxl's vcpkg.json, so the
# checkout has to contain that baseline commit.
# renovate: datasource=git-refs depName=https://github.com/microsoft/vcpkg branch=master
ARG VCPKG_REF=3d22b64585ca026e881728fd87e541c23a611a43

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential clang lld cmake ninja-build git curl zip unzip tar \
      pkg-config ca-certificates python3 linux-libc-dev autoconf automake \
      libtool bison flex nasm \
 && rm -rf /var/lib/apt/lists/*

# The upstream CMake presets expect vcpkg at ~/vcpkg.
RUN git clone https://github.com/microsoft/vcpkg.git /root/vcpkg \
 && git -C /root/vcpkg checkout -q "${VCPKG_REF}" \
 && /root/vcpkg/bootstrap-vcpkg.sh -disableMetrics

RUN git init -q /src/mxl \
 && git -C /src/mxl fetch -q --depth 1 https://github.com/dmf-mxl/mxl.git "${MXL_SHA}" \
 && git -C /src/mxl checkout -q FETCH_HEAD
WORKDIR /src/mxl
RUN cmake --preset Linux-Clang-Release \
      -DBUILD_DOCS=OFF -DBUILD_TESTS=OFF -DBUILD_TOOLS=ON -DBUILD_UTILS=OFF \
      -DCMAKE_INSTALL_PREFIX=/opt/mxl -DCMAKE_INSTALL_LIBDIR=lib \
 && cmake --build build/Linux-Clang-Release \
 && cmake --install build/Linux-Clang-Release \
 && install -Dm0644 LICENSE.txt /opt/mxl/share/licenses/mxl/LICENSE.txt \
 && cp -r LICENSES /opt/mxl/share/licenses/mxl/LICENSES \
 && for d in build/Linux-Clang-Release/vcpkg_installed/x64-linux/share/*/; do \
      if [ -f "${d}copyright" ]; then \
        install -Dm0644 "${d}copyright" "/opt/mxl/share/licenses/$(basename "${d}")/copyright"; \
      fi; \
    done

FROM debian:trixie-20261218@sha256:db311a288aef4e4e0a3c2c1de9a948150774c7a16ac449fc117c899faff8902c

SHELL ["/bin/bash", "-euo", "pipefail", "-c"]

# renovate: datasource=rust-version depName=rust
ARG RUST_VERSION=1.100.1
# RUSTUP_SHA256 is the sha256 of rustup-init at RUSTUP_VERSION, from
# rustup-init.sha256 beside it; a version bump replaces both.
# renovate: datasource=github-tags depName=rust-lang/rustup
ARG RUSTUP_VERSION=1.29.4
ARG RUSTUP_SHA256=dd881cd289f588cae10e098b675fe77e2dc66cba7246a2ef2381f33a0f363c13

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential clang libclang-dev pkg-config ca-certificates curl git \
 && rm -rf /var/lib/apt/lists/*

ENV RUSTUP_HOME=/usr/local/rustup CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH
RUN curl -sSfo /tmp/rustup-init \
      "https://static.rust-lang.org/rustup/archive/${RUSTUP_VERSION}/x86_64-unknown-linux-gnu/rustup-init" \
 && echo "${RUSTUP_SHA256}  /tmp/rustup-init" | sha256sum -c - \
 && chmod +x /tmp/rustup-init \
 && /tmp/rustup-init -y --no-modify-path --profile minimal \
      --default-toolchain "${RUST_VERSION}" --component clippy,rustfmt \
 && rm /tmp/rustup-init \
 && chmod -R a+w "${RUSTUP_HOME}" "${CARGO_HOME}" \
 && rustc -V && cargo -V && cargo clippy -V && cargo fmt --version

# The RT gates: a pinned nightly with rust-src for RealtimeSanitizer
# (-Zsanitizer=realtime with -Zbuild-std), and valgrind with the Gungraun
# (formerly iai-callgrind) runner for the instruction-count benchmarks.
# renovate: datasource=rust-version depName=rust-nightly
ARG NIGHTLY=nightly-2026-09-20
# renovate: datasource=crate depName=gungraun-runner versioning=semver
ARG GUNGRAUN_VERSION=0.20.1
# renovate: datasource=deb depName=valgrind registryUrl=https://deb.debian.org/debian?suite=trixie&components=main&binaryArch=amd64 versioning=deb
ARG VALGRIND_VERSION=1:3.24.0-3
RUN apt-get update \
 && apt-get install -y --no-install-recommends valgrind="${VALGRIND_VERSION}" \
 && rm -rf /var/lib/apt/lists/* \
 && rustup toolchain install "${NIGHTLY}" --profile minimal --component rust-src \
 && cargo install --locked gungraun-runner --version "${GUNGRAUN_VERSION}" \
 && rm -rf "${CARGO_HOME}/registry" "${CARGO_HOME}/git" \
 && chmod -R a+w "${RUSTUP_HOME}" "${CARGO_HOME}" \
 && valgrind --version && gungraun-runner --version \
 && rustc "+${NIGHTLY}" -V
ENV SAMPLEZ_NIGHTLY=${NIGHTLY}

COPY --from=libmxl /opt/mxl /opt/mxl
RUN echo /opt/mxl/lib > /etc/ld.so.conf.d/mxl.conf && ldconfig
ENV PATH=/opt/mxl/bin:$PATH
