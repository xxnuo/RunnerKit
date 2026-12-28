FROM ubuntu:22.04

ARG RUNNER_VERSION=2.339.1
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential clang lld llvm libclang-dev cmake ninja-build pkg-config \
    git curl wget unzip zip xz-utils jq file patchelf rpm fakeroot dpkg-dev \
    squashfs-tools libgtk-3-dev libsecret-1-dev libayatana-appindicator3-dev \
    liblzma-dev libfuse2 openjdk-17-jdk-headless ca-certificates gnupg sudo \
    python3 libssl-dev libicu70 locales dumb-init \
    && rm -rf /var/lib/apt/lists/* \
    && locale-gen en_US.UTF-8

# Install yq
RUN curl -fsSL "https://github.com/mikefarah/yq/releases/latest/download/yq_linux_amd64" -o /usr/local/bin/yq \
    && chmod +x /usr/local/bin/yq

# Install GitHub CLI (gh)
RUN mkdir -p -m 755 /etc/apt/keyrings \
    && curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg | tee /etc/apt/keyrings/githubcli-archive-keyring.gpg >/dev/null \
    && chmod go+r /etc/apt/keyrings/githubcli-archive-keyring.gpg \
    && echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" > /etc/apt/sources.list.d/github-cli.list \
    && apt-get update && apt-get install -y --no-install-recommends gh \
    && rm -rf /var/lib/apt/lists/*

# Install appimagetool (works without FUSE via APPIMAGE_EXTRACT_AND_RUN=1)
RUN curl -fsSL "https://github.com/AppImage/AppImageKit/releases/download/continuous/appimagetool-x86_64.AppImage" \
      -o /usr/local/bin/appimagetool \
    && chmod +x /usr/local/bin/appimagetool

# Seed Android SDK cmdline-tools
RUN mkdir -p /opt/android-sdk-seed/cmdline-tools \
    && curl -fsSL "https://dl.google.com/android/repository/commandlinetools-linux-11076708_latest.zip" -o /tmp/cmdline-tools.zip \
    && unzip -q /tmp/cmdline-tools.zip -d /opt/android-sdk-seed/cmdline-tools \
    && mv /opt/android-sdk-seed/cmdline-tools/cmdline-tools /opt/android-sdk-seed/cmdline-tools/latest \
    && rm -f /tmp/cmdline-tools.zip

# Pre-seed rustup installer
RUN curl -fsSL "https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init" -o /usr/local/bin/rustup-init \
    && chmod +x /usr/local/bin/rustup-init

# Create passwordless runner user and install official GitHub Actions runner
RUN useradd -m -s /bin/bash -u 1001 runner \
    && echo "runner ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/runner \
    && chmod 0440 /etc/sudoers.d/runner \
    && mkdir -p /actions-runner \
    && curl -fsSL "https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/actions-runner-linux-x64-${RUNNER_VERSION}.tar.gz" -o /tmp/runner.tar.gz \
    && tar -xzf /tmp/runner.tar.gz -C /actions-runner \
    && rm -f /tmp/runner.tar.gz \
    && /actions-runner/bin/installdependencies.sh || true \
    && chown -R runner:runner /actions-runner

ENV LANG=en_US.UTF-8 \
    LC_ALL=en_US.UTF-8 \
    APPIMAGE_EXTRACT_AND_RUN=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    RUNNER_TOOL_CACHE=/cache/toolcache \
    CARGO_HOME=/cache/cargo \
    RUSTUP_HOME=/cache/rustup \
    PUB_CACHE=/cache/pub-cache \
    GRADLE_USER_HOME=/cache/gradle \
    GOMODCACHE=/cache/go-mod \
    GOCACHE=/cache/go-build \
    ANDROID_HOME=/cache/android-sdk \
    ANDROID_SDK_ROOT=/cache/android-sdk \
    RUNNERKIT_ANDROID=1 \
    PATH="/cache/cargo/bin:/cache/android-sdk/cmdline-tools/latest/bin:/cache/android-sdk/platform-tools:/usr/lib/jvm/java-17-openjdk-amd64/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/usr/bin/dumb-init", "--", "/entrypoint.sh"]
