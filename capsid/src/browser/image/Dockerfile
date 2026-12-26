FROM docker.io/library/debian:trixie-slim
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
    ca-certificates chromium chromium-l10n ffmpeg fonts-liberation fonts-noto-cjk \
    fonts-noto-color-emoji fonts-noto-core nodejs openbox procps tigervnc-standalone-server tzdata \
    yad \
  && rm -rf /var/lib/apt/lists/*
ADD --checksum=sha256:278b23535e0c0047aba3e773dc6733320afcc029d045664ee56b6e0d272ec743 \
  https://registry.npmjs.org/playwright-core/-/playwright-core-1.66.1.tgz /tmp/playwright-core.tgz
RUN mkdir -p /opt/browser/node_modules/playwright-core \
  && tar -xzf /tmp/playwright-core.tgz -C /opt/browser/node_modules/playwright-core --strip-components=1 \
  && rm /tmp/playwright-core.tgz \
  && useradd --uid 1000 --create-home browser \
  && useradd --system recorder \
  && install -d /opt/browser/extensions \
  && install -d -o browser -g browser /home/browser/profile /home/browser/Downloads \
  && install -d -o recorder -g recorder /var/lib/recordings
COPY policy.json /etc/chromium/policies/managed/capsid.json
COPY start client.mjs driver.mjs relay.mjs tabs.mjs /opt/browser/
WORKDIR /home/browser
ENTRYPOINT ["sh", "/opt/browser/start"]
