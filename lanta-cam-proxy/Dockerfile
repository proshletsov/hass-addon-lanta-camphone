ARG BUILD_FROM=ghcr.io/home-assistant/amd64-base:3.20
FROM $BUILD_FROM

RUN apk add --no-cache python3 py3-pip jq ffmpeg curl && \
    pip3 install --no-cache-dir --break-system-packages "aiohttp>=3.10,<4" "aiomqtt>=2.0,<3"

COPY rootfs /
COPY proxy.py /proxy.py
COPY lanta_proxy /lanta_proxy
RUN sed -i 's/\r$//' /etc/services.d/lanta-cam-proxy/run && \
    chmod +x /etc/services.d/lanta-cam-proxy/run
