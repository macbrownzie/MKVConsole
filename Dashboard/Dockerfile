# ── Stage 1: build MakeMKV from source ──────────────────────────────────────
FROM python:3.12-slim AS makemkv-builder

ARG MAKEMKV_VERSION=1.18.3

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential pkg-config wget less \
    libssl-dev libexpat1-dev zlib1g-dev \
    libavcodec-dev libavutil-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# makemkv-oss: open-source disc-access libs (libmakemkv, libdriveio, mmbd)
RUN wget -q "https://www.makemkv.com/download/makemkv-oss-${MAKEMKV_VERSION}.tar.gz" \
    && tar xf "makemkv-oss-${MAKEMKV_VERSION}.tar.gz" \
    && cd "makemkv-oss-${MAKEMKV_VERSION}" \
    && ./configure --disable-gui && make -j"$(nproc)" && make install

# makemkv-bin: closed-source makemkvcon binary (EULA accepted at build time)
RUN wget -q "https://www.makemkv.com/download/makemkv-bin-${MAKEMKV_VERSION}.tar.gz" \
    && tar xf "makemkv-bin-${MAKEMKV_VERSION}.tar.gz" \
    && cd "makemkv-bin-${MAKEMKV_VERSION}" \
    && mkdir -p tmp && touch tmp/eula_accepted && make install


# ── Stage 2: runtime image ───────────────────────────────────────────────────
FROM python:3.12-slim

# Runtime deps: MakeMKV libs + FFmpeg (linked by libmakemkv) + eject + curl/jq
RUN apt-get update && apt-get install -y --no-install-recommends \
    bash curl jq eject \
    libssl3 libexpat1 zlib1g \
    libavcodec61 libavutil59 \
    && rm -rf /var/lib/apt/lists/*

# Copy MakeMKV artifacts from builder (oss installs to /usr/lib, bin to /usr/bin)
COPY --from=makemkv-builder /usr/bin/makemkvcon /usr/local/bin/makemkvcon
COPY --from=makemkv-builder /usr/lib/libmakemkv.so.1 /usr/lib/
COPY --from=makemkv-builder /usr/lib/libdriveio.so.0 /usr/lib/
COPY --from=makemkv-builder /usr/lib/libmmbd.so.0 /usr/lib/
# Data directory contains category definitions and Java-less BD+ support
COPY --from=makemkv-builder /usr/share/MakeMKV/ /usr/share/MakeMKV/

RUN ldconfig

WORKDIR /app
RUN pip install --no-cache-dir fastapi "uvicorn[standard]" jinja2 aiofiles
COPY app/ .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
