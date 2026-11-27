# Lite worker with the charite plugins, for needmi-alert: ODBC source (unixODBC + Microsoft's SQL Server driver),
# HTTP sink (libcurl), and the shell plus grpc_health_probe that needmi's compose health check runs.
# Build context: the directory that holds the nes-single-node-worker binary.
ARG LIB_IMAGE
ARG HEALTH_PROBE_IMAGE=nebulastream/nes-worker:latest-x64
FROM ${LIB_IMAGE} AS libs
USER root
COPY nes-single-node-worker /out/nes-single-node-worker
RUN strip --strip-all /out/nes-single-node-worker \
    && mkdir -p /out/lib \
    && cp -L "$(ldd /out/nes-single-node-worker | awk '$1 == "libc++.so.1" {print $3}')" \
             "$(ldd /out/nes-single-node-worker | awk '$1 == "libc++abi.so.1" {print $3}')" /out/lib/

FROM ${HEALTH_PROBE_IMAGE} AS probe

FROM ubuntu:26.04
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unixodbc libcurl4t64 \
    && curl -sSL -o /tmp/ms.deb https://packages.microsoft.com/config/ubuntu/26.04/packages-microsoft-prod.deb \
    && dpkg -i /tmp/ms.deb && rm /tmp/ms.deb \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
    && apt-get purge -y curl && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10000 nes && useradd --uid 10000 --gid 10000 --create-home nes
COPY --from=libs /out/lib/ /usr/lib/x86_64-linux-gnu/
COPY --from=probe /bin/grpc_health_probe /bin/grpc_health_probe
COPY --from=libs /out/nes-single-node-worker /usr/bin/nes-single-node-worker
USER 10000:10000
WORKDIR /home/nes
ENTRYPOINT ["/usr/bin/nes-single-node-worker"]
