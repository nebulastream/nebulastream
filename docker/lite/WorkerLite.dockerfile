# Lite worker image: the stripped nes-single-node-worker plus exactly the shared libraries it loads, on an empty base.
# Build context: the directory that holds the nes-single-node-worker binary.
# LIB_IMAGE supplies the shared libraries; it must be the image the binary was built in (same glibc and libc++).
ARG LIB_IMAGE
FROM ${LIB_IMAGE} AS libs
USER root
COPY nes-single-node-worker /out/usr/bin/nes-single-node-worker
RUN set -e; \
    strip --strip-all /out/usr/bin/nes-single-node-worker; \
    interpreter=$(readelf -l /out/usr/bin/nes-single-node-worker | sed -n 's/.*program interpreter: \(.*\)]/\1/p'); \
    mkdir -p "/out$(dirname "$interpreter")"; \
    cp -L "$interpreter" "/out$interpreter"; \
    # An empty image has no ld.so.cache, so the loader only searches its built-in directories. libc's directory is one of
    # them; libc++ (under /usr/lib/llvm-*/lib in the build image) is not, so every library goes next to libc.
    libdir=$(dirname "$(ldd /out/usr/bin/nes-single-node-worker | awk '$1 == "libc.so.6" {print $3}')"); \
    mkdir -p "/out$libdir"; \
    ldd /out/usr/bin/nes-single-node-worker | awk '$2 == "=>" {print $3}' | while read -r lib; do \
        cp -L "$lib" "/out$libdir/"; \
    done; \
    mkdir -p /out/tmp /out/etc/ssl/certs /out/home/nes; \
    cp /etc/ssl/certs/ca-certificates.crt /out/etc/ssl/certs/; \
    echo 'nes:x:10000:10000::/home/nes:/sbin/nologin' > /out/etc/passwd; \
    echo 'nes:x:10000:' > /out/etc/group; \
    chmod 1777 /out/tmp; \
    chown 10000:10000 /out/home/nes

FROM scratch
COPY --from=libs /out/ /
USER 10000:10000
WORKDIR /home/nes
ENTRYPOINT ["/usr/bin/nes-single-node-worker"]
