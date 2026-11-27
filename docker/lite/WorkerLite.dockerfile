# Lite worker image: the stripped nes-single-node-worker plus exactly the shared libraries it loads, on an empty base.
# Build context: the directory that holds the nes-single-node-worker binary.
# LIB_IMAGE supplies the shared libraries; it must be the image the binary was built in (same glibc and libc++).
ARG LIB_IMAGE

# Everything the image needs that does not depend on the binary. Keeping it out of the stage that receives the binary
# lets an edit-and-rebuild skip it: copying a changed directory into / costs about a second even when the result is cached.
FROM ${LIB_IMAGE} AS root
USER root
RUN set -e; \
    interpreter=$(readelf -l /bin/sh | sed -n 's/.*program interpreter: \(.*\)]/\1/p'); \
    mkdir -p "/root-out$(dirname "$interpreter")" /root-out/tmp /root-out/etc/ssl/certs /root-out/home/nes; \
    cp -L "$interpreter" "/root-out$interpreter"; \
    cp /etc/ssl/certs/ca-certificates.crt /root-out/etc/ssl/certs/; \
    echo 'nes:x:10000:10000::/home/nes:/sbin/nologin' > /root-out/etc/passwd; \
    echo 'nes:x:10000:' > /root-out/etc/group; \
    chmod 1777 /root-out/tmp; \
    chown 10000:10000 /root-out/home/nes

FROM ${LIB_IMAGE} AS libs
USER root
COPY nes-single-node-worker /bin-out/nes-single-node-worker
# An empty image has no ld.so.cache, so the loader only searches its built-in directories. libc's directory is one of them;
# libc++ (under /usr/lib/llvm-*/lib in the build image) is not, so every library goes next to libc.
RUN set -e; \
    strip --strip-all /bin-out/nes-single-node-worker; \
    libdir=$(dirname "$(ldd /bin-out/nes-single-node-worker | awk '$1 == "libc.so.6" {print $3}')"); \
    mkdir -p "/lib-out$libdir"; \
    ldd /bin-out/nes-single-node-worker | awk '$2 == "=>" {print $3}' | while read -r lib; do cp -L "$lib" "/lib-out$libdir/"; done

FROM scratch
COPY --from=root /root-out/ /
COPY --from=libs /lib-out/usr/ /usr/
COPY --from=libs /bin-out/nes-single-node-worker /usr/bin/nes-single-node-worker
USER 10000:10000
WORKDIR /home/nes
ENTRYPOINT ["/usr/bin/nes-single-node-worker"]
