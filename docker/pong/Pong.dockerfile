# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The image that the Pong demo (demo/pong/pong.py) runs through the Python SDK's NES.embedded: nes-single-node-worker
# and nes-cli on PATH, as uid 10000, with nothing else but their shared libraries (the layout of the SDK's default
# image). Like docker/lite/WorkerLite.dockerfile, it copies the ldd closure of the binaries onto a scratch base.
#
# LIB_IMAGE is the development image that built the binaries (it holds their shared libraries). The build context
# holds the two binaries:
#
#   mkdir -p ctx && cp <build>/nes-single-node-worker/nes-single-node-worker <build>/nes-frontend/apps/nes-cli ctx/
#   docker build -f docker/pong/Pong.dockerfile --build-arg LIB_IMAGE=nes-pong-development:local \
#       -t nebulastream/pong:dev ctx

ARG LIB_IMAGE

FROM ${LIB_IMAGE} AS root
USER root
RUN set -e; \
    interpreter=$(readelf -l /bin/sh | sed -n 's/.*program interpreter: \(.*\)]/\1/p'); \
    mkdir -p "/root-out$(dirname "$interpreter")" /root-out/tmp /root-out/workdir /root-out/etc/ssl/certs /root-out/home/nes; \
    cp -L "$interpreter" "/root-out$interpreter"; \
    cp /etc/ssl/certs/ca-certificates.crt /root-out/etc/ssl/certs/; \
    echo 'nes:x:10000:10000::/home/nes:/sbin/nologin' > /root-out/etc/passwd; \
    echo 'nes:x:10000:' > /root-out/etc/group; \
    chmod 1777 /root-out/tmp; \
    chown 10000:10000 /root-out/home/nes /root-out/workdir

FROM ${LIB_IMAGE} AS libs
USER root
COPY nes-single-node-worker nes-cli /bin-out/
RUN set -e; \
    for binary in /bin-out/*; do strip --strip-all "$binary"; done; \
    libdir=$(dirname "$(ldd /bin-out/nes-single-node-worker | awk '$1 == "libc.so.6" {print $3}')"); \
    mkdir -p "/lib-out$libdir"; \
    for binary in /bin-out/*; do ldd "$binary" | awk '$2 == "=>" {print $3}'; done | sort -u \
        | while read -r lib; do cp -L "$lib" "/lib-out$libdir/"; done

FROM scratch
COPY --from=root /root-out/ /
COPY --from=libs /lib-out/usr/ /usr/
COPY --from=libs /bin-out/ /usr/bin/
ENV PATH=/usr/bin
USER 10000:10000
WORKDIR /home/nes
ENTRYPOINT ["/usr/bin/nes-single-node-worker"]
