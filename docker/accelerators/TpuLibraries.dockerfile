# syntax=docker/dockerfile:1
# Adds libtpu, the PJRT plugin of Cloud TPUs, to an image of a NebulaStream executable, see cmake/FetchTpuLibraries.cmake. The build
# context `tpu-libraries` is the directory it was fetched into. The image runs on a TPU VM of Google Cloud only: libtpu asks the metadata
# server of the VM for the TPU, and the container needs the TPU devices (docker run --privileged --network host).
ARG NES_IMAGE=nebulastream/nes-worker:local
FROM ${NES_IMAGE}

USER root
COPY --from=tpu-libraries libtpu.so /opt/nes/tpu-libraries/
# The executables open libtpu.so by its name.
RUN echo /opt/nes/tpu-libraries > /etc/ld.so.conf.d/nes-tpu-libraries.conf && ldconfig
USER 10000:10000
