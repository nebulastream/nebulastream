# syntax=docker/dockerfile:1
# Adds the libraries for models on the GPU (TensorRT and the CUDA runtime) to an image of a NebulaStream executable, see
# cmake/FetchGpuLibraries.cmake. The build context `gpu-libraries` is the directory they were fetched into. The NVIDIA driver is not in
# the image: the NVIDIA Container Toolkit mounts it into the container (docker run --gpus all).
ARG NES_IMAGE=nebulastream/nes-worker:local
FROM ${NES_IMAGE}

USER root
COPY --from=gpu-libraries libnvinfer.so.10 libnvinfer_builder_resource.so.10.9.0 libnvonnxparser.so.10 libcudart.so.12 /opt/nes/gpu-libraries/
# The executables open the libraries by their sonames. libnvinfer finds its builder resource next to itself (RUNPATH $ORIGIN).
RUN echo /opt/nes/gpu-libraries > /etc/ld.so.conf.d/nes-gpu-libraries.conf && ldconfig
# TensorRT engines that the worker builds from .onnx files; a volume keeps them across containers, as a build can take minutes.
RUN install -d -o nes -g nes /home/nes/.cache/nes/tensorrt-engine
USER 10000:10000
VOLUME /home/nes/.cache/nes/tensorrt-engine
ENV NVIDIA_VISIBLE_DEVICES=all NVIDIA_DRIVER_CAPABILITIES=compute,utility
