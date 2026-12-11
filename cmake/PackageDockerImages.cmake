# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

if (NOT NES_DOCKER_AVAILABLE)
    message(STATUS "Docker daemon not reachable; Docker image targets are disabled")
    return()
endif ()

# Custom targets are not part of ALL, so Docker images are built only when requested.
add_custom_target(package-docker-images-all)
add_custom_target(package-docker-runtime-base
    COMMAND ${DOCKER_EXECUTABLE} build --pull=false --load
        --tag "${NES_RUNTIME_BASE_IMAGE}"
        --file "${CMAKE_SOURCE_DIR}/docker/runtime/RuntimeBase.dockerfile"
        "${CMAKE_SOURCE_DIR}/docker/runtime"
    VERBATIM
    USES_TERMINAL
    COMMENT "Building ${NES_RUNTIME_BASE_IMAGE}"
)
add_dependencies(package-docker-images-all package-docker-runtime-base)

function(nes_add_docker_image IMAGE TARGET)
    if (IMAGE STREQUAL "nes-cli")
        # The runtime base runs as the unprivileged nes user; the volume must be created as root and owned by nes.
        set(STATE "USER root\nRUN install -d -o nes -g nes /state\nUSER 10000:10000\nVOLUME /state\nENV XDG_STATE_HOME=/state\n")
    else ()
        set(STATE "")
    endif ()

    set(DOCKERFILE "$<TARGET_FILE_DIR:${TARGET}>/${TARGET}.dockerfile")
    string(CONCAT DOCKERFILE_CONTENT
        "FROM ${NES_RUNTIME_BASE_IMAGE}\n"
        "${STATE}"
        "COPY $<TARGET_FILE_NAME:${TARGET}> /usr/bin/$<TARGET_FILE_NAME:${TARGET}>\n"
        "ENTRYPOINT [\"/usr/bin/$<TARGET_FILE_NAME:${TARGET}>\"]\n"
    )
    file(GENERATE OUTPUT "${DOCKERFILE}" CONTENT "${DOCKERFILE_CONTENT}")
    file(GENERATE OUTPUT "${DOCKERFILE}.dockerignore"
        CONTENT "*\n!$<TARGET_FILE_NAME:${TARGET}>\n")

    add_custom_target(package-docker-${IMAGE}
        COMMAND /bin/sh -c
            "exec \"$1\" build --pull=false --tag \"$2:\${NES_DOCKER_TAG:-local}\" --file \"$3\" \"$4\""
            _ "${DOCKER_EXECUTABLE}" "nebulastream/${IMAGE}" "${DOCKERFILE}" "$<TARGET_FILE_DIR:${TARGET}>"
        VERBATIM
        USES_TERMINAL
        COMMENT "Building nebulastream/${IMAGE} (NES_DOCKER_TAG, default: local)"
    )
    add_dependencies(package-docker-${IMAGE} ${TARGET} package-docker-runtime-base)
    add_dependencies(package-docker-images-all package-docker-${IMAGE})
endfunction()

nes_add_docker_image(nes-cli nes-cli)
nes_add_docker_image(nes-repl nes-repl)
nes_add_docker_image(nes-repl-embedded nes-repl-embedded)
nes_add_docker_image(nes-worker nes-single-node-worker)

# The worker with the libraries for models on the GPU, if this build fetched them (NES_FETCH_GPU_LIBRARIES). Its Dockerfile is in
# docker/accelerators, not in docker/runtime: the hash of the development images covers docker/runtime (scripts/hash_dependencies.sh),
# and these images do not change the development images.
if (NES_GPU_LIBRARY_DIR)
    add_custom_target(package-docker-nes-worker-gpu
        COMMAND /bin/sh -c
            "exec \"$1\" build --pull=false --tag \"nebulastream/nes-worker-gpu:\${NES_DOCKER_TAG:-local}\" --build-arg \"NES_IMAGE=nebulastream/nes-worker:\${NES_DOCKER_TAG:-local}\" --build-context \"gpu-libraries=$2\" --file \"$3\" \"$4\""
            _ "${DOCKER_EXECUTABLE}" "${NES_GPU_LIBRARY_DIR}" "${CMAKE_SOURCE_DIR}/docker/accelerators/GpuLibraries.dockerfile"
            "${CMAKE_SOURCE_DIR}/docker/accelerators"
        VERBATIM
        USES_TERMINAL
        COMMENT "Building nebulastream/nes-worker-gpu (NES_DOCKER_TAG, default: local)"
    )
    add_dependencies(package-docker-nes-worker-gpu package-docker-nes-worker)
    add_dependencies(package-docker-images-all package-docker-nes-worker-gpu)
endif ()

# The worker with libtpu for models on Cloud TPUs, if this build fetched it (NES_FETCH_TPU_LIBRARIES). Its Dockerfile is in
# docker/accelerators, as that of nes-worker-gpu.
if (NES_TPU_LIBRARY_DIR)
    add_custom_target(package-docker-nes-worker-tpu
        COMMAND /bin/sh -c
            "exec \"$1\" build --pull=false --tag \"nebulastream/nes-worker-tpu:\${NES_DOCKER_TAG:-local}\" --build-arg \"NES_IMAGE=nebulastream/nes-worker:\${NES_DOCKER_TAG:-local}\" --build-context \"tpu-libraries=$2\" --file \"$3\" \"$4\""
            _ "${DOCKER_EXECUTABLE}" "${NES_TPU_LIBRARY_DIR}" "${CMAKE_SOURCE_DIR}/docker/accelerators/TpuLibraries.dockerfile"
            "${CMAKE_SOURCE_DIR}/docker/accelerators"
        VERBATIM
        USES_TERMINAL
        COMMENT "Building nebulastream/nes-worker-tpu (NES_DOCKER_TAG, default: local)"
    )
    add_dependencies(package-docker-nes-worker-tpu package-docker-nes-worker)
    add_dependencies(package-docker-images-all package-docker-nes-worker-tpu)
endif ()
