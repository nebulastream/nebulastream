# Development image for the lite worker prototype: the regular development image without vcpkg's nautilus package.
# The lite build links a nautilus built without the MLIR backend (passed via -Dnautilus_DIR); with the prebuilt
# package's headers still on the vcpkg include path, both copies of the nautilus headers get included.
ARG DEV_IMAGE
FROM ${DEV_IMAGE}
# The vcpkg architecture of DEV_IMAGE: x64 or arm64.
ARG ARCH=x64
USER root
RUN cd /vcpkg/installed \
    && list=$(ls vcpkg/info/nautilus_*.list) \
    && grep -v '/$' "$list" | xargs rm -f \
    && rm -f "$list" \
    && find ${ARCH}-linux-none-libcxx/include/nautilus ${ARCH}-linux-none-libcxx/share/nautilus -depth -type d -empty -delete 2>/dev/null; \
    test ! -e ${ARCH}-linux-none-libcxx/include/nautilus/val.hpp
