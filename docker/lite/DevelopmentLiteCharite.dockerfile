# Development image for the lite worker with the charite plugins (ODBC source, HTTP sink, LOOKBACK).
# curl and unixODBC are C libraries, so Ubuntu's packages link fine with the libc++ build; the charite branch
# builds them through vcpkg instead.
ARG LITE_DEV_IMAGE
FROM ${LITE_DEV_IMAGE}
USER root
RUN apt-get update && apt-get install -y libcurl4-openssl-dev unixodbc-dev && apt-get clean && rm -rf /var/lib/apt/lists/*
