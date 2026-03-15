# Dockerfile for SimStream development environment
# Based on Ubuntu 24.04 as requested
#
# Build with custom UID/GID to match host user:
#   USER_ID=$(id -u) GROUP_ID=$(id -g) docker compose build

FROM ubuntu:24.04

# Build arguments for matching host user ID
ARG USER_ID=1000
ARG GROUP_ID=1000

# avoid dialog prompts
ENV DEBIAN_FRONTEND=noninteractive

# install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        git \
        python3 \
        python3-pip \
        python3-venv \
        python3-zmq \
        python3-msgpack \
        pkg-config \
        iverilog \
        verilator \
        libzmq3-dev \
        libmsgpack-dev \
        libmsgpack-cxx-dev \
        cppzmq-dev \
        libtool \
        autoconf \
        automake \
        wget \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# set up a user with matching host UID/GID
# remove any existing devuser first to avoid conflicts
RUN userdel -r devuser 2>/dev/null || true && \
    groupadd -g ${GROUP_ID} devuser && \
    useradd -m -u ${USER_ID} -g ${GROUP_ID} -s /bin/bash devuser
USER devuser
WORKDIR /home/devuser/workspace

# environment variables useful for building
ENV PATH="/home/devuser/.local/bin:${PATH}"

# default command — can be overridden by docker-compose
CMD ["/bin/bash"]
