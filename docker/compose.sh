#!/bin/bash
# Helper script: run docker compose with automatic UID/GID matching

export USER_ID=$(id -u)
export GROUP_ID=$(id -g)
exec docker compose "$@"
