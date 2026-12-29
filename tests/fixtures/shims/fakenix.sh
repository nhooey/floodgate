#!/bin/sh
printf 'role=%s nixcfg=%s makeflags=%s args=%s' \
  "$FLOODGATE_ROLE" \
  "${NIX_CONFIG:-unset}" \
  "${MAKEFLAGS:-unset}" \
  "$*"
