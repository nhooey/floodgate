#!/bin/sh
printf 'argv0=%s active=%s args=%s' "$0" "${FLOODGATE_ACTIVE:-unset}" "$*"
