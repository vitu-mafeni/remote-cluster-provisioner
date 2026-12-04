#!/bin/sh
# Runs inside one Docker container with one physical GPU assigned by UUID.
set -eu

if [ "$#" -ne 2 ]; then
  echo 'Usage: run-research.sh GPU_UUID DURATION_SECONDS' >&2
  exit 2
fi

uuid=$1
duration=$2
if ! printf '%s\n' "$uuid" | grep -Eq '^GPU-[[:xdigit:]]{8}(-[[:xdigit:]]{4}){3}-[[:xdigit:]]{12}$'; then
  echo 'Expected a physical GPU UUID.' >&2
  exit 2
fi
case "$duration" in
  ''|*[!0-9]*) echo 'Expected a positive duration in seconds.' >&2; exit 2 ;;
esac
if ! [ "$duration" -gt 0 ]; then
  echo 'Expected a positive duration in seconds.' >&2
  exit 2
fi

workdir=$(dirname "$0")
if [ "${NVIDIA_VISIBLE_DEVICES:-}" != "$uuid" ]; then
  echo 'The requested GPU UUID must match NVIDIA_VISIBLE_DEVICES.' >&2
  exit 2
fi

exec "$workdir/burn" --device 0 --seconds "$duration" \
  --hb "$workdir/$uuid.hb" --rate "$workdir/$uuid.rate"
