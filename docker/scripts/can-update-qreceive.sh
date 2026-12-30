#!/usr/bin/env bash
# Watchtower runs this in the container before updating it (see the labels in
# docker-compose.yaml). Exit code 75 makes it skip the update until its next
# check, so an update never stops a run that is sending texts.
if ! flock -n /tmp/qreceive.lock true; then
  echo "A qreceive run is in progress, skipping this update."
  exit 75
fi
