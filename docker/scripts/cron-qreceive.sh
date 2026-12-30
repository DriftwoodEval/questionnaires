#!/usr/bin/env bash
echo
echo "-------------------------------------------------------------"
echo " Running QReceive: $(date)"
echo "-------------------------------------------------------------"

# Holds the lock for the length of the run, so can-update-qreceive.sh can tell
# one is in progress. -o keeps child processes from inheriting the lock: a
# leftover browser would otherwise hold it after the run ends.
cd /app && flock -o /tmp/qreceive.lock uv run qreceive.py
