#!/bin/sh
# Telegram transport errors can include the complete bot URL. Filter before
# either output stream reaches Docker's configured log driver.
set -eu
umask 077
work=$(mktemp -d)
trap 'if [ -p "$work/stream" ]; then unlink "$work/stream"; fi; rmdir "$work"' EXIT
mkfifo "$work/stream"

awk '{ gsub(/[0-9]{5,20}:[A-Za-z0-9_-]{20,}/,"[telegram-token-redacted]"); print; fflush() }' < "$work/stream" &
logger=$!
"$@" > "$work/stream" 2>&1 &
receiver=$!
trap 'kill -TERM "$receiver" 2>/dev/null || true' TERM INT

while :; do
    result=0
    wait "$receiver" || result=$?
    if ! kill -0 "$receiver" 2>/dev/null; then
        break
    fi
done
wait "$logger"
exit "$result"
