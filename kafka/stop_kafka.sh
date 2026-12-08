#!/bin/bash
# Stop the broker started by start_kafka.sh (must run on the same node).
# Sends SIGTERM (clean shutdown, flushes logs) and waits; force-kills only after 60 s.
PIDS=$(pgrep -u "$USER" -f 'kafka\.Kafka')
[ -z "$PIDS" ] && { echo "no broker running"; exit 0; }
kill $PIDS
for i in $(seq 1 60); do
  pgrep -u "$USER" -f 'kafka\.Kafka' >/dev/null || { echo "broker stopped after ${i}s"; break; }
  sleep 1
done
if pgrep -u "$USER" -f 'kafka\.Kafka' >/dev/null; then
  echo "clean shutdown timed out; force-killing" >&2
  pkill -9 -u "$USER" -f 'kafka\.Kafka'
fi
rm -f "$(dirname "${BASH_SOURCE[0]}")/bootstrap.txt"
