#!/bin/bash
# Start a single-node Kafka broker (KRaft mode, no ZooKeeper) on the current node.
# Run it on a compute node inside a Slurm job, not on a login node.
# Writes the broker address to bootstrap.txt so producers/consumers on other nodes can find it.
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
KAFKA=${KAFKA_HOME:-$(dirname "$HERE")/tools/kafka}
PORT=${KAFKA_PORT:-19092}
CPORT=${KAFKA_CONTROLLER_PORT:-19093}
# hostname -f resolves to IPv6 link-local on these nodes, which breaks the controller heartbeat: use the IPv4 address
HOST=$(hostname -I | awk '{print $1}')

if pgrep -u "$USER" -f 'kafka\.Kafka' >/dev/null; then
  echo "A Kafka broker is already running on this node (pid $(pgrep -u "$USER" -f 'kafka\.Kafka')); run stop_kafka.sh first." >&2
  exit 1
fi

module load openjdk/21.0.3
mkdir -p "$HERE/logs" "$HERE/data"

sed -e "s|^listeners=.*|listeners=PLAINTEXT://0.0.0.0:$PORT,CONTROLLER://$HOST:$CPORT|" \
    -e "s|^advertised.listeners=.*|advertised.listeners=PLAINTEXT://$HOST:$PORT|" \
    -e "s|^controller.quorum.bootstrap.servers=.*|controller.quorum.bootstrap.servers=$HOST:$CPORT|" \
    -e "s|^log.dirs=.*|log.dirs=$HERE/data|" \
    -e "s|^num.partitions=.*|num.partitions=4|" \
    "$KAFKA/config/server.properties" > "$HERE/server.properties"

# Format storage once; the cluster id is kept so restarts keep the same topics and offsets.
if [ ! -f "$HERE/data/meta.properties" ]; then
  CID=$("$KAFKA/bin/kafka-storage.sh" random-uuid)
  "$KAFKA/bin/kafka-storage.sh" format --standalone -t "$CID" -c "$HERE/server.properties"
fi

export LOG_DIR="$HERE/logs"
export KAFKA_HEAP_OPTS="-Xmx2G -Xms1G"
export KAFKA_OPTS="-Djava.net.preferIPv4Stack=true"
"$KAFKA/bin/kafka-server-start.sh" -daemon "$HERE/server.properties"

for i in $(seq 1 60); do
  if "$KAFKA/bin/kafka-topics.sh" --bootstrap-server "$HOST:$PORT" --list >/dev/null 2>&1; then
    echo "$HOST:$PORT" > "$HERE/bootstrap.txt"
    echo "Kafka up at $HOST:$PORT"
    exit 0
  fi
  sleep 2
done
echo "Kafka did not come up; see $HERE/logs/server.log" >&2
exit 1
