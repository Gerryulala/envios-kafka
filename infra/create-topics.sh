#!/bin/sh
# Crea los tópicos del sistema de seguimiento de envíos.
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
KT="/opt/kafka/bin/kafka-topics.sh"

# Eventos de estado: 6 particiones y retención de 7 días.
# La clave es trackingId, así que todos los eventos de un paquete caen en la misma partición.
"$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic shipments.events \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --config min.insync.replicas=1

# Último estado por paquete: compactado, sin caducidad por tiempo.
# segment.ms y min.cleanable.dirty.ratio bajos para ver la compactación en la demo.
"$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic shipments.latest \
  --partitions 6 \
  --replication-factor 1 \
  --config cleanup.policy=compact \
  --config min.cleanable.dirty.ratio=0.01 \
  --config segment.ms=60000

# Reintentos: mismas particiones que events.
"$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic shipments.events.retry \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=604800000

# Dead letter: mismas particiones que events para conservar el orden por paquete.
"$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic shipments.events.dlt \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=1209600000

for T in shipments.events shipments.latest shipments.events.retry shipments.events.dlt; do
  "$KT" --bootstrap-server "$BOOTSTRAP" --describe --topic "$T"
done
