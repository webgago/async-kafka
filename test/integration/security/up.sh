#!/usr/bin/env bash
# Starts ONE container, asynckafka-m8 (apache/kafka:${KAFKA_VERSION:-4.0.0}, KRaft), with the listeners PLAINTEXT 9092, SSL 9093,
# SASL_PLAINTEXT 9094, SASL_SSL 9095, mutual-TLS SSL 9096 and an SSL listener whose certificate has the wrong host
# name 9097; SASL: PLAIN, SCRAM-SHA-256/512, OAUTHBEARER (users alice and denied); ACLs for the topic m8-denied.
# Copies the CA (ca.pem) and the client certificate and key (client.crt, client.key) into DIR (a fresh directory
# you delete afterwards; never inside the repository).
#
#   test/integration/security/up.sh DIR      # then: docker rm -fv asynckafka-m8   (or down.sh)
set -euo pipefail
NAME=asynckafka-m8
DIR=${1:?usage: up.sh DIR}
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$DIR"

# The anonymous PLAINTEXT listener is a superuser endpoint (see container_start.sh): publish the ports on loopback
# only. BIND_ADDRESS=0.0.0.0 opens them to other hosts on purpose (the advertised listeners say localhost anyway).
BIND=${BIND_ADDRESS:-127.0.0.1}

docker create --name "$NAME" -u appuser -p "$BIND:9092-9097:9092-9097" --entrypoint sh "apache/kafka:${KAFKA_VERSION:-4.0.0}" \
  /tmp/container_start.sh > /dev/null
docker cp "$HERE/container_start.sh" "$NAME:/tmp/container_start.sh"
docker start "$NAME" > /dev/null

echo "waiting for the broker..." >&2
for _ in $(seq 1 90); do
  if docker exec "$NAME" /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 1
done
[ "${ready:-0}" = 1 ] || { docker logs --tail 40 "$NAME" >&2; echo "broker did not become ready" >&2; exit 1; }

K=/opt/kafka/bin
x() { docker exec "$NAME" "$@"; }
x $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic m8-denied --partitions 1 > /dev/null
x $K/kafka-acls.sh --bootstrap-server localhost:9092 --add --allow-principal 'User:*' --operation All --topic m8-denied > /dev/null
x $K/kafka-acls.sh --bootstrap-server localhost:9092 --add --deny-principal User:denied --operation Read --operation Write --topic m8-denied > /dev/null
x $K/kafka-acls.sh --bootstrap-server localhost:9092 --add --allow-principal 'User:*' --operation All --group m8-denied-group > /dev/null
x $K/kafka-acls.sh --bootstrap-server localhost:9092 --add --deny-principal User:denied --operation Read --group m8-denied-group > /dev/null

for f in ca.pem client.crt client.key; do
  docker cp "$NAME:/tmp/m8/ssl/$f" "$DIR/$f" > /dev/null
done
chmod 600 "$DIR/client.key"
echo "up: bootstrap localhost:9092 (PLAINTEXT) ... 9097; certificates in $DIR" >&2
