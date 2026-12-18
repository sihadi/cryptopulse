#!/bin/bash
# Crée (de façon idempotente) les topics des flux de marché et du CDC : 3 partitions, rétention 7 jours (CAHIER_DES_CHARGES.md 5.1).
# La liste doit rester identique à RAW_TOPICS + CDC_TOPICS de cryptopulse.envelope (tests/unit/test_envelope.py).
set -euo pipefail
BOOTSTRAP=${KAFKA_BOOTSTRAP:-kafka:9092}
TOPICS="raw.crypto.trades raw.crypto.book raw.crypto.funding raw.crypto.liquidations raw.crypto.oi raw.onchain.btc raw.gold.perp raw.gold.token raw.gold.spot raw.sentiment cdc.public.clients cdc.public.orders cdc.public.positions"
for t in $TOPICS; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$t" \
    --partitions 3 --replication-factor 1 --config retention.ms=604800000
done
# Le broker peut mettre plusieurs dizaines de secondes à voir les métadonnées validées par le contrôleur KRaft
# (disque lent, OPEN_QUESTIONS Q-12) : on revérifie jusqu'à VERIFY_TIMEOUT secondes.
VERIFY_TIMEOUT=${VERIFY_TIMEOUT:-180}
deadline=$((SECONDS + VERIFY_TIMEOUT))
while :; do
  EXISTING=$(/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list)
  missing=""
  for t in $TOPICS; do echo "$EXISTING" | grep -qx "$t" || missing="$missing $t"; done
  [ -z "$missing" ] && break
  if [ "$SECONDS" -ge "$deadline" ]; then echo "ERREUR : topics absents :$missing" >&2; exit 1; fi
  sleep 5
done
echo "Topics OK : $TOPICS"
