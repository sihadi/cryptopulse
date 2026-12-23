#!/bin/sh
# Crée (de façon idempotente) les buckets du lakehouse puis vérifie qu'ils existent tous.
set -eu
BUCKETS="bronze silver gold ops mlflow checkpoints"
MASTER=seaweedfs:9333
for b in $BUCKETS; do
  echo "s3.bucket.create -name $b" | weed shell -master="$MASTER" >/dev/null 2>&1 || true
done
LIST=$(echo "s3.bucket.list" | weed shell -master="$MASTER" 2>/dev/null)
echo "$LIST"
for b in $BUCKETS; do
  echo "$LIST" | grep -qw "$b" || { echo "ERREUR : bucket $b absent" >&2; exit 1; }
done
echo "Buckets OK : $BUCKETS"
