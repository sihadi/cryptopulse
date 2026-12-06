#!/bin/sh
# Génère la config d'identités S3 à partir du gabarit (secrets lus dans l'environnement, jamais dans Git),
# puis lance SeaweedFS en mode tout-en-un (master + volume + filer + passerelle S3 sur :8333).
set -eu
mkdir -p /etc/seaweedfs /data
CONF=/etc/seaweedfs/s3.json
cp /security/s3.json.tpl "$CONF"
for var in S3_ADMIN_ACCESS_KEY S3_ADMIN_SECRET_KEY S3_INGEST_ACCESS_KEY S3_INGEST_SECRET_KEY \
           S3_ETL_ACCESS_KEY S3_ETL_SECRET_KEY S3_ANALYST_ACCESS_KEY S3_ANALYST_SECRET_KEY; do
  eval "value=\${$var}"
  sed -i "s|\${$var}|${value}|g" "$CONF"
done
if grep -q '\${' "$CONF"; then
  echo "ERREUR : variables S3 non renseignées dans .env" >&2
  exit 1
fi
exec weed server -dir=/data -ip=seaweedfs -ip.bind=0.0.0.0 -volume.max=0 \
  -master.volumeSizeLimitMB=1024 -s3 -s3.port=8333 -s3.config="$CONF"
