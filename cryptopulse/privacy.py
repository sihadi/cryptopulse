"""Protection des données clients (CAHIER_DES_CHARGES.md 8.2 ; EX-17).

- **Pseudonyme** : `HMAC-SHA256(PSEUDO_SECRET, client_id)` en hexadécimal (64 caractères). Spark n'a pas de
  fonction HMAC : `pseudonym_col` l'écrit avec `sha2` (RFC 2104) et donne exactement le même résultat que `pseudonym`.
- **Chiffrement** : chaque PII est chiffrée en AES-256-GCM avec la clé du client (`vault.client_keys`), IV aléatoire,
  et l'identifiant client en données associées (AAD) : un chiffré recopié sur un autre client ne se déchiffre pas.
  Résultat stocké en base64. Sans clé (client effacé : crypto-shredding), la valeur devient NULL.
"""

from __future__ import annotations

import hashlib
import hmac

from pyspark.sql import Column
from pyspark.sql import functions as F

PII_COLUMNS: tuple[str, ...] = ("full_name", "email", "phone", "birth_date")
_BLOCK = 64  # taille de bloc SHA-256


def pseudonym(client_id: int | str, secret: str) -> str:
    return hmac.new(secret.encode(), str(client_id).encode(), hashlib.sha256).hexdigest()


def _hmac_pads(secret: str) -> tuple[bytes, bytes]:
    key = secret.encode()
    if len(key) > _BLOCK:
        key = hashlib.sha256(key).digest()
    key = key.ljust(_BLOCK, b"\x00")
    return bytes(b ^ 0x36 for b in key), bytes(b ^ 0x5C for b in key)


def pseudonym_col(client_id: Column, secret: str) -> Column:
    """Équivalent Spark de `pseudonym` (aucune UDF Python : exécuté dans la JVM)."""
    ipad, opad = _hmac_pads(secret)
    message = F.encode(client_id.cast("string"), "UTF-8")
    inner = F.unhex(F.sha2(F.concat(F.lit(ipad), message), 256))
    return F.sha2(F.concat(F.lit(opad), inner), 256)


def encrypt_col(value: Column, key: Column, client_id: Column) -> Column:
    """AES-256-GCM (IV aléatoire de 12 octets en tête du chiffré), AAD = client_id ; base64. NULL si pas de clé."""
    cipher = F.aes_encrypt(
        F.encode(value.cast("string"), "UTF-8"), key, F.lit("GCM"), F.lit("DEFAULT"), F.lit(""),
        F.encode(client_id.cast("string"), "UTF-8"),
    )
    return F.when(key.isNotNull() & value.isNotNull(), F.base64(cipher))


def decrypt_col(cipher_b64: Column, key: Column, client_id: Column) -> Column:
    """Inverse de `encrypt_col` (chaîne UTF-8) ; NULL si la clé a été détruite."""
    plain = F.aes_decrypt(
        F.unbase64(cipher_b64), key, F.lit("GCM"), F.lit("DEFAULT"), F.encode(client_id.cast("string"), "UTF-8"),
    )
    return F.when(key.isNotNull() & cipher_b64.isNotNull(), F.decode(plain, "UTF-8"))
