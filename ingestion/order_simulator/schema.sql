-- Base clients de la plateforme d'investissement (CAHIER_DES_CHARGES.md 4.1, 6.3) : source du CDC Debezium -> cdc.public.*.
-- Données entièrement synthétiques (Faker, règle 6). Les colonnes PII (full_name, email, phone, birth_date) ne
-- sortent de PostgreSQL que chiffrées : chiffrement AES-GCM avant écriture en Bronze (P2), jamais en Silver/Gold.
-- Idempotent : appliqué par le simulateur à chaque démarrage.

CREATE TABLE IF NOT EXISTS public.clients (
    client_id     BIGINT PRIMARY KEY,
    full_name     TEXT        NOT NULL,
    email         TEXT        NOT NULL,
    phone         TEXT        NOT NULL,
    birth_date    DATE        NOT NULL,
    country       CHAR(2)     NOT NULL,
    risk_profile  TEXT        NOT NULL CHECK (risk_profile IN ('conservative', 'balanced', 'aggressive')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ON DELETE CASCADE : l'effacement RGPD d'un client (P8) supprime aussi ses ordres et positions.
CREATE TABLE IF NOT EXISTS public.orders (
    order_id    BIGSERIAL PRIMARY KEY,
    client_id   BIGINT         NOT NULL REFERENCES public.clients (client_id) ON DELETE CASCADE,
    symbol      TEXT           NOT NULL,
    side        TEXT           NOT NULL CHECK (side IN ('BUY', 'SELL')),
    qty         NUMERIC(28, 10) NOT NULL CHECK (qty > 0),
    price       NUMERIC(28, 10) NOT NULL CHECK (price > 0),
    status      TEXT           NOT NULL DEFAULT 'FILLED',
    created_at  TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_client_idx ON public.orders (client_id);

CREATE TABLE IF NOT EXISTS public.positions (
    client_id   BIGINT          NOT NULL REFERENCES public.clients (client_id) ON DELETE CASCADE,
    symbol      TEXT            NOT NULL,
    qty         NUMERIC(28, 10) NOT NULL CHECK (qty > 0),
    avg_price   NUMERIC(28, 10) NOT NULL CHECK (avg_price > 0),
    updated_at  TIMESTAMPTZ     NOT NULL DEFAULT now(),
    PRIMARY KEY (client_id, symbol)
);
