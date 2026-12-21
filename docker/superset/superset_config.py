"""Réglages Superset de CryptoPulse (secrets et connexions : variables d'environnement)."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
                           "@postgres:5432/superset")
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}
# Données quotidiennes : un cache en mémoire de 10 min évite de rejouer les requêtes Trino à chaque affichage
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 600}
DATA_CACHE_CONFIG = CACHE_CONFIG
SUPERSET_WEBSERVER_TIMEOUT = 180
SQLLAB_TIMEOUT = 180
ROW_LIMIT = 10000
# Palette validée pour le daltonisme (fond clair), ordre fixe
EXTRA_CATEGORICAL_COLOR_SCHEMES = [{
    "id": "cryptopulse", "label": "CryptoPulse", "description": "", "isDefault": True,
    "colors": ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"],
}]
TALISMAN_ENABLED = False  # démonstration locale en HTTP
