"""Génère les 4 tableaux de bord Superset au format d'export (`superset/dashboards/*.zip`) ; EX-13, `make superset-zip`.

Les définitions ci-dessous sont la source ; les ZIP s'importent au démarrage de Superset
(`docker/superset/bootstrap.sh`) ou à la main (Tableaux de bord → Importer).
Identifiants et dates fixes : même entrée, mêmes octets.
"""

from __future__ import annotations

import uuid
import zipfile
from pathlib import Path

import yaml

OUT = Path(__file__).resolve().parents[1] / "superset" / "dashboards"
NS = uuid.UUID("6f1c7a52-8f0e-4b0f-9b53-0c5d3f0a7c11")
STAMP = "2026-12-21T00:00:00+00:00"
DB = "Trino CryptoPulse"

T, V, D = "TIMESTAMP(3)", "VARCHAR", "DOUBLE"
DATASETS = {
    "v_btc_vs_gold": {"hour": T, "btc_usd": D, "paxg_usd": D, "xauusdt_usd": D, "xau_usd": D, "btc_xau_ratio": D,
                      "btc_xau_corr_24h": D, "paxg_premium_vs_xauusdt": D, "paxg_premium_vs_spot": D,
                      "xauusdt_premium_vs_spot": D, "btc_premium_coinbase": D, "btc_premium_kraken": D,
                      "btc_index": D, "paxg_index": D, "xauusdt_index": D},
    "v_market_sessions": {"day": T, "asset_class": V, "symbol": V, "exchange": V, "market_session": V,
                          "quote_volume_usd": D, "trades": "BIGINT", "return_pct": D, "realized_vol": D, "liq_usd": D},
    "v_top_risky_clients": {"day": T, "rank": "INTEGER", "client": V, "asset": V, "asset_exposure_usd": D,
                            "exposure_usd": D, "var_95_1d_usd": D, "var_95_1d_pct": D, "history_days": "BIGINT",
                            "is_latest": "BOOLEAN"},
    "v_model_performance": {"symbol": V, "minute": T, "proba": D, "alert_level": V, "model_version": V,
                            "mlflow_run_id": V, "latency_min": D, "observed_shock": "INTEGER", "outcome": V},
    "v_model_comparison": {"model": V, "run_id": V, "trained_at": T, "auc_pr": D, "auc_roc": D, "f1": D,
                           "precision_score": D, "recall_score": D, "early_warning_5min": D, "true_positives": D,
                           "false_positives": D, "false_negatives": D, "true_negatives": D},
    "v_reconciliation": {"day": T, "symbol": V, "exchange": V, "minutes_batch": "BIGINT", "minutes_compared": "BIGINT",
                         "missing_minutes_speed": "BIGINT", "speed_coverage_pct": D, "close_mae": D,
                         "volume_diff_pct": D, "trades_diff_pct": D},
}


def uid(kind: str, name: str) -> str:
    return str(uuid.uuid5(NS, f"{kind}:{name}"))


def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "hasCustomLabel": True,
            "optionName": "metric_" + uid("metric", sql + label)[:8]}


def where(sql: str) -> dict:
    return {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": sql}


def chart(name: str, dataset: str, viz: str, width: int = 6, height: int = 50, description: str = "",
          filters: tuple[str, ...] = (), **params) -> dict:
    return {"name": name, "dataset": dataset, "viz": viz, "width": width, "height": height, "description": description,
            "params": {"adhoc_filters": [where(f) for f in filters], "time_range": "No filter", "row_limit": 10000,
                       "color_scheme": "cryptopulse", **params}}


def line(name: str, dataset: str, x: str, metrics: list[dict], fmt: str, **kw) -> dict:
    params = {"x_axis": x, "time_grain_sqla": None, "metrics": metrics, "groupby": [], "rich_tooltip": True,
              "show_legend": len(metrics) > 1 or bool(kw.get("groupby")), "y_axis_format": fmt, "markerEnabled": False,
              "truncateYAxis": True, "y_axis_bounds": [None, None], "x_axis_time_format": "%d/%m %Hh"}
    return chart(name, dataset, "echarts_timeseries_line", **{**params, **kw})


def bar(name: str, dataset: str, x: str, metrics: list[dict], fmt: str, **kw) -> dict:
    params = {"x_axis": x, "metrics": metrics, "groupby": [], "rich_tooltip": True, "y_axis_format": fmt,
              "show_legend": len(metrics) > 1 or bool(kw.get("groupby")), "orientation": "vertical",
              "xAxisForceCategorical": True, "x_axis_sort_asc": True}
    return chart(name, dataset, "echarts_timeseries_bar", **{**params, **kw})


def number(name: str, dataset: str, sql: str, fmt: str, description: str = "", width: int = 3, **kw) -> dict:
    return chart(name, dataset, "big_number_total", width, 22, description, metric=metric(sql, name),
                 y_axis_format=fmt, subheader=description, header_font_size=0.4, subheader_font_size=0.125, **kw)


def table(name: str, dataset: str, columns: list[tuple[str, str]], fmts: dict[str, str], order: str, desc: bool = True,
          **kw) -> dict:
    """Tableau agrégé : 1re colonne = dimension, les suivantes = expressions SQL."""
    dims = [c for c, label in columns if not label]
    metrics = [metric(sql, label) for sql, label in columns if label]
    return chart(name, dataset, "table", **{
        "query_mode": "aggregate", "groupby": dims, "metrics": metrics, "all_columns": [], "order_desc": desc,
        "timeseries_limit_metric": next(m for m in metrics if m["label"] == order), "server_page_length": 20,
        "column_config": {k: {"d3NumberFormat": v} for k, v in fmts.items()}, "table_timestamp_format": "%Y-%m-%d",
        "show_cell_bars": False, "color_pn": False,
        **kw})


LAST_DAY = "is_latest"
PCT = ".2%"
# Une couleur par entité, la même sur tous les graphiques
COLORS = {"BTC": "#257de0", "BTCUSDT": "#257de0", "PAXG": "#f47230", "PAXGUSDT": "#f47230", "XAUUSDT": "#00b894",
          "ETHUSDT": "#f2a600", "SOLUSDT": "#ee7fac", "Coinbase": "#f47230", "Kraken": "#00b894", "crypto": "#257de0",
          "gold": "#f47230", "silver": "#00b894", "choc annoncé": "#008a17", "calme confirmé": "#257de0",
          "fausse alerte": "#f2a600", "choc manqué": "#ec4647", "non observé": "#c2c2c2"}
DASHBOARDS = [
    ("marches_crypto_or", "Marchés crypto et or", "Volumes, volatilité et liquidations par session de marché", [
        [number("Volume échangé", "v_market_sessions", "SUM(quote_volume_usd)", "$.3s", "toutes plateformes"),
         number("Trades", "v_market_sessions", "SUM(trades)", ".3s", "toutes plateformes"),
         number("Liquidations", "v_market_sessions", "SUM(liq_usd)", "$.3s", "BTC, ETH, SOL, or et argent"),
         number("Jours couverts", "v_market_sessions", "COUNT(DISTINCT day)", "d", "jours présents dans le cube")],
        [line("Bitcoin et or, base 100", "v_btc_vs_gold", "hour",
              [metric("MAX(btc_index)", "BTC"), metric("MAX(xauusdt_index)", "XAUUSDT")], ",.1f", width=12,
              description="100 = première heure de l'historique. Or : contrat perpétuel XAUUSDT. Les jours sans "
                          "données sont reliés par un trait droit.")],
        [bar("Volume par session de marché", "v_market_sessions", "market_session",
             [metric("SUM(quote_volume_usd)", "Volume (USD)")], "$.3s", groupby=["asset_class"], stack="Stack",
             description="Heures UTC : Asie 0–8, Europe 8–13, US 13–21, Nuit 21–24."),
         bar("Volatilité réalisée par actif (Binance)", "v_market_sessions", "symbol",
             [metric("AVG(realized_vol)", "Volatilité par session")], PCT, filters=("exchange = 'binance'",),
             description="Moyenne des sessions : écart-type des rendements d'une minute, ramené à la session.")],
        [table("Détail par actif et plateforme", "v_market_sessions",
               [("symbol", ""), ("exchange", ""), ("SUM(quote_volume_usd)", "Volume"), ("SUM(trades)", "Trades"),
                ("AVG(return_pct) / 100", "Rendement moyen par session"), ("SUM(liq_usd)", "Liquidations")],
               {"Volume": "$,.0f", "Trades": ",d", "Rendement moyen par session": PCT, "Liquidations": "$,.0f"},
               "Volume", width=12)],
    ]),
    ("or_numerique", "Or numérique ?", "Le bitcoin se comporte-t-il comme l'or ? L'or tokenisé suit-il l'or réel ?", [
        [number("Onces d'or pour un bitcoin", "v_btc_vs_gold", "MAX_BY(btc_xau_ratio, hour)", ",.2f",
                "dernière heure, perpétuel XAUUSDT"),
         number("Corrélation moyenne BTC / or", "v_btc_vs_gold", "AVG(btc_xau_corr_24h)", ".2f",
                "fenêtres de 24 h ; 0 = aucun lien, 1 = identiques"),
         number("Prime moyenne du PAXG", "v_btc_vs_gold", "AVG(paxg_premium_vs_spot)", PCT, "écart avec l'or spot"),
         number("Prime moyenne du XAUUSDT", "v_btc_vs_gold", "AVG(xauusdt_premium_vs_spot)", PCT,
                "écart avec l'or spot")],
        [line("Prix de l'once : PAXG et XAUUSDT", "v_btc_vs_gold", "hour",
              [metric("MAX(paxg_usd)", "PAXG"), metric("MAX(xauusdt_usd)", "XAUUSDT")], "$,.0f"),
         line("Prix du bitcoin", "v_btc_vs_gold", "hour", [metric("MAX(btc_usd)", "BTC")], "$,.0f")],
        [line("Corrélation BTC / or sur 24 h", "v_btc_vs_gold", "hour",
              [metric("MAX(btc_xau_corr_24h)", "Corrélation")], ".2f", y_axis_bounds=[-1, 1],
              description="Rendements d'une minute, fenêtre glissante de 24 h ; or : perpétuel XAUUSDT."),
         line("Prime du PAXG sur le XAUUSDT", "v_btc_vs_gold", "hour", [metric("AVG(paxg_premium_vs_xauusdt)", "PAXG")],
              PCT, description="Écart de prix entre le jeton adossé à l'or et le contrat perpétuel.")],
        [line("Prime du bitcoin par plateforme", "v_btc_vs_gold", "hour",
              [metric("AVG(btc_premium_coinbase)", "Coinbase"), metric("AVG(btc_premium_kraken)", "Kraken")], ".3%",
              width=12, description="Par rapport à Binance ; contient l'écart entre le dollar et l'USDT.")],
    ]),
    ("risque_clients", "Risque clients", "Les 20 clients les plus risqués, sans donnée personnelle", [
        [number("VaR la plus élevée", "v_top_risky_clients", "MAX(var_95_1d_usd)", "$,.0f", "perte à 1 jour, 95 %",
                4, filters=(LAST_DAY,)),
         number("Exposition du top 20", "v_top_risky_clients", "SUM(asset_exposure_usd)", "$.3s", "somme des positions",
                4, filters=(LAST_DAY,)),
         number("Profondeur d'historique", "v_top_risky_clients", "MIN(history_days)", "d",
                "jours de rendements utilisés (cible : 250)", 4, filters=(LAST_DAY,))],
        [bar("VaR à 1 jour par client", "v_top_risky_clients", "client", [metric("MAX(var_95_1d_usd)", "VaR 95 %")],
             "$.3s", filters=(LAST_DAY,), orientation="horizontal", height=70, x_axis_sort="VaR 95 %",
             description="Perte dépassée 1 jour sur 20 dans l'historique. Clients pseudonymisés."),
         bar("Exposition par actif", "v_top_risky_clients", "client", [metric("SUM(asset_exposure_usd)", "Exposition")],
             "$.3s", filters=(LAST_DAY,), groupby=["asset"], stack="Stack", orientation="horizontal", height=70,
             x_axis_sort="Exposition")],
        [table("Top 20 des clients", "v_top_risky_clients",
               [("client", ""), ("MIN(rank)", "Rang"), ("MAX(var_95_1d_usd)", "VaR 95 %"),
                ("MAX(var_95_1d_pct)", "VaR / exposition"), ("MAX(exposure_usd)", "Exposition"),
                ("COUNT(DISTINCT asset)", "Actifs")],
               {"VaR 95 %": "$,.0f", "VaR / exposition": PCT, "Exposition": "$,.0f"}, "Rang", False, width=12,
               filters=(LAST_DAY,))],
    ]),
    ("qualite_modele", "Qualité du modèle", "Choc de volatilité à 15 min : comparaison des modèles et suivi réel", [
        [number("AUC-PR du meilleur modèle", "v_model_comparison", "MAX(auc_pr)", ".3f", "jeu de test"),
         number("AUC-PR de la règle simple", "v_model_comparison",
                "MAX(auc_pr) FILTER (WHERE model = 'baseline_rule')", ".3f", "référence à battre"),
         number("Prédictions en production", "v_model_performance", "COUNT(*)", ",d", "minutes × actifs"),
         number("Latence médiane", "v_model_performance", "APPROX_PERCENTILE(latency_min, 0.5)", ",.1f",
                "minutes entre le marché et la prédiction")],
        [bar("AUC-PR par modèle", "v_model_comparison", "model", [metric("MAX(auc_pr)", "AUC-PR")], ".3f", height=60,
             orientation="horizontal", x_axis_sort="AUC-PR", description="Jeu de test. Plus haut = meilleur."),
         bar("Prédictions et résultat observé", "v_model_performance", "symbol", [metric("COUNT(*)", "Prédictions")],
             ",d", height=60, groupby=["outcome"], stack="Stack",
             description="Alerte = probabilité d'au moins 0,4. « Non observé » : historique de features pas à jour.")],
        [line("Probabilité de choc", "v_model_performance", "minute", [metric("MAX(proba)", "Probabilité")], ".0%",
              groupby=["symbol"], width=12, y_axis_bounds=[0, 1])],
        [table("Métriques de test", "v_model_comparison",
               [("model", ""), ("MAX(auc_pr)", "AUC-PR"), ("MAX(auc_roc)", "AUC-ROC"), ("MAX(f1)", "F1"),
                ("MAX(precision_score)", "Précision"), ("MAX(recall_score)", "Rappel"),
                ("MAX(early_warning_5min)", "Chocs annoncés 5 min avant")],
               {"AUC-PR": ".3f", "AUC-ROC": ".3f", "F1": ".3f", "Précision": ".1%", "Rappel": ".1%",
                "Chocs annoncés 5 min avant": ".0%"}, "AUC-PR"),
         table("Réconciliation temps réel / batch", "v_reconciliation",
               [("day", ""), ("symbol", ""), ("MAX(speed_coverage_pct) / 100", "Minutes couvertes"),
                ("MAX(close_mae)", "Écart de clôture (USD)"), ("MAX(volume_diff_pct) / 100", "Écart de volume")],
               {"Minutes couvertes": ".1%", "Écart de clôture (USD)": ",.3f", "Écart de volume": ".1%"},
               "Minutes couvertes", True)],
    ]),
]


def layout(title: str, rows: list[list[dict]]) -> dict:
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for i, row in enumerate(rows):
        rid = f"ROW-{i}"
        pos["GRID_ID"]["children"].append(rid)
        pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for j, c in enumerate(row):
            cid = f"CHART-{i}-{j}"
            pos[rid]["children"].append(cid)
            pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"uuid": uid("chart", c["name"] + c["dataset"]), "chartId": 0, "width": c["width"],
                                 "height": c["height"], "sliceName": c["name"]}}
    return pos


def files(slug: str, title: str, description: str, rows: list[list[dict]]) -> dict[str, dict]:
    charts = [c for row in rows for c in row]
    out = {"metadata.yaml": {"version": "1.0.0", "type": "Dashboard", "timestamp": STAMP},
           "databases/trino.yaml": {
               "database_name": DB, "sqlalchemy_uri": "trino://superset@trino:8080/delta/gold", "cache_timeout": None,
               "expose_in_sqllab": True, "allow_run_async": False, "allow_ctas": False, "allow_cvas": False,
               "allow_dml": False, "extra": {"allows_virtual_table_explore": True}, "uuid": uid("db", DB),
               "version": "1.0.0"}}
    for name in sorted({c["dataset"] for c in charts}):
        cols = DATASETS[name]
        out[f"datasets/trino/{name}.yaml"] = {
            "table_name": name, "main_dttm_col": next((c for c, t in cols.items() if t == T), None), "schema": "gold",
            "catalog": "delta", "sql": None, "params": None, "template_params": None, "filter_select_enabled": True,
            "fetch_values_predicate": None, "extra": None, "uuid": uid("dataset", name),
            "metrics": [{"metric_name": "count", "expression": "COUNT(*)", "verbose_name": "Lignes"}],
            "columns": [{"column_name": c, "is_dttm": t == T, "is_active": True, "type": t, "groupby": True,
                         "filterable": True} for c, t in cols.items()],
            "version": "1.0.0", "database_uuid": uid("db", DB)}
    for i, c in enumerate(charts):
        out[f"charts/{slug}_{i:02d}.yaml"] = {
            "slice_name": c["name"], "description": c["description"] or None, "viz_type": c["viz"],
            "params": {"viz_type": c["viz"], **c["params"]}, "cache_timeout": None,
            "uuid": uid("chart", c["name"] + c["dataset"]), "version": "1.0.0",
            "dataset_uuid": uid("dataset", c["dataset"])}
    out[f"dashboards/{slug}.yaml"] = {
        "dashboard_title": title, "description": description, "css": "", "slug": slug.replace("_", "-"),
        "uuid": uid("dashboard", slug), "position": layout(title, rows), "published": True, "version": "1.0.0",
        "metadata": {"color_scheme": "cryptopulse", "label_colors": COLORS, "refresh_frequency": 0,
                     "cross_filters_enabled": True, "native_filter_configuration": [],
                     "timed_refresh_immune_slices": [], "expanded_slices": {}}}
    return out


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for slug, title, description, rows in DASHBOARDS:
        with zipfile.ZipFile(OUT / f"{slug}.zip", "w", zipfile.ZIP_DEFLATED) as z:
            for name, content in files(slug, title, description, rows).items():
                info = zipfile.ZipInfo(f"{slug}/{name}", (2026, 12, 21, 0, 0, 0))
                info.compress_type = zipfile.ZIP_DEFLATED
                z.writestr(info, yaml.safe_dump(content, allow_unicode=True, sort_keys=False))
        print(f"{slug}.zip : {sum(len(r) for r in rows)} graphiques")


if __name__ == "__main__":
    main()
