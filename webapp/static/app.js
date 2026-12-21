import { ASSETS, asset, day, dayTime, h, num, pct0, pct1, pctSigned, time, usd, usd0, usdShort } from "./dom.js";
import { bars, hideTip, legend, lineChart, sparkline, split } from "./charts.js";

const page = document.getElementById("page");
const nav = document.getElementById("nav");
const pulse = document.getElementById("pulse");
const state = { live: null, liveError: false, daily: null, tools: null };

/* ---------- blocs communs ---------- */
const head = (title, text) => h("div", { class: "head" }, h("h1", {}, title), text && h("p", {}, text));
const card = (title, note, body, wide) => h("section", { class: `card${wide ? " wide" : ""}` },
  h("h2", {}, title), note && h("p", { class: "note" }, note), h("div", { class: "body" }, body));
const figure = (label, value, note, color) => h("div", { class: `figure${color ? " color" : ""}`, style: color ? { "--c": color } : {} },
  h("dt", {}, label), h("dd", { class: "num" }, value), h("small", {}, note));
const empty = (text) => h("p", { class: "empty" }, text);
const right = (name) => ({ name, r: true });
const table = (cols, lines) => h("div", { class: "scroll" }, h("table", {},
  h("thead", {}, h("tr", {}, cols.map((c) => h("th", { class: c.r && "r", scope: "col" }, c.name ?? c)))),
  h("tbody", {}, lines.map((l) => h("tr", {}, l.map((v, i) => h("td", { class: cols[i].r && "r" }, v)))))));

const rowsOf = (name) => state.daily?.[name]?.rows ?? [];
const waiting = (name) => (state.daily?.[name]?.updated_at ? "Aucune ligne pour l'instant."
  : "Première lecture des données en cours. Elle peut durer quelques minutes si la machine calcule.");
const updated = (name) => {
  const at = state.daily?.[name]?.updated_at;
  return at ? `Données relues le ${dayTime(at)}.` : "";
};

/* ---------- En direct ---------- */
function direct() {
  const live = state.live;
  if (!live) {
    return [head("Marchés en direct"), empty(state.liveError
      ? "La base des prix ne répond pas. Nouvel essai toutes les 5 secondes." : "Chargement des prix…")];
  }
  const find = (symbol, exchange = "binance") => live.prices.find((p) => p.symbol === symbol && p.exchange === exchange);
  const period = (m) => (m >= 90 ? `sur ${Math.round(m / 60)} h` : `sur ${m} min`);
  const tile = (symbol, big) => {
    const a = asset(symbol);
    const p = find(symbol);
    const delta = !p ? "Aucun prix reçu depuis 2 h" : p.change == null ? "Variation à venir" : `${pctSigned(p.change)} ${period(p.change_minutes)}`;
    return h("article", { class: `tile${big ? " big" : ""}`, style: { "--c": a.color } },
      h("header", {}, h("span", {}, a.name), h("span", {}, p ? `Binance, ${time(p.ts)}` : "Binance")),
      h("div", { class: "price num" }, usd(p?.price)),
      h("div", { class: "delta num" }, delta),
      sparkline(p?.points ?? [], big ? 190 : 62));
  };
  const venues = ["BTC", "PAXG"].flatMap((coin) => [["binance", "Binance", "USDT"], ["coinbase", "Coinbase", "USD"], ["kraken", "Kraken", "USD"]]
    .map(([exchange, name, money]) => ({ coin, exchange, name, price: find(coin + money, exchange)?.price, reference: find(`${coin}USDT`)?.price })));
  const liq = live.liquidations;
  const sides = [{ name: "Acheteurs liquidés", value: liq.long_usd, color: "var(--other)" }, { name: "Vendeurs liquidés", value: liq.short_usd, color: "var(--second)" }];
  return [
    head("Marchés en direct", "Bitcoin, crypto et or, mis à jour toutes les 5 secondes."),
    state.liveError && h("div", { class: "alertbar", role: "status" }, "Connexion aux prix perdue : les chiffres affichés sont les derniers reçus."),
    h("div", { class: "tiles" }, tile("BTCUSDT", true), ["ETHUSDT", "SOLUSDT", "PAXGUSDT", "XAUUSDT"].map((x) => tile(x))),
    h("div", { class: "cols" },
      card("Risque de choc dans les 15 minutes", null, riskRows(), true),
      card("Le même actif sur trois plateformes", "L'écart contient aussi celui entre le dollar et l'USDT.",
        table(["Actif", "Plateforme", right("Prix"), right("Écart avec Binance")], venues.map((v) => [
          v.exchange === "binance" ? h("b", {}, asset(`${v.coin}USDT`).name) : "", v.name, usd(v.price),
          v.exchange === "binance" ? "référence" : pctSigned(v.price && v.reference ? v.price / v.reference - 1 : null)]))),
      card("Liquidations de la dernière heure", `${num(liq.orders)} positions fermées de force sur Binance Futures, toutes cryptos.`,
        liq.orders ? [
          legend(sides.map((x) => ({ ...x, name: `${x.name} : ${usdShort(x.value)}` }))),
          split(sides, usdShort),
          table(["Les plus grosses", "Position", right("Heure"), right("Montant")],
            liq.top.map((l) => [l.symbol, l.side === "SELL" ? "Acheteur" : "Vendeur", time(l.event_ts), usd0(l.quote_usd)])),
        ] : empty("Aucune liquidation reçue depuis une heure."))),
  ];
}

/* ---------- Risque de choc ---------- */
const LEVELS = { vert: "Calme", orange: "À surveiller", rouge: "Choc probable" };
function riskRows() {
  let last = state.live?.predictions ?? [];
  if (!last.length) last = Object.values(Object.fromEntries(rowsOf("predictions").map((p) => [p.symbol, p])));
  if (!last.length) return empty("Aucune prédiction disponible. Elles arrivent quand les flux Spark tournent.");
  const order = Object.keys(ASSETS);
  last = last.toSorted((a, b) => order.indexOf(a.symbol) - order.indexOf(b.symbol));
  const newest = last.map((r) => r.minute).sort().at(-1);
  const old = Date.now() - Date.parse(newest) > 30 * 6e4;
  return [
    old && h("p", { class: "note stale" }, `Le calcul en direct est arrêté. Dernières prédictions connues : le ${dayTime(newest)}. Elles ne décrivent pas le marché actuel.`),
    h("div", { class: "risk" }, last.map((r) => {
      const a = asset(r.symbol);
      return h("div", { class: "row" },
        h("span", { class: "name" }, a.name),
        h("div", { class: "scale", role: "img", "aria-label": `Probabilité ${pct0(r.proba)}, seuils à 40 et 70 %` },
          ["good", "warn", "bad"].map((c) => h("i", { style: { "--s": `var(--${c})` } })),
          h("b", { style: { left: `${100 * r.proba}%`, "--c": a.color } })),
        h("span", { class: "value" }, h("b", { class: "num" }, pct0(r.proba)),
          h("span", { class: `level ${r.alert_level}` }, LEVELS[r.alert_level] ?? r.alert_level)));
    })),
  ];
}

const family = (model) => (model.endsWith("_sans_or") ? "gbt_sans_or" : model.startsWith("gbt") ? "gbt" : model);
const FAMILIES = { gbt: "Meilleur GBT", gbt_sans_or: "GBT sans l'or", random_forest: "Forêt aléatoire", baseline_rule: "Règle simple (référence)", logistic_regression: "Régression logistique" };

// Ajoute une valeur vide quand deux points sont éloignés de plus de `minutes`, pour couper la courbe.
function withGaps(points, minutes) {
  return points.flatMap((p, i) => {
    const before = i && Date.parse(points[i - 1][0]);
    return i && Date.parse(p[0]) - before > minutes * 6e4 ? [[new Date(before + 6e4).toISOString(), null], p] : [p];
  });
}

function risk() {
  const preds = rowsOf("predictions");
  const count = (outcome) => preds.filter((p) => p.outcome === outcome).length;
  const [hit, wrong, missed, calm] = ["choc annoncé", "fausse alerte", "choc manqué", "calme confirmé"].map(count);
  const verdict = !preds.length ? null : hit + wrong === 0 ? "Aucune alerte n'a encore pu être vérifiée."
    : `Chocs survenus après une alerte : ${hit} sur ${hit + wrong}. La période est courte : elle ne suffit pas à juger le modèle.`;
  const series = ["BTCUSDT", "ETHUSDT", "PAXGUSDT", "XAUUSDT"].map((symbol) => ({
    name: asset(symbol).short, color: asset(symbol).color,
    points: withGaps(preds.filter((p) => p.symbol === symbol).map((p) => [p.minute, p.proba]), 5),
  })).filter((q) => q.points.length);
  const best = Object.entries(FAMILIES).map(([key, name]) => ({ key, name, ...rowsOf("models").find((m) => family(m.model) === key) }))
    .filter((m) => m.auc_pr != null).sort((a, b) => b.auc_pr - a.auc_pr);
  return [
    head("Risque de choc", "Probabilité qu'un actif bouge beaucoup plus que d'habitude dans les 15 prochaines minutes."),
    h("div", { class: "cols first" },
      card("Situation par actif", "Moins de 40 % : calme. De 40 à 70 % : à surveiller. Au-delà : choc probable.", riskRows(), true),
      card("Ce que les alertes ont donné", verdict, preds.length ? h("dl", { class: "figures" },
        figure("Chocs annoncés", num(hit), "alerte, puis choc"), figure("Fausses alertes", num(wrong), "alerte sans choc"),
        figure("Chocs manqués", num(missed), "choc sans alerte"), figure("Calme confirmé", num(calm), "ni alerte ni choc")) : empty(waiting("predictions"))),
      card("Précision des modèles", "AUC-PR sur les données de test, au meilleur réglage de chaque famille : plus c'est haut, mieux c'est.",
        best.length ? bars(best.map((m) => ({ name: m.name, value: m.auc_pr, strong: m.key === "baseline_rule", color: m.key === "baseline_rule" ? "var(--xag)" : "var(--other)" })), (v) => num(v, 3)) : empty(waiting("models"))),
      card("Historique des probabilités", updated("predictions"), series.length ? lineChart({
        series, format: pct0, bounds: [0, 1], label: "Probabilité de choc par actif",
        refs: [{ value: 0.4, name: "à surveiller" }, { value: 0.7, name: "choc probable" }],
      }) : empty(waiting("predictions")), true)),
  ];
}

/* ---------- Or et bitcoin ---------- */
function gold() {
  const rows = rowsOf("gold_btc");
  if (!rows.length) return [head("Or et bitcoin"), empty(waiting("gold_btc"))];
  const points = (key) => rows.map((r) => [r.hour, r[key]]);
  const last = (key) => rows.findLast((r) => r[key] != null)?.[key];
  const change = (key) => { const v = last(key); return pctSigned(v == null ? null : v / 100 - 1); };
  const since = (key) => { const r = rows.find((x) => x[key] != null); return r ? `depuis le ${day(r.hour)}` : ""; };
  const corr = rows.map((r) => r.btc_xau_corr_24h).filter((v) => v != null);
  return [
    head("Or et bitcoin", "Le bitcoin se comporte-t-il comme de l'or ?"),
    h("dl", { class: "figures" },
      figure("Bitcoin", change("btc_index"), since("btc_index"), "var(--btc)"),
      figure("Or, contrat XAU", change("xauusdt_index"), since("xauusdt_index"), "var(--xau)"),
      figure("Un bitcoin vaut", num(last("btc_xau_ratio"), 1), "onces d'or"),
      figure("Corrélation moyenne", num(corr.length ? corr.reduce((a, b) => a + b, 0) / corr.length : null, 2), "0 : aucun lien ; 1 : identiques")),
    h("div", { class: "cols" },
      card("Même départ à 100", `Les courbes s'interrompent quand les données manquent. ${updated("gold_btc")}`, lineChart({
        height: 360, format: (v) => num(v), label: "Bitcoin et or, base 100",
        series: [["Bitcoin", "btc", "btc_index"], ["Or, contrat XAU", "xau", "xauusdt_index"], ["Or, jeton PAXG", "paxg", "paxg_index"]]
          .map(([name, color, key]) => ({ name, color: `var(--${color})`, points: points(key) })),
      }), true),
      card("Corrélation sur 24 heures", "Rendements à la minute du bitcoin et du contrat sur l'or.", lineChart({
        format: (v) => num(v, 1), bounds: [-1, 1], label: "Corrélation entre bitcoin et or",
        series: [{ name: "Corrélation", color: "var(--other)", points: points("btc_xau_corr_24h") }] })),
      card("Onces d'or pour un bitcoin", "Quand la courbe descend, l'or gagne du terrain.", lineChart({
        format: (v) => num(v, 1), label: "Onces d'or pour un bitcoin",
        series: [{ name: "Onces", color: "var(--btc)", points: points("btc_xau_ratio") }] }))),
  ];
}

/* ---------- Clients exposés ---------- */
function clients() {
  const rows = rowsOf("clients");
  if (!rows.length) return [head("Clients exposés"), empty(waiting("clients"))];
  const order = Object.values(ASSETS);
  const list = Object.values(Object.groupBy(rows, (r) => r.client)).sort((a, b) => a[0].rank - b[0].rank).map((parts) => ({
    ...parts[0],
    assets: order.flatMap((a) => parts.filter((p) => asset(p.asset) === a).map((p) => ({ name: a.short, color: a.color, value: p.asset_exposure_usd }))),
  }));
  const max = Math.max(...list.map((c) => c.exposure_usd));
  const used = order.filter((a) => list.some((c) => c.assets.some((x) => x.name === a.short)));
  return [
    head("Clients exposés", `Les ${list.length} clients qui risquent le plus, au ${day(rows[0].day)}. Clients fictifs, sous pseudonyme.`),
    h("dl", { class: "figures" },
      figure("Perte possible la plus forte", usd0(list[0].var_95_1d_usd), `client ${list[0].client}`, "var(--lime)"),
      figure("Total des positions", usdShort(list.reduce((a, c) => a + c.exposure_usd, 0)), `${list.length} clients`),
      figure("Historique utilisé", `${num(rows[0].history_days)} jours`, "de rendements")),
    card("Positions et perte possible", "Perte possible : dépassée environ un jour sur vingt (VaR 95 % à 1 jour).", [
      legend(used.map((a) => ({ name: a.short, color: a.color }))),
      table(["Client", "Répartition des positions", right("Positions"), right("Perte possible"), right("Part")], list.map((c) => [
        c.client, h("div", { class: "exposure" }, split(c.assets, usd0, max)), usd0(c.exposure_usd), h("b", {}, usd0(c.var_95_1d_usd)), pct1(c.var_95_1d_pct)])),
    ]),
  ];
}

/* ---------- Outils ---------- */
const TOOL_COLORS = ["btc", "paxg", "xau", "sol", "eth", "xau", "btc", "paxg"];
function toolbox() {
  if (!state.tools) return [head("Outils"), empty("Vérification des outils…")];
  return [
    head("Outils", "Les logiciels qui font tourner CryptoPulse. Chacun s'ouvre dans un nouvel onglet."),
    h("div", { class: "tools" }, state.tools.map((t, i) => {
      const text = [h("strong", {}, t.name), h("span", {}, t.role)];
      if (!t.up) return h("div", { class: "tool off" }, text, h("span", { class: "go" }, "Arrêté ou en cours de démarrage"));
      return h("a", { class: "tool", href: `${t.scheme}://${location.hostname}:${t.port}${t.path}`, target: "_blank", rel: "noopener", style: { "--c": `var(--${TOOL_COLORS[i]})` } },
        text, h("span", { class: "go" }, `Ouvrir ${t.name} ↗`));
    })),
    h("p", { class: "note" }, "Les identifiants sont dans le fichier .env du projet. NiFi affiche un avertissement de certificat, normal pour une installation locale."),
  ];
}

/* ---------- navigation et mise à jour ---------- */
const PAGES = {
  direct: ["En direct", direct, "live"],
  risque: ["Risque de choc", risk, "daily"],
  or: ["Or et bitcoin", gold, "daily"],
  clients: ["Clients exposés", clients, "daily"],
  outils: ["Outils", toolbox, "tools"],
};
const current = () => { const id = location.hash.slice(1); return Object.hasOwn(PAGES, id) ? id : "direct"; };
nav.append(...Object.entries(PAGES).map(([id, [name]]) => h("a", { href: `#${id}`, "data-id": id }, name)));

function render() {
  hideTip();
  const id = current();
  const [name, view] = PAGES[id];
  document.title = `${name} · CryptoPulse`;
  for (const a of nav.children) a.toggleAttribute("aria-current", a.dataset.id === id);
  nav.querySelector("[aria-current]").setAttribute("aria-current", "page");
  page.replaceChildren(...view().filter(Boolean));
}

function showPulse() {
  const newest = state.live?.prices.map((p) => p.ts).sort().at(-1);
  const age = newest ? (Date.parse(state.live.now) - Date.parse(newest)) / 1000 : null;
  const [title, text] = state.liveError ? ["Prix indisponibles", "nouvel essai en cours"]
    : age == null ? ["Aucun prix récent", "le flux est arrêté"]
      : age < 60 ? ["Prix en direct", `reçus à ${time(newest)}`] : ["Flux interrompu", `dernier prix le ${dayTime(newest)}`];
  if (pulse.dataset.text === title + text) return;
  pulse.dataset.text = title + text;
  pulse.replaceChildren(h("b", {}, title), text);
}

async function load(kind, every) {
  const known = JSON.stringify(state[kind]);
  try {
    const response = await fetch(`api/${kind}`, { signal: AbortSignal.timeout(20000) });
    if (!response.ok) throw new Error(response.status);
    state[kind] = await response.json();
    if (kind === "live") state.liveError = false;
  } catch {
    if (kind === "live") state.liveError = true;
  }
  if (kind === "live") showPulse();
  // Pas de nouvel affichage sous le curseur ou le focus, ni quand rien n'a changé.
  const busy = page.querySelector(".chart:hover, .split:hover, a:focus");
  if (PAGES[current()][2] === kind && !busy && (kind === "live" || JSON.stringify(state[kind]) !== known)) render();
  const incomplete = kind === "daily" && Object.values(state.daily ?? { none: {} }).some((d) => !d.updated_at);
  setTimeout(load, incomplete ? 10000 : every, kind, every);
}

document.querySelector(".skip").addEventListener("click", (e) => { e.preventDefault(); page.focus(); });
addEventListener("hashchange", () => {
  render();
  scrollTo(0, 0);
  page.focus({ preventScroll: true });
});
render();
load("live", 5000);
load("daily", 300000);
load("tools", 20000);
