// Création d'éléments (le texte est toujours échappé), formats français et couleurs des actifs.
function build(el, attrs, children) {
  for (const [k, v] of Object.entries(attrs)) {
    if (v == null || v === false) continue;
    if (k === "style") for (const [p, x] of Object.entries(v)) el.style.setProperty(p, x);
    else el.setAttribute(k, v === true ? "" : v);
  }
  el.append(...children.flat(2).filter((c) => c != null && c !== false));
  return el;
}
export const h = (tag, attrs = {}, ...children) => build(document.createElement(tag), attrs, children);
export const s = (tag, attrs = {}, ...children) => build(document.createElementNS("http://www.w3.org/2000/svg", tag), attrs, children);

const formatter = (options) => {
  const f = new Intl.NumberFormat("fr-FR", options);
  return (v) => (v == null ? "–" : f.format(v).replaceAll("\u202f", "\u00a0")); // espace fine absente de la police
};
const withDollar = (f) => (v) => (v == null ? "–" : `${f(v)}\u00a0$`);
export const usd = withDollar(formatter({ minimumFractionDigits: 2, maximumFractionDigits: 2 }));
export const usd0 = withDollar(formatter({ maximumFractionDigits: 0 }));
export const usdShort = withDollar(formatter({ notation: "compact", maximumFractionDigits: 1 }));
export const pctSigned = formatter({ style: "percent", minimumFractionDigits: 2, maximumFractionDigits: 2, signDisplay: "exceptZero" });
export const pct1 = formatter({ style: "percent", minimumFractionDigits: 1, maximumFractionDigits: 1 });
export const pct0 = formatter({ style: "percent", maximumFractionDigits: 0 });
const fixed = [0, 1, 2, 3].map((d) => formatter({ minimumFractionDigits: d, maximumFractionDigits: d }));
export const num = (v, digits = 0) => fixed[digits](v);

const T = new Intl.DateTimeFormat("fr-FR", { hour: "2-digit", minute: "2-digit" });
const D = new Intl.DateTimeFormat("fr-FR", { day: "2-digit", month: "2-digit" });
export const time = (t) => T.format(new Date(t));
export const day = (t) => D.format(new Date(t));
export const dayTime = (t) => `${day(t)} à ${time(t)}`;

export const ASSETS = {
  BTCUSDT: { name: "Bitcoin", short: "BTC", color: "var(--btc)" },
  ETHUSDT: { name: "Ethereum", short: "ETH", color: "var(--eth)" },
  SOLUSDT: { name: "Solana", short: "SOL", color: "var(--sol)" },
  PAXGUSDT: { name: "Or, jeton PAXG", short: "PAXG", color: "var(--paxg)" },
  XAUUSDT: { name: "Or, contrat XAU", short: "XAU", color: "var(--xau)" },
  XAGUSDT: { name: "Argent, contrat XAG", short: "XAG", color: "var(--xag)" },
};
export const asset = (symbol) => ASSETS[symbol] ?? { name: symbol, short: symbol, color: "var(--other)" };
