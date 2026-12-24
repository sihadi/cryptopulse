// Génère docs/soutenance/soutenance_cryptopulse.pptx (+ script_oral.md) — diapositives éditables, notes de l'orateur.
// Usage : NODE_PATH=<node_modules contenant pptxgenjs> PPTX_SKILL=<dossier contenant scripts/apply_theme.js> node docs/soutenance/pptx/build_pptx.js
// Les images des schémas sont dans assets/ (regénérées par mkassets.py depuis docs/rapport/schemas).
const fs = require("fs");
const path = require("path");
const pptxgen = require("pptxgenjs");
const { applyTheme } = require(process.env.PPTX_SKILL + "/scripts/apply_theme.js");
const T = require("./deck_content.js");

const OUTDIR = process.argv[2] || path.join(__dirname, "..");
const ASSETS = process.argv[3] || path.join(__dirname, "assets");
const IMAGES = process.argv[4] || path.join(__dirname, "..", "..", "rapport", "images");
const A = (f) => path.join(ASSETS, f);
const IMG = (f) => path.join(IMAGES, f);

const THEME = {
  name: "CryptoPulse",
  headFontFace: "Calibri",
  bodyFontFace: "Calibri",
  colors: {
    dk1: "1B1F2A", lt1: "FFFFFF", dk2: "14183A", lt2: "F4F5FB",
    accent1: "6C4CE0", accent2: "257DE0", accent3: "C9F24B", accent4: "00B894",
    accent5: "2A1F6B", accent6: "F59E0B", hlink: "257DE0", folHlink: "6C4CE0",
  },
};
const MUTED = "4B5570";   // texte secondaire
const SOFT = "8A93A8";    // légendes

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13.333 x 7.5 in
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.title = "CryptoPulse — Soutenance";
pres.subject = "Processus décisionnel en Big Data";
pres.author = "Aya Sihadi, Youssef Abdelmounim, Jihane Tahrane";
const C = pres.SchemeColor;

// ---------- dimensions d'image (en-tête PNG) et placement proportionnel ----------
function pngSize(f) {
  const b = fs.readFileSync(f);
  return { w: b.readUInt32BE(16), h: b.readUInt32BE(20) };
}
function fit(f, x, y, w, h, align = "center") {
  const s = pngSize(f), r = s.w / s.h;
  let iw = w, ih = w / r;
  if (ih > h) { ih = h; iw = h * r; }
  const ix = align === "left" ? x : x + (w - iw) / 2;
  return { path: f, x: ix, y: y + (h - ih) / 2, w: iw, h: ih };
}

// ---------- layouts ----------
pres.defineSlideMaster({
  title: "CONTENT",
  background: { color: "FFFFFF" },
  objects: [
    { placeholder: { options: { name: "kicker", type: "body", x: 0.6, y: 0.32, w: 10, h: 0.3, fontSize: 11, bold: true, color: C.accent1, charSpacing: 3, margin: 0, valign: "top" }, text: "" } },
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.62, w: 12.1, h: 0.7, fontSize: 28, bold: true, color: C.text2, margin: 0, valign: "top" }, text: "" } },
    { text: { text: "CryptoPulse · Processus décisionnel en Big Data", options: { x: 0.6, y: 7.05, w: 6, h: 0.25, fontSize: 9, color: SOFT, margin: 0 } } },
  ],
  slideNumber: { x: 12.2, y: 7.05, w: 0.5, h: 0.25, fontSize: 9, color: SOFT, align: "right" },
});
pres.defineSlideMaster({
  title: "DARK",
  background: { path: A("bg_dark.png") },
  objects: [],
});

const SECTIONS = new Set();
function sec(t) { if (!SECTIONS.has(t)) { pres.addSection({ title: t }); SECTIONS.add(t); } return t; }
function content(section, kicker, title) {
  sec(section);
  const s = pres.addSlide({ masterName: "CONTENT", sectionTitle: section });
  s.addText(kicker.toUpperCase(), { placeholder: "kicker" });
  s.addText(title, { placeholder: "title" });
  return s;
}
function notes(s, key) {
  s.addNotes(`[${T[key].speaker}]\n\n${T[key].notes}`);
}
function card(s, x, y, w, h, title, body, opts = {}) {
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, rectRadius: 0.12, fill: { color: opts.fill || C.background2 }, line: { color: "E3E6EF", width: 0.75 }, objectName: "carte" });
  let ty = y + 0.14;
  if (opts.tag) {
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: x + 0.2, y: ty, w: Math.max(0.9, opts.tag.length * 0.085 + 0.3), h: 0.26, rectRadius: 0.13, fill: { color: "ECE8FD" }, line: { type: "none" } });
    s.addText(opts.tag, { x: x + 0.2, y: ty, w: Math.max(0.9, opts.tag.length * 0.085 + 0.3), h: 0.26, fontSize: 10, bold: true, color: C.accent1, align: "center", valign: "middle", margin: 0, isTextBox: true });
    ty += 0.36;
  }
  s.addText(title, { x: x + 0.2, y: ty, w: w - 0.4, h: 0.34, fontSize: opts.titleSize || 16, bold: true, color: C.text2, margin: 0, valign: "top", isTextBox: true });
  s.addText(body, { x: x + 0.2, y: ty + 0.38, w: w - 0.4, h: h - (ty - y) - 0.48, fontSize: opts.bodySize || 13, color: MUTED, margin: 0, valign: "top", isTextBox: true, paraSpaceAfter: 2 });
}
function bullets(s, items, x, y, w, h, size = 16) {
  const runs = [];
  items.forEach((it, i) => {
    const last = i === items.length - 1;
    const parts = Array.isArray(it) ? it : [{ text: it }];
    parts.forEach((p, j) => {
      const o = { fontSize: size, color: C.text1, bold: !!p.bold };
      if (p.bold) o.color = C.accent5;
      if (j === 0) { o.bullet = { indent: 18 }; o.paraSpaceAfter = 10; }
      if (j === parts.length - 1 && !last) o.breakLine = true;
      runs.push({ text: p.text, options: o });
    });
  });
  s.addText(runs, { x, y, w, h, valign: "top", margin: 0, isTextBox: true });
}


function codeBox(s, x, y, w, h, lines, size = 11) {
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, rectRadius: 0.1, fill: { color: C.accent5 }, line: { type: "none" }, objectName: "code" });
  const runs = lines.map((l, i) => ({ text: l, options: { color: /^\s*(#|\/\/)/.test(l) ? "8FA0C8" : "E6E9F5", breakLine: i < lines.length - 1 } }));
  s.addText(runs, { x: x + 0.2, y: y + 0.12, w: w - 0.35, h: h - 0.24, fontFace: "Courier New", fontSize: size, valign: "top", margin: 0, isTextBox: true });
}
function grid(s, head, rows, x, y, w, colW, opts = {}) {
  const align = opts.align || [];
  const hl = opts.hl ?? -1;
  const H = head.map((t, i) => ({ text: t, options: { bold: true, color: "FFFFFF", fill: { color: C.text2 }, align: align[i] || "left" } }));
  const R = rows.map((r, j) => r.map((t, i) => {
    const parts = Array.isArray(t) ? t : [{ text: t }];
    return { text: parts.map((q) => ({ text: q.text, options: { bold: !!q.bold || j === hl, fontFace: q.code ? "Courier New" : undefined } })),
      options: { align: align[i] || "left", fill: { color: j === hl ? "F1FBE0" : "FFFFFF" } } };
  }));
  s.addTable([H, ...R], { x, y, w, colW, fontSize: opts.size || 13, color: C.text1, border: { type: "solid", pt: 0.75, color: "E3E6EF" }, rowH: opts.rowH || 0.42, margin: 0.07, valign: "middle" });
}

// ================= 1. Couverture =================
{
  const s = pres.addSlide({ masterName: "DARK", sectionTitle: sec("Introduction") });
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 0.7, y: 0.55, w: 1.9, h: 0.95, rectRadius: 0.1, fill: { color: "FFFFFF" }, line: { type: "none" } });
  s.addImage(fit(IMG("logo_emsi.png"), 0.8, 0.62, 1.7, 0.81));
  s.addText([{ text: "ÉCOLE MAROCAINE DES SCIENCES DE L'INGÉNIEUR", options: { breakLine: true } }, { text: "FILIÈRE 5IAD · PROCESSUS DÉCISIONNEL EN BIG DATA" }],
    { x: 2.85, y: 0.7, w: 7, h: 0.65, fontSize: 11, color: "FFFFFF", charSpacing: 1, margin: 0, valign: "middle", isTextBox: true });
  s.addText("SOUTENANCE DE PROJET", { x: 0.7, y: 2.15, w: 8, h: 0.35, fontSize: 14, bold: true, color: C.accent3, charSpacing: 4, margin: 0, isTextBox: true });
  s.addText("CryptoPulse", { x: 0.7, y: 2.5, w: 9, h: 1.2, fontSize: 66, bold: true, color: "FFFFFF", margin: 0, isTextBox: true });
  s.addText("Plateforme décisionnelle Big Data de bout en bout pour les marchés crypto et l'or", { x: 0.7, y: 3.75, w: 7.6, h: 0.9, fontSize: 20, color: "FFFFFF", margin: 0, valign: "top", isTextBox: true });
  s.addImage({ path: A("logo.png"), x: 10.55, y: 2.2, w: 1.55, h: 1.55 });
  const meta = [["RÉALISÉ PAR", "Aya Sihadi\nYoussef Abdelmounim\nJihane Tahrane"], ["ENCADRÉ PAR", "Pr. Lamiaa Karim"], ["ANNÉE UNIVERSITAIRE", "2026 – 2027"]];
  meta.forEach(([h, v], i) => {
    s.addText(h, { x: 0.7 + i * 3.2, y: 5.55, w: 3, h: 0.3, fontSize: 11, bold: true, color: C.accent3, charSpacing: 2, margin: 0, isTextBox: true });
    s.addText(v, { x: 0.7 + i * 3.2, y: 5.88, w: 3, h: 1.0, fontSize: 15, color: "FFFFFF", margin: 0, valign: "top", isTextBox: true });
  });
  notes(s, "cover");
}

// ================= 2. Plan =================
{
  const s = content("Introduction", "Plan", "Plan de la présentation");
  const items = [
    ["Contexte et problématique", "marchés crypto et or, question métier"],
    ["Architecture", "vue d'ensemble, puis zoom sur chaque couche et composant"],
    ["Ingestion et traitement", "push / pull, EtLT, CDC, fiabilité ; Lambda, qualité, Gold"],
    ["Apprentissage automatique", "Spark ML, modèles, MLflow, métriques, ablation or"],
    ["Orchestration et restitution", "Airflow, Superset, Grafana, application web"],
    ["Gouvernance", "RGPD, sécurité, traçabilité"],
    ["Démarche, difficultés, conclusion", "phases validées, limites, perspectives"],
    ["Démonstration", "flux en direct, quarantaine, tableaux de bord"],
  ];
  items.forEach(([t, d], i) => {
    const col = i % 2, row = Math.floor(i / 2);
    const x = 0.6 + col * 6.2, y = 1.65 + row * 1.28;
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w: 0.72, h: 0.72, rectRadius: 0.14, fill: { color: C.accent5 }, line: { type: "none" }, objectName: `numero ${i + 1}` });
    s.addText(String(i + 1), { x, y, w: 0.72, h: 0.72, fontSize: 24, bold: true, color: C.accent3, align: "center", valign: "middle", margin: 0, isTextBox: true });
    s.addText(t, { x: x + 0.95, y: y + 0.02, w: 4.9, h: 0.38, fontSize: 18, bold: true, color: C.text2, margin: 0, isTextBox: true });
    s.addText(d, { x: x + 0.95, y: y + 0.4, w: 4.9, h: 0.32, fontSize: 13, color: MUTED, margin: 0, isTextBox: true });
  });
  notes(s, "plan");
}

// ================= 3. Problématique =================
{
  const s = content("1 · Contexte", "1 · Contexte", "Problématique");
  s.addText("Les crypto-actifs s'échangent 24 h/24 et subissent des chocs de volatilité brutaux, souvent amplifiés par des cascades de liquidations. L'or s'échange désormais sur les mêmes plateformes (jeton PAXG, perpétuel XAUUSDT).",
    { x: 0.6, y: 1.5, w: 11.6, h: 0.8, fontSize: 16, color: MUTED, margin: 0, valign: "top", isTextBox: true });
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 0.6, y: 2.5, w: 12.1, h: 1.15, rectRadius: 0.12, fill: { color: "F1FBE0" }, line: { type: "none" }, objectName: "question métier" });
  s.addText("« Quels actifs (crypto ou or) vont subir un choc de volatilité dans les 15 prochaines minutes, et quels clients y sont trop exposés ? »",
    { x: 0.9, y: 2.55, w: 11.5, h: 1.05, fontSize: 21, italic: true, color: C.text2, margin: 0, valign: "middle", isTextBox: true });
  const cards = [
    ["Temps réel", "Capter le marché", "Transactions, carnets, funding, liquidations et or, en continu, depuis 7 sources publiques."],
    ["Prédiction", "Anticiper le choc", "Un modèle qui estime, chaque minute, la probabilité d'un choc à 15 minutes."],
    ["Décision", "Protéger les clients", "Exposition et VaR par client, alertes et tableaux de bord pour agir."],
  ];
  cards.forEach(([tag, t, b], i) => card(s, 0.6 + i * 4.1, 4.05, 3.9, 2.3, t, b, { tag, bodySize: 14 }));
  notes(s, "probleme");
}

// ================= 4. Vue d'ensemble =================
{
  const s = content("2 · Architecture", "2 · Architecture", "Vue d'ensemble : cinq couches, quatre préoccupations transverses");
  s.addImage({ ...fit(A("architecture.png"), 0.6, 1.45, 12.1, 5.5), altText: "Architecture globale de CryptoPulse" });
  notes(s, "overview");
}

// ================= 5–9. Zooms par couche =================
const zooms = [
  ["z1", "Sources : des données de marché réelles", [
    ["Binance spot et futures", "WebSocket", "transactions, meilleur prix, mark price et funding, liquidations, or XAUUSDT et PAXG"],
    ["Coinbase · Kraken", "WebSocket", "transactions BTC, ETH, PAXG : comparer les prix entre plateformes"],
    ["mempool.space", "WebSocket", "blocs et frais du réseau bitcoin"],
    ["gold-api · alternative.me", "REST", "or et argent spot (30 s), indice Fear & Greed (1 h)"],
    ["PostgreSQL clients", "Faker", "50 000 clients, ~20 ordres/s au dernier prix réel Binance"],
    ["Archives historiques", "fichiers", "data.binance.vision et Dukascopy pour la couche batch"],
  ]],
  ["z2", "Ingestion : tout passe par Kafka", [
    ["ws-gateway", "Python 3.12", "une connexion par plateforme, reconnexion automatique, enveloppe JSON commune"],
    ["Apache NiFi", "2.13", "polling REST sans code, flux versionné en JSON dans Git"],
    ["Debezium", "3.7", "capture des changements PostgreSQL → topics cdc.public.*"],
    ["Apache Kafka", "4.4 KRaft", "13 topics, 3 partitions, 7 jours de rétention, clé = symbole"],
    ["Schema Registry", "8.1", "référentiel des schémas de l'enveloppe (déployé)"],
    ["download_history.py", "8 workers", "archives en parallèle, contrôle SHA-256, idempotent"],
  ]],
  ["z3", "Stockage et traitement : le lakehouse", [
    ["SeaweedFS", "4.48", "stockage objet compatible S3 (remplace MinIO, archivé)"],
    ["Delta Lake", "4.4.1", "tables ACID sur S3 : MERGE, time travel, écriture exactement une fois"],
    ["Hive Metastore", "4.2", "catalogue partagé entre Spark et Trino"],
    ["Spark Structured Streaming", "4.2.1", "couche speed : micro-lots de 5 à 30 s"],
    ["Spark batch", "4.2.1", "couche batch : mêmes transformations, archives de J-1"],
    ["Great Expectations", "1.25", "règles par table Silver, rejets en quarantaine"],
    ["serving-sink · PostgreSQL 17", "5 s", "derniers prix sur 24 h pour l'affichage en direct"],
  ]],
  ["z4", "Analyse : SQL, cube et modèle", [
    ["Cube Spark SQL", "GROUPING_ID", "CUBE(classe, symbole, plateforme, session) : 16 niveaux d'agrégation"],
    ["Trino", "484", "SQL fédéré sur Gold ; vues v_btc_vs_gold, v_top_risky_clients, v_model_performance"],
    ["Spark ML", "4.2.1", "Imputer → StringIndexer → VectorAssembler → StandardScaler → GBT ; aussi LR, RF, KMeans"],
    ["MLflow", "3.18", "suivi des expériences, registre par alias @champion, prédictions reliées à leur run"],
  ]],
  ["z5", "Restitution : trois publics, trois outils", [
    ["Apache Superset", "6.1", "BI métier sur Trino : 4 tableaux de bord importés automatiquement"],
    ["Grafana", "13.3", "temps réel : prix toutes les 5 s, prédictions, 7 alertes, provisionné en code"],
    ["Application web", "FastAPI", "marchés en direct, risque de choc, or et bitcoin, clients, accès aux outils"],
  ]],
];
zooms.forEach(([key, title, comps], idx) => {
  const s = content("2 · Architecture", `2 · Architecture — zoom ${idx + 1}/6`, title);
  const z = fit(A(`${key}.png`), 0.6, 1.5, 4.2, 5.35, "left");
  s.addShape(pres.shapes.RECTANGLE, { x: z.x - 0.03, y: z.y - 0.03, w: z.w + 0.06, h: z.h + 0.06, fill: { color: "FFFFFF" }, line: { color: "E3E6EF", width: 0.75 } });
  s.addImage({ ...z, altText: `Zoom : ${title}` });
  const mx = z.x + z.w + 0.25, mw = 2.0, mh = mw * 524 / 760;
  s.addImage({ path: A(`${key}_mini.png`), x: mx, y: 6.85 - mh, w: mw, h: mh, altText: "Position dans l'architecture" });
  s.addText("position dans l'architecture", { x: mx, y: 6.85 - mh - 0.28, w: mw, h: 0.24, fontSize: 10, color: SOFT, margin: 0, isTextBox: true });
  const cx = 7.35, cw = 5.4, top = 1.5, avail = 5.35, gap = 0.1;
  const ch = Math.min(1.15, (avail - gap * (comps.length - 1)) / comps.length);
  comps.forEach(([n, v, r], i) => {
    const y = top + i * (ch + gap);
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: cx, y, w: cw, h: ch, rectRadius: 0.08, fill: { color: C.background2 }, line: { color: "E3E6EF", width: 0.75 }, objectName: `composant ${n}` });
    s.addText([{ text: n, options: { bold: true, color: C.text2, fontSize: 14 } }, { text: `   ${v}`, options: { bold: true, color: C.accent1, fontSize: 11 } }],
      { x: cx + 0.18, y: y + 0.07, w: cw - 0.36, h: 0.3, margin: 0, valign: "top", isTextBox: true });
    s.addText(r, { x: cx + 0.18, y: y + 0.36, w: cw - 0.36, h: ch - 0.42, fontSize: comps.length > 4 ? 11.5 : 13, color: MUTED, margin: 0, valign: "top", isTextBox: true });
  });
  notes(s, key);
});

// ================= 10. Zoom 6 : transverses =================
{
  const s = content("2 · Architecture", "2 · Architecture — zoom 6/6", "Les préoccupations transverses");
  const z = fit(A("z6.png"), 0.6, 1.5, 9.8, 2.4, "left");
  s.addShape(pres.shapes.RECTANGLE, { x: z.x - 0.03, y: z.y - 0.03, w: z.w + 0.06, h: z.h + 0.06, fill: { color: "FFFFFF" }, line: { color: "E3E6EF", width: 0.75 } });
  s.addImage({ ...z, altText: "Zoom : préoccupations transverses" });
  const mw = 2.0, mh = mw * 524 / 760, mx = 10.7;
  s.addText("position dans l'architecture", { x: mx, y: 1.5, w: mw, h: 0.24, fontSize: 10, color: SOFT, margin: 0, isTextBox: true });
  s.addImage({ path: A("z6_mini.png"), x: mx, y: 1.8, w: mw, h: mh, altText: "Position dans l'architecture" });
  const comps = [
    ["Orchestration — Airflow 3.4", "DAG quotidien de bout en bout (02:15 UTC), supervision des flux toutes les 10 min, rechargement de l'historique."],
    ["Gouvernance et sécurité — OpenLineage 1.55", "Lignage Spark et Airflow, pseudonyme HMAC, chiffrement AES-GCM par client ; catalogue OpenMetadata, règles d'accès Trino et identités S3 par couche."],
    ["Observabilité — Prometheus 3.15", "Métriques ws-gateway, serving-sink, retard Kafka, jobs Spark et Airflow ; alertes dans Grafana."],
    ["Infrastructure — Docker Compose", "32 services aux versions épinglées, profils core, bi, ml, orchestration, streaming ; secrets dans .env, hors Git."],
  ];
  comps.forEach(([t, b], i) => card(s, 0.6 + (i % 2) * 6.15, 4.25 + Math.floor(i / 2) * 1.35, 5.95, 1.22, t, b, { titleSize: 15, bodySize: 12.5 }));
  notes(s, "z6");
}

// ================= 10bis. Ingestion (chapitre 2) =================
{
  const s = content("3 · Ingestion et traitement", "3 · Ingestion", "Ingestion : push, pull et EtLT");
  grid(s, ["Mode", "Flux CryptoPulse", "Pourquoi ce mode"], [
    [[{ text: "Push", bold: true }, { text: " — événements" }], "WebSocket Binance, Coinbase, Kraken, mempool.space → ws-gateway", "le temps réel n'existe qu'en push"],
    [[{ text: "Push", bold: true }, { text: " — journal" }], "Debezium suit le WAL de PostgreSQL (clients, ordres, positions)", "les changements sans requête de polling"],
    [[{ text: "Pull", bold: true }, { text: " — polling" }], "NiFi InvokeHTTP : or spot 30 s, open interest 10 s, Fear & Greed 1 h", "ces sources n'existent qu'en REST"],
    [[{ text: "Pull", bold: true }, { text: " — batch" }], "archives Binance Vision et Dukascopy de J-1, SHA-256, manifeste", "publiées une fois par jour"],
    [[{ text: "Pull", bold: true }, { text: " — secours" }], "rest_fallback toutes les 1 à 2 s si le WebSocket Binance spot tombe", "dégrader la latence plutôt que perdre le flux"],
  ], 0.6, 1.5, 12.1, [2.3, 6.0, 3.8], { size: 12 });
  card(s, 0.6, 4.35, 3.9, 2.4, "Enveloppe et chiffrement", "Enveloppe JSON commune (event_id, source, event_ts, payload) ; PII clients chiffrées AES-GCM avant Bronze.", { tag: "t — avant le chargement" });
  card(s, 4.7, 4.35, 3.9, 2.4, "Bronze brut", "Ajout seul, sans filtrage, avec topic, partition et offset Kafka : tout peut être rejoué.", { tag: "L — chargement" });
  card(s, 8.8, 4.35, 3.9, 2.4, "Spark", "Typage, dédoublonnage et qualité (Silver), puis agrégats, indicateurs, crypto × or et VaR (Gold).", { tag: "T — après le chargement" });
  notes(s, "ing1");
}

{
  const s = content("3 · Ingestion et traitement", "3 · Ingestion", "CDC Debezium : snapshot initial, puis le journal");
  codeBox(s, 0.6, 1.55, 6.1, 3.75, [
    "// connect/debezium-clients.json (extrait)",
    "{",
    '  "connector.class": "...PostgresConnector",',
    '  "plugin.name": "pgoutput",',
    '  "topic.prefix": "cdc",',
    '  "table.include.list":',
    '    "public.clients,public.orders,public.positions",',
    '  "slot.name": "cryptopulse_cdc",',
    '  "snapshot.mode": "initial",',
    '  "tombstones.on.delete": "true",',
    '  "database.password": "${env:POSTGRES_PASSWORD}"',
    "}",
  ], 11);
  bullets(s, [
    [{ text: "Pourquoi le journal : ", bold: true }, { text: "il voit les DELETE (positions fermées), avec quelques secondes de latence et une charge très faible." }],
    [{ text: "Deux phases : ", bold: true }, { text: "snapshot des 50 000 clients (op = r), puis c / u / d au fil du WAL ; position LSN dans les offsets de Kafka Connect." }],
    [{ text: "Écartés : ", bold: true }, { text: "incrémental par colonne (ne voit pas les suppressions), triggers (alourdissent 20 ordres/s)." }],
    [{ text: "Usage : ", bold: true }, { text: "cdc.public.* → silver.clients / orders / positions → gold.client_risk (VaR)." }],
    "Aucun secret dans le JSON versionné : ${env:…} lu dans .env.",
  ], 7.1, 1.6, 5.6, 5.2, 15);
  notes(s, "ing2");
}

{
  const s = content("3 · Ingestion et traitement", "3 · Ingestion", "Fiabilité : au moins une fois + récepteur idempotent");
  grid(s, ["Étape", "Réglage", "Garantie"], [
    ["ws-gateway → Kafka", "acks=all, enable.idempotence, reconnexion 1 → 30 s, ping/pong", "pas de doublon ni de perte côté producteur"],
    ["Debezium → Kafka", "position LSN dans les offsets de Kafka Connect", "au moins une fois après un redémarrage"],
    ["Kafka → Bronze", "checkpoint sur S3, commit Delta, maxOffsetsPerTrigger = 50 000", "lot rejoué à l'identique, mémoire bornée"],
    ["Bronze → Silver", "dropDuplicates + MERGE sur event_id, watermark 10 min sur event_ts", [{ text: "effet exactement une fois", bold: true }]],
    ["Données invalides", "Great Expectations → silver.quarantine (rôle de DLQ)", "rien n'est perdu, rien n'entre en silence"],
  ], 0.6, 1.5, 12.1, [2.2, 6.1, 3.8], { size: 12 });
  codeBox(s, 0.6, 4.6, 5.9, 1.3, ["# ingestion/kafka_sink.py", 'Producer({"acks": "all",', '          "enable.idempotence": True,', '          "linger.ms": 20})'], 11);
  codeBox(s, 6.8, 4.6, 5.9, 1.3, ["# cryptopulse/delta_io.py — MERGE insert-only", 'DeltaTable.forName(spark, name).alias("t")', '  .merge(good.alias("s"), "t.event_id = s.event_id")', "  .whenNotMatchedInsertAll().execute()"], 11);
  s.addText("Au moins une fois + récepteur idempotent = effet exactement une fois : pas de transactions Kafka, car la cible finale est Delta et c'est le MERGE qui rend l'écriture idempotente.",
    { x: 0.6, y: 6.05, w: 12.1, h: 0.85, fontSize: 15, italic: true, color: C.text2, margin: 0, valign: "top", isTextBox: true });
  notes(s, "ing3");
}

// ================= 11. Lambda =================
{
  const s = content("3 · Ingestion et traitement", "3 · Traitement", "Architecture Lambda et médaillon Delta");
  s.addImage({ ...fit(A("lambda.png"), 0.6, 1.6, 6.6, 4.9), altText: "Architecture Lambda" });
  bullets(s, [
    [{ text: "Speed : ", bold: true }, { text: "Spark 4.2 Structured Streaming, micro-lots de 5 à 30 s." }],
    [{ text: "Batch : ", bold: true }, { text: "chaque nuit, les archives officielles de J-1 sont rejouées." }],
    [{ text: "Réconciliation : ", bold: true }, { text: "comparaison minute par minute, puis le batch remplace le speed." }],
    [{ text: "Une seule logique : ", bold: true }, { text: "cryptopulse/transforms/, appelée par les deux chemins (testé)." }],
    [{ text: "Médaillon : ", bold: true }, { text: "Bronze brut et sans perte → Silver typé et contrôlé → Gold métier." }],
  ], 7.6, 1.7, 5.1, 5.1, 16);
  notes(s, "lambda");
}

// ================= 12. Qualité =================
{
  const s = content("3 · Ingestion et traitement", "3 · Qualité", "Great Expectations à l'entrée de Silver");
  s.addText("Une suite de règles par table Silver ; les lignes en échec partent en quarantaine avec leurs règles, rien n'est perdu.",
    { x: 0.6, y: 1.45, w: 12, h: 0.45, fontSize: 16, color: MUTED, margin: 0, isTextBox: true });
  card(s, 0.6, 2.1, 3.9, 2.3, "Plausibilité", "Prix et quantités > 0, horodatage ≤ maintenant + 5 s, symbole et plateforme autorisés, saut de prix < 20 %, event_id unique.", { tag: "Transactions" });
  card(s, 4.7, 2.1, 3.9, 2.3, "Bornes", "XAU entre 500 et 20 000 USD, XAG entre 5 et 500 USD, écart à la valeur précédente < 5 %.", { tag: "Or spot" });
  card(s, 8.8, 2.1, 3.9, 2.3, "Vie privée", "Pseudonyme hexadécimal de 64 caractères, aucune colonne nom, e-mail, téléphone ou date de naissance.", { tag: "Clients" });
  bullets(s, [
    "silver.quarantine : ligne brute, règles en échec, version de la suite ; ops.dq_results : résultat par règle et par lot.",
    "Démonstration : make inject-bad-event → la transaction au prix −1 arrive en quarantaine.",
    "Le DAG échoue si plus de 5 % d'un lot batch part en quarantaine.",
  ], 0.6, 4.75, 12.1, 2.0, 16);
  notes(s, "qualite");
}

// ================= 13. Gold =================
{
  const s = content("3 · Ingestion et traitement", "3 · Gold", "Tables métier, cube et vues Trino");
  bullets(s, [
    [{ text: "OHLCV 1 min et indicateurs : ", bold: true }, { text: "RSI, MACD, Bollinger, ATR, volatilités réalisées." }],
    [{ text: "Crypto × or : ", bold: true }, { text: "ratio et corrélation BTC/or, primes PAXG et XAUUSDT, primes entre plateformes." }],
    [{ text: "Liquidations : ", bold: true }, { text: "montants par minute, z-score, détection de cascade." }],
    [{ text: "Risque clients : ", bold: true }, { text: "VaR 95 % à 1 jour par simulation historique, top 20." }],
    [{ text: "Cube : ", bold: true }, { text: "GROUP BY CUBE(classe, symbole, plateforme, session) + GROUPING_ID, 16 niveaux." }],
  ], 0.6, 1.55, 6.6, 5.2, 16);
  card(s, 7.6, 1.6, 5.1, 1.9, "Réconciliation du 18/12", "393 / 393 / 339 minutes comparées pour BTC, ETH et PAXG ; erreur moyenne sur la clôture : 0,81 / 0,031 / 0,011 USD.", { bodySize: 14 });
  card(s, 7.6, 3.75, 5.1, 1.9, "Vues Trino", "v_btc_vs_gold, v_top_risky_clients, v_model_performance, v_reconciliation… lues par Superset.", { bodySize: 14 });
  notes(s, "gold");
}

// ================= 13bis. Spark ML =================
{
  const s = content("4 · Apprentissage automatique", "4 · Apprentissage automatique", "Spark ML : transformers et estimators");
  card(s, 0.6, 1.5, 3.9, 1.75, "transform(df) → df", "Ajoute des colonnes, sans apprendre : VectorAssembler, un modèle déjà entraîné.", { tag: "Transformer" });
  card(s, 4.7, 1.5, 3.9, 1.75, "fit(df) → Model", "Apprend et rend un Model, lui-même transformer : Imputer, StandardScaler, GBTClassifier.", { tag: "Estimator" });
  card(s, 8.8, 1.5, 3.9, 1.75, "une chaîne d'étapes", "Un fit() sur l'entraînement donne un PipelineModel, réutilisé par le scoring en streaming.", { tag: "Pipeline" });
  grid(s, ["Étape (ml/train.py)", "Type", "Rôle"], [
    [[{ text: "Imputer", code: true }], "Estimator", "médiane des valeurs manquantes"],
    [[{ text: "StringIndexer", code: true }], "Estimator", "symbol, asset_class → index"],
    [[{ text: "VectorAssembler", code: true }], "Transformer", "25 variables → un vecteur"],
    [[{ text: "StandardScaler", code: true }], "Estimator", "centre et réduit"],
    ["LR, RF, GBT", "Estimator → Model", "probabilité de choc"],
  ], 0.6, 3.5, 5.9, [2.0, 1.7, 2.2], { rowH: 0.5, size: 12 });
  codeBox(s, 6.8, 3.5, 5.9, 3.3, [
    "# ml/train.py",
    "def preprocessing(features):",
    '    imputed = [f"{c}_imp" for c in features]',
    "    return Pipeline(stages=[",
    "      Imputer(inputCols=features, outputCols=imputed,",
    '              strategy="median"),',
    '      StringIndexer(inputCols=CATEGORICAL, ...),',
    "      VectorAssembler(inputCols=imputed + idx,",
    '                      outputCol="raw_features"),',
    '      StandardScaler(inputCol="raw_features",',
    '                     outputCol="features")])',
    "",
    "# ajusté sur l'entraînement SEUL : aucune fuite",
    "prep = preprocessing(usable).fit(train_df)",
  ], 10);
  notes(s, "sparkml");
}

{
  const s = content("4 · Apprentissage automatique", "4 · Apprentissage automatique", "Modèles, protocole et suivi MLflow");
  codeBox(s, 0.6, 1.5, 6.5, 2.55, [
    "# ml/train.py — classifiers()",
    'common = {"featuresCol": "features", "labelCol": "label",',
    '          "weightCol": "weight"}   # déséquilibre',
    "LogisticRegression(maxIter=100, regParam=0.01, **common)",
    "RandomForestClassifier(numTrees=100, maxDepth=8, **common)",
    "for d, it, st in product([4, 6], [50, 100], [0.05, 0.1]):",
    "    GBTClassifier(maxDepth=d, maxIter=it, stepSize=st, **common)",
    "",
    "with mlflow.start_run(run_name=name, nested=True):",
    "    mlflow.log_params(...); mlflow.log_metrics(...)",
  ], 10);
  grid(s, ["Modèle", "Rôle"], [
    ["Règle de référence", "score = rv_15 / p95 sur 7 jours"],
    ["Régression logistique", "linéaire, rapide, interprétable"],
    ["Forêt aléatoire", "100 arbres, profondeur 8"],
    ["GBT (champion)", "grille de 8 combinaisons"],
    ["KMeans (secondaire)", "k ∈ [4, 10] par silhouette → anomalies"],
  ], 0.6, 4.25, 6.5, [2.4, 4.1], { rowH: 0.42 });
  bullets(s, [
    [{ text: "Découpage chronologique ", bold: true }, { text: "70 / 15 / 15 avec un trou de 15 min : le test est toujours dans le futur." }],
    [{ text: "Déséquilibre : ", bold: true }, { text: "environ 3 % de chocs, compensés par weightCol." }],
    [{ text: "Sélection : ", bold: true }, { text: "meilleur GBT sur la validation ; seuil d'alerte = meilleur F1 sur la validation." }],
    [{ text: "MLflow : ", bold: true }, { text: "paramètres, métriques, courbes PR / ROC, variables, version Delta des features, commit Git." }],
    [{ text: "Registre : ", bold: true }, { text: "vol_shock_classifier ; alias champion seulement si AUC-PR > règle ET > champion actuel ; le scoring charge @champion." }],
  ], 7.5, 1.55, 5.2, 5.3, 14);
  notes(s, "modeles");
}

// ================= 14. ML — résultats =================
{
  const s = content("4 · Apprentissage automatique", "4 · Apprentissage automatique", "Résultats sur le jeu de test");
  s.addText("Choc = volatilité des 15 prochaines minutes > 95e centile des 7 jours précédents ; 25 647 minutes de test, dont 814 chocs (3,2 %).",
    { x: 0.6, y: 1.42, w: 12.1, h: 0.4, fontSize: 14, color: MUTED, margin: 0, isTextBox: true });
  grid(s, ["Modèle", "AUC-PR", "AUC-ROC", "F1", "Précision", "Rappel", "Alerte ≥ 5 min"], [
    ["Règle de référence", "0,189", "0,845", "0,285", "0,235", "0,361", "52 %"],
    ["Régression logistique", "0,174", "0,834", "0,282", "0,271", "0,295", "57 %"],
    ["Forêt aléatoire", "0,248", "0,848", "0,279", "0,216", "0,396", "63 %"],
    ["GBT retenu — champion", "0,193", "0,828", "0,246", "0,228", "0,267", "45 %"],
    ["GBT sans les variables or (ablation)", "0,204", "0,848", "0,247", "0,256", "0,238", "46 %"],
  ], 0.6, 1.95, 12.1, [4.0, 1.3, 1.3, 1.2, 1.4, 1.3, 1.6], { hl: 3, rowH: 0.44, align: ["left", "right", "right", "right", "right", "right", "right"] });
  card(s, 0.6, 4.85, 3.9, 2.0, "Pourquoi l'AUC-PR", "Avec 3 % de chocs, l'AUC-ROC flatte tout modèle ; l'AUC-PR mesure la qualité des alertes (hasard ≈ 0,03).", { tag: "Métriques" });
  card(s, 4.7, 4.85, 3.9, 2.0, "Matrice de confusion", "217 chocs détectés, 597 manqués ; 736 fausses alertes pour 24 097 minutes calmes bien classées.", { tag: "Champion" });
  card(s, 8.8, 4.85, 3.9, 2.0, "Constat honnête", "À peine au-dessus de la règle : la volatilité passée prédit le mieux. Ablation or : −0,011. KMeans : k = 6.", { tag: "Lecture" });
  notes(s, "ml");
}

// ================= 15. Airflow =================
{
  const s = content("5 · Orchestration et restitution", "5 · Orchestration", "Airflow 3 : la chaîne quotidienne");
  s.addImage({ ...fit(A("airflow.png"), 0.6, 1.45, 12.1, 3.0), altText: "DAG Airflow" });
  bullets(s, [
    "cryptopulse_end_to_end à 02:15 UTC : sources → Bronze → Silver → Gold réconcilié → cube → ML (le dimanche) → contrôles ; succès sur le 20/12.",
    "streaming_supervisor toutes les 10 min ; backfill_history à la demande ; 3 essais, alerte de délai de 2 h.",
    "Lignage OpenLineage émis par Spark et Airflow ; chaque job tracé dans ops.pipeline_runs.",
  ], 0.6, 4.75, 12.1, 2.1, 16);
  notes(s, "airflow");
}

// ================= 16. Superset =================
{
  const s = content("5 · Orchestration et restitution", "5 · Restitution métier", "Superset : 4 tableaux de bord sur Trino");
  s.addImage({ ...fit(IMG("superset_marches.png"), 0.6, 1.5, 5.9, 4.85), altText: "Tableau de bord Marchés crypto et or" });
  s.addImage({ ...fit(IMG("superset_risque.png"), 6.8, 1.5, 5.9, 4.85), altText: "Tableau de bord Risque clients" });
  s.addText("Marchés crypto et or · Or numérique ? · Risque clients · Qualité du modèle — importés automatiquement au démarrage.",
    { x: 0.6, y: 6.5, w: 12.1, h: 0.35, fontSize: 13, color: MUTED, margin: 0, isTextBox: true });
  notes(s, "superset");
}

// ================= 17. Grafana + application =================
{
  const s = content("5 · Orchestration et restitution", "5 · Temps réel", "Grafana et l'application web");
  s.addImage({ ...fit(IMG("grafana_marches.png"), 0.6, 1.5, 5.9, 4.75), altText: "Tableau de bord Grafana" });
  s.addImage({ ...fit(IMG("web_clair_direct.png"), 6.8, 1.5, 5.9, 4.75), altText: "Application web CryptoPulse" });
  s.addText("Grafana : prix toutes les 5 s, prédictions, 7 alertes. Application : marchés en direct, risque, or, clients, accès aux outils.",
    { x: 0.6, y: 6.4, w: 12.1, h: 0.45, fontSize: 13, color: MUTED, margin: 0, isTextBox: true });
  notes(s, "grafana");
}

// ================= 18. Gouvernance =================
{
  const s = content("6 · Gouvernance", "6 · Gouvernance", "RGPD, sécurité et traçabilité");
  s.addImage({ ...fit(A("rgpd.png"), 0.6, 1.7, 6.4, 4.4), altText: "Protection des données clients" });
  bullets(s, [
    [{ text: "En place : ", bold: true }, { text: "PII chiffrées AES-GCM par client dès Bronze, pseudonyme HMAC-SHA256, tranche d'âge, aucune PII en Silver ou Gold." }],
    [{ text: "Traçabilité : ", bold: true }, { text: "colonnes techniques ligne à ligne, lignage OpenLineage, chaque prédiction reliée à son run MLflow." }],
    [{ text: "Gouvernance : ", bold: true }, { text: "catalogue et glossaire OpenMetadata, effacement par destruction de clé, registre des traitements et AIPD, règles d'accès Trino, identités S3 par couche." }],
  ], 7.4, 1.7, 5.3, 5.1, 16);
  notes(s, "gouvernance");
}

// ================= 19. Démarche =================
{
  const s = content("7 · Démarche et conclusion", "7 · Méthode", "Démarche par phases, validées une à une");
  s.addImage({ ...fit(A("phases.png"), 0.6, 1.5, 12.1, 2.3), altText: "Les dix phases du projet" });
  const k = [["32", "services Docker Compose, versions épinglées"], ["119", "tests unitaires réussis + tests d'intégration"], ["55", "décisions tracées dans OPEN_QUESTIONS.md"], ["20", "exigences suivies dans TRACEABILITY.md"]];
  k.forEach(([v, l], i) => {
    const x = 0.6 + i * 3.08;
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y: 4.3, w: 2.85, h: 1.9, rectRadius: 0.12, fill: { color: C.accent5 }, line: { type: "none" }, objectName: `chiffre ${v}` });
    s.addText(v, { x: x + 0.25, y: 4.45, w: 2.4, h: 0.85, fontSize: 40, bold: true, color: C.accent3, margin: 0, isTextBox: true });
    s.addText(l, { x: x + 0.25, y: 5.3, w: 2.4, h: 0.8, fontSize: 13, color: "FFFFFF", margin: 0, valign: "top", isTextBox: true });
  });
  notes(s, "demarche");
}

// ================= 20. Difficultés =================
{
  const s = content("7 · Démarche et conclusion", "7 · Retour d'expérience", "Difficultés et limites");
  const c = [
    ["Un cluster sur un portable", "16 Go de RAM, 4 cœurs, données Docker sur disque USB : démarrage long, saturation mémoire. Réponses : une JVM par flux, micro-lots réglables, mode rattrapage, démarrage par vagues."],
    ["Erreur révélée par les tableaux", "Une liquidation de 17,9 M$ invraisemblable : un contrat BTCUSD_PERP vaut 100 USD. Corrigé à un seul endroit, partagé par tous les chemins."],
    ["Coupures de courant", "PostgreSQL bloqué 35 min au redémarrage → 42 s après réglage. Aucune donnée perdue grâce aux journaux Delta, checkpoints Spark et offsets Kafka."],
    ["Limites", "Prédictions en retard de 12 à 21 min sur cette machine ; modèle proche de la règle simple ; historique court."],
  ];
  c.forEach(([t, b], i) => card(s, 0.6 + (i % 2) * 6.15, 1.6 + Math.floor(i / 2) * 2.55, 5.95, 2.3, t, b, { bodySize: 16, titleSize: 18 }));
  notes(s, "difficultes");
}

// ================= 21. Conclusion =================
{
  const s = pres.addSlide({ masterName: "DARK", sectionTitle: sec("7 · Démarche et conclusion") });
  s.addText("CONCLUSION", { x: 0.8, y: 0.8, w: 8, h: 0.35, fontSize: 14, bold: true, color: C.accent3, charSpacing: 4, margin: 0, isTextBox: true });
  s.addText("Bilan et perspectives", { x: 0.8, y: 1.15, w: 11, h: 1.0, fontSize: 44, bold: true, color: "FFFFFF", margin: 0, isTextBox: true });
  const items = [
    "Une chaîne décisionnelle complète et reproductible : ingestion temps réel, lakehouse, Lambda, qualité, ML, orchestration, restitution.",
    "Des choix justifiés et tracés, une logique métier unique pour le flux et le batch.",
    "Suite : gouvernance OpenMetadata et RGPD, démonstration make demo, plus d'historique pour le modèle, déploiement sur une machine plus puissante.",
  ];
  s.addText(items.map((t, i) => ({ text: t, options: { bullet: { indent: 18 }, paraSpaceAfter: 12, breakLine: i < items.length - 1 } })),
    { x: 0.8, y: 2.5, w: 9.6, h: 2.9, fontSize: 19, color: "FFFFFF", margin: 0, valign: "top", isTextBox: true });
  [["DÉMONSTRATION", "Grafana · Superset · application web · quarantaine"], ["MERCI", "Questions ?"]].forEach(([h, v], i) => {
    s.addText(h, { x: 0.8 + i * 5.5, y: 5.9, w: 5, h: 0.3, fontSize: 11, bold: true, color: C.accent3, charSpacing: 2, margin: 0, isTextBox: true });
    s.addText(v, { x: 0.8 + i * 5.5, y: 6.22, w: 5, h: 0.45, fontSize: 17, color: "FFFFFF", margin: 0, isTextBox: true });
  });
  notes(s, "conclusion");
}

// ================= 22. Vidéo de démonstration, plein écran =================
{
  const s = pres.addSlide({ masterName: "DARK", sectionTitle: sec("7 · Démarche et conclusion") });
  // vidéo intégrée au fichier : lecture d'un clic, sans connexion
  s.addMedia({ type: "video", path: path.join(OUTDIR, "CryptoPulse_demo.mp4"), x: 0, y: 0, w: 13.333, h: 7.5,
    cover: "data:image/png;base64," + fs.readFileSync(A("video_demo.png")).toString("base64"), objectName: "Vidéo de démonstration" });
  notes(s, "video");
}

// ---------- écriture + thème + script oral ----------
(async () => {
  const out = path.join(OUTDIR, "soutenance_cryptopulse.pptx");
  await pres.writeFile({ fileName: out });
  await applyTheme(out, THEME);
  const order = ["cover", "plan", "probleme", "overview", "z1", "z2", "z3", "z4", "z5", "z6", "ing1", "ing2", "ing3", "lambda", "qualite", "gold", "sparkml", "modeles", "ml", "airflow", "superset", "grafana", "gouvernance", "demarche", "difficultes", "conclusion", "video"];
  const titles = ["Couverture", "Plan de la présentation", "Problématique", "Vue d'ensemble de l'architecture", "Zoom 1/6 — Sources", "Zoom 2/6 — Ingestion", "Zoom 3/6 — Stockage et traitement", "Zoom 4/6 — Analyse", "Zoom 5/6 — Restitution", "Zoom 6/6 — Préoccupations transverses", "Ingestion : push, pull et EtLT", "CDC Debezium", "Fiabilité de l'ingestion", "Architecture Lambda et médaillon", "Qualité : Great Expectations", "Gold, cube et vues Trino", "Spark ML : transformers et estimators", "Modèles, protocole et MLflow", "Résultats du modèle", "Orchestration Airflow", "Superset", "Grafana et application web", "Gouvernance", "Démarche", "Difficultés et limites", "Conclusion", "Vidéo de démonstration"];
  const words = order.reduce((n, k) => n + T[k].notes.split(/\s+/).length, 0);
  let md = `# CryptoPulse — script de la soutenance\n\n` +
    `Texte à dire pour chacune des ${order.length} diapositives de \`soutenance_cryptopulse.pptx\` (le même texte est dans les notes de l'orateur de chaque diapositive). ` +
    `Environ ${words} mots, soit ${Math.round(words / 130)} minutes à un rythme posé, hors démonstration et questions. ` +
    `La répartition entre les membres est une suggestion à ajuster.\n\n`;
  order.forEach((k, i) => { md += `## ${i + 1}. ${titles[i]} — ${T[k].speaker}\n\n${T[k].notes}\n\n`; });
  fs.writeFileSync(path.join(OUTDIR, "script_oral.md"), md, "utf-8");
  console.log(`${out} écrit ; script_oral.md : ${words} mots`);
})();
