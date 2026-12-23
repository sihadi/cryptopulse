"""Construit docs/rapport/rapport_cryptopulse.pdf à partir des parties HTML de docs/rapport/parts/.

Numérote les chapitres, sections, figures et tableaux, génère la table des matières et les listes de
figures et de tableaux, puis imprime le document avec Chromium (Playwright, canal msedge par défaut).
Les numéros de page sont relevés dans un premier PDF (marqueurs invisibles lus par PyMuPDF), puis
reportés dans le sommaire ; on recommence tant qu'ils changent.

Usage : python docs/rapport/build_rapport.py [--channel chrome] [--court]

--court construit la version synthétique (parties de docs/rapport/parts_court/,
sortie rapport_cryptopulse_court.pdf).
"""

from __future__ import annotations

import argparse
import html
import io
import re
import time
from pathlib import Path

import fitz  # PyMuPDF : relevé rapide des numéros de page
from playwright.sync_api import sync_playwright
from pypdf import PdfReader, PdfWriter

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "rapport_cryptopulse.pdf"
TMP = ROOT / "_rapport.html"

FOOTER = ('<div style="font-family:\'Times New Roman\',serif;font-size:10pt;color:#000;width:100%;'
          'text-align:center;"><span class="pageNumber"></span></div>')


def number(body: str) -> tuple[str, list, list, list]:
    """Numérote titres, figures et tableaux ; renvoie le corps et les entrées des sommaires."""
    toc, figs, tabs = [], [], []
    state = {"ch": 0, "sec": 0, "sub": 0, "fig": 0, "tab": 0, "k": 0}

    def mark() -> str:
        state["k"] += 1
        return f"MK{state['k']:03d}"

    def heading(m: re.Match) -> str:
        level, attrs, text = m.group(1), m.group(2) or "", m.group(3)
        nonum = "nonum" in attrs
        if nonum and level != "1":
            num = ""
        elif level == "1":
            if not nonum:
                state["ch"] += 1
                state["sec"] = state["sub"] = 0
            num = "" if nonum else f"{state['ch']}"
        elif level == "2":
            state["sec"] += 1
            state["sub"] = 0
            num = f"{state['ch']}.{state['sec']}"
        else:
            state["sub"] += 1
            num = f"{state['ch']}.{state['sec']}.{state['sub']}"
        k = mark()
        if level in "12" or (level == "3" and "toc" in attrs):
            toc.append((int(level), num, text, k))
        label = ""
        if num:
            label = (f'<span class="chnum">Chapitre {num}</span>' if level == "1"
                     else f'<span class="num">{num}</span> ')
        return f'<h{level}{attrs} id="{k}">{label}{text}<span class="mk">@{k}@</span></h{level}>'

    body = re.sub(r"<h([123])((?:\s[^>]*)?)>(.*?)</h\1>", heading, body, flags=re.S)

    def caption(m: re.Match) -> str:
        kind, text = m.group(1), m.group(2)
        k = mark()
        if kind == "fig":
            state["fig"] += 1
            figs.append((state["fig"], text, k))
            lab = f"Figure {state['fig']}"
        else:
            state["tab"] += 1
            tabs.append((state["tab"], text, k))
            lab = f"Tableau {state['tab']}"
        cls = "cap above" if kind == "tab" else "cap"
        return f'<div class="{cls}" id="{k}">{lab} – {text}<span class="mk">@{k}@</span></div>'

    # légende des tableaux au-dessus du tableau, comme en LaTeX
    body = re.sub(r'(<table>.*?</table>)\s*(<div class="cap tab">.*?</div>)', r"\2\n\1", body, flags=re.S)
    body = re.sub(r'<div class="cap (fig|tab)">(.*?)</div>', caption, body, flags=re.S)
    return body, toc, figs, tabs


def strip_tags(s: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", s))


def lists(toc, figs, tabs, pages: dict) -> dict:
    def pg(k):
        return pages.get(k, "")

    rows = []
    for level, num, text, k in toc:
        rows.append(
            f'<a class="t{level}" href="#{k}"><span class="tn">{num}</span>'
            f'<span class="tt">{strip_tags(text)}</span><span class="dots"></span>'
            f'<span class="tp">{pg(k)}</span></a>'
        )

    def simple(items, prefix):
        return "".join(
            f'<a class="t2" href="#{k}"><span class="tn">{prefix} {n}</span><span class="tt">{strip_tags(t)}</span>'
            f'<span class="dots"></span><span class="tp">{pg(k)}</span></a>'
            for n, t, k in items
        )

    return {"<!--TOC-->": "".join(rows), "<!--LOF-->": simple(figs, "Figure"),
            "<!--LOT-->": simple(tabs, "Tableau")}


def render(browser, html_text: str, footer: bool) -> bytes:
    TMP.write_bytes(html_text.encode("utf-8"))
    page = browser.new_page()
    page.goto(TMP.as_uri(), wait_until="load", timeout=120000)
    page.evaluate("document.fonts.ready")
    try:
        return page.pdf(
        format="A4", print_background=True, prefer_css_page_size=False,
        margin={"top": "22mm", "bottom": "22mm", "left": "25mm", "right": "25mm"},
            display_header_footer=footer, header_template="<div></div>", footer_template=FOOTER,
        )
    finally:
        page.close()


def find_pages(pdf: bytes) -> dict:
    found = {}
    for i, p in enumerate(fitz.open(stream=pdf, filetype="pdf"), start=1):
        for k in re.findall(r"@(MK\d{3})@", p.get_text().replace("\n", "")):
            found.setdefault(k, i)
    return found


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", default="msedge")
    ap.add_argument("--court", action="store_true", help="version synthétique (parts_court/)")
    args = ap.parse_args()
    global OUT
    if args.court:
        OUT = ROOT / "rapport_cryptopulse_court.pdf"

    template = (ROOT / "template.html").read_bytes().decode("utf-8")
    parts = sorted((ROOT / ("parts_court" if args.court else "parts")).glob("*.html"))
    body = "\n".join(p.read_bytes().decode("utf-8") for p in parts)
    body, toc, figs, tabs = number(body)
    doc = template.replace("<!--BODY-->", body)

    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel=args.channel)
        pages: dict = {}
        for attempt in range(4):
            filled = doc
            for key, val in lists(toc, figs, tabs, pages).items():
                filled = filled.replace(key, val)
            t0 = time.time()
            pdf = render(browser, filled, footer=True)
            t1 = time.time()
            new = find_pages(pdf)
            missing = [k for _, _, _, k in toc if k not in new]
            if missing:
                raise SystemExit(f"marqueurs introuvables dans le PDF : {missing[:5]}")
            if new == pages:
                break
            pages = new
            print(f"passe {attempt + 1} : {len(PdfReader(io.BytesIO(pdf)).pages)} pages, "
                  f"rendu {t1 - t0:.0f} s, relevé {time.time() - t1:.0f} s", flush=True)
        browser.close()

    # PyMuPDF garde les liens internes de Chromium (table des matières cliquable) ; on masque le numéro
    # de page des deux pages de garde et on ajoute les signets du PDF.
    doc = fitz.open(stream=pdf, filetype="pdf")
    for i in ((0,) if args.court else (0, 1)):
        r = doc[i].rect
        doc[i].draw_rect(fitz.Rect(0, r.height - 20 * 72 / 25.4, r.width, r.height), color=None, fill=(1, 1, 1))
    outline = [[level, (f"{num} " if num else "") + strip_tags(text), pages[k]] for level, num, text, k in toc]
    doc.set_toc(outline)
    doc.set_metadata({"title": "CryptoPulse — plateforme décisionnelle Big Data crypto et or",
                      "author": "Aya Sihadi, Youssef Abdelmounim, Jihane Tahrane",
                      "subject": "Rapport de projet — Processus décisionnel en Big Data"})
    doc.save(OUT, garbage=3, deflate=True)
    TMP.unlink(missing_ok=True)
    print(f"{OUT.name} : {len(doc)} pages, {sum(len(pg.get_links()) for pg in doc)} liens")


if __name__ == "__main__":
    main()
