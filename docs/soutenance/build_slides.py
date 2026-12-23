"""Génère docs/soutenance/soutenance_cryptopulse.pdf depuis slides.html (Chromium via Playwright).

    python docs/soutenance/build_slides.py [--channel msedge]
"""
import argparse
from pathlib import Path

from playwright.sync_api import sync_playwright

HERE = Path(__file__).resolve().parent
SRC = HERE / "slides.html"
OUT = HERE / "soutenance_cryptopulse.pdf"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", default="msedge", help="navigateur Chromium installé (msedge, chrome…)")
    args = ap.parse_args()
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel=args.channel)
        page = browser.new_page(viewport={"width": 1280, "height": 720})
        page.goto(SRC.as_uri(), wait_until="load", timeout=120000)
        page.emulate_media(media="print")
        OUT.write_bytes(page.pdf(width="1280px", height="720px", print_background=True,
                                 margin={"top": "0", "right": "0", "bottom": "0", "left": "0"}))
        browser.close()
    print(f"{OUT.name} : {SRC.read_text(encoding='utf-8').count('<section class=\"slide')} diapositives")


if __name__ == "__main__":
    main()
