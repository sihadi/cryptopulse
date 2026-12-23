import sys
from pathlib import Path
from PIL import Image, ImageDraw
from playwright.sync_api import sync_playwright
R = Path(sys.argv[1])  # docs/rapport
A = Path("assets")
svgs = {"architecture": 3000, "lambda": 2400, "airflow": 2400, "rgpd": 2400, "phases": 2400}
html = A / "v.html"
with sync_playwright() as pw:
    b = pw.chromium.launch(channel="msedge")
    for name, w in svgs.items():
        src = (R / "schemas" / f"{name}.svg").resolve().as_uri()
        html.write_text(f'<html><body style="margin:0;background:#fff"><img id="i" src="{src}" style="width:{w}px;display:block"></body></html>', encoding="utf-8")
        p = b.new_page(viewport={"width": w, "height": 800})
        p.goto(html.resolve().as_uri(), wait_until="load")
        p.locator("#i").screenshot(path=str(A / f"{name}.png"))
        p.close()
    logo = (R / ".." / ".." / "webapp" / "static" / "logo.svg").resolve().as_uri()
    html.write_text(f'<html><body style="margin:0;background:transparent"><img id="i" src="{logo}" style="width:400px;display:block"></body></html>', encoding="utf-8")
    p = b.new_page(viewport={"width": 400, "height": 400}); p.goto(html.resolve().as_uri()); p.locator("#i").screenshot(path=str(A / "logo.png"), omit_background=True)
    b.close()
arch = Image.open(A / "architecture.png").convert("RGB")
k = arch.width / 1000
regions = {"z1": (0, 5, 185, 395), "z2": (180, 5, 215, 395), "z3": (392, 28, 318, 410),
           "z4": (705, 55, 160, 280), "z5": (850, 55, 150, 275), "z6": (0, 440, 1000, 240)}
for n, (x, y, w, h) in regions.items():
    arch.crop((int(x*k), int(y*k), int((x+w)*k), int((y+h)*k))).save(A / f"{n}.png")
    m = arch.resize((760, int(760 * arch.height / arch.width)))
    m = Image.blend(Image.new("RGB", m.size, "white"), m, 0.55)
    d = ImageDraw.Draw(m, "RGBA"); s = 760 / 1000
    d.rectangle((x*s, y*s, (x+w)*s, (y+h)*s), fill=(108, 76, 224, 40), outline=(108, 76, 224, 255), width=6)
    m.save(A / f"{n}_mini.png")
# fond dégradé 150° #14183a → #2a1f6b → #257de0
W, H = 1920, 1080
g = Image.new("RGB", (W, H)); px = g.load()
import math
stops = [(0, (0x14, 0x18, 0x3a)), (.55, (0x2a, 0x1f, 0x6b)), (1, (0x25, 0x7d, 0xe0))]
ang = math.radians(150 - 90); ux, uy = math.cos(ang), math.sin(ang)
vals = [(x*ux + y*uy) for x in (0, W) for y in (0, H)]; lo, hi = min(vals), max(vals)
for y in range(H):
    for x in range(W):
        t = ((x*ux + y*uy) - lo) / (hi - lo)
        for i in range(len(stops)-1):
            if t <= stops[i+1][0]:
                a, ca = stops[i]; bb, cb = stops[i+1]; f = (t - a) / (bb - a)
                px[x, y] = tuple(int(ca[j] + (cb[j]-ca[j])*f) for j in range(3)); break
# anneaux
d = ImageDraw.Draw(g, "RGBA")
for r in (180, 300, 420, 540):
    d.ellipse((1500-r, 620-r, 1500+r, 620+r), outline=(201, 242, 75, 40), width=4)
g.save(A / "bg_dark.png")
print("ok", sorted(p.name for p in A.glob("*.png")))
