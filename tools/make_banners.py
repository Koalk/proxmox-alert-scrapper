"""Generate the email header banners in assets/.

Dev-time only (needs Pillow + the Windows Impact font); the generated PNGs are
committed, so the scraper itself has no Pillow dependency.

    python tools/make_banners.py
"""
import math
import random
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

OUT = Path(__file__).resolve().parent.parent / "assets"
W, H = 1400, 420
IMPACT = "C:/Windows/Fonts/impact.ttf"
GREEN, WHITE, RED = (0, 146, 70), (255, 255, 255), (206, 43, 55)


def font(size):
    return ImageFont.truetype(IMPACT, size)


def gradient(top, bottom):
    img = Image.new("RGB", (W, H), top)
    px = img.load()
    for y in range(H):
        t = y / (H - 1)
        c = tuple(int(top[i] + (bottom[i] - top[i]) * t) for i in range(3))
        for x in range(W):
            px[x, y] = c
    return img


def tricolor(d):
    third = W // 3
    d.rectangle([0, H - 18, third, H], fill=GREEN)
    d.rectangle([third, H - 18, 2 * third, H], fill=WHITE)
    d.rectangle([2 * third, H - 18, W, H], fill=RED)


def car(d, x, y, w, body, glass, wheel, hub):
    """Cartoon hatchback silhouette; (x, y) = top-left, w = width."""
    s = w / 300
    P = lambda pts: [(x + px * s, y + py * s) for px, py in pts]
    d.polygon(P([(0, 62), (0, 40), (30, 32), (82, 28), (112, 2), (192, 2),
                 (236, 28), (286, 34), (300, 48), (300, 62)]), fill=body)
    d.polygon(P([(120, 9), (152, 9), (152, 28), (98, 28)]), fill=glass)
    d.polygon(P([(160, 9), (187, 9), (219, 28), (160, 28)]), fill=glass)
    for cx in (66, 240):
        r = 24 * s
        d.ellipse([x + cx * s - r, y + 62 * s - r, x + cx * s + r, y + 62 * s + r], fill=wheel)
        r2 = 10 * s
        d.ellipse([x + cx * s - r2, y + 62 * s - r2, x + cx * s + r2, y + 62 * s + r2], fill=hub)


def bat(d, cx, cy, scale, fill):
    right = [(0, -20), (5, -32), (9, -20), (22, -24), (40, -14), (62, -30),
             (58, -6), (48, 6), (36, 2), (28, 14), (16, 6), (8, 22), (0, 12)]
    left = [(-px, py) for px, py in reversed(right)]
    d.polygon([(cx + px * scale, cy + py * scale) for px, py in left + right], fill=fill)


def bolt(d, x, y, scale, fill):
    pts = [(0, 0), (46, 0), (26, 44), (58, 44), (-6, 120), (12, 62), (-22, 62)]
    d.polygon([(x + px * scale, y + py * scale) for px, py in pts], fill=fill)


def text(d, xy, s, size, fill, shadow=None):
    f = font(size)
    if shadow:
        d.text((xy[0] + 4, xy[1] + 4), s, font=f, fill=shadow)
    d.text(xy, s, font=f, fill=fill)


def batman():
    img = gradient((8, 11, 22), (30, 38, 62))
    d = ImageDraw.Draw(img)
    for r, a in ((190, (60, 52, 10)), (160, (120, 100, 10)), (130, (250, 204, 21))):
        d.ellipse([1040 - r, 190 - r * 0.75, 1040 + r, 190 + r * 0.75], fill=a)
    bat(d, 1040, 190, 2.6, (12, 14, 22))
    text(d, (60, 40), "LA NUOVA", 70, (250, 204, 21))
    text(d, (56, 105), "BATMOBILE", 150, WHITE, shadow=(0, 0, 0))
    text(d, (62, 285), "Gotham-Edimburgo  ·  Alfred ha già controllato l'olio", 34, (190, 198, 220))
    car(d, 800, 338, 190, (40, 46, 66), (250, 204, 21), (10, 10, 14), (120, 120, 130))
    tricolor(d)
    return img


def kevin():
    img = gradient((176, 32, 42), (112, 14, 24))
    d = ImageDraw.Draw(img)
    rnd = random.Random(7)
    for _ in range(70):
        x, y, r = rnd.randint(0, W), rnd.randint(0, H - 30), rnd.randint(3, 9)
        d.ellipse([x - r, y - r, x + r, y + r], fill=(255, 255, 255))
    text(d, (60, 40), "MAMMA, HO TROVATO", 92, WHITE, shadow=(60, 0, 8))
    text(d, (56, 140), "LA MACCHINA!", 150, (255, 214, 10), shadow=(60, 0, 8))
    text(d, (62, 328), "Kevin ha sistemato le trappole. Tu pensa solo al prezzo.", 32, (255, 226, 226))
    car(d, 1040, 140, 290, WHITE, (176, 210, 235), (20, 20, 20), (150, 150, 150))
    tricolor(d)
    return img


def potter():
    img = gradient((43, 16, 85), (14, 5, 36))
    d = ImageDraw.Draw(img)
    rnd = random.Random(11)
    for _ in range(60):
        x, y = rnd.randint(0, W), rnd.randint(0, H - 30)
        r = rnd.randint(2, 5)
        d.ellipse([x - r, y - r, x + r, y + r], fill=(255, 214, 120))
    bolt(d, 1225, 55, 2.3, (255, 214, 10))
    d.ellipse([950, 140, 1040, 230], outline=(240, 240, 255), width=9)
    d.ellipse([1050, 140, 1140, 230], outline=(240, 240, 255), width=9)
    d.line([1040, 185, 1050, 185], fill=(240, 240, 255), width=9)
    text(d, (60, 40), "BINARIO 9¾  →", 80, (255, 214, 120))
    text(d, (56, 140), "CONCESSIONARIO", 110, WHITE, shadow=(0, 0, 0))
    text(d, (62, 285), "Il Nimbus 2000 è in ritardo. La tua prossima auto, no.", 32, (210, 196, 240))
    car(d, 800, 332, 190, (255, 214, 120), (43, 16, 85), (10, 4, 24), (200, 170, 90))
    tricolor(d)
    return img


def italia():
    img = Image.new("RGB", (W, H), (250, 246, 236))
    d = ImageDraw.Draw(img)
    third = W // 3
    d.rectangle([0, 0, 28, H], fill=GREEN)
    d.rectangle([W - 28, 0, W, H], fill=RED)
    text(d, (80, 36), "LA DOLCE", 100, GREEN)
    text(d, (80, 128), "GUIDA", 170, RED)
    text(d, (86, 322), "Andiamo, Enrico!  Ferrari? No: Yaris. Più saggio.", 34, (60, 60, 60))
    car(d, 760, 120, 520, RED, (255, 255, 255), (30, 30, 30), (200, 200, 200))
    tricolor(d)
    return img


def main():
    OUT.mkdir(exist_ok=True)
    for name, fn in (("batman", batman), ("kevin", kevin), ("potter", potter), ("italia", italia)):
        img = fn()
        img.save(OUT / f"banner_{name}.png", optimize=True)
        print("wrote", OUT / f"banner_{name}.png")


if __name__ == "__main__":
    main()
