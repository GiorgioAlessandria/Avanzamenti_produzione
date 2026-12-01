#!/usr/bin/env python3

# -*- coding: utf-8 -*-
import qrcode
import qrcode.constants
from PIL import Image, ImageDraw, ImageFont, ImageOps
import os
from pathlib import Path


def mm_to_px(mm: float, dpi: int) -> int:
    return int(round(float(mm) / 25.4 * int(dpi)))


# -------------------------- font --------------------------
def load_font(preferred: str, size: int) -> ImageFont.FreeTypeFont:
    if preferred and os.path.isfile(preferred):
        try:
            return ImageFont.truetype(preferred, size=size)
        except Exception:
            pass
    return ImageFont.load_default()


# -------------------------- QR --------------------------


def make_qr(data: str, size_px: int) -> Image.Image:
    qr = qrcode.QRCode(
        version=4,
        error_correction=qrcode.constants.ERROR_CORRECT_H,  # High error correction
        box_size=5,
        border=4,
    )
    qr.add_data(data)
    qr.make(fit=True)
    qr_img = qr.make_image(fill_color="black", back_color="white").convert("L")
    qr_img = qr_img.resize((size_px, size_px), resample=Image.NEAREST)
    return qr_img


# -------------------------- layout --------------------------


def invio_automatico(draw, text: str, font, max_width: int) -> str:
    words = str(text).split()
    if not words:
        return ""
    lines = []
    current = words[0]
    for word in words[1:]:
        test_line = f"{current} {word}"
        if draw.textlength(test_line, font=font) <= max_width:
            current = test_line
        else:
            lines.append(current)
            current = word
    lines.append(current)
    return "\n".join(lines)


def gen_etichette(
    codice: str,
    descrizione: str,
    lotto: str,
    qty: str,
    label_dimensions: list[float],
    dpi,
    font_path,
) -> Image.Image:

    codice = str(codice)
    descrizione = str(descrizione)
    lotto = str(lotto)

    w_px = mm_to_px(label_dimensions[0], dpi)
    h_px = mm_to_px(label_dimensions[1], dpi)
    img = Image.new("L", (w_px, h_px), 255)
    d = ImageDraw.Draw(img)

    font_med = load_font(font_path, size=max(22, int(h_px * 0.09)))
    font_small = load_font(font_path, size=max(20, int(h_px * 0.08)))
    font_lotto_size = max(36, int(h_px * 0.18))
    font_lotto = load_font(font_path, size=font_lotto_size)
    padding = max(4, mm_to_px(1, dpi))
    gap = max(4, mm_to_px(1.5, dpi))
    line_step = max(24, int(h_px * 0.12))
    qr_size = h_px - (padding * 2)
    text_x = padding + qr_size + gap
    text_width = max(1, w_px - text_x - padding)

    d.rectangle([(1, 1), (w_px - 3, h_px - 3)], outline=0, width=1)

    qr = make_qr(lotto, qr_size)
    img.paste(qr, (padding, padding))

    text_y = padding
    d.text((text_x, text_y), f"Codice: {codice}", font=font_med, fill=0)
    text_y += line_step
    d.text((text_x, text_y), "Descrizione:", font=font_med, fill=0)
    text_y += line_step
    description_lines = invio_automatico(
        draw=d,
        text=descrizione,
        font=font_small,
        max_width=text_width,
    ).splitlines()
    if len(description_lines) > 2:
        description_lines = description_lines[:2]
        description_lines[-1] = description_lines[-1].rstrip(".") + "..."
    d.multiline_text(
        (text_x, text_y),
        "\n".join(description_lines),
        font=font_small,
        fill=0,
    )
    text_y += line_step * max(1, len(description_lines))
    d.text((text_x, text_y), f"Quantità: {qty}", font=font_med, fill=0)
    lotto_y = h_px - padding - font_lotto_size
    d.text((text_x, lotto_y), f"LOTTO {lotto}", font=font_lotto, fill=0)
    return img


def gen_etichetta_componente_moca(
    codice: str, lotto: str, dpi: int, font_path: str, *,
    ragione_sociale: str, indirizzo_produzione: str,
) -> Image.Image:
    def px(mm):
        return mm_to_px(mm, dpi)

    assets = Path(__file__).with_name("static") / "assets" / "img"
    image = Image.new("L", (px(80), px(30)), 255)
    image.info["dpi"] = (dpi, dpi)
    draw = ImageDraw.Draw(image)

    for filename, center_x_mm, width_mm, height_mm in (
        ("simbolo_bernardi.png", 8, 9, 9),
        ("moca_bicchiere_forchetta.png", 74, 8, 8),
    ):
        with Image.open(assets / filename) as source:
            rgba = source.convert("RGBA")
            logo = Image.new("L", rgba.size, 255)
            logo.paste(rgba.convert("L"), mask=rgba.getchannel("A"))
        logo = ImageOps.contain(logo, (px(width_mm), px(height_mm)), Image.Resampling.LANCZOS)
        logo = logo.point(lambda value: 0 if value < 200 else 255)
        image.paste(logo, (px(center_x_mm) - logo.width // 2, px(10.5) - logo.height // 2))

    def write_value(value, label, left_mm, right_mm, center_y_mm, size_mm, max_lines=1):
        if not value.strip() or any(char in value for char in "\r\n\t"):
            raise ValueError(f"{label}: inserire un valore non vuoto su una riga.")
        box_width = px(right_mm) - px(left_mm)
        spacing = px(0.7)
        for size in range(px(size_mm), max(1, px(1.7)) - 1, -1):
            try:
                font = ImageFont.truetype(font_path, size) if font_path else ImageFont.load_default(size)
            except OSError:
                font = ImageFont.load_default(size)
            lines = invio_automatico(draw, value, font, box_width) if max_lines > 1 else value
            left, top, right, bottom = draw.multiline_textbbox(
                (0, 0), lines, font=font, spacing=spacing, align="center",
            )
            if lines.count("\n") < max_lines and right - left <= box_width:
                x = px(left_mm) + (box_width - (right - left)) // 2 - left
                y = px(center_y_mm) - (bottom - top) // 2 - top
                draw.multiline_text((x, y), lines, font=font, fill=0, spacing=spacing, align="center")
                return
        raise ValueError(f"{label}: valore troppo lungo per l'etichetta 80 × 30 mm.")

    write_value(codice, "Codice componente", 14, 41, 10.5, 4.5)
    write_value(lotto, "Lotto", 43, 68, 10.5, 4.5)
    write_value(ragione_sociale, "Ragione sociale", 3, 77, 20, 3.4)
    write_value(indirizzo_produzione, "Indirizzo di produzione", 3, 77, 25, 2.8, max_lines=2)
    return image
