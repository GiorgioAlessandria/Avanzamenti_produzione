from io import BytesIO
from xml.sax.saxutils import escape

import qrcode
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import KeepInFrame, Paragraph, Spacer


FORMATI_ETICHETTE_SCORTA = {
    "100x70": (100, 70),
    "90x20": (90, 20),
}


def genera_etichette_scorta_pdf(articoli, *, formato="100x70"):
    buffer = BytesIO()
    pdf = Canvas(buffer, pagesize=A4)
    pdf.setTitle("Etichette di scorta")
    larghezza_mm, altezza_mm = FORMATI_ETICHETTE_SCORTA[formato]
    larghezza, altezza = larghezza_mm * mm, altezza_mm * mm
    righe_per_foglio = int(A4[1] // altezza)
    margine_x = (A4[0] - 2 * larghezza) / 2
    bordo_superiore = (A4[1] + righe_per_foglio * altezza) / 2
    compatto = formato == "90x20"
    stile_titolo = ParagraphStyle("Scorta", fontName="Helvetica-Bold", fontSize=22, leading=25)
    stile_codice = ParagraphStyle(
        "Codice", fontName="Helvetica-Bold",
        fontSize=11 if compatto else 17, leading=13 if compatto else 20,
    )
    stile_descrizione = ParagraphStyle(
        "Descrizione", fontName="Helvetica",
        fontSize=9 if compatto else 12, leading=11 if compatto else 15,
    )
    stile_quantita = ParagraphStyle("Quantità", fontName="Helvetica-Bold", fontSize=12, leading=15)
    margine_testo = (3 if compatto else 5) * mm
    larghezza_testo, altezza_massima = (64 * mm, 17 * mm) if compatto else (50 * mm, 60 * mm)
    lato_qr = (18 if compatto else 42) * mm

    for indice, (codice, descrizione, quantita, contenuto_qr) in enumerate(articoli):
        posizione = indice % (2 * righe_per_foglio)
        if indice and posizione == 0:
            pdf.showPage()
        riga, colonna = divmod(posizione, 2)
        x = margine_x + colonna * larghezza
        y = bordo_superiore - (riga + 1) * altezza
        pdf.setLineWidth(0.5)
        pdf.rect(x, y, larghezza, altezza)

        if compatto:
            blocco_testo = [
                Paragraph(f"<u>{escape(codice)}</u>", stile_codice),
                Spacer(1, 0.6 * mm),
                Paragraph(escape(descrizione), stile_descrizione),
            ]
        else:
            blocco_testo = [
                Paragraph("Scorta", stile_titolo),
                Spacer(1, 4 * mm),
                Paragraph(escape(codice), stile_codice),
                Spacer(1, 2 * mm),
                Paragraph(escape(descrizione), stile_descrizione),
                Spacer(1, 3 * mm),
                Paragraph(f"Q.tà scorta {escape(quantita)}", stile_quantita),
            ]
        testo = KeepInFrame(larghezza_testo, altezza_massima, blocco_testo, mode="shrink")
        _, altezza_testo = testo.wrapOn(pdf, larghezza_testo, altezza_massima)
        testo.drawOn(pdf, x + margine_testo, y + (altezza - altezza_testo) / 2)

        qr = qrcode.QRCode(error_correction=qrcode.constants.ERROR_CORRECT_H, box_size=12, border=4)
        qr.add_data(contenuto_qr)
        qr.make(fit=True)
        pdf.drawImage(
            ImageReader(qr.make_image().get_image().convert("RGB")),
            x + larghezza - lato_qr - 2 * mm, y + (altezza - lato_qr) / 2, lato_qr, lato_qr,
        )

    pdf.save()
    buffer.seek(0)
    return buffer
