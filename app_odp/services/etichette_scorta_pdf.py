from io import BytesIO
from xml.sax.saxutils import escape

import qrcode
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import KeepInFrame, Paragraph, Spacer


def genera_etichette_scorta_pdf(articoli):
    buffer = BytesIO()
    pdf = Canvas(buffer, pagesize=A4)
    pdf.setTitle("Etichette di scorta")
    larghezza, altezza = 100 * mm, 70 * mm
    margine_x = (A4[0] - 2 * larghezza) / 2
    bordo_superiore = (A4[1] + 4 * altezza) / 2
    stile_titolo = ParagraphStyle("Scorta", fontName="Helvetica-Bold", fontSize=22, leading=25)
    stile_codice = ParagraphStyle("Codice", fontName="Helvetica-Bold", fontSize=17, leading=20)
    stile_descrizione = ParagraphStyle("Descrizione", fontName="Helvetica", fontSize=12, leading=15)
    stile_quantita = ParagraphStyle("Quantità", fontName="Helvetica-Bold", fontSize=12, leading=15)
    larghezza_testo, altezza_massima = 50 * mm, 60 * mm
    lato_qr = 42 * mm

    for indice, (codice, descrizione, quantita, contenuto_qr) in enumerate(articoli):
        posizione = indice % 8
        if indice and posizione == 0:
            pdf.showPage()
        riga, colonna = divmod(posizione, 2)
        x = margine_x + colonna * larghezza
        y = bordo_superiore - (riga + 1) * altezza
        pdf.setLineWidth(0.5)
        pdf.rect(x, y, larghezza, altezza)

        testo = KeepInFrame(larghezza_testo, altezza_massima, [
            Paragraph("Scorta", stile_titolo),
            Spacer(1, 4 * mm),
            Paragraph(escape(codice), stile_codice),
            Spacer(1, 2 * mm),
            Paragraph(escape(descrizione), stile_descrizione),
            Spacer(1, 3 * mm),
            Paragraph(f"Q.tà scorta {escape(quantita)}", stile_quantita),
        ], mode="shrink")
        _, altezza_testo = testo.wrapOn(pdf, larghezza_testo, altezza_massima)
        testo.drawOn(pdf, x + 5 * mm, y + (altezza - altezza_testo) / 2)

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
