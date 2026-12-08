import io
import math
import re
from html import escape
from pathlib import Path

from PIL import Image as PILImage, ImageChops
from pypdf import PdfReader
from reportlab.graphics.shapes import Drawing, Line, Polygon, Rect, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (BaseDocTemplate, Frame, Image, KeepTogether,
                               PageBreak, PageTemplate, Paragraph, Spacer,
                               Table, TableStyle)
from reportlab.platypus.tableofcontents import TableOfContents

ROOT = Path(__file__).resolve().parent
PROOFS = ROOT.parent / "docs" / "preuves"
WIDTH = A4[0] - 88
INK = colors.HexColor("#17354a")
GREEN = colors.HexColor("#127457")
MUTED = colors.HexColor("#526575")
PALE = colors.HexColor("#edf5f2")

for regular, bold in [
    (Path("C:/Windows/Fonts/arial.ttf"), Path("C:/Windows/Fonts/arialbd.ttf")),
    (Path("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"),
     Path("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf")),
]:
    if regular.exists() and bold.exists():
        pdfmetrics.registerFont(TTFont("Report", str(regular)))
        pdfmetrics.registerFont(TTFont("ReportBold", str(bold)))
        break
else:
    raise RuntimeError("Installer Arial ou DejaVu Sans pour rendre le rapport")

pdfmetrics.registerFontFamily("Report", normal="Report", bold="ReportBold",
                              italic="Report", boldItalic="ReportBold")
STYLES = {
    "body": ParagraphStyle("Body", fontName="Report", fontSize=9.1,
                           leading=12.4, spaceAfter=6, alignment=TA_LEFT,
                           textColor=INK, splitLongWords=True),
    "title": ParagraphStyle("Title", fontName="ReportBold", fontSize=18,
                            leading=22, spaceAfter=12, textColor=INK),
    "section": ParagraphStyle("Section", fontName="ReportBold", fontSize=10.5,
                              leading=14, spaceBefore=7, spaceAfter=5,
                              keepWithNext=True, textColor=GREEN),
    "subpart": ParagraphStyle("Subpart", fontName="ReportBold", fontSize=13,
                              leading=17, spaceAfter=9, keepWithNext=True,
                              textColor=GREEN),
    "caption": ParagraphStyle("Caption", fontName="Report", fontSize=7.7,
                              leading=10, spaceBefore=4, spaceAfter=8,
                              textColor=MUTED),
    "table": ParagraphStyle("Cell", fontName="Report", fontSize=8.3,
                            leading=10.6, textColor=INK),
    "toc": ParagraphStyle("TOC", fontName="Report", fontSize=10,
                          leading=16, spaceBefore=3, textColor=INK),
}
STYLES["note"] = ParagraphStyle("Note", parent=STYLES["body"], alignment=TA_LEFT)
STYLES["toc_subpart"] = ParagraphStyle("TOCSubpart", parent=STYLES["toc"],
                                      fontSize=9.5, leading=14, leftIndent=14,
                                      spaceBefore=1)


def inline(value):
    value = escape(value)
    value = re.sub(r"\[([^\[\]]+)\]\((https?://[^)]+)\)",
                   r'<link href="\2" color="#127457">\1</link>', value)
    value = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", value)
    value = re.sub(r"(?<!\*)\*([^*]+)\*(?!\*)", r"<i>\1</i>", value)
    value = re.sub(r"`(.+?)`", r'<font name="Courier" size="8">\1</font>', value)
    if not re.match(r"^\[\d+\] ", value):
        value = re.sub(r"\[(\d+)\]", r'<link href="#ref-\1" color="#127457">[\1]</link>', value)
    return value


def paragraph(text, style="body"):
    return Paragraph(inline(text), STYLES[style])


def raster(path, width, crop=None, trim=False):
    with PILImage.open(path) as original:
        rgba = original.convert("RGBA")
        background = PILImage.new("RGBA", rgba.size, "white")
        picture = PILImage.alpha_composite(background, rgba).convert("RGB")
        if crop:
            picture = picture.crop(crop)
        if trim:
            bounds = ImageChops.difference(picture, PILImage.new("RGB", picture.size, "white")).getbbox()
            if bounds:
                picture = picture.crop(bounds)
        buffer = io.BytesIO()
        picture.save(buffer, format="PNG")
        buffer.seek(0)
        return Image(buffer, width=width, height=width * picture.height / picture.width)


def arrow(drawing, x1, y1, x2, y2, color=GREEN):
    drawing.add(Line(x1, y1, x2, y2, strokeColor=color, strokeWidth=1.3))
    angle = math.atan2(y2 - y1, x2 - x1)
    points = [x2, y2]
    for turn in (-0.5, 0.5):
        points.extend([x2 - 6 * math.cos(angle + turn), y2 - 6 * math.sin(angle + turn)])
    drawing.add(Polygon(points, fillColor=color, strokeColor=color))


def label(drawing, x, y, text, size=8, bold=False, color=INK, anchor="middle"):
    drawing.add(String(x, y, text, fontName="ReportBold" if bold else "Report",
                       fontSize=size, fillColor=color, textAnchor=anchor))


def box(drawing, x, y, w, h, title, subtitle="", fill=PALE):
    drawing.add(Rect(x, y, w, h, rx=5, ry=5, fillColor=fill,
                     strokeColor=colors.HexColor("#c1d7ce"), strokeWidth=0.7))
    label(drawing, x + w / 2, y + h / 2 + (4 if subtitle else -3), title, 9, True)
    if subtitle:
        label(drawing, x + w / 2, y + h / 2 - 10, subtitle, 7.3)


def diagram(kind):
    if kind == "architecture":
        d = Drawing(WIDTH, 130)
        boxes = [(0, 78, 105, "Producteur Python", "API / PostgreSQL simulés"),
                 (130, 78, 104, "Kafka KRaft", "transactions / 3 partitions"),
                 (261, 78, 110, "Spark distribué", "Master + 2 Workers"),
                 (397, 78, 110, "MinIO / lake", "Stockage S3A")]
        for x, y, w, title, sub in boxes:
            box(d, x, y, w, 43, title, sub)
        for x1, x2 in [(105, 130), (234, 261), (371, 397)]:
            arrow(d, x1 + 2, 99, x2 - 3, 99)
        for x, title, sub in [(0, "Bronze", "JSON brut / historique"),
                              (178, "Silver", "Parquet nettoyé / partitionné"),
                              (356, "Gold", "Delta KPI / graphes Parquet")]:
            box(d, x, 4, 151, 42, title, sub)
        arrow(d, 153, 25, 175, 25)
        arrow(d, 331, 25, 353, 25)
        label(d, 254, 59, "RDD / SQL / Structured Streaming / GraphFrames et GraphX", 8)
        return d
    if kind == "watermark":
        d = Drawing(WIDTH, 102)
        d.add(Rect(25, 34, 300, 30, fillColor=PALE, strokeColor=None))
        arrow(d, 25, 34, WIDTH - 10, 34)
        for x, time in [(25, "21:00"), (184, "21:05:17"), (325, "21:10"), (483, "21:15:37")]:
            d.add(Line(x, 29, x, 65, strokeColor=MUTED, strokeWidth=0.7))
            label(d, x, 14, time, 8)
        label(d, 85, 81, "Sonde : 21:00:37", 8, True)
        arrow(d, 85, 75, 44, 49)
        label(d, 194, 81, "Watermark", 8, True, GREEN)
        label(d, 394, 81, "Fenêtre encore ouverte", 8, True, GREEN)
        label(d, 470, 0, "UTC", 7)
        return d
    if kind == "reconciliation":
        d = Drawing(WIDTH, 46)
        for x, w, title, sub in [(0, 111, "61 093", "entrées Kafka"),
                                  (139, 111, "59 795", "lignes Silver"),
                                  (279, 103, "1 184", "doublons"),
                                  (410, 97, "114", "exclusions temporelles")]:
            box(d, x, 2, w, 42, title, sub)
        for x, symbol in [(125, "="), (265, "+"), (396, "+")]:
            label(d, x, 18, symbol, 14, True)
        return d
    if kind == "graph":
        d = Drawing(WIDTH, 168)
        box(d, 3, 59, 132, 48, "Compte source", "wallet:W-*")
        box(d, 367, 118, 137, 45, "Appareil", "device:D-*")
        box(d, 367, 59, 137, 45, "Commerçant", "merchant:M-*")
        box(d, 367, 0, 137, 45, "Compte destinataire", "wallet:W-*")
        for target, name, ly in [(140, "USES_DEVICE", 130), (81, "PAYS", 91), (22, "TRANSFERS_TO", 40)]:
            arrow(d, 137, 83, 362, target)
            label(d, 256, ly, name, 8, True)
        label(d, 140, 7, "Arêtes : nombre + montant total", 8)
        return d
    raise ValueError(kind)


def excerpts(path, left, right, scale):
    images = [raster(path, (rect[2] - rect[0]) * scale, rect) for rect in (left, right)]
    table = Table([images], colWidths=[image.drawWidth + 5 for image in images], hAlign="CENTER")
    table.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP"),
                               ("LEFTPADDING", (0, 0), (-1, -1), 0),
                               ("RIGHTPADDING", (0, 0), (-1, -1), 5),
                               ("TOPPADDING", (0, 0), (-1, -1), 0),
                               ("BOTTOMPADDING", (0, 0), (-1, -1), 0)]))
    return table


def figure(kind):
    if kind == "master":
        path = PROOFS / "spark_master_ui.png"
        # Les extraits conservent les pixels originaux et leur ordre de lecture.
        return Table([
            [raster(path, WIDTH, (0, 0, 930, 110))],
            [raster(path, WIDTH, (10, 292, 725, 390))],
            [raster(path, 559 * WIDTH / 715, (725, 292, 1284, 390))],
        ], colWidths=[WIDTH], style=TableStyle([
            ("ALIGN", (0, 0), (-1, -1), "LEFT"),
            ("LEFTPADDING", (0, 0), (-1, -1), 0),
            ("RIGHTPADDING", (0, 0), (-1, -1), 0),
            ("TOPPADDING", (0, 0), (-1, -1), 0),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 0),
        ]))
    if kind == "dag":
        image = raster(PROOFS / "spark_dag_partie2.png", 147, (15, 266, 347, 628))
        note = Paragraph("<b>Lecture du DAG</b><br/><br/>Stage 0 : lecture JSONL, parsing, filtre et combinaison locale.<br/><br/>Shuffle : redistribution des valeurs par ville.<br/><br/>Stage 1 : réduction et collecte du résultat.", STYLES["note"])
        return Table([[image, note]], colWidths=[180, WIDTH - 180], style=TableStyle([
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("LEFTPADDING", (0, 0), (-1, -1), 8),
            ("BACKGROUND", (1, 0), (1, 0), PALE),
        ]))
    if kind == "shuffle":
        return excerpts(PROOFS / "spark_dag_partie2.png",
                        (10, 724, 610, 860), (1190, 724, 1425, 860), 0.59)
    if kind == "sqlstages":
        return excerpts(PROOFS / "spark_stages_partie3.png",
                        (10, 257, 617, 411), (1200, 257, 1425, 411), 0.59)
    if kind == "suspect":
        return raster(PROOFS / "sous_graphe_suspect.png", 265, trim=True)
    raise ValueError(kind)


def header_footer(canvas, document):
    canvas.saveState()
    if document.page == 1:
        canvas.setFillColor(GREEN)
        canvas.rect(0, 0, 14, A4[1], fill=1, stroke=0)
        canvas.setFillColor(INK)
        canvas.rect(14, 0, A4[0] - 14, 12, fill=1, stroke=0)
    else:
        canvas.setFont("Report", 7.3)
        canvas.setFillColor(MUTED)
        canvas.drawString(44, A4[1] - 27, "EMSI  |  ÉCOSYSTÈME BIG DATA 2")
        canvas.drawRightString(A4[0] - 44, A4[1] - 27, "SAHLPAY  /  2026-2027")
        canvas.setStrokeColor(colors.HexColor("#c1d7ce"))
        canvas.line(44, 39, A4[0] - 44, 39)
        canvas.drawString(44, 25, "KELLAM Safeyeddine  •  TOURAS Adam")
        canvas.drawRightString(A4[0] - 44, 25, f"{document.page - 1} / 9")
    canvas.restoreState()


class ReportDocument(BaseDocTemplate):
    def afterFlowable(self, flowable):
        if not isinstance(flowable, Paragraph):
            return
        reference = re.match(r"^\[(\d+)\] ", flowable.getPlainText())
        if reference:
            self.canv.bookmarkPage(f"ref-{reference.group(1)}")
        if flowable.style.name in {"Title", "Subpart"} and self.page > 1:
            text = flowable.getPlainText()
            level = 1 if flowable.style.name == "Subpart" else 0
            key = f"section-{self.page}-{level}"
            self.canv.bookmarkPage(key)
            self.canv.addOutlineEntry(text, key, level)
            self.notify("TOCEntry", (level, text, self.page - 1, key))


def cover(lines):
    fields = dict(line.split(" : ", 1) for line in lines if " : " in line)
    center = ParagraphStyle("Cover", fontName="Report", fontSize=11, leading=17,
                            alignment=TA_CENTER, textColor=INK)
    title = ParagraphStyle("CoverTitle", parent=center, fontName="ReportBold",
                           fontSize=32, leading=38, spaceAfter=14)
    logos = Table([[raster(ROOT / "assets" / "emsi_logo.png", 275, trim=True),
                    raster(ROOT / "assets" / "honoris_logo.png", 133, trim=True)]],
                  colWidths=[335, WIDTH - 335], style=TableStyle([
                      ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                      ("ALIGN", (1, 0), (1, 0), "RIGHT"),
                      ("LEFTPADDING", (0, 0), (-1, -1), 0),
                  ]))
    result = [Spacer(1, 14), logos, Spacer(1, 34),
              Paragraph(escape(fields["Établissement"]), center),
              Spacer(1, 12), Paragraph(escape(fields["Filière"]), center),
              Paragraph("Groupe " + escape(fields["Groupe"]), center),
              Spacer(1, 53), Paragraph("RAPPORT DE PROJET", ParagraphStyle(
                  "CoverLabel", parent=center, fontSize=10, textColor=GREEN, spaceAfter=18)),
              Paragraph("SahlPay", title),
              Paragraph("Plateforme analytique Big Data", ParagraphStyle(
                  "CoverSub", parent=center, fontSize=20, leading=27)),
              Spacer(1, 18), Paragraph("Module : " + escape(fields["Module"]), center),
              Spacer(1, 57)]
    people = Table([[Paragraph("<b>Réalisé par</b><br/>" + escape(fields["Réalisé par"]).replace(" ; ", "<br/>"), center),
                     Paragraph("<b>Encadré par</b><br/>" + escape(fields["Encadré par"]), center)]],
                   colWidths=[WIDTH / 2] * 2, style=TableStyle([
                       ("VALIGN", (0, 0), (-1, -1), "TOP"),
                       ("BACKGROUND", (0, 0), (-1, -1), PALE),
                       ("TOPPADDING", (0, 0), (-1, -1), 17),
                       ("BOTTOMPADDING", (0, 0), (-1, -1), 17),
                   ]))
    result += [people, Spacer(1, 47), Paragraph("Année universitaire " + fields["Année universitaire"], center)]
    return result


def markdown_table(lines, number):
    rows = []
    for line in lines:
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if not all(re.fullmatch(r"[-: ]+", cell) for cell in cells):
            rows.append([paragraph(("**" + cell + "**") if not rows else cell, "table") for cell in cells])
    proportions = {1: [0.32, 0.36, 0.32], 2: [0.65, 0.35], 3: [0.22, 0.78],
                   4: [0.31, 0.48, 0.21], 5: [0.54, 0.23, 0.23],
                   6: [0.35, 0.65], 7: [0.25, 0.25, 0.27, 0.23],
                   8: [0.36, 0.4, 0.24], 9: [0.27, 0.73]}
    table = Table(rows, colWidths=[WIDTH * ratio for ratio in proportions[number]],
                  repeatRows=1, hAlign="LEFT")
    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), PALE),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f6f8fa")]),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LINEBELOW", (0, 0), (-1, 0), 0.7, GREEN),
        ("LINEBELOW", (0, 1), (-1, -1), 0.25, colors.HexColor("#dde5e8")),
        ("LEFTPADDING", (0, 0), (-1, -1), 6),
        ("RIGHTPADDING", (0, 0), (-1, -1), 6),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]))
    return table


def build():
    pages = (ROOT / "rapport.md").read_text(encoding="utf-8").split("<!-- pagebreak -->")
    story = cover(pages[0].splitlines())
    table_number = 0
    for page in pages[1:]:
        story.append(PageBreak())
        lines = page.strip().splitlines()
        i = 0
        while i < len(lines):
            line = lines[i].strip()
            if not line:
                i += 1
                continue
            if line == "{{toc}}":
                toc = TableOfContents()
                toc.levelStyles = [STYLES["toc"], STYLES["toc_subpart"]]
                story.extend([toc, Spacer(1, 12)])
            elif line.startswith("{{"):
                category, kind = line.strip("{}").split(":")
                visual = diagram(kind) if category == "diagram" else figure(kind)
                while i + 1 < len(lines) and not lines[i + 1].strip():
                    i += 1
                i += 1
                caption = paragraph(lines[i].strip(), "caption")
                story.append(KeepTogether([visual, caption]))
            elif line.startswith("Tableau "):
                table_number += 1
                caption = paragraph(line, "caption")
                table_lines = []
                i += 1
                while i < len(lines) and (not lines[i].strip() or lines[i].startswith("|")):
                    if lines[i].startswith("|"):
                        table_lines.append(lines[i])
                    i += 1
                story.append(KeepTogether([caption, markdown_table(table_lines, table_number), Spacer(1, 6)]))
                continue
            elif re.match(r"^#{1,2} 6\.[12] ", line):
                story.append(paragraph(line.lstrip("# "), "subpart"))
            elif line.startswith("# "):
                story.append(paragraph(line[2:], "title"))
            elif line.startswith("## "):
                story.append(paragraph(line[3:], "section"))
            else:
                story.append(paragraph(line, "note" if line.startswith("[") else "body"))
            i += 1
    output = ROOT / "rapport_sahlpay.pdf"
    document = ReportDocument(str(output), pagesize=A4,
                              leftMargin=44, rightMargin=44, topMargin=47, bottomMargin=51,
                              title="SahlPay - Plateforme analytique Big Data",
                              author="KELLAM Safeyeddine ; TOURAS Adam",
                              subject="Écosystème Big Data 2 - EMSI - 2026-2027",
                              creator="EMSI - Rapport académique",
                              producer="SahlPay - Écosystème Big Data 2")
    frame = Frame(44, 51, WIDTH, A4[1] - 98, leftPadding=0, rightPadding=0,
                  topPadding=0, bottomPadding=0, id="body")
    document.addPageTemplates(PageTemplate(id="report", frames=[frame], onPage=header_footer))
    document.multiBuild(story)
    count = len(PdfReader(output).pages)
    if count != 10:
        raise RuntimeError(f"Pagination attendue : 10 pages, obtenue : {count}")
    print(f"{output}: {count} pages, couverture non numérotée")


if __name__ == "__main__":
    build()
