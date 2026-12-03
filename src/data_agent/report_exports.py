import os
from functools import lru_cache
from html import escape
from io import BytesIO
from pathlib import Path

from .report_content import story

FORMATS = {
    "pdf": ("PDF", "application/pdf"),
    "docx": ("Word", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    "pptx": (
        "PowerPoint",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ),
    "md": ("Markdown", "text/markdown"),
    "html": ("邮件正文 HTML", "text/html"),
}


@lru_cache(maxsize=1)
def pdf_font():
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.cidfonts import UnicodeCIDFont
    from reportlab.pdfbase.ttfonts import TTFont

    path = Path(os.environ.get("WINDIR", "C:/Windows")) / "Fonts" / "msyh.ttc"
    if path.is_file():
        pdfmetrics.registerFont(TTFont("ReportCJK", str(path), subfontIndex=0))
        return "ReportCJK"
    pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))
    return "STSong-Light"


def render_document(report, extension):
    title, sections = report["title"], story(report)
    if extension == "md":
        text = "\n\n".join(
            [
                f"# {escape(title)}",
                *(f"## {escape(heading)}\n\n{escape(body)}" for heading, body in sections),
            ]
        )
        return (text + "\n").encode("utf-8")
    if extension == "html":
        return (
            '<!doctype html><html><meta charset="utf-8"><body><h1>'
            + escape(title)
            + "</h1>"
            + "".join(
                f"<h2>{escape(h)}</h2><p>{escape(b).replace(chr(10), '<br>')}</p>"
                for h, b in sections
            )
            + "</body></html>"
        ).encode("utf-8")
    output = BytesIO()
    if extension == "docx":
        from docx import Document

        doc = Document()
        doc.add_heading(title, 0)
        for heading, body in sections:
            doc.add_heading(heading, level=1)
            for line in body.splitlines():
                doc.add_paragraph(line)
        doc.save(output)
    elif extension == "pptx":
        from pptx import Presentation
        from pptx.util import Pt

        deck = Presentation()
        slide = deck.slides.add_slide(deck.slide_layouts[0])
        slide.shapes.title.text = title
        for heading, body in sections:
            lines = body.splitlines() or [""]
            for i in range(0, len(lines), 5):
                slide = deck.slides.add_slide(deck.slide_layouts[1])
                slide.shapes.title.text = heading
                frame = slide.placeholders[1].text_frame
                frame.word_wrap = True
                for j, line in enumerate(lines[i : i + 5]):
                    p = frame.paragraphs[0] if j == 0 else frame.add_paragraph()
                    p.text = line
                    p.font.size = Pt(17)
        deck.save(output)
    elif extension == "pdf":
        from reportlab.lib import colors
        from reportlab.lib.pagesizes import A4
        from reportlab.lib.styles import ParagraphStyle
        from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer

        font = pdf_font()
        h = ParagraphStyle(
            "heading", fontName=font, fontSize=16, leading=23, textColor=colors.HexColor("#203550")
        )
        p = ParagraphStyle("body", fontName=font, fontSize=11, leading=17, wordWrap="CJK")
        elements = [Paragraph(escape(title), h), Spacer(1, 12)]
        for heading, body in sections:
            elements += [
                Paragraph(escape(heading), h),
                Paragraph(escape(body).replace("\n", "<br/>"), p),
                Spacer(1, 12),
            ]
        SimpleDocTemplate(output, pagesize=A4, title=title).build(elements)
    else:
        raise ValueError("Unsupported report format")
    return output.getvalue()
