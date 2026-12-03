import csv
import io
import re

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE


def export_csv(columns, rows):
    def text_cell(value):
        if isinstance(value, str) and re.match(r"\s*[=+\-@]|[\t\r\n]", value):
            return "'" + value
        return value

    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow([text_cell(column) for column in columns])
    writer.writerows([text_cell(row.get(column)) for column in columns] for row in rows)
    return output.getvalue().encode("utf-8-sig")


def export_xlsx(columns, rows):
    book = Workbook(write_only=True)
    sheet = book.create_sheet("查询结果")

    def make_cell(value):
        if isinstance(value, str):
            cell = WriteOnlyCell(sheet, value=ILLEGAL_CHARACTERS_RE.sub("", value)[:32767])
            cell.data_type = "s"
            return cell
        return value

    sheet.append([make_cell(column) for column in columns])
    for row in rows:
        sheet.append([make_cell(row.get(column)) for column in columns])
    output = io.BytesIO()
    book.save(output)
    return output.getvalue()
