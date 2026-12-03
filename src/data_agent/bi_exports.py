from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile

from .common import dumps
from .skill_exports import export_csv

POWER_QUERY = """let
    Folder = "C:\\data-agent-export",
    Source = Csv.Document(File.Contents(Folder & "\\query-result.csv"),
        [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
    Result = Table.PromoteHeaders(Source, [PromoteAllScalars=true])
in
    Result
"""


def bi_package(columns, rows):
    output = BytesIO()
    with ZipFile(output, "w", ZIP_DEFLATED) as bundle:
        bundle.writestr("query-result.csv", export_csv(columns, rows))
        bundle.writestr("power-query.pq", POWER_QUERY)
        bundle.writestr(
            "tableau-text.json",
            dumps(
                {
                    "connector": "Text File",
                    "file": "query-result.csv",
                    "encoding": "UTF-8",
                    "delimiter": ",",
                    "header_row": True,
                }
            ),
        )
        bundle.writestr("columns.json", dumps({"columns": columns, "row_count": len(rows)}))
        bundle.writestr(
            "使用说明.txt",
            "Tableau 从「文本文件」连接 query-result.csv。字段设置见 tableau-text.json。\n"
            "Power BI 可直接导入 UTF-8 CSV，或在 Power Query 高级编辑器粘贴 power-query.pq，"
            "再将 Folder 改为解压目录。\n",
        )
    return output.getvalue()
