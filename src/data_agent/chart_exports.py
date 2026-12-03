import re
from html import escape

import streamlit as st
from plotly.io import to_json
from plotly.offline import get_plotlyjs


def chart_html(figure):
    payload = to_json(figure).replace("<", "\\u003c")
    library = re.sub(r"</script", r"<\\/script", get_plotlyjs(), flags=re.IGNORECASE)
    return f"""<!doctype html>
<html lang="zh-CN"><meta charset="utf-8"><title>Data Agent 图表</title>
<style>body{{margin:0;padding:12px;font:16px system-ui}} button{{margin:4px;padding:6px 12px}}
#plot{{width:100%;min-height:360px}}</style>
<button id="png" type="button">下载 PNG</button>
<button id="svg" type="button">下载 SVG</button>
<div id="plot"></div>
<script>{library}</script>
<script type="application/json" id="figure">{payload}</script>
<script>
const spec = JSON.parse(document.getElementById("figure").textContent);
const chart = document.getElementById("plot");
Plotly.newPlot(chart, spec.data, spec.layout, {{responsive: true}}).then(() => {{
  for (const format of ["png", "svg"]) {{
    document.getElementById(format).addEventListener("click", () => {{
      Plotly.downloadImage(chart, {{format, filename: "data-agent-chart"}});
    }});
  }}
}});
</script></html>"""


def iframe_code(filename="data-agent-chart.html"):
    return (
        f'<iframe src="{escape(filename, quote=True)}" title="Data Agent 图表" '
        'width="100%" height="480" sandbox="allow-scripts allow-downloads" loading="lazy"></iframe>'
    )


def result_source(result):
    return result.get("source", {}) | {
        name: result[name] for name in ("query_id", "object_id", "dataset_id") if result.get(name)
    }


def chart_export_options(figure, key, *, settings=None, source=None):
    from .common import DataAgentError
    from .egress import EgressPolicy
    def authorize():
        if settings is None:
            raise DataAgentError("图表导出缺少当前账号与来源，请重新打开结果。")
        EgressPolicy(settings).download(source or {})
    try:
        authorize()
    except DataAgentError:
        st.caption("当前策略未开放图表导出。")
        return {"modeBarButtonsToRemove": ["toImage", "sendDataToCloud"], "displaylogo": False}
    def file_data():
        authorize()
        return chart_html(figure)
    with st.popover("图表导出"):
        image = st.radio("工具栏图片格式", ("PNG", "SVG"), horizontal=True, key=key + "_image")
        st.download_button(
            "下载交互式 HTML",
            file_data,
            "data-agent-chart.html",
            mime="text/html",
            key=key + "_html",
        )
        st.caption("将 HTML 放到宿主网页旁边，再粘贴嵌入代码。")
        st.code(iframe_code(), language="html")
    return {"toImageButtonOptions": {"format": image.lower(), "filename": "data-agent-chart"}}
