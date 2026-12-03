import networkx as nx
import plotly.graph_objects as go

COLORS = {
    "source_file": "#d0a366",
    "batch_group": "#8395b7",
    "table": "#729bad",
    "snapshot": "#2b8c78",
    "query": "#526fcb",
    "column": "#729bad",
    "output": "#526fcb",
    "control": "#d0a366",
}


def lineage_figure(data, selected=None):
    graph = nx.DiGraph()
    for node in data["nodes"]:
        graph.add_node(node["id"], **node)
    graph.add_edges_from((edge["source"], edge["target"]) for edge in data["edges"])
    layers = {}
    for id, item in graph.nodes(data=True):
        layers.setdefault(item.get("layer", 0), []).append(id)
    positions = {}
    for layer, ids in layers.items():
        for i, id in enumerate(sorted(ids)):
            positions[id] = (layer, (len(ids) - 1) / 2 - i)
    active = set(graph)
    if selected in graph:
        active = nx.ancestors(graph, selected) | nx.descendants(graph, selected) | {selected}
    fig = go.Figure()
    for edge in data["edges"]:
        a, b = edge["source"], edge["target"]
        if a not in positions or b not in positions:
            continue
        p1, p2 = positions[a], positions[b]
        highlighted = a in active and b in active
        fig.add_trace(
            go.Scatter(
                x=[p1[0], p2[0]],
                y=[p1[1], p2[1]],
                mode="lines",
                line={
                    "color": "#9baac1" if highlighted else "#e4e9ef",
                    "width": 1.7,
                    "dash": "dash" if edge["type"] in ("filter", "join") else "solid",
                },
                hoverinfo="skip",
                showlegend=False,
            )
        )
        fig.add_annotation(
            x=p1[0] + 0.7 * (p2[0] - p1[0]),
            y=p1[1] + 0.7 * (p2[1] - p1[1]),
            ax=p1[0] + 0.5 * (p2[0] - p1[0]),
            ay=p1[1] + 0.5 * (p2[1] - p1[1]),
            xref="x",
            yref="y",
            axref="x",
            ayref="y",
            showarrow=True,
            arrowhead=2,
            arrowsize=0.7,
            arrowwidth=1,
            arrowcolor="#9baac1",
        )
    ids = list(graph)
    labels = []
    for id in ids:
        label = graph.nodes[id].get("label", id)
        if graph.nodes[id].get("kind") == "source_file":
            label = label.replace("olist_", "").replace("_dataset", "")
        if len(label) > 32:
            label = label[:30] + "…"
        if "." in label and len(label) > 22:
            label = label.replace(".", ".<br>", 1)
        labels.append(label)
    fig.add_trace(
        go.Scatter(
            x=[positions[id][0] for id in ids],
            y=[positions[id][1] for id in ids],
            mode="markers+text",
            text=labels,
            textposition="top center",
            textfont={"size": 12},
            customdata=ids,
            ids=ids,
            marker={
                "size": [24 if id == selected else 17 for id in ids],
                "color": [
                    COLORS.get(graph.nodes[id].get("kind"), "#8395b7")
                    if id in active
                    else "#e0e5ec"
                    for id in ids
                ],
                "line": {"width": 2, "color": "white"},
            },
            hovertemplate="%{text}<br>%{customdata}<extra></extra>",
            showlegend=False,
        )
    )
    max_layer = max(layers, default=1)
    count = max((len(v) for v in layers.values()), default=1)
    span = max(2.5, (count - 1) / 2 + 0.8)
    fig.update_layout(
        height=max(540, min(1100, count * 36 + 100)),
        margin={"l": 55, "r": 75, "t": 60, "b": 30},
        paper_bgcolor="white",
        plot_bgcolor="white",
        dragmode="pan",
        xaxis={"visible": False, "range": [-0.55, max_layer + 0.7]},
        yaxis={"visible": False, "range": [-span, span]},
        clickmode="event+select",
        uirevision="lineage",
    )
    return fig
