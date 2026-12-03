from urllib.parse import urlencode, urlsplit, urlunsplit

from .analysis import resolve_result
from .catalog import Catalog
from .charts import classify_columns
from .common import DataAgentError, now, uid
from .object_access import ObjectAccess


def board_link(view_id, url=None):
    query = urlencode({"board_view": view_id})
    if url:
        parts = urlsplit(url)
        if parts.scheme in ("http", "https"):
            return urlunsplit((parts.scheme, parts.netloc, parts.path, query, ""))
    return "?" + query


def validate_view(result, dimension, group):
    _, categories, numbers = classify_columns(result["rows"], result["columns"])
    groups = set(categories.get(dimension, ())) - {None}
    if len(groups) < 2 or not numbers or (group is not None and group not in groups):
        raise DataAgentError("联动维度或分组在该查询结果中不可用。")


class BoardViews:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.access = ObjectAccess(self.catalog)

    def save(self, title, query_id, dimension, group=None, *, shared=False):
        title = title.strip()
        if not 1 <= len(title) <= 120 or not query_id.startswith("query_"):
            raise DataAgentError("请填写视图名称并选择已完成的查询。")
        result = resolve_result(self.settings, query_id)
        validate_view(result, dimension, group)
        view_id = uid("board")
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                "INSERT INTO board_views VALUES (?,?,?,?,?,?,?,?)",
                [view_id, self.settings.actor, title, query_id, dimension, group, now(), shared],
            )
            self.access.register(connection, view_id, "board_view", workspace=shared)
            self.catalog.event(
                "save_board_view", view_id, {"shared": shared}, connection=connection
            )
            connection.execute("COMMIT")
        return view_id

    def list(self):
        visible = []
        for row in self.catalog.select(
            "SELECT view_id,title FROM board_views ORDER BY created_at DESC LIMIT 100"
        ):
            if self.access.visible(row["view_id"]):
                try:
                    self.get(row["view_id"])
                    visible.append(row)
                except DataAgentError:
                    pass
        return visible

    def get(self, view_id):
        self.access.require(view_id)
        records = self.catalog.select(
            "SELECT * FROM board_views WHERE view_id=?",
            [view_id],
        )
        if not records:
            raise DataAgentError("该联动视图不存在或当前账号无权访问。")
        view = records[0]
        result = resolve_result(self.settings, view["query_id"])
        validate_view(result, view["dimension"], view["group_value"])
        result["source"]["object_id"] = view_id
        return view, result

    def share(self, view_id, shared):
        self.access.share(view_id, workspace=shared)
