"""Manage immutable semantic versions and bind their tables to authorized snapshots."""

import json
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Timer

import duckdb

from .access import Grant, PolicyStore, projected_asset
from .access import sql_identifier as ident
from .catalog import Catalog
from .catalog_sessions import catalog_operation
from .cohort_query import CohortRequest, compile_cohorts
from .common import DataAgentError, digest, now, uid
from .identity import require_role
from .join_planner import JoinRequest, compile_join, native_joins
from .latency import timed
from .pipeline import ALLOWED_TABLES, checked_path
from .query_policy import sandbox_config
from .semantic_model import (
    CompiledKPI,
    KPIRequest,
    Relationship,
    SemanticModel,
    compile_kpi,
    family,
)


@dataclass(frozen=True)
class BoundModel:
    anchor: dict
    tables: dict
    stamps: list

    @property
    def managed(self):
        return self.anchor["metric_version"] == "managed_v1"

    @property
    def pins(self):
        return {alias: record["snapshot_id"] for alias, (record, _) in self.tables.items()}

    @contextmanager
    def connect(self, settings, used=None):
        """Native names map to a read-only database; asset aliases are authorized Arrow inputs."""
        config = sandbox_config(settings)
        with (
            duckdb.connect(config=config)
            if self.managed
            else duckdb.connect(
                str(checked_path(settings, self.anchor["relative_path"])),
                read_only=True,
                config=config,
            )
        ) as con:
            if self.managed:
                size = 0
                for alias, (snapshot, grant) in self.tables.items():
                    if used is not None and alias not in used:
                        continue
                    if grant is None:
                        columns = list(json.loads(snapshot["manifest_json"])["columns"])
                        grant = Grant(columns=columns)
                    table = projected_asset(settings, snapshot, grant)
                    size += table.nbytes
                    if size > 64_000_000:
                        raise DataAgentError("语义模型使用的资产共超过 64 MB，请缩小数据范围。")
                    con.register(alias, table)
            yield con


def schema_on(con, aliases):
    return {
        alias: {
            col: kind
            for col, kind, *_ in con.execute(f"DESCRIBE {ident(alias)}").fetchall()
            if not col.startswith("_")
        }
        for alias in aliases
    }


def duplicate_key(con, table, keys):
    fields = ", ".join(map(ident, keys))
    usable = " AND ".join(f"{ident(key)} IS NOT NULL" for key in keys)
    return (
        con.execute(
            f"SELECT 1 FROM {ident(table)} WHERE {usable} "
            f"GROUP BY {fields} HAVING count(*) > 1 LIMIT 1"
        ).fetchone()
        is not None
    )


def check_iso_dates(con, ref):
    alias, column = ref.split(".")
    field = ident(column)
    if con.execute(
        f"SELECT 1 FROM {ident(alias)} WHERE {field} IS NOT NULL AND "
        f"(NOT regexp_full_match({field}, '[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}') "
        f"OR try_cast({field} AS DATE) IS NULL) LIMIT 1"
    ).fetchone():
        raise DataAgentError(f"{ref} 包含无效日期，文本日期必须为有效的 YYYY-MM-DD。")


def check_relationships(con, edges):
    for edge in edges:
        right = [key[1] for key in edge.keys]
        if duplicate_key(con, edge.right, right):
            raise DataAgentError(f"目标表 {edge.right} 的键不唯一，已阻止关联以免重复计数。")
        if edge.cardinality == "one_to_one":
            if duplicate_key(con, edge.left, [key[0] for key in edge.keys]):
                raise DataAgentError(f"源表 {edge.left} 的键不唯一，无法作为一对一关系。")


def key_candidates(con, schema):
    candidates, checked = [], 0
    declared = set()
    for child, parent, left, right in con.execute(
        """SELECT table_name,referenced_table,constraint_column_names,referenced_column_names
           FROM duckdb_constraints() WHERE constraint_type='FOREIGN KEY'
           ORDER BY table_name,constraint_index"""
    ).fetchall():
        if child not in schema or parent not in schema or child == parent:
            continue
        if (
            not 1 <= len(left) == len(right) <= 4
            or not set(left) <= schema[child].keys()
            or not set(right) <= schema[parent].keys()
        ):
            continue
        relation = Relationship(left=child, right=parent, keys=list(zip(left, right, strict=True)))
        candidates.append(
            {"relationship": relation, "source": "declared", "matched": None, "non_null": None}
        )
        declared.add((child, parent, tuple(relation.keys)))
    for child in sorted(schema):
        for parent in sorted(set(schema) - {child}):
            pairs = set()
            for column in schema[child]:
                if column in schema[parent] and column.endswith(("_id", "_key")):
                    pairs.add((column, column))
                stem = parent.removesuffix("s")
                if column in {f"{stem}_id", f"{stem}_key"}:
                    pairs.update((column, key) for key in ("id", "key") if key in schema[parent])
            for left, right in sorted(pairs):
                if (child, parent, ((left, right),)) in declared:
                    continue
                a, b = family(schema[child][left]), family(schema[parent][right])
                if a != b or a in ("nested", "other"):
                    continue
                if checked >= 24:
                    return candidates
                checked += 1
                if duplicate_key(con, parent, [right]):
                    continue
                total, matches = con.execute(
                    f"SELECT count(*), count(p.{ident(right)}) "
                    f"FROM {ident(child)} c LEFT JOIN {ident(parent)} p "
                    f"ON c.{ident(left)}=p.{ident(right)} WHERE c.{ident(left)} IS NOT NULL"
                ).fetchone()
                if total and matches * 100 >= total * 95:
                    candidates.append(
                        {
                            "relationship": Relationship(
                                left=child, right=parent, keys=[(left, right)]
                            ),
                            "source": "observed",
                            "matched": matches,
                            "non_null": total,
                        }
                    )
    return candidates


@dataclass(frozen=True)
class GovernancePlan:
    dataset: str
    revision: str
    request: KPIRequest | JoinRequest | CohortRequest
    bound: BoundModel
    compiled: CompiledKPI
    definition: dict
    field_types: dict

    @property
    def used(self):
        return {self.definition["root"], *(edge.right for edge in self.compiled.edges)}

    def trace(self):
        return {
            "revision": self.revision,
            "request": self.request.model_dump(mode="json"),
            "sources": self.bound.pins,
            "used_tables": sorted(self.used),
            "metric": self.compiled.key,
            "definition": self.definition,
            "metrics": sorted(self.compiled.metrics),
            "concepts": sorted(self.compiled.concepts),
            "fields": sorted(self.compiled.fields),
            "field_types": self.field_types,
            "join": isinstance(self.request, JoinRequest),
            "relationships": [edge.model_dump(mode="json") for edge in self.compiled.edges],
            "labels": self.compiled.labels,
        }


class GovernedSemantics:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.policy = PolicyStore(self.catalog)

    def release(self, dataset):
        rows = self.catalog.select(
            "SELECT stable,canary,percent FROM governed_semantic_release WHERE dataset_id=?",
            [dataset],
        )
        return rows[0] if rows else {"stable": None, "canary": None, "percent": 0}

    def active(self, dataset):
        state = self.release(dataset)
        bucket = int(digest(self.settings.actor.encode())[:8], 16) % 100
        return state["canary"] if bucket < state["percent"] else state["stable"]

    def _model(self, dataset, revision):
        rows = self.catalog.select(
            "SELECT document_json FROM governed_semantic_versions WHERE dataset_id=? AND revision=?",
            [dataset, revision],
        )
        if not rows:
            raise DataAgentError("该语义版本不属于当前数据集或工作区。")
        return SemanticModel.model_validate_json(rows[0]["document_json"])

    def versions(self, dataset):
        require_role(self.settings, "admin")
        return self.catalog.select(
            """SELECT revision,parent,actor,created_at FROM governed_semantic_versions
               WHERE dataset_id=? ORDER BY created_at DESC""",
            [dataset],
        )

    def draft(self, dataset, revision):
        require_role(self.settings, "admin")
        return self._model(dataset, revision)

    def bind(self, dataset, tables, *, snapshot_id=None, pins=None):
        anchor = self.catalog.snapshot(snapshot_id) if snapshot_id else self.catalog.latest(dataset)
        if not anchor or anchor["dataset_id"] != dataset:
            raise DataAgentError("没有与当前模型匹配的发布快照。")
        if pins is not None and pins.keys() != tables.keys():
            raise DataAgentError("语义查询的来源快照记录不完整。")
        managed = anchor["metric_version"] == "managed_v1"
        pairs, stamps = {}, []
        if managed:
            if dataset not in tables.values() or len(set(tables.values())) != len(tables):
                raise DataAgentError("资产模型必须包含当前资产，且每个发布资产只能登记一次。")
            rules = self.policy.rules()
            for alias, asset in tables.items():
                if not asset.startswith("asset_"):
                    raise DataAgentError("资产模型只允许使用已发布的数据资产。")
                access = self.policy.authorize(asset, rules=rules)
                record = (
                    self.catalog.snapshot(pins[alias])
                    if pins is not None
                    else anchor
                    if asset == dataset
                    else self.catalog.latest(asset)
                )
                if (
                    not record
                    or record["dataset_id"] != asset
                    or record["metric_version"] != "managed_v1"
                    or asset == dataset
                    and record["snapshot_id"] != anchor["snapshot_id"]
                ):
                    raise DataAgentError("来源资产快照不存在或与登记不符。")
                pairs[alias] = (record, access.grant)
                stamps.append(access.stamp)
        else:
            for alias, source in tables.items():
                if (
                    alias != source
                    or source not in ALLOWED_TABLES
                    or pins is not None
                    and pins[alias] != anchor["snapshot_id"]
                ):
                    raise DataAgentError("Olist 模型仅可登记当前快照的表名，不能引用其他来源。")
                pairs[alias] = (anchor, None)
        return BoundModel(anchor, pairs, stamps)

    @contextmanager
    def _inspect(self, bound):
        with bound.connect(self.settings) as con:
            timer = Timer(self.settings.query_timeout, con.interrupt)
            timer.daemon = True
            timer.start()
            try:
                yield con, schema_on(con, bound.tables)
            except duckdb.Error as exc:
                raise DataAgentError(
                    "读取语义模型字段或检查键失败，请核对表、字段和资源限制。"
                ) from exc
            finally:
                timer.cancel()
                timer.join()

    def inspect(self, dataset, tables, *, suggestions=False):
        require_role(self.settings, "admin")
        model = SemanticModel(tables=tables)
        bound = self.bind(dataset, model.tables)
        with self._inspect(bound) as (con, schema):
            return schema, key_candidates(con, schema) if suggestions else []

    def _validated(self, dataset, model):
        bound = self.bind(dataset, model.tables)
        with self._inspect(bound) as (con, schema):
            model.check_schema(schema)
            check_relationships(con, model.relationships)
            dates = set()
            for key, kpi in model.kpis.items():
                compiled = compile_kpi(
                    model, KPIRequest(kpi=key, date_grain="day" if kpi.date_field else None), schema
                )
                if compiled.text_date:
                    dates.add(compiled.text_date)
            for ref in dates:
                check_iso_dates(con, ref)

    def save(self, dataset, model):
        require_role(self.settings, "admin")
        model = SemanticModel.model_validate(model)
        self._validated(dataset, model)
        revision, parent = uid("semantic_model"), self.active(dataset)
        with self.catalog.connect() as con:
            con.execute("BEGIN")
            con.execute(
                "INSERT INTO governed_semantic_versions VALUES (?,?,?,?,?,?)",
                [revision, dataset, parent, self.settings.actor, model.model_dump_json(), now()],
            )
            self.catalog.event(
                "save_governed_semantics", revision, {"dataset": dataset}, connection=con
            )
            con.execute("COMMIT")
        return revision

    def publish(self, dataset, revision, percent=100):
        require_role(self.settings, "admin")
        if type(percent) is not int or not 1 <= percent <= 100:
            raise DataAgentError("发布比例须为 1 至 100。")
        if revision is not None:
            self._validated(dataset, self._model(dataset, revision))
        if revision is None and percent != 100:
            raise DataAgentError("停用模型只允许全量生效。")
        with self.catalog.connect() as con:
            con.execute("BEGIN")
            row = con.execute(
                "SELECT stable FROM governed_semantic_release WHERE dataset_id=?", [dataset]
            ).fetchone()
            stable = revision if percent == 100 else row[0] if row else None
            canary = None if percent == 100 else revision
            con.execute(
                """INSERT INTO governed_semantic_release VALUES (?,?,?,?)
                   ON CONFLICT(dataset_id) DO UPDATE SET stable=excluded.stable,
                   canary=excluded.canary,percent=excluded.percent""",
                [dataset, stable, canary, 0 if percent == 100 else percent],
            )
            self.catalog.event(
                "publish_governed_semantics",
                revision or dataset,
                {"dataset": dataset, "stable": stable, "canary": canary, "percent": percent},
                connection=con,
            )
            con.execute("COMMIT")

    def _visible_schema(self, bound):
        # Read only schema on assets: avoid copying data merely to display a model or compile SQL.
        if not bound.managed:
            with self._inspect(bound) as (_, schema):
                return schema
        output = {}
        for alias, (record, grant) in bound.tables.items():
            manifest = json.loads(record["manifest_json"])
            fields = manifest["columns"]
            if grant and not (set(grant.columns) | set(grant.where_equals)) <= fields.keys():
                raise DataAgentError("这个历史版本与当前行列规则不兼容。")
            with duckdb.connect(
                str(checked_path(self.settings, record["relative_path"])),
                read_only=True,
                config=sandbox_config(self.settings),
            ) as con:
                visible = schema_on(con, ["asset_data"])["asset_data"]
            output[alias] = {
                k: v for k, v in visible.items() if grant is None or k in grant.columns
            }
        return output

    @catalog_operation
    @timed("governed_semantics.summary")
    def summary(self, dataset, snapshot_id=None):
        revision = self.active(dataset)
        if not revision:
            return None
        model = self._model(dataset, revision)
        try:
            bound = self.bind(dataset, model.tables, snapshot_id=snapshot_id)
            model = self._authorized_model(model, self._visible_schema(bound))
            self.policy.check(bound.stamps)
        except DataAgentError:
            return None
        return {
            "revision": revision,
            "tables": model.tables,
            "concepts": {key: item.model_dump() for key, item in model.concepts.items()},
            "kpis": {key: item.model_dump(mode="json") for key, item in model.kpis.items()},
            "relationships": [edge.model_dump() for edge in model.relationships],
        }

    @staticmethod
    def _authorized_model(model, schema):
        """Hide unavailable definitions without blocking unrelated authorized KPIs.

        Validate the whole model when publishing; at read time the effective schema
        can be narrower. Hidden filters and dependency KPIs are also unavailable.
        """
        def visible(ref):
            table, column = ref.split(".")
            return column in schema.get(table, {})

        concepts = {
            key: item.model_copy(deep=True)
            for key, item in model.concepts.items() if visible(item.field)
        }
        for item in concepts.values():
            if item.parent not in concepts:
                item.parent = None
        allowed = {}

        def readable(key):
            if key in allowed:
                return allowed[key]
            item = model.kpis[key]
            refs = [f.field for f in item.filters]
            refs += [ref for ref in (item.field, item.date_field) if ref]
            ok = item.root in schema and all(map(visible, refs))
            ok = ok and all(readable(child) for child in item.operands or ())
            allowed[key] = ok
            return ok

        projected = model.model_copy(update={
            "concepts": concepts,
            "kpis": {key: item for key, item in model.kpis.items() if readable(key)},
            "relationships": [edge for edge in model.relationships if all(
                visible(f"{edge.left}.{left}") and visible(f"{edge.right}.{right}")
                for left, right in edge.keys
            )],
        })
        projected.check_schema(schema)
        return projected

    @catalog_operation
    @timed("governed_semantics.plan")
    def plan(self, dataset, request, *, snapshot_id=None, resume=None):
        join = (
            isinstance(request, JoinRequest) or isinstance(request, dict) and "columns" in request
        )
        cohort = isinstance(request, CohortRequest) or isinstance(request, dict) and "entity" in request
        revision = resume["revision"] if resume else self.active(dataset)
        if (join or cohort) and not revision and not dataset.startswith("asset_"):
            revision = "native_joins"
        if not revision:
            raise DataAgentError("当前数据集未发布通用语义模型。")
        if revision == "native_joins" and (join or cohort):
            from .semantic_workspace import WorkspaceSemantics

            model = (
                SemanticModel.model_validate(resume["definition"]["native_model"])
                if resume
                else native_joins(WorkspaceSemantics(self.settings).get()[3])
            )
        else:
            model = self._model(dataset, revision)
        bound = self.bind(
            dataset,
            model.tables,
            snapshot_id=snapshot_id,
            pins=resume["sources"] if resume else None,
        )
        schema = self._visible_schema(bound)
        model = self._authorized_model(model, schema)
        if join:
            request = JoinRequest.model_validate(request)
            compiled, kind = compile_join(model, request, schema)
            definition = {
                "root": request.root,
                "label": "关联查询",
                "precision": 2,
                "join_kind": kind,
            }
        elif cohort:
            request = CohortRequest.model_validate(request)
            compiled = compile_cohorts(model, request, schema)
            definition = {"root": request.root, "label": "多跳人群推理", "precision": 0}
        else:
            request = KPIRequest.model_validate(request)
            compiled = compile_kpi(model, request, schema)
            definition = model.kpis[compiled.key].model_dump(mode="json")
        if revision == "native_joins":
            definition["native_model"] = model.model_dump(mode="json")
        self.policy.check(bound.stamps)
        return GovernancePlan(
            dataset,
            revision,
            request,
            bound,
            compiled,
            definition,
            {
                field: schema[alias][column]
                for field in compiled.fields
                for alias, column in [field.split(".")]
            },
        )

    def _downstream(self, query_ids):
        if not query_ids:
            return []

        def ids(value):
            if isinstance(value, str):
                return {value} & query_ids
            if isinstance(value, dict):
                value = list(value.values())
            return set().union(*(ids(v) for v in value)) if isinstance(value, list) else set()

        downstream = []
        from .object_access import ObjectAccess
        objects = ObjectAccess(self.catalog)
        for label, sql in [
            ("报告", "SELECT report_id AS id,title,references_json AS refs FROM reports"),
            (
                "个人看板",
                "SELECT dashboard_id AS id,title,queries_json AS refs FROM personal_dashboards",
            ),
            ("联动视图", "SELECT view_id AS id,title,to_json(query_id) AS refs FROM board_views"),
            ("工作流", "SELECT workflow_id AS id,title,state_json AS refs FROM workflows WHERE actor=?"),
        ]:
            for row in self.catalog.select(sql, [self.settings.actor] if label == "工作流" else None):
                if label != "工作流" and not objects.visible(row["id"]):
                    continue
                if matched := ids(json.loads(row.pop("refs"))):
                    downstream.append(row | {"类型": label, "查询": sorted(matched)})
        return downstream

    def impact(self, dataset, revision):
        require_role(self.settings, "admin")
        stable = self.release(dataset)["stable"]
        before = self._model(dataset, stable) if stable else None
        after = self._model(dataset, revision) if revision else None

        def changes(attribute):
            a = getattr(before, attribute, {})
            b = getattr(after, attribute, {})
            return {key for key in a.keys() | b.keys() if a.get(key) != b.get(key)}

        metrics, concepts, tables = changes("kpis"), changes("concepts"), changes("tables")
        for model in (before, after):
            if model:
                metrics.update(key for key in model.kpis if model.dependencies(key) & metrics)
                for key in model.concepts:
                    parent = model.concepts[key].parent
                    while parent:
                        if parent in concepts:
                            concepts.add(key)
                            break
                        parent = model.concepts[parent].parent

        def edges(model):
            return (
                {tuple(sorted((r.left, r.right))): r for r in model.relationships} if model else {}
            )

        a, b = edges(before), edges(after)
        relations = {edge for edge in a.keys() | b.keys() if a.get(edge) != b.get(edge)}
        affected = []
        for row in self.catalog.select(
            """SELECT query_id,created_at,context_json FROM queries
               WHERE dataset_id=? AND status='succeeded' ORDER BY created_at DESC""",
            [dataset],
        ):
            trace = json.loads(row.pop("context_json")).get("_governed")
            if not trace:
                continue
            why = []
            if set(trace["metrics"]) & metrics:
                why.append("KPI")
            if set(trace["concepts"]) & concepts:
                why.append("术语")
            if set(trace["used_tables"]) & tables:
                why.append("来源表")
            used_edges = {tuple(sorted((r["left"], r["right"]))) for r in trace["relationships"]}
            route_changed = bool(used_edges & relations)
            if relations and after and not why and not route_changed:
                schema = {}
                for field, typ in trace.get("field_types", {}).items():
                    table, column = field.split(".")
                    schema.setdefault(table, {})[column] = typ
                try:
                    compiled = compile_kpi(
                        after, KPIRequest.model_validate(trace["request"]), schema
                    )
                    route_changed = [r.model_dump(mode="json") for r in compiled.edges] != trace[
                        "relationships"
                    ]
                except (DataAgentError, ValueError):
                    route_changed = True
            if route_changed:
                why.append("关联路径")
            if why:
                affected.append(row | {"metric": trace["metric"], "原因": "、".join(why)})
        return {
            "baseline": stable,
            "candidate": revision,
            "kpis": sorted(metrics),
            "concepts": sorted(concepts),
            "tables": sorted(tables),
            "relationships": [" ↔ ".join(r) for r in sorted(relations)],
            "query_count": len(affected),
            "queries": affected,
            "downstream": self._downstream({q["query_id"] for q in affected}),
        }
