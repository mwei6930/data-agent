import json
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlsplit

import httpx
from filelock import Timeout

from .access import PolicyStore
from .catalog import Catalog
from .common import DataAgentError, dumps
from .identity import require_role
from .metadata_search import rank_assets
from .postgres_store import workspace_lock


def text(value, limit=500):
    return str(value or "").strip()[:limit]


def configured(settings):
    try:
        sources = json.loads(settings.metadata_sources or "{}")
        if not isinstance(sources, dict):
            raise ValueError
        return {
            name: item
            for name, item in sources.items()
            if item.get("tenant", "") == settings.tenant
            and item.get("provider") in ("datahub", "openmetadata")
        }
    except (ValueError, AttributeError) as exc:
        raise DataAgentError("元数据来源配置无效。") from exc


def read_json(client, url, token, params=None, *, payload=None):
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname or parts.username or parts.fragment:
        raise DataAgentError("元数据端点必须使用 HTTPS。")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    with client.stream("POST" if payload else "GET", url, headers=headers, params=params, json=payload) as response:
        response.raise_for_status()
        body = bytearray()
        for chunk in response.iter_bytes():
            body.extend(chunk)
            if len(body) > 2_000_000:
                raise DataAgentError("元数据响应超过大小上限。")
    value = json.loads(body)
    if not isinstance(value, dict):
        raise DataAgentError("元数据端点未返回对象。")
    return value


def normalize_openmetadata(payload, lineage):
    tags = payload.get("tags") or []
    nodes = {item.get("id"): item for item in lineage.get("nodes") or []}
    upstream = [
        text(
            nodes.get(edge.get("fromEntity"), {}).get("fullyQualifiedName")
            or edge.get("fromEntity")
        )
        for edge in (lineage.get("upstreamEdges") or [])[:50]
    ]
    return {
        "name": text(payload.get("fullyQualifiedName") or payload.get("name")),
        "description": text(payload.get("description")),
        "columns": [
            {
                "name": text(c.get("name"), 150),
                "type": text(c.get("dataType"), 80),
                "description": text(c.get("description"), 300),
            }
            for c in payload.get("columns", [])[:250]
        ],
        "tags": [
            text(tag.get("tagFQN"), 150) for tag in tags[:50] if tag.get("source") != "Glossary"
        ],
        "terms": [
            text(tag.get("tagFQN"), 150) for tag in tags[:50] if tag.get("source") == "Glossary"
        ],
        "upstream": upstream,
    }


def normalize_datahub(payload, identifier):
    aspects = payload.get("aspects", payload)
    if isinstance(aspects, list):
        aspects = {item["name"]: item.get("value", {}) for item in aspects}

    def value(name):
        aspect = aspects.get(name, {})
        return aspect.get("value", aspect)

    properties, schema = value("datasetProperties"), value("schemaMetadata")
    return {
        "name": text(properties.get("name") or schema.get("schemaName") or identifier),
        "description": text(properties.get("description")),
        "columns": [
            {
                "name": text(c.get("fieldPath"), 150),
                "type": text(c.get("nativeDataType"), 80),
                "description": text(c.get("description"), 300),
            }
            for c in schema.get("fields", [])[:250]
        ],
        "tags": [text(tag.get("tag"), 150) for tag in value("globalTags").get("tags", [])[:50]],
        "terms": [
            text(term.get("urn"), 150) for term in value("glossaryTerms").get("terms", [])[:50]
        ],
        "upstream": [
            text(x.get("dataset")) for x in value("upstreamLineage").get("upstreams", [])[:50]
        ],
    }


def tokens(value):
    words = re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]+", value.casefold())
    return {
        term
        for word in words
        for term in (
            [word, *(word[i : i + 2] for i in range(len(word) - 1))]
            if re.match(r"[\u3400-\u9fff]", word)
            else [word]
        )
    }


def discover_items(client, source):
    base = source["base_url"].rstrip("/")
    token = source.get("token")
    maximum = max(1, min(100, int(source.get("discovery_limit", 100))))
    offset, after, found, seen = 0, None, [], set()
    while len(found) < maximum and offset < 120:
        take = min(20, maximum - len(found))
        if source["provider"] == "openmetadata":
            params = {"limit": take, "fields": "tags"}
            if source.get("database_schema"):
                params["databaseSchema"] = source["database_schema"]
            if after:
                params["after"] = after
            payload = read_json(client, f"{base}/api/v1/tables", token, params)
            items = [row["fullyQualifiedName"] for row in payload["data"]]
            cursor = (payload.get("paging") or {}).get("after")
            done = not cursor or cursor == after
            after = cursor
        else:
            payload = read_json(client, f"{base}/api/graphql", token, payload={
                "query": """query Discover($input: SearchInput!) {
                  search(input: $input) { total searchResults { entity { urn } } }
                }""",
                "variables": {"input": {"type": "DATASET", "query": source.get("discovery_query", "*"),
                                        "start": offset, "count": take}},
            })
            if payload.get("errors"):
                raise DataAgentError("DataHub 目录发现请求失败。")
            page = payload["data"]["search"]
            items = [row["entity"]["urn"] for row in page["searchResults"]]
            done = offset + len(items) >= page["total"]
        offset += max(len(items), 1)
        for identifier in items:
            if isinstance(identifier, str) and identifier and identifier not in seen:
                seen.add(identifier)
                found.append({
                    "id": identifier,
                    "dataset": source.get("dataset_map", {}).get(identifier, ""),
                })
        if done or not items:
            break
    return found[:maximum]


class MetadataStore:
    def __init__(self, settings, transport=None):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.transport = transport

    def _item(self, client, source, item):
        base, identifier = source["base_url"].rstrip("/"), item["id"]
        token = source.get("token")
        encoded = quote(identifier, safe="")
        if source["provider"] == "datahub":
            payload = read_json(client, f"{base}/openapi/v3/entity/dataset/{encoded}", token)
            entry = normalize_datahub(payload, identifier)
        else:
            payload = read_json(
                client, f"{base}/api/v1/tables/name/{encoded}", token, {"fields": "tags"}
            )
            id = quote(payload["id"], safe="")
            lineage = read_json(
                client, f"{base}/api/v1/lineage/table/{id}", token, {"downstreamDepth": 0}
            )
            entry = normalize_openmetadata(payload, lineage)
        entry["quality"] = None
        if quality := item.get("quality_url"):
            # A separate credential prevents the catalog token going to the quality service.
            validation = read_json(client, quality, item.get("quality_token"))
            if type(validation.get("success")) is not bool:
                raise DataAgentError("质量结果缺少布尔状态。")
            entry["quality"] = "passed" if validation["success"] else "warning"
        return entry

    def sync(self, *, force=False, instant=None, discover=False, source_name=None, before_commit=None):
        require_role(self.settings, "admin")
        instant = instant or datetime.now(timezone.utc)
        jobs = configured(self.settings)
        results = []
        try:
            with workspace_lock(self.settings,".metadata.lock",timeout=0):
                for name, config in jobs.items():
                    if source_name is not None and name != source_name:
                        continue
                    previous = self.catalog.select(
                        "SELECT * FROM metadata_sync WHERE source=?", [name]
                    )
                    interval = max(1, min(1440, int(config.get("interval_minutes", 60))))
                    if (
                        previous
                        and not force
                        and instant
                        < datetime.fromisoformat(previous[0]["attempted_at"])
                        + timedelta(minutes=interval)
                    ):
                        continue
                    status, count = self._sync_source(name, config, instant, discover=discover, before_commit=before_commit)
                    results.append({"source": name, "status": status, "assets": count})
        except Timeout:
            return []
        return results

    def _sync_source(self, name, config, instant, *, discover=False, before_commit=None):
        status, entries = "failed", []
        try:
            with httpx.Client(
                transport=self.transport, timeout=10, follow_redirects=False
            ) as client:
                items = config.get("items", [])
                if discover or config.get("discover") or not items:
                    manual = {item["id"]: item for item in items}
                    found = {item["id"]: item for item in discover_items(client, config)}
                    items = list((manual | {key: val for key, val in found.items() if key not in manual}).values())
                for item in items[:100]:
                    entry = self._item(client, config, item)
                    entries.append(
                        [name, item["id"], item["dataset"], dumps(entry), instant.isoformat()]
                    )
            status = "succeeded"
        except (httpx.HTTPError, DataAgentError, ValueError, KeyError, TypeError, AttributeError):
            pass
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            if status == "succeeded":
                connection.execute("DELETE FROM metadata_entries WHERE source=?", [name])
                if entries:
                    connection.executemany(
                        "INSERT INTO metadata_entries VALUES (?,?,?,?,?)", entries
                    )
            connection.execute(
                """INSERT INTO metadata_sync VALUES (?,?,?) ON CONFLICT(source) DO UPDATE
                   SET attempted_at=excluded.attempted_at,status=excluded.status""",
                [name, instant.isoformat(), status],
            )
            if before_commit:
                before_commit()
            connection.execute("COMMIT")
        return status, len(entries) if status == "succeeded" else 0

    def search(self, query="", *, dataset_id=None):
        active = configured(self.settings)
        policies = PolicyStore(self.catalog)
        rules = policies.rules()
        matches = []
        for row in self.catalog.select(
            "SELECT * FROM metadata_entries ORDER BY synced_at DESC LIMIT 1000"
        ):
            dataset = row["dataset_id"]
            if row["source"] not in active or (dataset_id is not None and dataset != dataset_id):
                continue
            if dataset in rules or (not dataset and self.settings.role != "admin"):
                # Scoped datasets may have hidden fields. Unmapped entries require admin review.
                continue
            entry = json.loads(row["content_json"]) | {
                "dataset_id": dataset,
                "synced_at": row["synced_at"],
            }
            matches.append(entry)
        matches.extend(self.local_entries(dataset_id=dataset_id))
        return rank_assets(query, matches, tokens)[:30]

    def local_entries(self, *, dataset_id=None):
        """Discover latest published assets; never return source samples or row counts.

        Unlike external catalog snapshots, local manifests have a direct mapping
        to enforceable columns. Resolve authorization on every call, including
        after revocation, before ranking or exposing any field descriptions.
        """
        policies = PolicyStore(self.catalog)
        rules = policies.rules()
        seen, entries = set(), []
        rows = self.catalog.select(
            "SELECT dataset_id,snapshot_id,manifest_json,created_at FROM snapshots "
            "WHERE metric_version='managed_v1' ORDER BY created_at DESC LIMIT 2000"
        )
        for row in rows:
            dataset = row["dataset_id"]
            if dataset in seen or (dataset_id is not None and dataset != dataset_id):
                continue
            seen.add(dataset)
            try:
                access = policies.authorize(dataset, rules=rules)
                manifest = json.loads(row["manifest_json"])
                fields = manifest["columns"]
                if access.grant:
                    visible = set(access.grant.columns)
                    if not (visible | set(access.grant.where_equals)) <= fields.keys():
                        continue
                else:
                    visible = set(fields)
                annotation = manifest.get("source", {}).get("catalog", {})
                profile = manifest.get("quality", {}).get("profile", {})
                entry = {
                    "id": dataset,
                    "name": text(annotation.get("label") or dataset, 150),
                    "description": text(annotation.get("description")),
                    "terms": [text(v, 100) for v in annotation.get("terms", [])[:30]],
                    "tags": [text(v, 100) for v in annotation.get("tags", [])[:30]],
                    "columns": [
                        {"name": name,
                         "description": text(profile.get(name, {}).get("description") or original),
                         "type": text(profile.get(name, {}).get("type"), 80)}
                        for name, original in fields.items() if name in visible
                    ],
                    "upstream": [], "quality": None, "dataset_id": dataset,
                    "synced_at": row["created_at"], "source": "local",
                    "snapshot_id": row["snapshot_id"],
                }
                policies.check([access.stamp])
                entries.append(entry)
            except (DataAgentError, KeyError, ValueError, TypeError, AttributeError):
                continue
        return entries

    def quality_warnings(self, dataset_id):
        return [
            entry["name"]
            for entry in self.search(dataset_id=dataset_id)
            if entry["quality"] == "warning"
        ]


def show_metadata(settings):
    import streamlit as st

    st.title("数据目录")
    st.caption("发现本地已发布资产，也可同步外部目录；仅展示当前账号可见的资产和字段。")
    try:
        service = MetadataStore(settings)
        if settings.role == "admin":
            sources = list(configured(settings))
            if sources:
                source = st.selectbox("元数据来源", sources)
                normal, discover = st.columns(2)
                if normal.button("立即同步元数据"):
                    from .background import BackgroundTasks
                    job_id = BackgroundTasks(settings).submit_metadata(source)
                    st.success("已加入后台队列：" + job_id)
                if discover.button("发现目录资产并同步"):
                    from .background import BackgroundTasks
                    job_id = BackgroundTasks(settings).submit_metadata(source, discover=True)
                    st.success("已加入后台队列：" + job_id)
        query = st.text_input("描述你需要的数据，例如交易额、机场或跑道")
        results = service.search(query)
        if not results:
            st.info("尚无匹配的可见资产。")
        for entry in results:
            with st.expander(entry["name"] or entry["dataset_id"]):
                st.text(entry["description"])
                if entry.get("similarity") is not None:
                    st.caption(f"语义相似度 {entry['similarity']:.2f}")
                st.caption(f"{entry['dataset_id']} · {entry['synced_at']}")
                if entry["quality"] == "warning":
                    st.warning("质量验证有异常。")
                st.json({key: entry[key] for key in ("tags", "terms", "upstream")}, expanded=False)
                st.dataframe(entry["columns"], hide_index=True)
    except DataAgentError as exc:
        st.warning(str(exc))
