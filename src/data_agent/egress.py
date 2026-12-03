"""Outbound data policy, enforced at transport boundaries, independently of prompts."""

import json
import re
from contextlib import contextmanager
from contextvars import ContextVar
from urllib.parse import unquote, urlsplit

from .catalog import Catalog
from .catalog_transactions import reservation
from .common import DataAgentError, digest, dumps, uid

LEVELS = {"public": 0, "internal": 1, "restricted": 2}
PURPOSES = {"model", "model_health", "skill", "report"}
_scope = ContextVar("data_agent_egress_resources", default=None)
DDL = """CREATE TABLE IF NOT EXISTS egress_policy (
 singleton INTEGER PRIMARY KEY, revision VARCHAR NOT NULL, config_json VARCHAR NOT NULL);"""


@contextmanager
def model_scope(resources):
    previous = _scope.get()
    token = _scope.set(set(resources) | set(previous or ()))
    try:
        yield
    finally:
        _scope.reset(token)


def address(url):
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except (TypeError, ValueError, AttributeError):
        raise DataAgentError("出域目标地址无效。") from None
    if (
        parsed.scheme not in ("https", "http", "smtps")
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.fragment
    ):
        raise DataAgentError("出域目标地址无效。")
    if ".." in unquote(parsed.path).split("/") or "\\" in unquote(parsed.path):
        raise DataAgentError("出域目标路径无效。")
    port = port or (465 if parsed.scheme == "smtps" else 443 if parsed.scheme == "https" else 80)
    host = parsed.hostname.lower().rstrip(".")
    return (parsed.scheme, host, port), parsed.path.rstrip("/")


def validate(config):
    if not isinstance(config, dict) or set(config) - {
        "destinations",
        "resources",
        "max_payload_bytes",
    }:
        raise DataAgentError("出域策略字段无效。")
    if not isinstance(config.get("resources", {}), dict) or not isinstance(
        config.get("destinations", []), list
    ):
        raise DataAgentError("出域资源和目标配置无效。")
    for resource, item in config.get("resources", {}).items():
        if (
            not isinstance(resource, str)
            or not isinstance(item, dict)
            or set(item) - {"classification", "download"}
            or item.get("classification") not in LEVELS
            or not isinstance(item.get("download", False), bool)
        ):
            raise DataAgentError(
                "资源分级须为 public、internal 或 restricted，download 须为布尔值。"
            )
    for item in config.get("destinations", []):
        if not isinstance(item, dict) or set(item) - {
            "url",
            "purposes",
            "models",
            "max_classification",
            "allow_http_loopback",
            "recipients",
        }:
            raise DataAgentError("出域目标配置字段无效。")
        target, _ = address(item.get("url", ""))
        if (
            urlsplit(item["url"]).query
            or target[0] == "http"
            and not (
                target[1] in ("127.0.0.1", "localhost", "::1")
                and item.get("allow_http_loopback") is True
            )
        ):
            raise DataAgentError("出域目标必须加密；仅显式声明的本机测试端点可用 HTTP。")
        if (
            not isinstance(item.get("purposes"), list)
            or not set(item["purposes"]) <= PURPOSES
            or item.get("max_classification") not in LEVELS
        ):
            raise DataAgentError("目标用途或最高数据分级无效。")
        for name in ("models", "recipients"):
            if name in item and (
                not isinstance(item[name], list) or any(not isinstance(v, str) for v in item[name])
            ):
                raise DataAgentError("模型或收件人须为字符串列表。")
    size = config.get("max_payload_bytes", 256000)
    if not isinstance(size, int) or isinstance(size, bool) or not 1024 <= size <= 2000000:
        raise DataAgentError("出域载荷大小须为 1,024 至 2,000,000 字节。")
    return config


def resources_from(catalog, value):
    resources, pending_queries, pending_snapshots = set(), set(), set()
    seen_queries, seen_snapshots = set(), set()

    def collect(item):
        if isinstance(item, dict):
            for key in ('dataset_id', 'resource'):
                if isinstance(item.get(key), str):
                    resources.add(item[key])
            if isinstance(item.get('snapshot_id'), str):
                pending_snapshots.add(item['snapshot_id'])
            pending_queries.update(q for q in item.get('query_ids', []) if isinstance(q, str))
            pending_queries.update(item[k] for k in ('query_id', 'last_query_id') if isinstance(item.get(k), str))
            if item.get('kind') == 'api' and item.get('origin'):
                resources.add('api:' + item['origin'])
            for child in item.values():
                if isinstance(child, (dict, list)):
                    collect(child)
        elif isinstance(item, list):
            for child in item:
                collect(child)

    collect(value)
    while pending_queries or pending_snapshots:
        queries = sorted(pending_queries - seen_queries)
        snapshots = sorted(pending_snapshots - seen_snapshots)
        pending_queries.clear()
        pending_snapshots.clear()
        seen_queries.update(queries)
        seen_snapshots.update(snapshots)
        if len(seen_queries) + len(seen_snapshots) > 20_000:
            raise DataAgentError('来源引用数量超过本次出域检查上限，拒绝发送。')
        for start in range(0, len(queries), 200):
            batch = queries[start:start+200]
            rows = catalog.select('SELECT dataset_id,context_json FROM queries WHERE query_id IN ('
                                  + ','.join('?' for _ in batch) + ')', batch)
            for row in rows:
                resources.add(row['dataset_id'])
                collect(json.loads(row['context_json']))
        for start in range(0, len(snapshots), 200):
            batch = snapshots[start:start+200]
            rows = catalog.select('SELECT dataset_id FROM snapshots WHERE snapshot_id IN ('
                                  + ','.join('?' for _ in batch) + ')', batch)
            resources.update(row['dataset_id'] for row in rows)
    return resources


# Deliberately conservative local DLP: deny rather than silently alter business parameters.
SENSITIVE = re.compile(
    r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"
    r"|(?<!\d)1[3-9]\d{9}(?!\d)|(?<!\d)\d{17}[0-9Xx](?!\w)"
    r"|\b(?:sk-[A-Za-z0-9_-]{12,}|Bearer\s+[A-Za-z0-9._~+/-]{8,})"
    r"""|(?:api[_-]?key|password|secret|access[_-]?token)["']?\s*[=:]\s*["']?[^\s,;"'}]{4,}""",
    re.I,
)


def sensitive_content(value):
    if isinstance(value, str):
        return bool(SENSITIVE.search(value))
    if isinstance(value, dict):
        secret_keys = {"password", "apikey", "secret", "accesstoken", "authorization"}
        return any(
            (
                re.sub(r"[_\-]", "", key).lower() in secret_keys
                and item not in (None, "", "[已脱敏]")
            )
            or sensitive_content(item)
            for key, item in value.items()
        )
    if isinstance(value, list):
        return any(sensitive_content(item) for item in value)
    return False


def report_dlp_payload(payload, purpose):
    """Generated source identifiers are metadata, not telephone numbers.

    Exclude only typed IDs at the report contract's source path. User titles, SQL,
    rows, arbitrary fields and malformed IDs remain subject to the full DLP check.
    The original payload is still used for the audit hash and byte limit.
    """
    if purpose != "report" or not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
        return payload
    results = []
    for item in payload["results"]:
        if not isinstance(item, dict) or not isinstance(item.get("source"), dict):
            results.append(item)
            continue
        source = item["source"].copy()
        for name, prefix in (("query_id", "query"), ("snapshot_id", "snap")):
            value = source.get(name)
            if isinstance(value, str) and re.fullmatch(prefix + r"_[0-9a-f]{20}", value):
                source[name] = "[internal identifier]"
        results.append({**item, "source": source})
    return {**payload, "results": results}


class EgressPolicy:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.catalog.execute(DDL)

    def get(self):
        rows = self.catalog.select("SELECT * FROM egress_policy WHERE singleton=1")
        if rows:
            return rows[0]["revision"], validate(json.loads(rows[0]["config_json"]))
        if self.settings.egress_policy:
            try:
                config = validate(json.loads(self.settings.egress_policy))
            except (ValueError, TypeError):
                raise DataAgentError("DATA_AGENT_EGRESS_POLICY 不是有效策略 JSON。") from None
            return "env-" + digest(dumps(config).encode())[:16], config
        # Local compatibility is restricted to configured endpoints and public demo data.
        config = {"destinations": [], "resources": {}}
        if not self.settings.team_mode:
            origins = [(self.settings.model_url, ["model", "model_health"])]
            origins += [(url, ["skill"]) for url in self.settings.skill_origins]
            for url, purposes in origins:
                target, _ = address(url)
                if target[0] == "https" or target[1] in ("localhost", "127.0.0.1", "::1"):
                    config["destinations"].append(
                        {
                            "url": url,
                            "purposes": purposes,
                            "max_classification": "restricted" if "skill" in purposes else "public",
                            "allow_http_loopback": target[0] == "http",
                        }
                    )
        return "local-default" if not self.settings.team_mode else "team-deny-default", config

    def save(self, config, *, expected_revision=None):
        from .identity import require_role

        require_role(self.settings, "admin")
        config, revision = validate(config), uid("egress")
        with reservation(self.catalog, "egress-policy-write", transaction=True) as connection:
            if expected_revision is not None:
                previous = connection.execute(
                    "SELECT revision FROM egress_policy WHERE singleton=1"
                ).fetchone()
                if (
                    previous and previous[0] != expected_revision
                    or not previous and not (
                        expected_revision in ("local-default", "team-deny-default")
                        or expected_revision.startswith("env-")
                    )
                ):
                    raise DataAgentError("出域策略已变化，请重新读取后登记，不能覆盖并发修改。")
            connection.execute(
                "INSERT INTO egress_policy VALUES (1,?,?) ON CONFLICT(singleton) DO UPDATE SET revision=excluded.revision,config_json=excluded.config_json",
                [revision, dumps(config)],
            )
            self.catalog.event("egress_policy_changed", revision, connection=connection)
        return revision

    def register_resources(self, resources):
        """Explicitly classify new resources without widening destinations or existing grades."""
        from .identity import require_role

        require_role(self.settings, "admin")
        validate({"resources": resources})
        revision, config = self.get()
        updated = json.loads(dumps(config))
        known = updated.setdefault("resources", {})
        for resource, rule in resources.items():
            if resource in known and known[resource] != rule:
                raise DataAgentError("已有资源分级不同；不能通过登记入口覆盖，须显式审核策略变更。")
            if not self.catalog.latest(resource):
                raise DataAgentError("只能登记已发布的数据集资源。")
            known[resource] = rule
        return revision if updated == config else self.save(updated, expected_revision=revision)

    def classification(self, resource, config):
        if resource in config.get("resources", {}):
            return config["resources"][resource]["classification"]
        if not self.settings.team_mode:
            kinds = self.catalog.select(
                "SELECT DISTINCT source_kind FROM batches WHERE dataset_id=?", [resource]
            )
            if kinds and {row["source_kind"] for row in kinds} <= {"olist_csv", "synthetic_demo"}:
                return "public"
        return "restricted"

    def check(self, url, purpose, payload, *, resources=None, model=None, recipients=()):
        revision, config = self.get()
        resources = set(resources if resources is not None else _scope.get() or ("unclassified",))
        if purpose == "model_health":
            resources = set()
        if purpose == "model" and not resources:
            resources = {"unclassified"}
        target, path = address(url)
        raw = dumps(payload).encode()
        classification = max(
            (self.classification(key, config) for key in resources),
            key=LEVELS.get,
            default="public",
        )
        reason = "destination"
        for rule in config.get("destinations", []):
            approved, prefix = address(rule["url"])
            if (
                target != approved
                or prefix
                and path != prefix
                and not path.startswith(prefix + "/")
            ):
                continue
            if (
                purpose not in rule["purposes"]
                or model
                and "models" in rule
                and model not in rule["models"]
            ):
                continue
            if target[0] == "http" and not rule.get("allow_http_loopback"):
                continue
            if target[0] == "smtps" and (
                not recipients or not set(recipients) <= set(rule.get("recipients", []))
            ):
                continue
            reason = (
                "classification"
                if LEVELS[classification] > LEVELS[rule["max_classification"]]
                else "allowed"
            )
            if reason == "allowed":
                break
        if reason == "allowed" and len(raw) > config.get("max_payload_bytes", 256000):
            reason = "payload_size"
        checked = report_dlp_payload(payload, purpose)
        if reason == "allowed" and (sensitive_content(checked) or SENSITIVE.search(dumps(checked))):
            reason = "sensitive_content"
        self.catalog.event(
            "egress_allowed" if reason == "allowed" else "egress_denied",
            purpose,
            {
                "target": f"{target[0]}://{target[1]}:{target[2]}",
                "classification": classification,
                "resources": sorted(resources),
                "policy_revision": revision,
                "reason": reason,
                "bytes": len(raw),
                "payload_sha256": digest(raw),
            },
        )
        if reason != "allowed":
            raise DataAgentError(
                f"数据出域已拦截（{reason}），请由管理员核对目标、分级与敏感内容。"
            )

    def download(self, source):
        from .access import PolicyStore

        PolicyStore(self.catalog).check_source(source)
        revision, config = self.get()
        resources = resources_from(self.catalog, source) or {"unclassified"}
        denied = [
            key
            for key in resources
            if not config.get("resources", {})
            .get(key, {})
            .get(
                "download",
                not self.settings.team_mode and self.classification(key, config) == "public",
            )
        ]
        self.catalog.event(
            "download_denied" if denied else "download_allowed",
            "download",
            {"resources": sorted(resources), "policy_revision": revision},
        )
        if denied:
            raise DataAgentError("当前资源禁止下载，请联系管理员配置出域策略。")


def security_ui(settings):
    import streamlit as st

    from .identity import require_role
    from .object_access import ObjectAccess

    require_role(settings, "admin")
    service = EgressPolicy(settings)
    revision, config = service.get()
    with st.expander("对象权限与数据出域"):
        st.caption("新对象默认私有。分享只授予读取权；底层行列权限持续生效。")
        st.caption("当前出域策略：" + revision + "。团队模式默认拦截未批准的外发和下载。")
        with st.form("egress_policy"):
            value = st.text_area(
                "出域策略 JSON", json.dumps(config, ensure_ascii=False, indent=2), height=300
            )
            if st.form_submit_button("保存出域策略"):
                try:
                    service.save(json.loads(value))
                    st.rerun()
                except (DataAgentError, ValueError, TypeError) as exc:
                    st.error(str(exc))
        access = ObjectAccess(service.catalog)
        orphans = {row["object_id"]: row["kind"] for row in access.orphans()}
        if orphans:
            st.warning("以下旧会话无法确认创建者，已隔离；管理员核实后可认领。")
            with st.form("claim_legacy"):
                object_id = st.selectbox("旧对象", list(orphans))
                owner = st.text_input("确认的归属账号")
                if st.form_submit_button("确认归属"):
                    access.claim(object_id, owner.strip())
                    st.rerun()
