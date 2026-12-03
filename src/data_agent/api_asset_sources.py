import json
import re
from time import sleep
from types import SimpleNamespace
from urllib.parse import urlsplit

import httpx
from graphql import GraphQLError, OperationType, parse
from graphql.language.ast import OperationDefinitionNode

from .common import DataAgentError
from .skill_sources import result_table

KINDS = {"rest", "graphql", "salesforce", "sap", "oracle_erp"}
NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,99}")
MAX_ROWS = 5000


def configured_apis(settings):
    try:
        values = json.loads(settings.asset_api_sources or "{}")
        if not isinstance(values, dict):
            raise ValueError
        return {
            name: item
            for name, item in values.items()
            if item.get("tenant", "") == settings.tenant and item.get("kind") in KINDS
        }
    except (ValueError, AttributeError):
        raise DataAgentError("资产 API 配置无效。") from None


def secure_url(url):
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname or parts.username or parts.fragment:
        raise DataAgentError("资产 API 必须使用 HTTPS。")
    return parts


def fetch(client, method, url, **kwargs):
    secure_url(url)
    for attempt in range(3):
        with client.stream(method, url, **kwargs) as response:
            if response.status_code == 429 and attempt < 2:
                retry = response.headers.get("retry-after", "0")
                if retry.isdecimal():
                    sleep(min(2, int(retry)))
                continue
            response.raise_for_status()
            payload = bytearray()
            for chunk in response.iter_bytes():
                payload.extend(chunk)
                if len(payload) > 2_000_000:
                    raise DataAgentError("资产 API 单页响应超过限制。")
            return json.loads(payload, parse_constant=lambda _: None)


def authentication(client, auth):
    kind = auth.get("kind")
    if kind == "basic":
        return {}, (auth["user"], auth["password"])
    if kind == "api_key":
        name = auth.get("header", "X-API-Key")
        if not re.fullmatch(r"[A-Za-z0-9-]{1,80}", name):
            raise DataAgentError("API Key 标头名称无效。")
        return {name: auth["key"]}, None
    if kind == "oauth_client":
        token = fetch(
            client,
            "POST",
            auth["token_url"],
            data={
                "grant_type": "client_credentials",
                **({"scope": auth["scope"]} if "scope" in auth else {}),
            },
            auth=(auth["client_id"], auth["client_secret"]),
        )["access_token"]
        return {"Authorization": "Bearer " + token}, None
    if kind == "bearer":
        return {"Authorization": "Bearer " + auth["token"]}, None
    if kind:
        raise DataAgentError("未知 API 认证方式。")
    return {}, None


def names(values):
    if not values or len(values) > 80 or any(not NAME.fullmatch(value) for value in values):
        raise DataAgentError("API 对象或字段名称无效。")
    return values


def graphql_query(config):
    query = config.get("query")
    if not query:
        root = names([config["root"]])[0]
        fields = names(config["fields"])
        query = "query DataAgent { " + root + " { " + " ".join(fields) + " } }"
    if len(query) > 8000:
        raise DataAgentError("GraphQL 查询超过 8,000 字符。")
    try:
        tree = parse(query)
    except GraphQLError:
        raise DataAgentError("GraphQL 查询语法无效。") from None
    operations = [node for node in tree.definitions if isinstance(node, OperationDefinitionNode)]
    if len(operations) != 1 or operations[0].operation is not OperationType.QUERY:
        raise DataAgentError("GraphQL 仅允许一个只读 query。")
    if re.search(r"\b__\w+", query):
        raise DataAgentError("资产 GraphQL 接口禁用内省。")
    return query


def request_spec(config, parameters):
    kind = config["kind"]
    if kind == "salesforce":
        version = config["version"]
        if not re.fullmatch(r"v\d{1,3}\.\d+", version):
            raise DataAgentError("Salesforce API 版本无效。")
        obj = names([config["object"]])[0]
        fields = ", ".join(names(config["fields"]))
        return (
            "GET",
            f"/services/data/{version}/query",
            {"q": f"SELECT {fields} FROM {obj}"},
            None,
            "records",
        )
    if kind == "oracle_erp":
        obj = names([config["object"]])[0]
        return "GET", f"/fscmRestApi/resources/latest/{obj}", parameters, None, "items"
    if kind == "sap":
        service, obj = names([config["service"], config["object"]])
        return (
            "GET",
            f"/sap/opu/odata/sap/{service}/{obj}",
            parameters,
            None,
            config.get("rows_path", "d.results"),
        )
    if kind == "graphql":
        query = graphql_query(config)
        body = {"query": query, "variables": parameters}
        path = config.get("rows_path") or (
            f"data.{config['root']}" if config.get("root") else "data"
        )
        return "POST", config.get("path", "/graphql"), {}, body, path
    return "GET", config["path"], parameters, None, config.get("rows_path", "")


def safe_path(path):
    parts = urlsplit(path)
    if (
        not path.startswith("/")
        or path.startswith("//")
        or parts.scheme
        or parts.netloc
        or parts.fragment
    ):
        raise DataAgentError("资产 API 路径须指向已登记的来源。")
    return path


def read_api(config, parameters, *, transport=None):
    if not isinstance(parameters, dict) or not set(parameters) <= set(
        config.get("parameter_names", [])
    ):
        raise DataAgentError("API 参数须为已配置的字段。")
    base = config["base_url"].rstrip("/")
    parts = secure_url(base)
    if parts.path or parts.query:
        raise DataAgentError("API base_url 仅填写 HTTPS 来源。")
    kind = config["kind"]
    options = SimpleNamespace(rows_path="", mask_fields=config.get("mask_fields", []))
    records = []
    try:
        method, path, query, body, options.rows_path = request_spec(config, parameters)
        path = safe_path(path)
        with httpx.Client(
            timeout=10, trust_env=False, follow_redirects=False, transport=transport
        ) as client:
            headers, auth = authentication(client, config.get("auth", {}))
            for page in range(10):
                if kind == "oracle_erp":
                    query |= {"limit": 500, "offset": 500 * page}
                elif kind == "sap":
                    query |= {"$top": 500, "$skip": 500 * page}
                payload = fetch(
                    client, method, base + path, params=query, json=body, headers=headers, auth=auth
                )
                if kind == "graphql" and payload.get("errors"):
                    raise DataAgentError("GraphQL 返回错误，已保留旧快照。")
                table = result_table(payload, options, MAX_ROWS + 1)
                records.extend(table["rows"])
                if table["truncated"] or len(records) > MAX_ROWS:
                    raise DataAgentError("资产 API 超过 5,000 行，请缩小范围。")
                if kind == "salesforce" and payload.get("nextRecordsUrl"):
                    path, query = safe_path(payload["nextRecordsUrl"]), {}
                elif kind == "oracle_erp" and payload.get("hasMore"):
                    continue
                elif kind == "sap" and len(table["rows"]) == 500:
                    continue
                elif (
                    kind == "rest"
                    and (field := config.get("next_cursor_field"))
                    and payload.get(field)
                ):
                    query[config.get("cursor_parameter", "cursor")] = str(payload[field])
                else:
                    break
            else:
                raise DataAgentError("资产 API 达到分页上限，请缩小范围。")
    except (httpx.HTTPError, KeyError, ValueError, TypeError, AttributeError) as exc:
        raise DataAgentError("资产 API 取数失败，请检查配置与服务状态。") from exc
    columns = list(dict.fromkeys(key for row in records for key in row))
    if len(columns) > 80:
        raise DataAgentError("资产 API 返回列数超过限制。")
    return {"rows": records, "columns": columns}
