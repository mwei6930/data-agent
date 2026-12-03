import json
import re
from calendar import monthrange
from datetime import date, timedelta
from typing import Any, Literal
from urllib.parse import urlsplit

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .common import DataAgentError

MAX_SPEC_BYTES = 512_000
PARAMETER_NAME = r"^[A-Za-z_][A-Za-z0-9_.-]{0,63}$"
PATH_SEGMENT = re.compile(r"[A-Za-z0-9_~-][A-Za-z0-9_.~-]*|\{[A-Za-z_][A-Za-z0-9_.-]*\}")
SCALAR_TYPES = {"string", "integer", "number", "boolean"}
SCHEMA_TYPES = SCALAR_TYPES | {"object", "array"}
SCHEMA_LIMITS = {
    "enum",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
}


def normalize_origin(origin):
    try:
        url = urlsplit(origin)
        host = url.hostname
        port = url.port
    except ValueError:
        raise DataAgentError("API 来源地址格式无效。") from None
    if (
        not host
        or not re.fullmatch(r"[a-z0-9.\-]+|::1", host)
        or url.username is not None
        or url.password is not None
        or url.path not in ("", "/")
        or url.query
        or url.fragment
        or url.scheme not in ("http", "https")
    ):
        raise DataAgentError("请使用只包含协议、主机与端口的 API 来源地址。")
    if url.scheme == "http" and host not in ("127.0.0.1", "::1"):
        raise DataAgentError("外部 API 需要 HTTPS。HTTP 只允许本机回环地址。")
    authority = f"[{host}]" if ":" in host else host
    default_port = 443 if url.scheme == "https" else 80
    return f"{url.scheme}://{authority}" + (f":{port}" if port and port != default_port else "")


class Parameter(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=PARAMETER_NAME)
    location: Literal["path", "query", "body"]
    required: bool = False
    contract: dict[str, Any]
    description: str = Field(default="", max_length=240)
    value_map: dict[str, str | int | float | bool] = Field(default_factory=dict, max_length=30)


class SkillSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    skill_id: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_-]{0,63}$")
    title: str = Field(min_length=1, max_length=100)
    description: str = Field(min_length=1, max_length=600)
    category: str = Field(default="已注册 API", min_length=1, max_length=40)
    examples: list[str] = Field(default_factory=list, max_length=5)
    keywords: list[str] = Field(default_factory=list, max_length=15)
    intent: str = Field(default="", max_length=250)
    origin: str | None = None
    method: Literal["GET", "POST"] = "GET"
    path: str = Field(default="", max_length=240)
    parameters: list[Parameter] = Field(default_factory=list, max_length=16)
    rows_path: str = Field(default="", pattern=r"^([A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*)?$")
    mask_fields: list[str] = Field(default_factory=list, max_length=40)
    requires_approval: bool = False
    cache_ttl_seconds: int = Field(default=0, ge=0, le=86400)
    output_schema: dict[str, Any] | None = None
    date_range: tuple[str, str] | None = None

    @model_validator(mode="after")
    def check_contract(self):
        if any(not item.strip() or len(item) > 200 for item in self.examples):
            raise ValueError("每条例题须为 1 至 200 字符。")
        if any(not item.strip() or len(item) > 40 for item in self.keywords):
            raise ValueError("触发词须为 1 至 40 字符。")
        names = [p.name for p in self.parameters]
        if len(names) != len(set(names)):
            raise ValueError("技能参数名称不能重复。")
        if self.output_schema:
            encoded = json.dumps(self.output_schema)
            if len(encoded) > 20_000 or re.search(r'"\$(?:ref|dynamicRef)"', encoded):
                raise ValueError("输出 Schema 超限或包含外部引用。")
            try:
                Draft202012Validator.check_schema(self.output_schema)
            except SchemaError:
                raise ValueError("输出 Schema 无效。") from None
        for parameter in self.parameters:
            validator = Draft202012Validator(parameter.contract)
            if any(not validator.is_valid(value) for value in parameter.value_map.values()):
                raise ValueError("枚举映射的目标值不符合参数契约。")
        if self.origin is not None:
            self.origin = normalize_origin(self.origin)
            segments = self.path.removeprefix("/").split("/")
            if not self.path.startswith("/") or any(
                not PATH_SEGMENT.fullmatch(segment) for segment in segments
            ):
                raise ValueError("API 路径仅支持普通路径段与命名参数。")
            placeholders = {segment[1:-1] for segment in segments if segment.startswith("{")}
            if placeholders != {p.name for p in self.parameters if p.location == "path"}:
                raise ValueError("API 路径参数与声明不一致。")
            if self.method == "GET" and any(p.location == "body" for p in self.parameters):
                raise ValueError("GET 操作不能注册请求体。")
        if self.cache_ttl_seconds and (self.method != "GET" or self.requires_approval):
            raise ValueError("只读且无需审批的 GET 技能才支持缓存。")
        if self.date_range:
            date_parameters = {
                p.name for p in self.parameters if p.contract.get("format") == "date"
            }
            if len(set(self.date_range)) != 2 or not set(self.date_range) <= date_parameters:
                raise ValueError("相对日期字段必须对应两个不同的日期参数。")
        return self

    def routing_card(self):
        return {
            "skill_id": self.skill_id,
            "title": self.title,
            "description": self.description,
            "intent": self.intent,
            "keywords": self.keywords,
            "examples": self.examples,
            "parameters": [
                {
                    "name": p.name,
                    "required": p.required,
                    "schema": p.contract,
                    "description": p.description,
                    "value_map": p.value_map,
                }
                for p in self.parameters
            ],
        }


def resolve_reference(node, document):
    seen = set()
    while isinstance(node, dict) and "$ref" in node:
        reference = node["$ref"]
        if (
            not isinstance(reference, str)
            or not reference.startswith("#/")
            or reference in seen
            or len(seen) >= 8
        ):
            raise ValueError("仅支持非循环的文档内引用。")
        seen.add(reference)
        node = document
        for key in reference[2:].split("/"):
            node = node[key.replace("~1", "/").replace("~0", "~")]
    if not isinstance(node, dict):
        raise ValueError("声明必须是对象。")
    return node


def parameter_schema(node, document, depth=0):
    node = resolve_reference(node, document)
    kind = node.get("type")
    unsupported = {"oneOf", "anyOf", "allOf", "not", "pattern", "patternProperties"}
    if depth > 4 or kind not in SCHEMA_TYPES or unsupported.intersection(node):
        raise ValueError("参数仅支持有限嵌套的显式类型，不支持组合或正则约束。")
    schema = {"type": kind}
    for key in SCHEMA_LIMITS & node.keys():
        schema[key] = node[key]
    if kind == "string":
        schema["maxLength"] = min(schema.get("maxLength", 2000), 2000)
        if node.get("format") in ("date", "date-time", "email", "uuid"):
            schema["format"] = node["format"]
    if kind == "array":
        schema["items"] = parameter_schema(node["items"], document, depth + 1)
        schema["maxItems"] = min(schema.get("maxItems", 50), 50)
    if kind == "object":
        properties = node.get("properties", {})
        if len(properties) > 16:
            raise ValueError("对象最多允许 16 个声明字段。")
        schema["properties"] = {
            name: parameter_schema(value, document, depth + 1) for name, value in properties.items()
        }
        schema["required"] = node.get("required", [])
        schema["additionalProperties"] = False
        if not set(schema["required"]) <= set(properties):
            raise ValueError("对象必填字段缺少定义。")
    Draft202012Validator.check_schema(schema)
    return schema


def operation_parameters(document, path_item, operation, swagger):
    parameters = {}
    body = None
    for item in [*path_item.get("parameters", []), *operation.get("parameters", [])]:
        item = resolve_reference(item, document)
        location = item["in"]
        if location == "body" and swagger:
            body = resolve_reference(item["schema"], document), bool(item.get("required"))
            continue
        if location in ("header", "cookie") and not item.get("required"):
            continue
        if location not in ("path", "query"):
            raise ValueError("需要请求头或 Cookie 的参数请改用网关认证。")
        if item.get("style", "form" if location == "query" else "simple") != (
            "form" if location == "query" else "simple"
        ):
            raise ValueError("仅支持标准路径与查询参数序列化。")
        schema = parameter_schema(item if swagger else item["schema"], document)
        kind = schema["type"]
        if kind not in SCALAR_TYPES:
            raise ValueError("路径和查询参数只支持标量，请用 JSON 请求体传递对象和数组。")
        parameters[location, item["name"]] = Parameter(
            name=item["name"],
            location=location,
            required=location == "path" or bool(item.get("required")),
            contract=schema,
            description=str(item.get("description", ""))[:240],
        )
    if "requestBody" in operation and not swagger:
        request = resolve_reference(operation["requestBody"], document)
        body = (
            resolve_reference(request["content"]["application/json"]["schema"], document),
            bool(request.get("required")),
        )
    if body:
        node, body_required = body
        schema = parameter_schema(node, document)
        if schema["type"] != "object":
            raise ValueError("JSON 请求体必须为对象。")
        if not body_required and schema["required"]:
            raise ValueError("含必填字段的请求体须声明为必填。")
        for name, prop in schema["properties"].items():
            parameters["body", name] = Parameter(
                name=name, location="body", required=name in schema["required"], contract=prop
            )
    return list(parameters.values())


def import_openapi(payload, origin):
    """Extract supported operations without making network calls or following remote references."""
    from jsonschema.exceptions import SchemaError

    if len(payload) > MAX_SPEC_BYTES:
        raise DataAgentError("OpenAPI 文件不能超过 500 KB。")
    origin = normalize_origin(origin)
    try:
        document = json.loads(payload)
        swagger = document.get("swagger") == "2.0"
        if not swagger and not str(document.get("openapi", "")).startswith(("3.0.", "3.1.")):
            raise ValueError
        paths = document["paths"]
        if not isinstance(paths, dict) or len(paths) > 100:
            raise ValueError
    except (ValueError, AttributeError, TypeError, KeyError, RecursionError):
        raise DataAgentError("请上传含 paths 的 Swagger 2.0 或 OpenAPI 3.0/3.1 JSON。") from None
    skills, skipped, ids = [], [], set()
    for path, path_item in paths.items():
        if not isinstance(path_item, dict):
            continue
        for method in ("get", "post"):
            operation = path_item.get(method)
            if not isinstance(operation, dict):
                continue
            if method == "post" and operation.get("x-data-agent-read-only") is not True:
                skipped.append(f"POST {path[:160]}：缺少只读声明。")
                continue
            try:
                operation_id = operation.get("operationId") or f"{method}_{path}"
                skill_id = re.sub(r"[^A-Za-z0-9_-]", "_", str(operation_id)).strip("_")
                if not skill_id or not re.match(r"[A-Za-z_]", skill_id):
                    skill_id = f"api_{skill_id}"
                skill_id = skill_id[:64]
                if skill_id in ids:
                    raise ValueError("操作标识重复。")
                parameters = operation_parameters(document, path_item, operation, swagger)
                date_fields = {p.name for p in parameters if p.contract.get("format") == "date"}
                date_range = (
                    ("start_date", "end_date")
                    if {"start_date", "end_date"} <= date_fields
                    else None
                )
                definition = SkillSpec(
                    skill_id=skill_id,
                    title=str(operation.get("summary") or operation_id)[:100],
                    description=str(operation.get("description") or operation_id)[:600],
                    examples=operation.get("x-data-agent-examples", []),
                    origin=origin,
                    method=method.upper(),
                    path=(str(document.get("basePath") or "").rstrip("/") if swagger else "")
                    + path,
                    parameters=parameters,
                    requires_approval=method == "post",
                    date_range=date_range,
                )
            except (ValueError, TypeError, KeyError, AttributeError, SchemaError, RecursionError):
                skipped.append(f"{method.upper()} {path[:160]}：参数或路径超出支持的契约。")
                continue
            skills.append(definition)
            ids.add(skill_id)
    return skills, skipped


def parameter_issues(skill, values):
    issues = []
    for parameter in skill.parameters:
        name = parameter.name
        if name not in values:
            if parameter.required:
                issues.append(f"{name}（必填）")
            continue
        value = values[name]
        validator = Draft202012Validator(parameter.contract, format_checker=FormatChecker())
        if not validator.is_valid(value):
            choices = parameter.contract.get("enum")
            expected = (
                "、".join(map(str, choices[:12]))
                if choices
                else parameter.contract.get("format", parameter.contract["type"])
            )
            issues.append(f"{name}（允许值或类型：{expected}）")
        elif parameter.location == "path" and (
            not isinstance(value, (str, int))
            or not re.fullmatch(r"[A-Za-z0-9_~-][A-Za-z0-9_.~-]{0,127}", str(value))
        ):
            issues.append(f"{name}（需要安全的单段路径标识）")
    return issues


def relative_dates(question, today):
    if re.search(r"今天|昨天", question):
        day = today - timedelta(days=1 if "昨天" in question else 0)
        return day.isoformat(), day.isoformat()
    week = re.search(r"(上|本)(?:周|星期)", question)
    if week:
        start = today - timedelta(days=today.weekday() + (7 if week[1] == "上" else 0))
        return start.isoformat(), (start + timedelta(days=6)).isoformat()
    quarter = re.search(r"(去年|今年|20\d{2}年?)\s*(?:Q([1-4])|第([一二三四])季度)", question, re.I)
    if quarter:
        year_text = quarter[1]
        year = (
            today.year - 1
            if year_text == "去年"
            else today.year
            if year_text == "今年"
            else int(year_text[:4])
        )
        number = int(quarter[2]) if quarter[2] else "一二三四".index(quarter[3]) + 1
        end_month = number * 3
        start = date(year, end_month - 2, 1)
        end = date(year, end_month, monthrange(year, end_month)[1])
        return start.isoformat(), end.isoformat()
    if "上个月" in question or "上月" in question:
        end = today.replace(day=1) - timedelta(days=1)
        return end.replace(day=1).isoformat(), end.isoformat()
    if "本月" in question or "这个月" in question:
        return today.replace(day=1).isoformat(), today.replace(
            day=monthrange(today.year, today.month)[1]
        ).isoformat()
    if "去年" in question:
        return f"{today.year - 1}-01-01", f"{today.year - 1}-12-31"
    return None
