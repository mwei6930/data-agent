import json
import re
from time import monotonic
from xml.etree import ElementTree

import httpx
from jsonschema import Draft202012Validator

from .common import DataAgentError, dumps
from .conversation import STATES
from .query import QueryService
from .semantic import load_catalog, metric_chart_metadata
from .skill_contracts import Parameter, SkillSpec, normalize_origin

MAX_RESPONSE_BYTES = 2_000_000
DEFAULT_MASKS = {
    "phone",
    "phonenumber",
    "mobile",
    "mobilenumber",
    "email",
    "emailaddress",
    "idcard",
    "idcardnumber",
    "identitynumber",
    "ssn",
    "password",
    "secret",
    "token",
    "accesstoken",
    "refreshtoken",
    "apikey",
    "authorization",
    "bankaccount",
    "creditcard",
    "手机号",
    "身份证",
    "身份证号",
    "邮箱",
    "密码",
    "令牌",
}

BUILTIN_QUERIES = {
    "olist_amount": ("商品金额合计", "merchandise_amount", None, "2018年1月 SP 州商品金额是多少？"),
    "olist_orders": ("已送达订单数", "order_count", None, "2018年1月 RJ 州有多少已送达订单？"),
    "olist_aov": ("客单价", "average_order_value", None, "2018年1月 SP 州的客单价是多少？"),
    "olist_daily_amount": (
        "每日商品金额趋势",
        "merchandise_amount",
        "order_date",
        "看2018年1月每日商品金额趋势",
    ),
    "olist_daily_orders": (
        "每日订单趋势",
        "order_count",
        "order_date",
        "2018年1月每天有多少订单？",
    ),
    "olist_daily_aov": (
        "每日客单价趋势",
        "average_order_value",
        "order_date",
        "查看2018年1月每天的客单价",
    ),
    "olist_state_amount": (
        "各州商品金额对比",
        "merchandise_amount",
        "customer_state",
        "按州比较2018年1月的商品金额",
    ),
    "olist_state_orders": (
        "各州订单数对比",
        "order_count",
        "customer_state",
        "按州比较2018年1月的订单数",
    ),
    "olist_category_amount": (
        "各品类商品金额对比",
        "merchandise_amount",
        "product_category_name",
        "按品类比较2018年1月的商品金额",
    ),
    "olist_category_orders": (
        "各品类订单数对比",
        "order_count",
        "product_category_name",
        "按品类比较2018年1月的订单数",
    ),
}


def bundled_skills():
    catalog = load_catalog()
    parameters = [
        Parameter(
            name="start_date",
            location="query",
            contract={"type": "string", "format": "date"},
            description="开始日期（含）",
        ),
        Parameter(
            name="end_date",
            location="query",
            contract={"type": "string", "format": "date"},
            description="结束日期（含）",
        ),
        Parameter(
            name="state",
            location="query",
            contract={"type": "string", "enum": list(STATES)},
            description="巴西州代码",
        ),
        Parameter(
            name="category",
            location="query",
            contract={"type": "string", "maxLength": 100},
            description="数据中的原始商品品类值",
        ),
    ]
    return {
        key: SkillSpec(
            skill_id=key,
            title=title,
            description=f"{title}。{catalog.metric(metric).description}",
            category="Olist 经营指标",
            examples=[example],
            parameters=parameters,
            date_range=("start_date", "end_date"),
            requires_approval=key == "olist_category_amount",
        )
        for key, (title, metric, _, example) in BUILTIN_QUERIES.items()
    }


def query_bundled(settings, skill, parameters, session):
    _, metric, dimension, _ = BUILTIN_QUERIES[skill.skill_id]
    result = QueryService(settings).execute(
        dataset_id=session["dataset_id"],
        snapshot_id=session["snapshot_id"],
        metric=parameters | {"metric": metric, "group_by": [dimension] if dimension else []},
    )
    if result["status"] != "succeeded":
        raise DataAgentError("指标查询失败，请查看数据快照和筛选范围。")
    return {
        "columns": result["columns"],
        **metric_chart_metadata(result),
        "rows": result["rows"],
        "truncated": result["truncated"],
        "source": {
            "kind": "snapshot",
            "query_id": result["query_id"],
            "snapshot_id": result["snapshot_id"],
            "metric_version": result["metric_version"],
        },
    }


def field_key(name):
    return re.sub(r"[_\-.\s]", "", name).casefold()


def mask_data(value, fields, depth=0):
    if depth > 16:
        raise DataAgentError("API 返回的数据嵌套过深。")
    if isinstance(value, dict):
        return {
            key: "[已脱敏]"
            if {field_key(key), field_key(key.rsplit(".", 1)[-1])} & fields
            else mask_data(item, fields, depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [mask_data(item, fields, depth + 1) for item in value]
    return value


def flatten_row(row, prefix=""):
    result = {}
    for key, value in row.items():
        name = f"{prefix}.{key}" if prefix else key
        items = (
            flatten_row(value, name)
            if isinstance(value, dict)
            else {name: dumps(value) if isinstance(value, list) else value}
        )
        if items.keys() & result.keys():
            raise DataAgentError("API 返回字段在扁平化后出现重名。")
        result.update(items)
    return result


def xml_value(node, depth=0):
    if depth > 16:
        raise DataAgentError("XML 返回嵌套过深。")
    if not len(node) and not node.attrib:
        return (node.text or "").strip()
    result = dict(node.attrib)
    grouped = {}
    for child in node:
        grouped.setdefault(child.tag.rsplit("}", 1)[-1], []).append(xml_value(child, depth + 1))
    for name, values in grouped.items():
        if name in result:
            raise DataAgentError("XML 属性与节点名称重复。")
        result[name] = values if len(values) > 1 else values[0]
    return result


def decode_response(content, content_type):
    try:
        if content_type.endswith("/xml") or content_type.endswith("+xml"):
            text = content.decode("utf-8-sig")
            if "<!" in text:
                raise DataAgentError("XML 响应不能包含 DTD 或实体声明。")
            return xml_value(ElementTree.fromstring(text))
        if content_type.endswith("/json") or content_type.endswith("+json"):
            return json.loads(
                content,
                parse_constant=lambda value: None,
            )
    except (ValueError, RecursionError, ElementTree.ParseError):
        raise DataAgentError("API 返回格式无效。") from None
    raise DataAgentError("API 必须返回 JSON 或 UTF-8 XML。")


def result_table(payload, skill, max_rows):
    value = payload
    if skill.rows_path:
        for key in skill.rows_path.split("."):
            if not isinstance(value, dict) or key not in value:
                raise DataAgentError("返回数据与已登记的结果路径不符。")
            value = value[key]
    elif isinstance(value, dict):
        for key in ("rows", "data", "items", "results"):
            if key in value and isinstance(value[key], (dict, list)):
                value = value[key]
                break
    if schema := getattr(skill, "output_schema", None):
        if not Draft202012Validator(schema).is_valid(value):
            raise DataAgentError("API 返回值不符合已登记的输出 Schema。")
    if isinstance(value, dict):
        value = [value]
    if not isinstance(value, list) or any(not isinstance(row, dict) for row in value):
        raise DataAgentError("结果路径须指向对象或对象数组。")
    fields = DEFAULT_MASKS | {field_key(field) for field in skill.mask_fields}
    rows = [flatten_row(mask_data(row, fields)) for row in value[:max_rows]]
    columns = list(dict.fromkeys(key for row in rows for key in row))
    if len(columns) > 80:
        raise DataAgentError("API 结果列数超过 80，请缩小上游返回范围。")
    return {"columns": columns, "rows": rows, "truncated": len(value) > max_rows}


def allowed_origins(settings):
    return {normalize_origin(origin) for origin in settings.skill_origins}


def check_origin(settings, origin):
    if origin not in allowed_origins(settings):
        raise DataAgentError("此 API 来源不在本机配置的允许列表中。")


def configured_skill_auth(settings, origin):
    try:
        credentials = json.loads(settings.skill_bearers or "{}")
        if not isinstance(credentials, dict):
            raise ValueError
        matching = {normalize_origin(key): value for key, value in credentials.items()}
        token = matching.get(origin, "")
        if isinstance(token, dict):
            return token
        if (
            not isinstance(token, str)
            or len(token) > 4096
            or (token and not re.fullmatch(r"[!-~]+", token))
        ):
            raise ValueError
    except (ValueError, TypeError, DataAgentError):
        raise DataAgentError("API 认证配置无效，请检查本机环境变量。") from None
    return {"kind": "bearer", "token": token} if token else {}


def query_remote(settings, skill, parameters, trace_id, transport=None):
    check_origin(settings, skill.origin)
    path = skill.path
    query, body = {}, {}
    for parameter in skill.parameters:
        if parameter.name not in parameters:
            continue
        value = parameters[parameter.name]
        if parameter.location == "body":
            body[parameter.name] = value
        elif parameter.location == "query":
            query[parameter.name] = value
        else:
            path = path.replace("{" + parameter.name + "}", str(value))
    headers = {
        "Accept": "application/json, application/xml",
        "Accept-Encoding": "identity",
        "X-Trace-ID": trace_id,
        "X-Operator-ID": settings.actor,
    }
    from .api_asset_sources import authentication
    from .egress import EgressPolicy
    EgressPolicy(settings).check(skill.origin + path, "skill", parameters, resources=["api:" + skill.origin])
    credential = configured_skill_auth(settings, skill.origin)
    started = monotonic()
    try:
        with httpx.Client(
            timeout=5, trust_env=False, follow_redirects=False, transport=transport
        ) as client:
            try:
                auth_headers, auth = authentication(client, credential)
            except (ValueError, TypeError, KeyError):
                raise DataAgentError("技能 API 的认证配置无效。") from None
            headers.update(auth_headers)
            with client.stream(
                skill.method,
                skill.origin + path,
                params=query,
                json=body if skill.method == "POST" else None,
                headers=headers,
                auth=auth,
            ) as response:
                response.raise_for_status()
                if response.headers.get("content-encoding", "identity").lower() != "identity":
                    raise DataAgentError("API 须返回未压缩的 JSON 或 XML。")
                content = bytearray()
                for chunk in response.iter_raw():
                    content.extend(chunk)
                    if len(content) > MAX_RESPONSE_BYTES or monotonic() - started > 12:
                        raise DataAgentError("API 响应超过大小或耗时上限。")
                kind = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                http_status = response.status_code
    except httpx.HTTPStatusError as exc:
        raise DataAgentError(f"数据 API 返回 HTTP {exc.response.status_code}。") from None
    except httpx.HTTPError:
        raise DataAgentError("数据 API 连接中断或超时。") from None
    payload = decode_response(content, kind)
    result = result_table(payload, skill, min(settings.max_rows, 5000))
    result["source"] = {
        "kind": "api",
        "method": skill.method,
        "origin": skill.origin,
        "path": skill.path,
        "http_status": http_status,
        "trace_id": trace_id,
    }
    return result
