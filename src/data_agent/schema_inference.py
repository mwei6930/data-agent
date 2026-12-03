"""Infer a Draft 2020-12 schema from the actual published JSON records."""

from collections import defaultdict
from datetime import date
from decimal import Decimal
from math import isfinite

import pandas as pd


def _type(value):
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, (float, Decimal)):
        return "number"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, (list, tuple)):
        return "array"
    return "string"


def infer_values(values, depth=0):
    if depth >= 8:
        return {}
    groups = defaultdict(list)
    for value in values:
        groups[_type(value)].append(value)
    options = []
    for kind, items in sorted(groups.items()):
        if kind == "integer" and "number" in groups:
            continue
        node = {"type": kind}
        if kind == "object":
            properties = {}
            for key in sorted(set().union(*(item.keys() for item in items)))[:80]:
                properties[key] = infer_values([item[key] for item in items if key in item], depth+1)
            node["properties"] = properties
            node["required"] = [key for key in properties if all(key in item for item in items)]
        elif kind == "array":
            node["items"] = infer_values([val for row in items for val in row[:100]][:1000], depth+1)
        elif kind == "string" and all(isinstance(v,date) for v in items):
            node["format"] = "date"
        options.append(node)
    return options[0] if len(options) == 1 else {"anyOf": options} if options else {}


def infer_published(frame):
    def normalize(v):
        if pd.api.types.is_scalar(v) and pd.isna(v) or isinstance(v, float) and not isfinite(v):
            return None
        return v
    rows = [{k:normalize(v) for k,v in row.items()} for row in frame.head(1000).to_dict("records")]
    return {"$schema":"https://json-schema.org/draft/2020-12/schema", "type":"array",
            "items":infer_values(rows), "x-sampled-rows":len(rows)}
