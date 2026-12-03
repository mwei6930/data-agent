"""Deduplicate provenance authorization inside one checked catalog read only."""

import json

from .access import PolicyStore
from .common import dumps


class HistoryAuthorization:
    def __init__(self, catalog):
        self.catalog = catalog
        self.policy = PolicyStore(catalog)
        self.rules = self.policy.rules()
        self.queries, self.sources, self.stamps = set(), set(), set()
        self.rows = {}

    def prime(self, values):
        ids = set()

        def collect(value):
            if isinstance(value, dict):
                ids.update(q for q in value.get("query_ids", []) if isinstance(q, str))
                ids.update(
                    value[k] for k in ("query_id", "last_query_id") if isinstance(value.get(k), str)
                )
                for child in value.values():
                    if isinstance(child, (dict, list)):
                        collect(child)
            elif isinstance(value, list):
                for child in value:
                    collect(child)

        collect(values)
        needed = sorted(ids - self.rows.keys())[: max(0, 20_000 - len(self.rows))]
        for start in range(0, len(needed), 200):
            batch = needed[start : start + 200]
            rows = self.catalog.select(
                "SELECT query_id,dataset_id,context_json FROM queries WHERE query_id IN ("
                + ",".join("?" for _ in batch)
                + ")",
                batch,
            )
            self.rows.update({q: None for q in batch})
            self.rows.update({r["query_id"]: r for r in rows})

    def check(self, value):
        if isinstance(value, dict):
            source = value.get("source")
            if isinstance(source, dict):
                key = dumps(source)
                if key not in self.sources:
                    self.policy.check_source(source, rules=self.rules)
                    self.sources.add(key)
            stamps = value.get("_access")
            if stamps:
                key = dumps(stamps)
                if key not in self.stamps:
                    self.policy.check(stamps, rules=self.rules)
                    self.stamps.add(key)
            ids = list(value.get("query_ids", []))
            ids.extend(value[key] for key in ("query_id", "last_query_id") if value.get(key))
            for query in ids:
                if query in self.queries:
                    continue
                if query in self.rows:
                    row = self.rows[query]
                else:
                    found = self.catalog.select(
                        "SELECT dataset_id,context_json FROM queries WHERE query_id=?", [query]
                    )
                    row = found[0] if found else None
                if row:
                    self.policy.check_query(
                        row["dataset_id"], json.loads(row["context_json"]), rules=self.rules
                    )
                    self.queries.add(query)
            for child in value.values():
                if isinstance(child, (dict, list)):
                    self.check(child)
        elif isinstance(value, list):
            for child in value:
                self.check(child)
