"""Local concept-aware similarity for metadata retrieval; no catalog text leaves the workspace."""

import math
import re
from collections import Counter

TOPICS = {
    "commerce_value": ("gmv", "gross merchandise value", "成交额", "成交金额", "交易额", "商品销售额", "sales value", "order value", "merchandise amount", "商品金额"),
    "revenue": ("revenue", "net sales", "营业额", "营收", "收入", "销售收入", "revenue recognition"),
    "retention": ("retention", "repeat purchase", "回购", "复购", "留存", "活跃回访"),
    "order": ("order", "orders", "purchase", "交易订单", "购买订单", "订单", "下单"),
    "delivery": ("delivery", "shipment", "fulfillment", "送达", "发货", "履约", "配送"),
    "customer": ("customer", "buyer", "consumer", "客户", "消费者", "买家", "用户画像"),
    "product": ("product", "sku", "category", "商品", "品类", "产品"),
    "acquisition": ("acquisition", "activation", "新增用户", "拉新", "获客", "激活"),
    "inventory": ("inventory", "stock", "warehouse", "库存", "仓储", "存货"),
    "geography": ("region", "geography", "location", "地区", "区域", "地理"),
    "refund": ("refund", "return", "chargeback", "退款", "退货", "售后"),
    "quality": ("quality", "validity", "quality check", "数据质量", "校验"),
}


def features(value, tokenizer):
    value = value.casefold().replace("_", " ")
    terms = Counter({"word:"+word: 1 for word in tokenizer(value)})
    for topic, aliases in TOPICS.items():
        if any(
            alias in value if any(ord(char) > 127 for char in alias)
            else re.search(r"\b" + re.escape(alias) + r"\b", value)
            for alias in aliases
        ):
            terms["concept:"+topic] = 4
    return terms


def rank_assets(query, entries, tokenizer):
    if not query.strip():
        return entries
    needle = features(query[:400], tokenizer)
    corpus = []
    for entry in entries:
        value = " ".join([
            entry["name"], entry["description"], *entry["terms"], *entry["tags"],
            *(c["name"] + " " + c["description"] for c in entry["columns"][:25]),
        ])
        corpus.append(features(value[:6000], tokenizer))
    frequency = Counter(term for doc in corpus for term in doc)

    def weights(vec):
        return {k: v*(1 + math.log((1 + len(corpus))/(1 + frequency[k]))) for k, v in vec.items()}

    a = weights(needle)
    a_norm = math.sqrt(sum(v*v for v in a.values()))
    scored = []
    for entry, doc in zip(entries, corpus, strict=True):
        b = weights(doc)
        dot = sum(weight*b.get(key, 0) for key, weight in a.items())
        if not dot or not a_norm:
            continue
        score = dot / (a_norm * math.sqrt(sum(v*v for v in b.values())))
        scored.append((score, entry | {"similarity": round(score, 4)}))
    return [entry for _, entry in sorted(scored, key=lambda pair: (-pair[0], pair[1]["name"]))]
