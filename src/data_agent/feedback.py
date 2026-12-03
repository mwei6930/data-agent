import json
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

from .catalog import Catalog
from .common import DataAgentError, dumps, now
from .identity import require_role
from .query import QueryService

REASONS = {
    None: "未选择",
    "intent": "理解错误",
    "sql": "SQL 错误",
    "data": "数据错误",
    "other": "其他",
}
RATINGS = {None: "未评分", 1: "正确", 0: "部分正确", -1: "错误"}
ACTIONS = {
    "intent": "复核相关术语、同义词与多轮条件继承。",
    "sql": "将修正 SQL 纳入留出测试并检查连接和聚合口径。",
    "data": "复查数据快照、质量规则和字段定义。",
    "other": "抽样复核反馈备注和原查询。",
}


def summarize(rows):
    ratings, issues = Counter(), Counter()
    for _, rating, reason, count in rows:
        ratings[RATINGS[rating]] += count
        if reason and rating != 1:
            issues[reason] += count
    return {
        "responses": sum(ratings.values()),
        "ratings": dict(ratings),
        "issues": [
            {"类型": REASONS[key], "次数": count, "改进建议": ACTIONS[key]}
            for key, count in issues.most_common()
        ],
    }


FEEDBACK_COUNTS = """SELECT f.actor,f.rating,d.error_type,count(*)
FROM result_feedback f LEFT JOIN feedback_details d USING(actor,result_id)
WHERE f.updated_at>=? AND f.updated_at<=?"""


class FeedbackStore:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)

    def save(
        self,
        result_id,
        *,
        rating,
        favorite,
        note,
        error_type=None,
        correction="",
        tags=(),
        use_example=False,
    ):
        from .analysis import resolve_result

        resolve_result(self.settings, result_id)
        tags = list(dict.fromkeys(value.strip() for value in tags if value.strip()))
        if (
            rating not in RATINGS
            or error_type not in REASONS
            or len(note) > 500
            or len(correction) > 1000
            or len(tags) > 8
            or any(len(tag) > 30 for tag in tags)
        ):
            raise DataAgentError("反馈字段超过限制或选项无效。")
        if use_example and (not favorite or rating != 1 or not result_id.startswith("query_")):
            raise DataAgentError("已收藏并标为正确的 SQL 查询可以加入示例库。")
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                """INSERT INTO result_feedback VALUES (?,?,?,?,?,?)
                   ON CONFLICT(actor,result_id) DO UPDATE SET rating=excluded.rating,
                     favorite=excluded.favorite,note=excluded.note,updated_at=excluded.updated_at""",
                [self.settings.actor, result_id, rating, favorite, note, now()],
            )
            connection.execute(
                """INSERT INTO feedback_details VALUES (?,?,?,?,?,?)
                   ON CONFLICT(actor,result_id) DO UPDATE SET error_type=excluded.error_type,
                     correction=excluded.correction,tags_json=excluded.tags_json,
                     use_example=excluded.use_example""",
                [self.settings.actor, result_id, error_type, correction, dumps(tags), use_example],
            )
            connection.execute("COMMIT")

    def read(self, result_id=None):
        return self.catalog.select(
            """SELECT f.*,d.error_type,d.correction,d.tags_json,d.use_example
               FROM result_feedback f LEFT JOIN feedback_details d USING(actor,result_id)
               WHERE actor=? AND (? IS NULL OR result_id=?) ORDER BY updated_at DESC LIMIT 300""",
            [self.settings.actor, result_id, result_id],
        )

    def summary(self, days=30):
        instant = datetime.now(timezone.utc)
        earliest = (instant - timedelta(days=days)).isoformat()
        with self.catalog.connect() as connection:
            return summarize(
                connection.execute(
                    FEEDBACK_COUNTS + " AND f.actor=? GROUP BY 1,2,3 ORDER BY 3",
                    [earliest, instant.isoformat(), self.settings.actor],
                ).fetchall()
            )

    def run_due(self, *, instant=None, before_commit=None):
        require_role(self.settings, "admin")
        instant = instant or datetime.now(timezone.utc)
        week = (instant.date() - timedelta(days=instant.weekday())).isoformat()
        generated_at = instant.isoformat()
        earliest = (instant - timedelta(days=30)).isoformat()
        with self.catalog.connect() as connection:
            rows = connection.execute(
                FEEDBACK_COUNTS + " AND NOT EXISTS (SELECT 1 FROM feedback_reports r "
                "WHERE r.actor=f.actor AND r.week_start=?) GROUP BY 1,2,3 ORDER BY 1,3",
                [earliest, generated_at, week],
            ).fetchall()
            grouped = defaultdict(list)
            for row in rows:
                grouped[row[0]].append(row)
            if grouped:
                connection.execute("BEGIN")
                connection.executemany(
                    "INSERT INTO feedback_reports VALUES (?,?,?,?)",
                    [
                        (actor, week, generated_at, dumps(summarize(entries)))
                        for actor, entries in grouped.items()
                    ],
                )
                if before_commit:
                    before_commit()
                connection.execute("COMMIT")
        return len(grouped)

    def latest_report(self):
        reports = self.catalog.select(
            """SELECT week_start,created_at,summary_json FROM feedback_reports
               WHERE actor=? ORDER BY week_start DESC LIMIT 1""",
            [self.settings.actor],
        )
        if not reports:
            return None
        report = reports[0]
        return json.loads(report.pop("summary_json")) | report

    def preferences(self, dataset_id):
        return self.catalog.select(
            """SELECT json_extract_string(q.context_json,'$.metric') AS metric,
                      json_extract(q.context_json,'$.group_by')::VARCHAR AS dimensions,
                      count(*) AS uses
               FROM queries q JOIN query_execution e USING(query_id)
               WHERE e.actor=? AND q.dataset_id=? AND q.status='succeeded'
                 AND json_extract_string(q.context_json,'$.metric') IS NOT NULL
               GROUP BY 1,2 ORDER BY uses DESC,metric,dimensions LIMIT 3""",
            [self.settings.actor, dataset_id],
        )

    def corrections(self, dataset_id, question=None):
        """Use only the actor's still-accessible intent and SQL corrections."""
        def terms(value):
            return (
                set(re.findall(r"[a-z0-9_]+", value.casefold()))
                | set(re.findall(r"(?=([\u3400-\u9fff]{2}))", value))
            )

        matches = []
        words = terms(question or "")
        query_service = QueryService(self.settings)
        for item in self.read():
            if (item["rating"] not in (-1, 0) or item["error_type"] not in ("intent", "sql")
                    or not (item["correction"] or "").strip() or not item["result_id"].startswith("query_")):
                continue
            try:
                query = query_service.get(item["result_id"])
            except (DataAgentError, ValueError):
                continue
            if dataset_id is not None and query["dataset_id"] != dataset_id:
                continue
            context = " ".join([item["note"], item["tags_json"] or "", item["correction"]])
            score = len(words & terms(context))
            if question is not None and not score:
                continue
            matches.append((score, {"dataset_id": query["dataset_id"], "error_type": item["error_type"],
                                    "correction": item["correction"], "context": item["note"],
                                    "reference": item["result_id"]}))
        return [item for _, item in sorted(matches, key=lambda pair: -pair[0])][:2 if question else 100]

    def export_corrections(self):
        return "\n".join(dumps(item) for item in self.corrections(None)) + "\n"

    def examples(self, dataset_id, question):
        examples = []
        words = set(re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]", question.casefold()))
        queries = None
        for item in self.read():
            if not item["use_example"] or not item["favorite"] or item["rating"] != 1:
                continue
            queries = queries or QueryService(self.settings)
            try:
                query = queries.get(item["result_id"])
            except (DataAgentError, ValueError):
                continue
            if query["dataset_id"] != dataset_id or query["status"] != "succeeded":
                continue
            description = " ".join([item["note"], item["tags_json"] or ""])
            score = len(
                words & set(re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]", description.casefold()))
            )
            if score:
                examples.append(
                    (
                        score,
                        {"description": description[:300], "sql": query["normalized_sql"][:1500]},
                    )
                )
        return [
            example for _, example in sorted(examples, key=lambda pair: pair[0], reverse=True)[:3]
        ]


def confidence_evidence(result):
    scores = {
        "受控执行成功": 50 if result.get("status") == "succeeded" else 0,
        "具备版本化业务口径": 20 if result.get("context", {}).get("_semantic") else 0,
        "来源快照可追溯": 15 if result.get("snapshot_id") else 0,
        "未触及结果上限": 10 if not result.get("truncated") else 0,
        "有返回行": 5 if result.get("rows") else 0,
    }
    return {"证据评分": sum(scores.values()), "评分细项": scores, "含义": "执行和来源的可核验程度"}


def feedback_panel(settings, reference, key):
    import streamlit as st

    store = FeedbackStore(settings)
    records = store.read(reference)
    item = records[0] if records else {}
    with st.popover("反馈与收藏"):
        with st.form(key + "_feedback"):
            ratings, reasons = list(RATINGS), list(REASONS)
            rating = st.selectbox(
                "结果是否正确",
                ratings,
                index=ratings.index(item.get("rating")),
                format_func=RATINGS.get,
            )
            reason = st.selectbox(
                "错误类型",
                reasons,
                index=reasons.index(item.get("error_type")),
                format_func=REASONS.get,
            )
            correction = st.text_area(
                "修正后的问题或 SQL", item.get("correction") or "", max_chars=1000
            )
            note = st.text_input("备注", item.get("note", ""), max_chars=500)
            tags = st.text_input(
                "收藏标签（用逗号分隔）", ", ".join(json.loads(item.get("tags_json") or "[]"))
            )
            favorite = st.checkbox("收藏此结果", value=bool(item.get("favorite")))
            example = st.checkbox(
                "加入个人示例库",
                value=bool(item.get("use_example")),
                disabled=not reference.startswith("query_"),
            )
            if st.form_submit_button("保存反馈"):
                try:
                    store.save(
                        reference,
                        rating=rating,
                        favorite=favorite,
                        note=note,
                        error_type=reason,
                        correction=correction,
                        tags=re.split(r"[,，]", tags),
                        use_example=example,
                    )
                    st.success("反馈已保存。")
                except DataAgentError as exc:
                    st.error(str(exc))


def show_feedback_summary(settings):
    import streamlit as st

    store = FeedbackStore(settings)
    def download_feedback(producer):
        from .egress import EgressPolicy
        EgressPolicy(settings).download({"dataset_id": "workspace:feedback"})
        return producer()
    with st.expander("我的反馈分析与收藏"):
        summary = store.summary()
        st.caption(f"最近 30 天 · {summary['responses']} 条反馈")
        st.json(dict(summary["ratings"]), expanded=False)
        st.dataframe(summary["issues"], hide_index=True)
        if report := store.latest_report():
            st.caption(f"定期反馈报告 · {report['week_start']} 当周 · {report['responses']} 条反馈")
            st.dataframe(report["issues"], hide_index=True)
            st.download_button(
                "下载反馈报告", lambda: download_feedback(lambda: dumps(report)), "feedback-report.json", mime="application/json"
            )
        if store.corrections(None):
            st.download_button("下载我的历史修正（JSONL）", lambda: download_feedback(store.export_corrections),
                               "feedback-corrections.jsonl", mime="application/jsonl")
        favorites = [
            {
                "结果": row["result_id"],
                "备注": row["note"],
                "标签": "、".join(json.loads(row["tags_json"] or "[]")),
            }
            for row in store.read()
            if row["favorite"]
        ]
        st.dataframe(favorites, hide_index=True)
