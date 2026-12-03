import json
import smtplib
import ssl
from email.message import EmailMessage
from urllib.parse import urlsplit

import httpx

from .common import DataAgentError
from .report_exports import render_document

KINDS = {"email", "wecom", "dingtalk", "feishu", "webhook"}


def channels(settings):
    try:
        raw = json.loads(settings.report_channels or "{}")
        if not isinstance(raw, dict):
            raise ValueError
        return {
            name: item
            for name, item in raw.items()
            if name != "in_app"
            and item.get("kind") in KINDS
            and item.get("tenant", "") == settings.tenant
        }
    except (ValueError, AttributeError) as exc:
        raise DataAgentError("报告渠道配置无效。") from exc


def send_report(settings, channel, report, *, transport=None, smtp_factory=None, idempotency_key=None, before_send=None):
    if channel == "in_app":
        return
    item = channels(settings).get(channel)
    if not item:
        raise DataAgentError("分发渠道不存在或不属于当前工作区。")
    from .catalog import Catalog
    from .egress import EgressPolicy, resources_from
    from .object_access import ObjectAccess, check_history
    catalog = Catalog(settings)
    if catalog.select("SELECT 1 FROM reports WHERE report_id=?", [report["report_id"]]):
        # Retrieve again at send time: an old in-memory dictionary is not an export capability.
        from .reporting import ReportService
        ObjectAccess(catalog).require(report["report_id"], write=True)
        report = ReportService(settings).get(report["report_id"])
    elif settings.team_mode:
        raise DataAgentError("团队分发必须引用已保存且归属本人的报告。")
    check_history(catalog, report)
    resources = resources_from(catalog, report) or {"unclassified"}
    kind = item["kind"]
    target = (f"smtps://{item['host']}:{int(item.get('port',465))}" if kind == "email" else item["url"])
    EgressPolicy(settings).check(target, "report", {"title": report["title"], "results": report["results"]},
        resources=resources, recipients=item.get("to", ()))
    text = render_document(report, "md").decode()
    try:
        if kind == "email":
            email = EmailMessage()
            email["Subject"], email["From"] = report["title"], item["from"]
            email["To"] = ", ".join(item["to"])
            email.set_content(text)
            email.add_alternative(render_document(report, "html").decode(), subtype="html")
            factory = smtp_factory or smtplib.SMTP_SSL
            with factory(
                item["host"],
                int(item.get("port", 465)),
                timeout=15,
                context=ssl.create_default_context(),
            ) as client:
                if item.get("username"):
                    client.login(item["username"], item["password"])
                if before_send:
                    before_send()
                client.send_message(email)
            return

        url = item["url"]
        parsed = urlsplit(url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.fragment:
            raise DataAgentError("报告 Webhook 必须使用 HTTPS 地址。")
        if kind in ("wecom", "dingtalk"):
            payload = {"msgtype": "text", "text": {"content": text[:1500]}}
        elif kind == "feishu":
            payload = {"msg_type": "text", "content": {"text": text[:1500]}}
        else:
            payload = {"report_id": report["report_id"], "title": report["title"], "markdown": text}
        with httpx.Client(timeout=15, trust_env=False, follow_redirects=False, transport=transport) as client:
            if before_send:
                before_send()
            response = client.post(url, json=payload,
                headers={"Idempotency-Key": idempotency_key} if idempotency_key else None)
            response.raise_for_status()
            if kind != "webhook":
                body = response.json()
                for key in ("errcode", "code", "StatusCode"):
                    if key in body and str(body[key]) != "0":
                        raise DataAgentError("机器人未接受报告。")
    except (
        httpx.HTTPError,
        OSError,
        smtplib.SMTPException,
        ValueError,
        KeyError,
        TypeError,
    ) as exc:
        raise DataAgentError("报告分发失败，请检查渠道配置和服务状态。") from exc
