from .catalog import Catalog
from .catalog_transactions import reservation
from .common import DataAgentError, dumps, now, uid


def reserve_tokens(settings, payload):
    if not (settings.model_daily_tokens or settings.model_workspace_daily_tokens):
        return None
    estimate = len(dumps(payload).encode("utf-8")) + settings.model_max_tokens + 1024
    catalog = Catalog(settings)
    day = now()[:10]
    ticket = uid("model")
    key = "model-budget/" + day + ("" if settings.model_workspace_daily_tokens else "/" + settings.actor)
    with reservation(catalog, key, transaction=True) as connection:
        used = connection.execute(
            "SELECT coalesce(sum(coalesce(observed,reserved)),0) FROM model_token_ledger WHERE actor=? AND day=?",
            [settings.actor, day],
        ).fetchone()[0]
        if settings.model_daily_tokens and used + estimate > settings.model_daily_tokens:
            raise DataAgentError("预计模型请求超过本账号每日 Token 预算。")
        if settings.model_workspace_daily_tokens:
            workspace_used = connection.execute(
                "SELECT coalesce(sum(coalesce(observed,reserved)),0) FROM model_token_ledger WHERE day=?",
                [day],
            ).fetchone()[0]
            if workspace_used + estimate > settings.model_workspace_daily_tokens:
                raise DataAgentError("预计模型请求超过当前工作区每日 Token 预算。")
        connection.execute(
            "INSERT INTO model_token_ledger VALUES (?,?,?,?,NULL)",
            [ticket, settings.actor, day, estimate],
        )
    return ticket


def settle_tokens(settings, ticket, count):
    if ticket:
        Catalog(settings).execute(
            "UPDATE model_token_ledger SET observed=? WHERE request_id=? AND actor=?",
            [count, ticket, settings.actor],
        )
