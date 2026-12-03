import hashlib
import hmac
import json
import re
import secrets
from dataclasses import replace
from time import time

from filelock import FileLock

from .common import DataAgentError, atomic_json

ROLES = ("admin", "reviewer", "analyst")
IDENTIFIER = re.compile(r"[a-z][a-z0-9_-]{0,39}")


def identifier(value):
    if not IDENTIFIER.fullmatch(value):
        raise DataAgentError(
            "用户名与工作区须以小写字母开头，最多 40 个字母、数字、下划线或短横线。"
        )
    return value


def require_role(settings, *roles):
    if settings.team_mode and (not settings.tenant or settings.role not in roles):
        raise DataAgentError("当前账号没有执行此操作的权限。")


def password_hash(password, salt):
    return hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1).hex()


class Accounts:
    def __init__(self, settings):
        self.settings = settings
        self.path = settings.home / "team-accounts.json"

    def _read(self):
        from .postgres_store import enabled
        if enabled(self.settings):
            from .shared_identity import read_accounts
            return read_accounts(self.settings)
        return json.loads(self.path.read_text(encoding="utf-8")) if self.path.exists() else {}

    def set_account(self, name, tenant, role, password):
        identifier(name)
        identifier(tenant)
        if role not in ROLES or not 12 <= len(password) <= 128:
            raise DataAgentError("请选择有效角色并使用 12 至 128 字符的密码。")
        salt = secrets.token_bytes(16)
        from .postgres_store import enabled
        if enabled(self.settings):
            from .shared_identity import save_account
            save_account(self.settings,name,{"tenant":tenant,"role":role,"salt":salt.hex(),"hash":password_hash(password,salt)})
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with FileLock(str(self.path) + ".lock", timeout=15):
            accounts = self._read()
            accounts[name] = {
                "tenant": tenant,
                "role": role,
                "salt": salt.hex(),
                "hash": password_hash(password, salt),
            }
            atomic_json(self.path, accounts)

    def authenticate(self, name, password):
        if not IDENTIFIER.fullmatch(name) or not 1 <= len(password) <= 128:
            return None
        account = self._read().get(name)
        salt = bytes.fromhex(account["salt"]) if account else bytes(16)
        actual = password_hash(password, salt)
        expected = account["hash"] if account else "0" * len(actual)
        return account["hash"] if hmac.compare_digest(actual, expected) and account else None

    def resolve(self, name, proof):
        account = self._read().get(name)
        if not account or not proof or not hmac.compare_digest(account["hash"], proof):
            return None
        return self.scope(account["tenant"], name, account["role"])

    def scope(self, tenant, actor, role):
        tenant = identifier(tenant)
        identifier(actor)
        if role not in ROLES:
            raise DataAgentError("团队账号角色配置无效。")
        root = (self.settings.home / "teams").absolute()
        target = root / tenant
        if target.resolve() != target:
            raise DataAgentError("团队目录不能使用重定向路径。")
        try:
            api = json.loads(self.settings.team_api_configs or "{}").get(tenant, {})
            origins = api.get("origins", [])
            bearers = api.get("bearers", {})
            if not isinstance(origins, list) or not all(
                isinstance(value, str) for value in origins
            ):
                raise ValueError
            if not isinstance(bearers, dict):
                raise ValueError
        except (AttributeError, TypeError, ValueError):
            raise DataAgentError("团队 API 配置格式无效。") from None
        return replace(
            self.settings,
            home=target,
            tenant=tenant,
            actor=actor,
            role=role,
            skill_origins=tuple(origins),
            skill_bearers=json.dumps(bearers),
        )

    def oidc_scope(self, claims):
        try:
            issuer, subject = claims["iss"], claims["sub"]
            expiry = int(claims["exp"])
            if not issuer or not subject or expiry <= time():
                return None
            member = json.loads(self.settings.oidc_members or "{}").get(f"{issuer}|{subject}")
            if not member:
                return None
            scoped = self.scope(member["tenant"], member["actor"], member["role"])
            methods = claims.get("amr", [])
            auth_time = int(claims.get("auth_time", 0) or 0)
            if isinstance(methods, list) and "mfa" in methods and 0 < auth_time <= time():
                return replace(scoped, mfa_until=min(expiry, auth_time + 900))
            return scoped
        except (AttributeError, KeyError, TypeError, ValueError):
            return None

    def member_scope(self, tenant, actor):
        """Resolve a scheduled task owner from the current local configuration."""
        if self.settings.team_login == "password":
            account = self._read().get(actor)
            if account and account["tenant"] == tenant:
                return self.scope(tenant, actor, account["role"])
        elif self.settings.team_login == "oidc":
            members = json.loads(self.settings.oidc_members or "{}")
            if not isinstance(members, dict):
                return None
            roles = {
                entry["role"]
                for entry in members.values()
                if isinstance(entry, dict)
                and entry.get("tenant") == tenant
                and entry.get("actor") == actor
                and entry.get("role") in ROLES
            }
            if len(roles) == 1:
                return self.scope(tenant, actor, roles.pop())
        return None
