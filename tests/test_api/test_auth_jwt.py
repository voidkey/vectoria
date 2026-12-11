"""Strict JWT verification, named service keys, on-behalf-of scoping,
and structured 401 rejection reasons."""
import time

import jwt as pyjwt
import pytest
from fastapi import Request

from api.auth import (
    ON_BEHALF_HEADER, auth_config_warnings, get_principal, require_api_key, verify_auth,
)
from api.errors import AppError
from config import get_settings

SECRET = "a-jwt-secret-at-least-32-bytes-long!"


def _req(headers: dict[str, str] | None = None) -> Request:
    headers = headers or {}
    return Request({
        "type": "http", "method": "GET", "path": "/v1/test",
        "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()],
    })


def _tok(**claims) -> str:
    now = int(time.time())
    payload = {"uid": "42", "typ": "access", "iss": "auth-service", "iat": now, "exp": now + 300}
    payload.update(claims)
    return pyjwt.encode({k: v for k, v in payload.items() if v is not None}, SECRET, algorithm="HS256")


@pytest.fixture
def settings(monkeypatch):
    s = get_settings()
    monkeypatch.setattr(s.api_key, "get_secret_value", lambda: "")
    monkeypatch.setattr(s.jwt_secret, "get_secret_value", lambda: SECRET)
    monkeypatch.setattr(s, "jwt_algorithm", "HS256")
    monkeypatch.setattr(s, "jwt_issuer", "")
    monkeypatch.setattr(s, "jwt_valid_issuers", ["auth-service"])
    monkeypatch.setattr(s, "jwt_leeway_seconds", 30)
    monkeypatch.setattr(s, "api_keys", {})
    monkeypatch.setattr(s, "allow_unauthenticated", False)
    return s


async def _jwt(token: str) -> Request:
    req = _req({"X-Authorization-Token": token})
    await verify_auth(req)
    return req


@pytest.mark.parametrize("claims", [
    {"typ": "refresh", "exp": int(time.time()) + 7 * 86400},   # refresh token as credential
    {"typ": None},                                            # pre-v0.6 token, no typ
    {"exp": None},                                            # never-expiring
    {"uid": None},
    {"uid": ""},
    {"uid": 42},                                              # uid must be a string
    {"iss": None},                                            # iss required when issuers set
    {"iss": "someone-else"},
])
async def test_rejects_invalid_access_token_claims(settings, claims):
    with pytest.raises(AppError) as ei:
        await _jwt(_tok(**claims))
    assert ei.value.status_code == 401


async def test_leeway_absorbs_issuer_clock_ahead(settings):
    # Issuer's clock 2s ahead of ours: iat is "in the future" here.
    req = await _jwt(_tok(iat=int(time.time()) + 2))
    assert get_principal(req).uid == "42"


async def test_leeway_is_bounded(settings):
    with pytest.raises(AppError):
        await _jwt(_tok(exp=int(time.time()) - 120))


async def test_valid_issuers_is_a_list(settings, monkeypatch):
    monkeypatch.setattr(settings, "jwt_valid_issuers", ["auth-service", "renamed"])
    await _jwt(_tok(iss="renamed"))


async def test_legacy_jwt_issuer_still_honoured(settings, monkeypatch):
    monkeypatch.setattr(settings, "jwt_valid_issuers", [])
    monkeypatch.setattr(settings, "jwt_issuer", "auth-service")
    await _jwt(_tok())
    with pytest.raises(AppError):
        await _jwt(_tok(iss="other"))


async def test_bearer_prefix_on_custom_header(settings):
    req = await _jwt("Bearer " + _tok())
    assert get_principal(req).kind == "jwt"


async def test_principal_carries_uid_and_team_scope(settings):
    req = await _jwt(_tok(meta={"stid": 7, "src": "web"}))
    p = get_principal(req)
    assert (p.kind, p.uid, p.team_id, p.is_scoped) == ("jwt", "42", "7", True)


async def test_jwt_caller_cannot_claim_on_behalf(settings, monkeypatch):
    monkeypatch.setattr(settings, "api_keys", {"backend": _secret("svc-key-backend")})
    req = _req({"X-Authorization-Token": _tok(), ON_BEHALF_HEADER: "999"})
    await verify_auth(req)
    assert get_principal(req).uid == "42"


def _secret(v):
    from pydantic import SecretStr
    return SecretStr(v)


async def test_named_service_keys(settings, monkeypatch):
    monkeypatch.setattr(settings, "api_keys", {
        "backend": _secret("svc-key-backend"), "ops": _secret("svc-key-ops")})
    req = _req({"X-API-Key": "svc-key-ops"})
    assert await verify_auth(req) is None
    p = get_principal(req)
    assert (p.kind, p.service, p.is_scoped) == ("service", "ops", False)

    with pytest.raises(AppError) as ei:
        await verify_auth(_req({"X-API-Key": "nope"}))
    assert ei.value.status_code == 401


async def test_legacy_api_key_is_service_default(settings, monkeypatch):
    monkeypatch.setattr(settings.api_key, "get_secret_value", lambda: "legacy-key")
    req = _req({"X-API-Key": "legacy-key"})
    await verify_auth(req)
    assert get_principal(req).service == "default"


async def test_service_on_behalf_is_scoped(settings, monkeypatch):
    monkeypatch.setattr(settings, "api_keys", {"backend": _secret("svc-key-backend")})
    req = _req({"X-API-Key": "svc-key-backend", ON_BEHALF_HEADER: " 42 "})
    await verify_auth(req)
    p = get_principal(req)
    assert (p.service, p.uid, p.is_scoped, p.label()) == ("backend", "42", True, "key:backend@42")


async def test_require_api_key_accepts_named_key(settings, monkeypatch):
    monkeypatch.setattr(settings, "api_keys", {"ops": _secret("svc-key-ops")})
    req = _req({"X-API-Key": "svc-key-ops"})
    await require_api_key(req)
    assert get_principal(req).service == "ops"
    with pytest.raises(AppError) as ei:
        await require_api_key(_req({"X-Authorization-Token": _tok()}))
    assert ei.value.status_code == 403


def test_config_warnings(settings, monkeypatch):
    assert auth_config_warnings() == []
    monkeypatch.setattr(settings, "jwt_valid_issuers", [])
    assert any("JWT_VALID_ISSUERS" in w for w in auth_config_warnings())


# --- rejection reasons -------------------------------------------------------
# The wire detail stays generic; error_data.reason tells a client whether a
# refresh can help (token_expired) or not (everything else).

@pytest.mark.parametrize("token, reason", [
    (lambda: _tok(exp=int(time.time()) - 3600), "token_expired"),
    (lambda: pyjwt.encode({"uid": "42", "typ": "access", "iss": "auth-service",
                           "exp": int(time.time()) + 300},
                          "another-secret-that-is-32-bytes-long!!", algorithm="HS256"),
     "invalid_signature"),
    (lambda: "not-a-jwt", "malformed_token"),
    (lambda: _tok(iss="someone-else"), "invalid_issuer"),
    (lambda: _tok(uid=" "), "missing_uid"),
    (lambda: _tok(typ="refresh"), "wrong_token_type"),
])
async def test_rejection_reports_reason(settings, token, reason):
    from infra.metrics import AUTH_REJECTIONS
    before = AUTH_REJECTIONS.labels(reason=reason)._value.get()
    with pytest.raises(AppError) as exc:
        await _jwt(token())
    err = exc.value
    assert err.status_code == 401
    assert err.detail == "Invalid or expired token"
    assert err.error_data == {"reason": reason}
    assert err.headers["WWW-Authenticate"] == 'Bearer error="invalid_token"'
    assert AUTH_REJECTIONS.labels(reason=reason)._value.get() == before + 1


async def test_missing_credentials_reason(settings):
    with pytest.raises(AppError) as exc:
        await verify_auth(_req())
    assert exc.value.error_data == {"reason": "missing_credentials"}
    assert exc.value.detail == "Missing authentication credentials"
    assert exc.value.headers["WWW-Authenticate"] == "Bearer"


async def test_invalid_api_key_reason(settings, monkeypatch):
    monkeypatch.setattr(settings, "api_keys", {"ops": _secret("svc-key-ops")})
    with pytest.raises(AppError) as exc:
        await verify_auth(_req({"X-API-Key": "wrong"}))
    assert exc.value.error_data == {"reason": "invalid_api_key"}
    assert exc.value.detail == "Invalid API key"
