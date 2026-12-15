import pytest
from httpx import AsyncClient, ASGITransport

from config import get_settings
from main import app


@pytest.fixture(autouse=True)
def _disable_parser_isolation(monkeypatch):
    """Default-off for tests: in-process parsing so mocks on DocumentConverter
    and friends take effect. Tests exercising the subprocess pool directly
    (tests/test_parsers/test_isolation.py) bypass this by not calling parser
    classes.
    """
    monkeypatch.setattr(get_settings(), "parser_isolation", False)


@pytest.fixture(autouse=True)
def _allow_unauthenticated_in_tests(monkeypatch):
    """Tests don't set up auth secrets; the W5-5 guardrail would 503 them.

    Default to the "dev" mode for the whole suite so route-level tests
    don't need to monkey with auth. test_api/test_auth.py exercises the
    guardrail explicitly by re-flipping this to False.
    """
    monkeypatch.setattr(get_settings(), "allow_unauthenticated", True)


@pytest.fixture(autouse=True)
def _skip_egress_dns_check(request, monkeypatch):
    """The httpx egress hook re-resolves every request's host; tests use
    fake hosts (``x.test``) behind MockTransport, so stub the DNS check.
    tests/test_parsers/test_egress.py opts back in with
    ``@pytest.mark.real_egress_guard``.
    """
    if request.node.get_closest_marker("real_egress_guard"):
        return

    async def _noop(url):
        return None

    monkeypatch.setattr("parsers.url._egress.reresolve_and_check_ssrf", _noop)


@pytest.fixture(autouse=True)
def _reset_circuit_breakers():
    """Each test starts with a clean breaker registry so one test's forced
    failures can't open the circuit for the next test.
    """
    from infra.circuit_breaker import _reset_breakers_for_tests
    _reset_breakers_for_tests()
    yield
    _reset_breakers_for_tests()


@pytest.fixture(autouse=True)
def _isolated_ratelimit_backend(monkeypatch):
    """Swap the rate-limit singleton to in-memory and reset between tests.

    Without this the inbound route limiter (api.rate_limit) would try the
    real Redis on first use — CI doesn't run Redis, so every test would
    pay one connection timeout and then fall back to a process-wide
    in-memory bucket that bleeds across tests. Using MemoryStorage
    directly is the cheaper, deterministic equivalent. Also disable the
    Redis SSE event bus in unit tests unless a test overrides redis_url.
    """
    from limits.aio.storage import MemoryStorage
    from pydantic import SecretStr
    from infra import ratelimit
    monkeypatch.setattr(get_settings(), "redis_url", SecretStr(""))
    ratelimit._reset_for_tests()
    ratelimit._set_storage_for_tests(MemoryStorage())
    yield
    ratelimit._reset_for_tests()


@pytest.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c
