"""GarminClient: per-login token store, login failures held, session resets, metric error handling."""

from pathlib import Path

import pytest
from garminconnect import (
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectTooManyRequestsError,
)

from cairn_garmin.garmin_client import (
    LOGIN_FAILED_HOLD_S,
    RATE_LIMITED_HOLD_S,
    REJECTED_HOLD_S,
    TOKEN_FILE,
    Cooldown,
    GarminClient,
    LoginFailed,
    LoginRateLimited,
    LoginRejected,
    _http_status,
    _safe,
    login_key,
)
from tests.fakes import FakeGarmin, http_error


@pytest.fixture(autouse=True)
def fake_garmin(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeGarmin.install(monkeypatch)


@pytest.fixture
def home(tmp_path: Path) -> Path:
    return tmp_path / "acc"


def _tokens(home: Path, email: str) -> Path:
    return home / login_key(email) / TOKEN_FILE


def test_credential_login_stores_tokens_per_login(home: Path) -> None:
    c = GarminClient("e@b", "p", str(home))
    c.get_activity("1")
    c.get_activity("2")
    assert FakeGarmin.credential_logins == ["e@b"]
    assert _tokens(home, "e@b").read_text() == "e@b"


def test_resumes_stored_tokens(home: Path) -> None:
    GarminClient("e@b", "p", str(home)).get_activity("1")
    GarminClient("e@b", "new-password", str(home)).get_activity("1")
    assert FakeGarmin.credential_logins == ["e@b"]
    assert FakeGarmin.instances[-1].session == "e@b"


def test_login_key_normalises_the_email() -> None:
    assert login_key(" E@B.com ") == login_key("e@b.com") != login_key("f@b.com")


def test_new_login_never_resumes_and_then_removes_the_old_tokens(home: Path) -> None:
    GarminClient("old@b", "p", str(home)).get_activity("1")
    (home / "other").mkdir()
    GarminClient("new@b", "p", str(home)).get_activity("1")
    assert FakeGarmin.credential_logins == ["old@b", "new@b"]
    assert FakeGarmin.instances[-1].session == "new@b"
    assert not _tokens(home, "old@b").parent.exists()
    assert _tokens(home, "new@b").exists()
    assert (home / "other").is_dir()  # only login directories are removed


def test_legacy_tokens_move_to_the_login_dir(home: Path) -> None:
    home.mkdir()
    (home / TOKEN_FILE).write_text("e@b")  # seeded by hand, or from an earlier release
    GarminClient("e@b", "p", str(home)).get_activity("1")
    assert FakeGarmin.credential_logins == []
    assert not (home / TOKEN_FILE).exists()
    assert _tokens(home, "e@b").read_text() == "e@b"


def test_legacy_tokens_never_replace_a_login_dir(home: Path) -> None:
    GarminClient("e@b", "p", str(home)).get_activity("1")
    (home / TOKEN_FILE).write_text("legacy")
    GarminClient("e@b", "p", str(home)).get_activity("1")
    assert FakeGarmin.instances[-1].session == "e@b"
    assert (home / TOKEN_FILE).read_text() == "legacy"


@pytest.mark.parametrize(
    ("err", "raised", "hold"),
    [
        (GarminConnectAuthenticationError("401"), LoginRejected, REJECTED_HOLD_S),
        (GarminConnectConnectionError("All login strategies exhausted"), LoginFailed, LOGIN_FAILED_HOLD_S),
    ],
)
def test_failed_login_is_held(home: Path, err: Exception, raised: type[Exception], hold: float) -> None:
    FakeGarmin.login_error = err
    c = GarminClient("e@b", "p", str(home))
    with pytest.raises(raised) as first:
        c.get_activity("1")
    with pytest.raises(raised) as second:
        c.list_activities()
    assert FakeGarmin.credential_logins == ["e@b"]  # one login, then held
    assert first.value.__cause__ is err
    assert second.value.retry_after_s <= first.value.retry_after_s == hold  # type: ignore[attr-defined]
    assert c._held is not None
    c._held = (c._held[0], 0.0)  # hold over: Garmin is asked again
    FakeGarmin.login_error = None
    assert c.get_activity("1") == {"activityId": "1"}
    assert FakeGarmin.credential_logins == ["e@b", "e@b"]


def test_rate_limited_login_cools_down_every_account(tmp_path: Path) -> None:
    cooldown = Cooldown()
    FakeGarmin.login_error = GarminConnectTooManyRequestsError("429")
    with pytest.raises(LoginRateLimited) as first:
        GarminClient("a@b", "p", str(tmp_path / "a"), cooldown).get_activity("1")
    FakeGarmin.login_error = None
    with pytest.raises(LoginRateLimited) as second:
        GarminClient("b@b", "p", str(tmp_path / "b"), cooldown).get_activity("1")
    assert FakeGarmin.credential_logins == ["a@b"]
    assert 0 < second.value.retry_after_s <= first.value.retry_after_s == RATE_LIMITED_HOLD_S


def test_login_cooldown_still_resumes_stored_tokens(tmp_path: Path) -> None:
    cooldown = Cooldown()
    GarminClient("a@b", "p", str(tmp_path / "a")).get_activity("1")  # stores a@b's tokens
    cooldown.start(RATE_LIMITED_HOLD_S)

    resumed = GarminClient("a@b", "p", str(tmp_path / "a"), cooldown)
    assert resumed.get_activity("1") == {"activityId": "1"}
    assert FakeGarmin.instances[-1].email == ""  # tokens only: no credentials to fall back on
    assert FakeGarmin.instances[-1].session == "a@b"

    with pytest.raises(LoginRateLimited):  # no stored tokens: would need the SSO login
        GarminClient("b@b", "p", str(tmp_path / "b"), cooldown).get_activity("1")
    FakeGarmin.resume_error = GarminConnectAuthenticationError("token rejected")
    with pytest.raises(LoginRateLimited):  # refused tokens: likewise
        GarminClient("a@b", "p", str(tmp_path / "a"), cooldown).get_activity("1")
    assert FakeGarmin.credential_logins == ["a@b"]  # only the one before the lockout


@pytest.mark.parametrize("err", [GarminConnectAuthenticationError("expired"), http_error(401), http_error(403)])
def test_refused_session_resumes_on_the_next_call(home: Path, err: Exception) -> None:
    c = GarminClient("e@b", "p", str(home))
    c.get_activity("1")
    FakeGarmin.api_error = err
    with pytest.raises(type(err)):
        c.get_activity("2")
    FakeGarmin.api_error = None
    c.get_activity("3")
    assert len(FakeGarmin.instances) == 2  # a fresh session, from the stored tokens
    assert FakeGarmin.credential_logins == ["e@b"]


def test_other_api_errors_keep_the_session(home: Path) -> None:
    c = GarminClient("e@b", "p", str(home))
    FakeGarmin.api_error = http_error(500)
    with pytest.raises(RuntimeError):
        c.get_activity("1")
    FakeGarmin.api_error = None
    c.get_activity("2")
    assert len(FakeGarmin.instances) == 1


def test_daily_health_fails_on_a_rejected_login(home: Path) -> None:
    FakeGarmin.login_error = GarminConnectAuthenticationError("401")
    with pytest.raises(LoginRejected):
        GarminClient("e@b", "p", str(home)).daily_health("2026-01-01")


def test_list_activities_keeps_dicts_only(home: Path) -> None:
    assert GarminClient("e", "p", str(home)).list_activities() == [{"activityId": 1, "owner": "e"}]


def test_daily_health_skips_failed_metrics(home: Path) -> None:
    out = GarminClient("e", "p", str(home)).daily_health("2026-01-01")
    assert out == {"HRV": 60.0, "RestingHR": 50.0, "Steps": 15.0, "Weight": 80.0}


def test_http_status_reads_the_response() -> None:
    assert _http_status(http_error(429)) == 429
    assert _http_status(RuntimeError("plain")) is None


def _raise(e: Exception) -> None:
    raise e


@pytest.mark.parametrize(
    "err",
    [GarminConnectAuthenticationError("expired"), http_error(401), http_error(403), LoginRejected("no", 1)],
)
def test_safe_surfaces_auth_failures(err: Exception) -> None:
    with pytest.raises(type(err)):
        _safe(lambda: _raise(err))


def test_safe_maps_other_failures_to_none() -> None:
    assert _safe(lambda: _raise(http_error(500))) is None
    assert _safe(lambda: 3) == 3
