"""Thin wrapper over garminconnect with a per-login token store.

Garmin has no public activity OAuth API; garminconnect logs in with the email
and password and keeps the session tokens. They are stored per account and
login under garth_home so jobs resume the session instead of logging in. MFA
accounts need a one-time interactive login to seed the token store.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import shutil
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Concatenate

from garminconnect import Garmin, GarminConnectAuthenticationError, GarminConnectTooManyRequestsError

log = logging.getLogger("cairn.garmin")

JSON = dict[str, Any]

# garminconnect's token file inside a token directory.
TOKEN_FILE = "garmin_tokens.json"  # noqa: S105 — a file name
# A rejected login is not tried again with the same credentials for this long:
# an edit builds a new client at once, and garminconnect also reports some
# transient failures as rejections (it matches error strings).
REJECTED_HOLD_S = 3600.0
# Every login attempt inside Garmin's lockout extends it.
RATE_LIMITED_HOLD_S = 900.0
# Any other failed login (every strategy blocked or erroring): long enough that
# the queued jobs behind it do not each run the full strategy chain again.
LOGIN_FAILED_HOLD_S = 120.0
_LOGIN_DIR = re.compile(r"[0-9a-f]{16}")


class LoginError(Exception):
    """The credential login failed; the client refuses to retry for retry_after_s."""

    def __init__(self, message: str, retry_after_s: float) -> None:
        super().__init__(message)
        self.retry_after_s = retry_after_s


class LoginRejected(LoginError):
    """Garmin refused the email/password or asked for MFA."""


class LoginRateLimited(LoginError):
    """Garmin answered the login with 429 (or its 427 block)."""


class LoginFailed(LoginError):
    """The login failed for another reason (network, Cloudflare, 5xx)."""


class Cooldown:
    """A login lockout shared by a worker's clients: Garmin rate-limits logins
    per client address, not per account."""

    def __init__(self) -> None:
        self._until = 0.0

    def left(self) -> float:
        return self._until - time.monotonic()

    def start(self, seconds: float) -> None:
        self._until = max(self._until, time.monotonic() + seconds)


def login_key(email: str) -> str:
    """The token directory of a login; Garmin emails are case-insensitive."""
    return hashlib.sha256(email.strip().casefold().encode()).hexdigest()[:16]


class GarminClient:
    def __init__(
        self,
        email: str,
        password: str,
        account_home: str,
        cooldown: Cooldown | None = None,
        is_current: Callable[[], bool] = lambda: True,
    ) -> None:
        self._email = email
        self._password = password
        self._account_home = Path(account_home)
        # Per login, so a changed email never resumes another Garmin account's session.
        self.token_dir = self._account_home / login_key(email)
        self._api: Garmin | None = None
        self._held: tuple[LoginError, float] | None = None  # failed login, retry deadline
        self._cooldown = cooldown or Cooldown()
        # False once the account's connection moved to other credentials.
        self._is_current = is_current
        # One login at a time: handlers for the same account run concurrently.
        self._lock = threading.Lock()

    def _client(self) -> Garmin:
        with self._lock:
            if self._api is not None:
                return self._api
            if self._held is not None:
                err, until = self._held
                if (left := until - time.monotonic()) > 0:
                    raise type(err)(str(err), left)
            self._adopt_legacy_tokens()
            api = self._resume() if self._cooldown.left() > 0 else self._login()
            self._held = None
            self._api = api
            if self._is_current():  # a stale client must not remove the current login's tokens
                self._remove_other_logins()
            return api

    def _login(self) -> Garmin:
        api = Garmin(self._email, self._password)
        try:
            # Resumes the stored tokens, else logs in with the credentials and stores them.
            api.login(str(self.token_dir))
        except GarminConnectAuthenticationError as e:
            raise self._hold(LoginRejected(f"Garmin rejected the login: {e}", REJECTED_HOLD_S)) from e
        except GarminConnectTooManyRequestsError as e:
            # Also a 429 on the profile fetch after a resume: garminconnect
            # raises the same error for both, so the cooldown errs on the safe side.
            self._cooldown.start(RATE_LIMITED_HOLD_S)
            raise LoginRateLimited(f"Garmin rate-limited the login: {e}", RATE_LIMITED_HOLD_S) from e
        except Exception as e:
            raise self._hold(LoginFailed(f"Garmin login failed: {e}", LOGIN_FAILED_HOLD_S)) from e
        return api

    def _resume(self) -> Garmin:
        """During the login lockout only stored tokens are used: without
        credentials garminconnect cannot fall back to an SSO login."""
        left = self._cooldown.left()
        if not (self.token_dir / TOKEN_FILE).is_file():
            raise LoginRateLimited("Garmin rate-limited the last login", left)
        api = Garmin()
        try:
            api.login(str(self.token_dir))
        except Exception as e:
            raise LoginRateLimited(f"stored Garmin session not resumable during the login lockout: {e}", left) from e
        return api

    def login(self) -> None:
        """Log in (or resume the session) now, so a failure fails the job up front."""
        self._client()

    def _hold(self, err: LoginError) -> LoginError:
        self._held = (err, time.monotonic() + err.retry_after_s)
        return err

    def _adopt_legacy_tokens(self) -> None:
        """Stores from before per-login directories, and hand-seeded MFA
        stores, hold the tokens at the account level: the login that runs
        first takes them."""
        legacy = self._account_home / TOKEN_FILE
        target = self.token_dir / TOKEN_FILE
        if not legacy.is_file() or target.exists():
            return
        try:
            self.token_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            os.replace(legacy, target)
        except OSError as e:
            log.warning("could not move the Garmin tokens in %s: %s", self._account_home, e)

    def _remove_other_logins(self) -> None:
        """Other logins' directories hold refresh tokens of a Garmin account
        this connection no longer uses."""
        try:
            stale = [
                d
                for d in self._account_home.iterdir()
                if d != self.token_dir and _LOGIN_DIR.fullmatch(d.name) and d.is_dir() and not d.is_symlink()
            ]
            for d in stale:
                shutil.rmtree(d)
        except OSError as e:
            log.warning("could not remove old Garmin logins in %s: %s", self._account_home, e)

    def _call[**P, T](self, fn: Callable[Concatenate[Garmin, P], T], *args: P.args, **kwargs: P.kwargs) -> T:
        api = self._client()
        try:
            return fn(api, *args, **kwargs)
        except Exception as e:
            if is_auth_failure(e):
                # The session was refused (revoked token, network block): the
                # next call resumes or logs in again; the job retries as usual.
                with self._lock:
                    if self._api is api:
                        self._api = None
            raise

    def list_activities(self, start: int = 0, limit: int = 50) -> list[JSON]:
        acts = self._call(Garmin.get_activities, start, limit)
        return [a for a in acts if isinstance(a, dict)] if isinstance(acts, list) else []

    def get_activity(self, activity_id: str) -> JSON:
        return self._call(Garmin.get_activity, activity_id)

    def get_activity_details(self, activity_id: str) -> JSON:
        # maxchart/maxpoly default to full resolution.
        return self._call(Garmin.get_activity_details, activity_id)

    # --- gear ---
    def _profile_number(self) -> str:
        pid = self._call(lambda api: api.profile_id or (api.get_user_profile() or {}).get("id"))
        if not pid:
            raise RuntimeError("garmin profile id unavailable")
        return str(pid)

    def gear(self) -> list[JSON]:
        """The account's gear list, retired included."""
        return _as_list(self._call(Garmin.get_gear, self._profile_number()))

    def gear_defaults(self) -> list[JSON]:
        """Per-activity-type default gear entries."""
        return _as_list(self._call(Garmin.get_gear_defaults, self._profile_number()))

    def activity_gear(self, activity_id: str) -> list[JSON]:
        """Gear recorded on one activity (usually zero or one item)."""
        return _as_list(self._call(Garmin.get_activity_gear, activity_id))

    # --- health metrics (daily) ---
    def hrv(self, day: str) -> JSON | None:
        return _safe(lambda: self._call(Garmin.get_hrv_data, day))

    def sleep(self, day: str) -> JSON | None:
        return _safe(lambda: self._call(Garmin.get_sleep_data, day))

    def resting_hr(self, day: str) -> JSON | None:
        return _safe(lambda: self._call(Garmin.get_rhr_day, day))

    def steps(self, day: str) -> list[JSON] | None:
        return _safe(lambda: self._call(Garmin.get_steps_data, day))

    def weight(self, start: str, end: str) -> JSON | None:
        return _safe(lambda: self._call(Garmin.get_body_composition, start, end))

    def daily_health(self, day: str) -> dict[str, float]:
        """Return {canonical DataType: scalar} for one YYYY-MM-DD."""
        return extract_daily_health(
            hrv=self.hrv(day),
            sleep=self.sleep(day),
            rhr=self.resting_hr(day),
            steps=self.steps(day),
            wt=self.weight(day, day),
        )


def extract_daily_health(
    *,
    hrv: JSON | None,
    sleep: JSON | None,
    rhr: JSON | None,
    steps: list[JSON] | JSON | None,
    wt: JSON | None,
) -> dict[str, float]:
    """Pure extraction of {canonical DataType: scalar} from raw Garmin responses.

    Defensive — Garmin response shapes vary by version; missing metrics are
    simply omitted.
    """
    out: dict[str, float] = {}
    if hrv and (v := _dig(hrv, ["hrvSummary", "lastNightAvg"])) is not None:
        out["HRV"] = float(v)
    if sleep and (v := _dig(sleep, ["dailySleepDTO", "sleepTimeSeconds"])) is not None:
        out["Sleep"] = float(v)
    if rhr:
        v = _dig(rhr, ["restingHeartRate"])
        if v is None:
            rows = _dig(rhr, ["allMetrics", "metricsMap", "WELLNESS_RESTING_HEART_RATE"])
            if isinstance(rows, list) and rows and isinstance(rows[0], dict):
                v = rows[0].get("value")
        if isinstance(v, (int, float)):
            out["RestingHR"] = float(v)
    total = _sum_steps(steps)
    if total is not None:
        out["Steps"] = float(total)
    if wt and (v := _latest_weight_kg(wt)) is not None:
        out["Weight"] = v
    return out


def _as_list(raw: object) -> list[JSON]:
    """The gear endpoints are typed as dicts but return lists (or a dict wrapping one)."""
    if isinstance(raw, list):
        return [x for x in raw if isinstance(x, dict)]
    if isinstance(raw, dict):
        for v in raw.values():
            if isinstance(v, list):
                return [x for x in v if isinstance(x, dict)]
        return [raw] if raw else []
    return []


def _dig(d: Any, path: list[str]) -> Any:
    cur = d
    for k in path:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(k)
    return cur


def _sum_steps(steps: object) -> int | None:
    if isinstance(steps, list):
        total = sum(int(s.get("steps", 0)) for s in steps if isinstance(s, dict))
        return total or None
    if isinstance(steps, dict):
        v = steps.get("totalSteps") or steps.get("steps")
        return int(v) if isinstance(v, (int, float)) else None
    return None


def _latest_weight_kg(wt: JSON) -> float | None:
    rows = wt.get("dateWeightList") or wt.get("dailyWeightSummaries") or []
    grams = None
    if rows and isinstance(rows, list):
        last = rows[-1]
        grams = last.get("weight") if isinstance(last, dict) else None
    if grams is None:
        grams = _dig(wt, ["totalAverage", "weight"])
    return round(float(grams) / 1000.0, 2) if isinstance(grams, (int, float)) else None


def _http_status(e: Exception) -> int | None:
    # garminconnect's connection errors and requests errors carry the response.
    return getattr(getattr(e, "response", None), "status_code", None)


def is_auth_failure(e: Exception) -> bool:
    """Garmin refused the session (revoked or expired tokens, a 401/403)."""
    return isinstance(e, GarminConnectAuthenticationError) or _http_status(e) in (401, 403)


def _safe[T](fn: Callable[[], T]) -> T | None:
    """Treat a failed metric call as "no data", except a failed login or a
    refused session, which must fail the job instead of importing an empty day."""
    try:
        return fn()
    except Exception as e:
        if isinstance(e, LoginError) or is_auth_failure(e):
            raise
        log.debug("garmin metric call failed (status %s): %s", _http_status(e), e)
        return None
