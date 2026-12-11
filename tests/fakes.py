"""Shared fakes: the SDK's in-memory NATS/JetStream stubs, a Garmin Worker
built without a NATS connection, and garminconnect's login and token store."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar, cast

import pytest
from cairn.worker.v1 import worker_service_pb2 as w
from cairn_provider_sdk.testing import (
    FakeJS,
    FakeKV,
    FakeMsg,
    FakeNC,
    FakePullSub,
    Responder,
    as_nats,
    assert_importable,
)
from cairn_provider_sdk.testing import make_worker as sdk_make_worker
from garminconnect import GarminConnectAuthenticationError
from google.protobuf import json_format

from cairn_garmin import config as C
from cairn_garmin import garmin_client, runtime
from cairn_garmin.garmin_client import TOKEN_FILE, GarminClient

__all__ = ["FakeGarmin", "FakeJS", "FakeKV", "FakeMsg", "FakeNC", "FakePullSub", "Responder", "as_nats", "make_worker"]


# The creds core answers for a worker built around an injected client.
FAKE_CREDS = ("dev@example.com", "pw")


def creds_reply(email: str, password: str = "pw") -> dict[str, str]:  # noqa: S107 — a fake
    return {"client_id": email, "client_secret": password}


def make_worker(
    client: object | None = None,
    account_id: str = "acc-1",
    nc: FakeNC | None = None,
    cfg: C.Config | None = None,
) -> tuple[runtime.Worker, FakeJS]:
    """A Worker wired to a FakeJS; `client` duck-types GarminClient and is
    cached for FAKE_CREDS, which core answers, so the handlers reuse it."""
    if client is not None and nc is None:
        nc = FakeNC({C.CREDS_SUBJECT: creds_reply(*FAKE_CREDS)})
    wk, js = sdk_make_worker(
        runtime.Worker(cfg or C.Config(garmin_email="", garmin_password="", garth_home="/nonexistent")), nc
    )
    wk._clients = {account_id: (FAKE_CREDS, cast(GarminClient, client))} if client is not None else {}
    return wk, js


def job_result(data: bytes | str) -> w.JobResult:
    """A published or claim-checked result, failing the test where core would not import it."""
    return assert_importable(json_format.Parse(data, w.JobResult()))


def http_error(status: int) -> Exception:
    """An HTTP error carrying its response, as garminconnect and requests raise it."""
    e = RuntimeError("http")
    e.response = SimpleNamespace(status_code=status)  # type: ignore[attr-defined]
    return e


class FakeGarmin:
    """garminconnect >= 0.3: login(tokenstore) resumes the stored tokens, else
    logs in with the credentials and stores the new tokens there. A token file
    holds the email it was issued to."""

    instances: ClassVar[list[FakeGarmin]] = []
    credential_logins: ClassVar[list[str]] = []
    login_error: ClassVar[Exception | None] = None
    resume_error: ClassVar[Exception | None] = None  # the stored tokens are refused
    api_error: ClassVar[Exception | None] = None  # raised by every API call

    def __init__(self, email: str | None = None, password: str | None = None) -> None:
        self.email = email or ""
        self.session = ""  # whose tokens this instance runs on
        FakeGarmin.instances.append(self)

    @classmethod
    def install(cls, monkeypatch: pytest.MonkeyPatch) -> None:
        cls.instances, cls.credential_logins = [], []
        cls.login_error = cls.resume_error = cls.api_error = None
        monkeypatch.setattr(garmin_client, "Garmin", cls)

    def login(self, tokenstore: str | None = None) -> None:
        tokens = Path(tokenstore) / TOKEN_FILE if tokenstore else None
        if tokens is not None and tokens.is_file():
            if FakeGarmin.resume_error is None:
                self.session = tokens.read_text()
                return
            if not self.email:
                raise FakeGarmin.resume_error
            # refused tokens are discarded for a credential login
        if not self.email:
            raise GarminConnectAuthenticationError("Username and password are required")
        FakeGarmin.credential_logins.append(self.email)
        if FakeGarmin.login_error is not None:
            raise FakeGarmin.login_error
        self.session = self.email
        if tokens is not None:
            tokens.parent.mkdir(parents=True, exist_ok=True)
            tokens.write_text(self.email)

    def _api(self) -> None:
        if FakeGarmin.api_error is not None:
            raise FakeGarmin.api_error

    def get_activities(self, start: int, limit: int) -> Any:
        self._api()
        return [{"activityId": 1, "owner": self.session}, "junk"] if start == 0 else []

    def get_activity(self, activity_id: str) -> dict[str, Any]:
        self._api()
        return {"activityId": activity_id}

    def get_activity_details(self, activity_id: str) -> dict[str, Any]:
        return {"metricDescriptors": []}

    def get_hrv_data(self, day: str) -> dict[str, Any]:
        self._api()
        return {"hrvSummary": {"lastNightAvg": 60}}

    def get_sleep_data(self, day: str) -> dict[str, Any]:
        raise RuntimeError("no sleep data")

    def get_rhr_day(self, day: str) -> dict[str, Any]:
        return {"restingHeartRate": 50}

    def get_steps_data(self, day: str) -> list[dict[str, Any]]:
        return [{"steps": 10}, {"steps": 5}]

    def get_body_composition(self, start: str, end: str) -> dict[str, Any]:
        return {"dateWeightList": [{"weight": 80000}]}
