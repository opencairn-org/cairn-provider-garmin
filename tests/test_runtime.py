"""Garmin handlers end to end against the SDK's NATS/JetStream fakes. The
runtime itself (consumers, settlement, presence, claim-check, failure
envelopes, release rules) is tested in cairn-provider-sdk."""

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pytest
from cairn.v1 import activity_pb2 as a
from cairn.v1 import gear_pb2 as g
from cairn.worker.v1 import worker_service_pb2 as w
from cairn_provider_sdk import CredentialsError, Job, ParserTooOldError, RetryLaterError, TerminalJobError, archive
from cairn_provider_sdk.archive import ResultRef
from garminconnect import (
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectTooManyRequestsError,
)
from google.protobuf import json_format

from cairn_garmin import config as C
from cairn_garmin import mapping, runtime
from cairn_garmin.garmin_client import (
    RATE_LIMITED_HOLD_S,
    TOKEN_FILE,
    GarminClient,
    LoginFailed,
    login_key,
)
from tests.fakes import (
    FAKE_CREDS,
    FakeGarmin,
    FakeJS,
    FakeKV,
    FakeNC,
    Responder,
    creds_reply,
    http_error,
    job_result,
    make_worker,
)

START_MS = 1_700_000_000_000


class FakeClient:
    def __init__(self) -> None:
        self.days: list[str] = []

    def login(self) -> None:
        pass

    def list_activities(self, start: int, limit: int) -> list[dict[str, Any]]:
        if start:
            return []
        return [{"activityId": 7, "beginTimestamp": START_MS}, {"activityName": "no id"}]

    def get_activity(self, ext_id: str) -> dict[str, Any]:
        return {"activityId": ext_id, "beginTimestamp": START_MS, "activityType": {"typeKey": "running"}}

    def get_activity_details(self, ext_id: str) -> dict[str, Any]:
        return {
            "metricDescriptors": [
                {"key": "directTimestamp", "metricsIndex": 0},
                {"key": "sumDistance", "metricsIndex": 1},
            ],
            "activityDetailMetrics": [{"metrics": [START_MS, 0.0]}, {"metrics": [START_MS + 1000, 3.0]}],
        }

    def daily_health(self, day: str) -> dict[str, float]:
        self.days.append(day)
        return {"Steps": 100.0}

    # gear-service shapes (anonymised)
    def activity_gear(self, ext_id: str) -> list[dict[str, Any]]:
        return [GEAR_BIKE]

    def gear(self) -> list[dict[str, Any]]:
        return [GEAR_BIKE, GEAR_SHOES]

    def gear_defaults(self) -> list[dict[str, Any]]:
        return [{"uuid": GEAR_SHOES["uuid"], "activityTypeKey": "running", "defaultGear": True}]


GEAR_BIKE: dict[str, Any] = {
    "uuid": "aaaa-1",
    "gearTypeName": "Bike",
    "gearStatusName": "active",
    "displayName": "Canyon",
    "gearMakeName": "Canyon",
    "gearModelName": "Grail",
    "totalDistance": 1500.5,
}
GEAR_SHOES: dict[str, Any] = {
    "uuid": "bbbb-2",
    "gearTypeName": "Shoes",
    "gearStatusName": "retired",
    "customMakeModel": "Pegasus",
}


def job(**d: Any) -> Job:
    return Job.of(d)


def discover(wk: runtime.Worker, req: dict[str, Any]) -> dict[str, Any]:
    msg = Responder(json.dumps(req).encode())
    asyncio.run(wk._on_discover(cast(Any, msg)))
    return msg.response


def results(js: FakeJS, subject: str) -> list[w.JobResult]:
    return [job_result(d) for s, d, _ in js.published if s == subject]


@pytest.fixture
def uploads(monkeypatch: pytest.MonkeyPatch) -> list[bytes]:
    """Captures claim-check uploads; the raw archive is a no-op returning a blob id."""
    bodies: list[bytes] = []

    async def fake_upload(nc: object, provider: str, body: bytes) -> ResultRef:
        bodies.append(body)
        return {"blob_id": f"transfer/{len(bodies)}", "size": len(body), "sha256": "x"}

    async def fake_archive(nc: object, provider: str, *args: Any) -> tuple[str | None, int]:
        return "raw/7.json", 99

    monkeypatch.setattr(archive, "upload_result", fake_upload)
    monkeypatch.setattr(archive, "archive", fake_archive)
    return bodies


def test_identity_and_subjects() -> None:
    assert C.IDENTITY.worker_name == C.WORKER_NAME
    assert f"cairn.jobs.fetch_source.garmin.{C.WORKER_NAME}" == C.SUBJ_FETCH
    assert f"cairn.results.reconcile.garmin.{C.WORKER_NAME}" == C.RESULT_RECONCILE_PREFIX
    assert f"cairn.discover.garmin.{C.WORKER_NAME}" == C.DISCOVER_SUBJECT
    wk, _ = make_worker()
    assert set(wk.jobs) == {"fetch_source", "import_metrics", "parse_blob", "reconcile", "import_gear"}


def test_discover_lists_a_page() -> None:
    wk, _ = make_worker(FakeClient())
    resp = discover(wk, {"account_id": "acc-1", "start_page": 1})
    assert resp["next_page"] == 2
    assert resp["items"] == [
        {
            "item_type": "activity",
            "external_id": "7",
            "item_time": datetime.fromtimestamp(START_MS / 1000, UTC).isoformat(),
        }
    ]
    assert discover(wk, {"account_id": "acc-1", "start_page": 2}) == {"items": [], "complete": True}


def test_discover_reports_errors() -> None:
    wk, _ = make_worker()  # no client, core does not answer
    assert "creds for acc-9" in discover(wk, {"account_id": "acc-9"})["error"]
    assert "no Garmin credentials" in discover(wk, {"account_id": ""})["error"]


def test_creds_come_from_the_server() -> None:
    nc = FakeNC({C.CREDS_SUBJECT: creds_reply("a@b")})
    wk, _ = make_worker(nc=nc)
    client = asyncio.run(wk._client_for("acc-2"))
    assert client._email == "a@b"
    assert client.token_dir == Path("/nonexistent/acc-2") / login_key("a@b")
    assert asyncio.run(wk._client_for("acc-2")) is client  # unchanged creds: cached
    assert len(nc.requests) == 2  # asked every time


@pytest.mark.parametrize("edited", [creds_reply("new@b"), creds_reply("a@b", "new")])
def test_edited_creds_rebuild_the_client(edited: dict[str, str]) -> None:
    nc = FakeNC({C.CREDS_SUBJECT: [creds_reply("a@b"), edited]})
    wk, _ = make_worker(nc=nc)
    old = asyncio.run(wk._client_for("acc-2"))
    new = asyncio.run(wk._client_for("acc-2"))
    assert new is not old
    assert (new._email, new._password) == (edited["client_id"], edited["client_secret"])


@pytest.mark.parametrize("reason", sorted(runtime.CREDS_TERMINAL))
def test_terminal_creds_error_drops_the_client(reason: str) -> None:
    wk, _ = make_worker(nc=FakeNC({C.CREDS_SUBJECT: {"error": reason}}))
    wk._clients = {"acc-1": (FAKE_CREDS, cast(GarminClient, FakeClient()))}
    with pytest.raises(TerminalJobError, match=reason):
        asyncio.run(wk._handle_fetch_source(job(ext_id="7", account_id="acc-1")))
    assert wk._clients == {}


@pytest.mark.parametrize("reply", [{"error": "transient"}, RuntimeError("no responders")])
def test_transient_creds_error_is_retried_without_the_cached_client(reply: dict[str, Any] | Exception) -> None:
    client = FakeClient()
    cached = (FAKE_CREDS, cast(GarminClient, client))
    wk, _ = make_worker(nc=FakeNC({C.CREDS_SUBJECT: reply}))
    wk._clients = {"acc-1": cached}
    with pytest.raises(CredentialsError):
        asyncio.run(wk._handle_import_metrics(job(account_id="acc-1", since_unix=0, until_unix=0)))
    assert client.days == []
    assert wk._clients == {"acc-1": cached}  # kept for when core answers again


def test_env_creds_only_for_jobs_without_an_account() -> None:
    cfg = C.Config(garmin_email="dev@b", garmin_password="pw", garth_home="/t")
    nc = FakeNC({C.CREDS_SUBJECT: {"error": "transient"}})
    wk, _ = make_worker(nc=nc, cfg=cfg)
    assert asyncio.run(wk._fetch_creds("")) == ("dev@b", "pw")
    assert nc.requests == []
    with pytest.raises(CredentialsError):  # never the operator's login for a user's connection
        asyncio.run(wk._fetch_creds("acc-3"))


@pytest.mark.parametrize("account_id", ["../x", "a/b", "..", ".hidden", "x" * 129])
def test_unsafe_account_id_is_refused(account_id: str) -> None:
    nc = FakeNC({C.CREDS_SUBJECT: creds_reply("a@b")})
    wk, _ = make_worker(nc=nc)
    with pytest.raises(TerminalJobError, match="invalid account id"):
        asyncio.run(wk._client_for(account_id))
    assert nc.requests == []


def test_api_auth_failure_is_retried() -> None:
    class Refused(FakeClient):
        def get_activity(self, ext_id: str) -> dict[str, Any]:
            raise http_error(403)

    wk, _ = make_worker(Refused())
    with pytest.raises(RuntimeError, match="http"):  # not terminal: a 403 may be a network block
        asyncio.run(wk._handle_fetch_source(job(ext_id="7", account_id="acc-1")))
    assert "acc-1" in wk._clients


# --- the issue flow against garminconnect's login (opencairn-org/cairn-core#299) ---
@pytest.fixture
def garmin(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> C.Config:
    FakeGarmin.install(monkeypatch)
    return C.Config(garmin_email="", garmin_password="", garth_home=str(tmp_path))


def test_rejected_login_is_tried_once_per_creds(garmin: C.Config) -> None:
    FakeGarmin.login_error = GarminConnectAuthenticationError("401")
    wk, _ = make_worker(nc=FakeNC({C.CREDS_SUBJECT: creds_reply("wrong@b")}), cfg=garmin)
    for ext_id in ("1", "2", "3"):
        with pytest.raises(TerminalJobError, match="rejected the login"):
            asyncio.run(wk._handle_fetch_source(job(ext_id=ext_id, account_id="acc-1")))
    assert FakeGarmin.credential_logins == ["wrong@b"]


def test_rate_limited_login_waits_out_the_lockout(garmin: C.Config) -> None:
    FakeGarmin.login_error = GarminConnectTooManyRequestsError("429")
    wk, _ = make_worker(nc=FakeNC({C.CREDS_SUBJECT: creds_reply("e@b")}), cfg=garmin)
    for account_id in ("acc-1", "acc-1", "acc-2"):  # the lockout is the worker's, not the account's
        with pytest.raises(RetryLaterError) as info:
            asyncio.run(wk._handle_fetch_source(job(ext_id="7", account_id=account_id)))
        assert 0 < info.value.delay_s <= RATE_LIMITED_HOLD_S
    assert FakeGarmin.credential_logins == ["e@b"]

    # About 4 h of lockout: the job fails instead of circulating.
    late = Job.of({"ext_id": "7", "account_id": "acc-1"}, delivered=runtime.RATE_LIMITED_MAX_DELIVERIES)
    with pytest.raises(TerminalJobError):
        asyncio.run(wk._handle_fetch_source(late))


def test_stale_client_never_removes_the_current_login(garmin: C.Config) -> None:
    wk, _ = make_worker(nc=FakeNC({C.CREDS_SUBJECT: [creds_reply("old@b"), creds_reply("new@b")]}), cfg=garmin)
    stale = asyncio.run(wk._client_for("acc-1"))  # still held by an in-flight job
    current = asyncio.run(wk._client_for("acc-1"))  # after the user switched accounts
    current.login()
    stale.login()  # e.g. a re-login after a refused session
    assert FakeGarmin.credential_logins == ["new@b", "old@b"]
    assert (current.token_dir / TOKEN_FILE).read_text() == "new@b"


def test_failed_login_fails_the_metrics_job(garmin: C.Config) -> None:
    FakeGarmin.login_error = GarminConnectConnectionError("All login strategies exhausted")
    wk, js = make_worker(nc=FakeNC({C.CREDS_SUBJECT: creds_reply("e@b")}), cfg=garmin)
    ten_days = job(account_id="acc-1", since_unix=0, until_unix=9 * 86_400)
    for _ in range(2):  # the second delivery is held: no new login
        with pytest.raises(LoginFailed):
            asyncio.run(wk._handle_import_metrics(ten_days))
    assert FakeGarmin.credential_logins == ["e@b"]
    assert js.published == []


def test_edited_email_logs_in_with_the_new_one(garmin: C.Config) -> None:
    FakeGarmin.login_error = GarminConnectAuthenticationError("401")
    replies = [creds_reply("wrong@b"), creds_reply("right@b"), creds_reply("right@b")]
    wk, _ = make_worker(nc=FakeNC({C.CREDS_SUBJECT: replies}), cfg=garmin)
    assert "rejected the login" in discover(wk, {"account_id": "acc-1"})["error"]

    FakeGarmin.login_error = None  # the user fixes the email; no worker restart
    assert discover(wk, {"account_id": "acc-1"})["items"][0]["external_id"] == "1"
    assert discover(wk, {"account_id": "acc-1", "start_page": 2}) == {"items": [], "complete": True}
    assert FakeGarmin.credential_logins == ["wrong@b", "right@b"]
    home = Path(garmin.garth_home) / "acc-1"
    assert (home / login_key("right@b") / TOKEN_FILE).read_text() == "right@b"
    assert not (home / login_key("wrong@b") / TOKEN_FILE).exists()


def test_fetch_source_publishes_activity_with_stream(uploads: list[bytes]) -> None:
    wk, js = make_worker(FakeClient())
    asyncio.run(wk._handle_fetch_source(job(ext_id="7", account_id="acc-1", user_id="u1", fetch_streams=True)))

    (env,) = results(js, C.RESULT_SUBJECT)
    assert env.payload_ref.blob_id == "transfer/1"
    assert (env.worker_name, env.worker_version, env.worker_package) == (C.WORKER_NAME, C.VERSION, C.PACKAGE)
    full = job_result(uploads[0])
    act = full.events[-1].activity  # the GEAR event precedes it
    assert act.ref.external_id == "7"
    assert act.raw_blob_id == "raw/7.json"
    assert list(act.stream.distance_m) == [0.0, 3.0]


def test_fetch_source_carries_gear(uploads: list[bytes]) -> None:
    wk, _ = make_worker(FakeClient())
    asyncio.run(wk._handle_fetch_source(job(account_id="acc-1", user_id="u1", ext_id="7")))
    events = job_result(uploads[0]).events
    assert [e.type for e in events] == [w.WORKER_EVENT_TYPE_GEAR, w.WORKER_EVENT_TYPE_ACTIVITY]
    gear = events[0].gear
    assert gear.ref.external_id == "aaaa-1"
    assert gear.ref.external_account_id == "acc-1"
    assert gear.payload.kind == g.GEAR_KIND_BIKE
    assert gear.payload.name == "Canyon"
    assert events[1].activity.payload.gear_external_id == "aaaa-1"
    assert events[1].activity.payload.gear_name == "Canyon"


def test_fetch_source_gear_is_optional(uploads: list[bytes]) -> None:
    class Broken(FakeClient):
        def activity_gear(self, ext_id: str) -> list[dict[str, Any]]:
            raise RuntimeError("garmin 429")

    wk, _ = make_worker(Broken())
    asyncio.run(wk._handle_fetch_source(job(account_id="acc-1", ext_id="7")))
    events = job_result(uploads[0]).events
    assert [e.type for e in events] == [w.WORKER_EVENT_TYPE_ACTIVITY]
    assert events[0].activity.payload.gear_external_id == ""


def test_fetch_source_gear_lookup_can_be_disabled(uploads: list[bytes]) -> None:
    cfg = C.Config(garmin_email="", garmin_password="", garth_home="/nonexistent", fetch_activity_gear=False)
    wk, _ = make_worker(FakeClient(), cfg=cfg)
    asyncio.run(wk._handle_fetch_source(job(account_id="acc-1", ext_id="7")))
    events = job_result(uploads[0]).events
    assert len(events) == 1
    assert events[0].activity.payload.gear_external_id == ""


def test_import_gear_publishes_list_with_defaults(uploads: list[bytes]) -> None:
    wk, js = make_worker(FakeClient())
    asyncio.run(wk._handle_import_gear(job(account_id="acc-1", user_id="u1")))
    assert js.published[-1][0] == C.RESULT_GEAR
    events = job_result(uploads[0]).events
    by_id = {e.gear.ref.external_id: e.gear.payload for e in events}
    assert set(by_id) == {"aaaa-1", "bbbb-2"}
    assert by_id["aaaa-1"].brand == "Canyon"
    assert by_id["aaaa-1"].model == "Grail"
    assert by_id["aaaa-1"].distance_m == 1500.5
    shoes = by_id["bbbb-2"]
    assert shoes.kind == g.GEAR_KIND_SHOE
    assert shoes.retired
    assert shoes.name == "Pegasus"
    assert list(shoes.default_for) == [a.ACTIVITY_TYPE_RUN]
    assert shoes.primary


def test_import_gear_without_gear_publishes_nothing() -> None:
    class Empty(FakeClient):
        def gear(self) -> list[dict[str, Any]]:
            return []

    wk, js = make_worker(Empty())
    asyncio.run(wk._handle_import_gear(job(account_id="acc-1")))
    assert js.published == []


def test_import_gear_defaults_are_optional(uploads: list[bytes]) -> None:
    class NoDefaults(FakeClient):
        def gear_defaults(self) -> list[dict[str, Any]]:
            raise RuntimeError("garmin 500")

    wk, _ = make_worker(NoDefaults())
    asyncio.run(wk._handle_import_gear(job(account_id="acc-1", user_id="u1")))
    events = job_result(uploads[0]).events
    assert all(not list(e.gear.payload.default_for) for e in events)


class MultisportClient(FakeClient):
    """Activity 7 is a duathlon: its children are 8 (run), 9 (transition) and 10 (ride)."""

    KINDS = {"8": "running", "9": "runToBikeTransition_v2", "10": "road_biking"}  # noqa: RUF012 — a constant

    def __init__(self) -> None:
        super().__init__()
        self.detail_calls: list[str] = []

    def get_activity(self, ext_id: str) -> dict[str, Any]:
        if str(ext_id) == "7":
            return {
                "activityId": 7,
                "activityName": "Duathlon",
                "beginTimestamp": START_MS,
                "activityType": {"typeKey": "multi_sport"},
                "metadataDTO": {"childIds": [8, 9, 10]},
            }
        offset = (int(ext_id) - 8) * 600_000
        return {
            "activityId": int(ext_id),
            "beginTimestamp": START_MS + offset,
            "activityType": {"typeKey": self.KINDS[str(ext_id)]},
        }

    def get_activity_details(self, ext_id: str) -> dict[str, Any]:
        self.detail_calls.append(str(ext_id))
        return super().get_activity_details(ext_id)


def test_fetch_source_imports_a_multisport_activity_as_its_legs(uploads: list[bytes]) -> None:
    client = MultisportClient()
    wk, _ = make_worker(client)
    asyncio.run(wk._handle_fetch_source(job(ext_id="7", account_id="acc-1", user_id="u1", fetch_streams=True)))

    acts = [e.activity for e in job_result(uploads[0]).events if e.type == w.WORKER_EVENT_TYPE_ACTIVITY]
    # The first leg answers for the id core asked for; the others are Garmin's children.
    assert [x.ref.external_id for x in acts] == ["7", "9", "10"]
    assert [x.payload.type for x in acts] == [
        a.ACTIVITY_TYPE_RUN,
        a.ACTIVITY_TYPE_TRANSITION,
        a.ACTIVITY_TYPE_RIDE,
    ]
    assert [
        (x.payload.multisport_group, x.payload.multisport_leg_index, x.payload.multisport_leg_count) for x in acts
    ] == [
        ("7", 1, 3),
        ("7", 2, 3),
        ("7", 3, 3),
    ]
    assert all(x.payload.title == "Duathlon" for x in acts)
    # One archive for the whole event, referenced by every leg.
    assert {(x.raw_blob_id, x.raw_content_type) for x in acts} == {("raw/7.json", "application/json")}
    assert all(x.raw_size_bytes > 0 and list(x.stream.distance_m) == [0.0, 3.0] for x in acts)
    assert client.detail_calls == ["8", "9", "10"]  # the parent's own stream is not fetched


def test_parse_archive_of_a_multisport_event_ignores_which_leg_was_asked_for() -> None:
    legs: list[dict[str, Any]] = [
        {"activity": {"activityId": 8}, "details": None, "gear": None},
        {"activity": {}, "details": None},
    ]
    env = mapping.envelope({"activityId": 7}, None, None, legs)

    def ids(ext_id: str) -> list[str]:
        events = mapping.parse_archive(env, user_id="u1", account_id="acc-1", ext_id=ext_id)
        return [e.activity.ref.external_id for e in events]

    assert ids("7") == ids("8") == ["7", "7#2"]  # a child without an id still gets a stable one


def test_discover_leaves_out_the_legs_of_a_multisport_activity() -> None:
    class Listing(FakeClient):
        def list_activities(self, start: int, limit: int) -> list[dict[str, Any]]:
            if start:
                return []
            return [{"activityId": 7, "beginTimestamp": START_MS}, {"activityId": 8, "parentId": 7}]

    wk, _ = make_worker(Listing())
    assert [i["external_id"] for i in discover(wk, {"account_id": "acc-1", "start_page": 1})["items"]] == ["7"]


def test_fetch_source_requires_ext_id() -> None:
    wk, _ = make_worker(FakeClient())
    with pytest.raises(ValueError, match="ext_id"):
        asyncio.run(wk._handle_fetch_source(job()))


def test_parse_blob_remaps_archived_envelope(uploads: list[bytes], monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeClient()

    async def fake_fetch(nc: object, provider: str, url: str, fallback: str) -> dict[str, Any]:
        return {"version": 1, "activity": client.get_activity("7"), "details": client.get_activity_details("7")}

    monkeypatch.setattr(archive, "fetch", fake_fetch)
    wk, _ = make_worker()
    asyncio.run(
        wk._handle_parse_blob(
            job(ext_id="7", user_id="u1", blob={"url": "https://s3/x", "fallback_handle": "raw/7.json"})
        )
    )

    act = job_result(uploads[0]).events[0].activity
    assert act.raw_blob_id == "raw/7.json"
    assert act.stream.sample_count == 2


def test_import_metrics_emits_one_event_per_day(uploads: list[bytes]) -> None:
    client = FakeClient()
    wk, _ = make_worker(client)
    day = 86_400
    asyncio.run(wk._handle_import_metrics(job(account_id="acc-1", user_id="u1", since_unix=0, until_unix=2 * day)))

    assert client.days == ["1970-01-01", "1970-01-02", "1970-01-03"]
    events = job_result(uploads[0]).events
    assert [e.metric.key for e in events] == ["Steps"] * 3


def test_import_metrics_without_data_publishes_nothing() -> None:
    class Empty(FakeClient):
        def daily_health(self, day: str) -> dict[str, float]:
            return {}

    wk, js = make_worker(Empty())
    asyncio.run(wk._handle_import_metrics(job(account_id="acc-1")))
    assert js.published == []


def test_manifest_declares_provider_meta() -> None:
    wk, js = make_worker()
    js.kv = FakeKV()
    asyncio.run(wk.publish_manifest())
    ((key, payload),) = js.kv.puts
    assert key == C.WORKER_NAME
    assert payload["provider"] == C.PROVIDER
    assert payload["package"] == C.PACKAGE
    assert payload["version"] == C.VERSION
    meta = payload["provider_meta"]
    assert meta["auth_method"] == "credentials"
    assert "oauth" not in meta
    assert [f["key"] for f in meta["config_fields"]] == ["client_id", "client_secret"]
    assert meta["config_fields"][1]["secret"] is True


def test_presence_advertises_health_capabilities() -> None:
    wk, _ = make_worker()
    payload = wk.presence_payload()
    assert payload["capabilities"]["HRV"]["read"] is True
    assert payload["capabilities"]["Gear"]["granularity"] == "per-account"
    assert payload["worker_key"] == f"{C.WORKER_NAME}-garmin"
    assert payload["webhooks"] is False


def test_envelope_holds_every_parser_input() -> None:
    env = mapping.envelope({"activityId": 42}, None, [{"uuid": "g1"}])
    assert list(env) == ["version", "provenance", "activity", "details", "gear"]
    assert env["version"] == C.DATASET_VERSION
    assert env["provenance"]["provider"] == C.PROVIDER
    assert env["provenance"]["worker_version"] == C.VERSION
    assert env["provenance"]["package"] == C.PACKAGE
    assert env["gear"] == [{"uuid": "g1"}]


def test_fetch_source_archives_what_it_parsed(uploads: list[bytes], monkeypatch: pytest.MonkeyPatch) -> None:
    archived: list[dict[str, Any]] = []

    async def capture(
        nc: object, provider: str, user_id: str, source_id: str, env: dict[str, Any]
    ) -> tuple[str | None, int]:
        archived.append(env)
        return "raw/7.json", 99

    monkeypatch.setattr(archive, "archive", capture)
    wk, _ = make_worker(FakeClient())
    asyncio.run(wk._handle_fetch_source(job(account_id="acc-1", user_id="u1", ext_id="7")))
    (env,) = archived
    assert env["version"] == C.DATASET_VERSION
    assert env["gear"] == [GEAR_BIKE]
    # Re-parsing the archive reproduces the import.
    reparsed = mapping.parse_archive(env, user_id="u1", account_id="acc-1", ext_id="7", blob_id="raw/7.json")
    imported = job_result(uploads[0]).events
    # Blob metadata is the upload's, not parser output; core keeps it on re-parse.
    imported[-1].activity.ClearField("raw_content_type")
    imported[-1].activity.ClearField("raw_size_bytes")
    assert [json_format.MessageToDict(e) for e in reparsed] == [json_format.MessageToDict(e) for e in imported]


def test_parse_blob_reads_archived_gear(uploads: list[bytes], monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_fetch(nc: object, provider: str, url: str, fallback: str) -> dict[str, Any]:
        return {"version": 1, "activity": FakeClient().get_activity("7"), "gear": [GEAR_BIKE]}

    monkeypatch.setattr(archive, "fetch", fake_fetch)
    wk, _ = make_worker()
    asyncio.run(
        wk._handle_parse_blob(job(ext_id="7", user_id="u1", account_id="acc-1", blob={"fallback_handle": "raw/7.json"}))
    )
    events = job_result(uploads[0]).events
    assert [e.type for e in events] == [w.WORKER_EVENT_TYPE_GEAR, w.WORKER_EVENT_TYPE_ACTIVITY]
    assert events[1].activity.payload.gear_external_id == "aaaa-1"


def test_parse_blob_version_guards(uploads: list[bytes], monkeypatch: pytest.MonkeyPatch) -> None:
    async def future(nc: object, provider: str, url: str, fallback: str) -> dict[str, Any]:
        return {"version": C.DATASET_VERSION + 1, "activity": {}}

    monkeypatch.setattr(archive, "fetch", future)
    wk, _ = make_worker()
    with pytest.raises(ParserTooOldError):
        asyncio.run(wk._handle_parse_blob(job(min_parser_version="1.99")))
    with pytest.raises(TerminalJobError):
        asyncio.run(wk._handle_parse_blob(job(blob={})))
    assert uploads == []


def test_parse_archive_marks_gear_unknown_when_not_looked_up() -> None:
    act = FakeClient().get_activity("7")
    unknown = mapping.parse_archive(
        {"version": 1, "activity": act, "gear": None}, user_id="u1", account_id="a1", ext_id="7"
    )
    legacy = mapping.parse_archive({"version": 1, "activity": act}, user_id="u1", account_id="a1", ext_id="7")
    none = mapping.parse_archive({"version": 1, "activity": act, "gear": []}, user_id="u1", account_id="a1", ext_id="7")
    assert unknown[-1].activity.payload.gear_unknown is True
    assert legacy[-1].activity.payload.gear_unknown is True
    assert none[-1].activity.payload.gear_unknown is False
