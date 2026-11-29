"""HTTP-level tests for the site-package handover endpoints."""

from __future__ import annotations

import io
import json

import pytest

from rehearsal.app import create_app

BAD = "registry.example.com/payments-api:1.5.0-rc3"


def make_app(tmp_path, name):
    app = create_app(
        {
            "VOLUME_ROOT": str(tmp_path / name),
            "TESTING": True,
            "INSTANCE_ID": name,
        }
    )
    return app.test_client()


@pytest.fixture()
def src(tmp_path):
    return make_app(tmp_path, "rehearsal-a")


@pytest.fixture()
def dst(tmp_path):
    return make_app(tmp_path, "rehearsal-b")


def get_state(client):
    return client.get("/api/state").get_json()


def pod(state, ordinal):
    return next(p for p in state["pods"] if p["ordinal"] == ordinal)["pod"]


def export_blob(client):
    res = client.get("/api/handover/export")
    assert res.status_code == 200
    assert res.mimetype == "application/json"
    assert "attachment" in res.headers.get("Content-Disposition", "")
    assert "handover-payments-" in res.headers["Content-Disposition"]
    return res.get_data()


def import_blob(client, blob, epoch=None):
    data = {"package": (io.BytesIO(blob), "handover.json")}
    if epoch is not None:
        data["epoch"] = epoch
    return client.post(
        "/api/handover/import", data=data, content_type="multipart/form-data"
    )


def test_state_payload_shape(tmp_path):
    client = make_app(tmp_path, "solo")
    state = get_state(client)
    assert len(state["epoch"]) == 16
    assert state["handover_supported"] is True
    assert state["handover"] is None
    assert state["instance_id"] == "solo"


def test_export_then_import_full_upgrade_over_http(src, dst):
    state = src.post("/api/upgrade", json={"image": BAD}).get_json()["state"]
    uid2 = pod(state, 2)["uid"]
    blob = export_blob(src)

    res = import_blob(dst, blob, epoch=get_state(dst)["epoch"])
    assert res.status_code == 200
    state = res.get_json()["state"]
    assert state["rollout"]["current"] == 2
    assert state["rollout"]["stage"] == "awaiting_ready"
    assert pod(state, 2)["uid"] == uid2
    assert state["handover"]["source_instance_id"] == "rehearsal-a"

    # The target keeps driving the rollout to completion.
    for ordinal in (2, 1, 0):
        uid = pod(state, ordinal)["uid"]
        res = dst.post(
            f"/api/pods/{ordinal}/ready",
            json={"uid": uid, "epoch": state["epoch"]},
        )
        assert res.status_code == 200
        state = res.get_json()["state"]
    assert state["rollout"]["phase"] == "completed"


def test_awaiting_create_handover_via_http_keeps_volume_unmounted(src, dst):
    state = src.post(
        "/api/upgrade", json={"image": BAD, "pause_between": True}
    ).get_json()["state"]
    assert state["rollout"]["stage"] == "awaiting_create"
    blob = export_blob(src)

    res = import_blob(dst, blob)
    assert res.status_code == 200
    state = res.get_json()["state"]
    row2 = next(p for p in state["pods"] if p["ordinal"] == 2)
    assert row2["pod"] is None
    assert row2["volume"]["owner"] is None
    rid = state["rollout"]["id"]

    # Continue from the same step on the target.
    res = dst.post("/api/continue", json={"rollout_id": rid, "epoch": state["epoch"]})
    assert res.status_code == 200
    state = res.get_json()["state"]
    assert state["rollout"]["stage"] == "awaiting_ready"
    assert row2 is not None


def test_stale_epoch_from_pre_import_page_is_rejected(src, dst):
    state = src.post(
        "/api/upgrade", json={"image": BAD, "pause_between": True}
    ).get_json()["state"]
    rid = state["rollout"]["id"]
    stale_epoch = get_state(dst)["epoch"]
    import_blob(dst, export_blob(src))
    assert get_state(dst)["epoch"] != stale_epoch

    # Stale continue / ready / upgrade / rollback requests all fail.
    res = dst.post("/api/continue", json={"rollout_id": rid, "epoch": stale_epoch})
    assert res.status_code == 409
    assert "旧页面" in res.get_json()["error"]
    res = dst.post("/api/upgrade", json={"image": BAD, "epoch": stale_epoch})
    assert res.status_code == 409
    res = dst.post("/api/rollback", json={"rollout_id": rid, "epoch": stale_epoch})
    assert res.status_code == 409
    # Target did not move.
    assert get_state(dst)["rollout"]["stage"] == "awaiting_create"


def test_source_page_requests_cannot_advance_target(src, dst):
    state = src.post("/api/upgrade", json={"image": BAD}).get_json()["state"]
    src_epoch = state["epoch"]
    uid = pod(state, 2)["uid"]
    import_blob(dst, export_blob(src))

    res = dst.post(
        "/api/pods/2/ready", json={"uid": uid, "epoch": src_epoch}
    )
    assert res.status_code == 409
    assert get_state(dst)["rollout"]["current"] == 2


def test_invalid_package_returns_400_and_keeps_target_progress(src, dst):
    dst.post("/api/upgrade", json={"image": BAD})
    before = get_state(dst)

    res = import_blob(dst, b"{not json", epoch=before["epoch"])
    assert res.status_code == 400
    body = res.get_json()
    assert body["ok"] is False
    after = get_state(dst)
    assert after["epoch"] == before["epoch"]
    assert after["rollout"] == before["rollout"]
    assert after["handover"] is None

    # Tampered package: any payload change breaks the checksum guard.
    pkg = json.loads(export_blob(src))
    pkg["payload"]["replicas"] = 2
    res = import_blob(dst, json.dumps(pkg).encode(), epoch=before["epoch"])
    assert res.status_code == 400
    assert "校验和" in res.get_json()["error"]
    assert get_state(dst)["epoch"] == before["epoch"]


def test_import_without_file_is_400(dst):
    res = dst.post(
        "/api/handover/import", data={}, content_type="multipart/form-data"
    )
    assert res.status_code == 400


def test_handover_disabled_when_replicas_not_three(tmp_path):
    app = create_app(
        {
            "VOLUME_ROOT": str(tmp_path / "vol"),
            "TESTING": True,
            "REPLICAS": 5,
        }
    )
    client = app.test_client()
    assert client.get("/api/state").get_json()["handover_supported"] is False
    assert client.get("/api/handover/export").status_code == 409
    res = client.post(
        "/api/handover/import",
        data={"package": (io.BytesIO(b"{}"), "x.json")},
        content_type="multipart/form-data",
    )
    assert res.status_code == 409


def test_index_renders_handover_panel(tmp_path):
    client = make_app(tmp_path, "web")
    html = client.get("/").get_data(as_text=True)
    assert "换班交接" in html
    assert "/api/handover/export" in html
    assert 'id="handover-import-form"' in html
    assert 'data-epoch=' in html


def test_source_keeps_advancing_after_export(src, dst):
    state = src.post("/api/upgrade", json={"image": BAD}).get_json()["state"]
    blob = export_blob(src)
    import_blob(dst, blob)

    # Source continues on its own.
    uid = pod(state, 2)["uid"]
    res = src.post(
        "/api/pods/2/ready", json={"uid": uid, "epoch": state["epoch"]}
    )
    assert res.status_code == 200
    assert res.get_json()["state"]["rollout"]["current"] == 1
    # Target is still parked at ordinal 2.
    assert get_state(dst)["rollout"]["current"] == 2
