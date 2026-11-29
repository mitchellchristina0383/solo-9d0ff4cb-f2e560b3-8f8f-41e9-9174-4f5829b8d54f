"""Controller-level tests for shift handover via the site package.

Covers point-in-time consistency, continuation at the same ordinal/stage,
unmounted and awaiting-ready handovers, no re-mount of finished claims,
stale-page command-epoch rejection, invalid-package rejection and write
failure atomicity.
"""

from __future__ import annotations

import json

import pytest

from rehearsal import handover
from rehearsal.controller import RehearsalController, RehearsalError

BAD = "registry.example.com/payments-api:1.5.0-rc3"
GOOD = "registry.example.com/payments-api:1.4.2"


@pytest.fixture()
def src(tmp_path):
    return RehearsalController(str(tmp_path / "src"), instance_id="rehearsal-a")


@pytest.fixture()
def dst(tmp_path):
    return RehearsalController(str(tmp_path / "dst"), instance_id="rehearsal-b")


def pod(uid_state, ordinal):
    row = next(p for p in uid_state["pods"] if p["ordinal"] == ordinal)
    assert row["pod"] is not None
    return row["pod"]


def row(uid_state, ordinal):
    return next(p for p in uid_state["pods"] if p["ordinal"] == ordinal)


def package(controller):
    return controller.export_handover()


# ---------------------------------------------------------------- basic flow


def test_export_requires_three_replicas(tmp_path):
    ctl = RehearsalController(str(tmp_path / "v"), replicas=4)
    assert ctl.handover_supported is False
    with pytest.raises(RehearsalError):
        ctl.export_handover()
    other = RehearsalController(str(tmp_path / "o"), replicas=4)
    with pytest.raises(RehearsalError):
        other.import_handover(package(
            RehearsalController(str(tmp_path / "three"))
        ))


def test_package_is_point_in_time_snapshot_with_checksum(src):
    state = src.start_upgrade(BAD, pause_between=True)
    pkg = package(src)
    assert pkg["format"] == handover.PACKAGE_FORMAT
    assert pkg["version"] == handover.PACKAGE_VERSION
    assert pkg["checksum"].startswith("sha256:")
    assert pkg["source"]["instance_id"] == "rehearsal-a"
    payload = pkg["payload"]
    # Pods, volumes and rollout captured together: ordinal 2 is torn down but
    # not recreated at this instant.
    assert payload["rollout"]["current"] == 2
    assert payload["rollout"]["stage"] == "awaiting_create"
    assert {p["ordinal"] for p in payload["pods"]} == {0, 1}
    assert payload["volumes"]["2"]["owner"] is None
    # Checksum really guards the payload.
    assert handover.checksum(payload) == pkg["checksum"]
    tampered = json.loads(json.dumps(pkg))
    tampered["payload"]["rollout"]["current"] = 0
    with pytest.raises(handover.HandoverError):
        handover.parse_package(tampered)


def test_handover_at_awaiting_create_keeps_volume_unmounted_and_continues(src, dst):
    state = src.start_upgrade(BAD, pause_between=True)
    rid = state["rollout"]["id"]
    assert row(state, 2)["pod"] is None
    assert row(state, 2)["volume"]["owner"] is None
    old_epoch = dst.epoch

    state = dst.import_handover(package(src))

    r = state["rollout"]
    assert r["id"] == rid and r["stage"] == "awaiting_create" and r["current"] == 2
    assert r["phase"] == "paused"
    # The torn-down ordinal stays torn down: volume still unmounted.
    assert row(state, 2)["pod"] is None
    assert row(state, 2)["volume"]["owner"] is None
    # Completed ordinals keep their pods (no rebuild / remount).
    assert row(state, 1)["pod"]["ready"] and row(state, 0)["pod"]["ready"]
    assert state["handover"]["source_instance_id"] == "rehearsal-a"
    assert state["epoch"] != old_epoch

    # Continue at the same ordinal and step.
    state = dst.continue_rollout(rollout_id=rid, epoch=dst.epoch)
    assert state["rollout"]["stage"] == "awaiting_ready"
    new_pod = pod(state, 2)
    assert new_pod["image"] == BAD and not new_pod["ready"]
    assert row(state, 2)["volume"]["owner"] == new_pod["uid"]
    state = dst.report_ready(2, new_pod["uid"], epoch=dst.epoch)
    assert state["rollout"]["completed"] == [2]
    assert state["rollout"]["current"] == 1
    assert state["invariants"]["ok"]


def test_handover_at_awaiting_ready_keeps_pod_and_accepts_its_ready(src, dst):
    state = src.start_upgrade(BAD)
    awaiting_uid = pod(state, 2)["uid"]
    pkg = package(src)
    state = dst.import_handover(pkg)

    r = state["rollout"]
    assert r["stage"] == "awaiting_ready" and r["current"] == 2
    assert r["awaiting_uid"] == awaiting_uid
    # The waiting pod is restored with the same UID and still not ready.
    assert pod(state, 2)["uid"] == awaiting_uid
    assert not pod(state, 2)["ready"]
    assert row(state, 2)["volume"]["owner"] == awaiting_uid

    state = dst.report_ready(2, awaiting_uid, epoch=dst.epoch)
    assert state["rollout"]["completed"] == [2]
    assert state["rollout"]["current"] == 1


def test_finished_mounts_are_not_redone_on_import(src, dst):
    state = src.start_upgrade(BAD)
    state = src.report_ready(2, pod(state, 2)["uid"])
    mounts_before = row(state, 2)["volume"]["data"]["mounts"]
    owner_before = row(state, 2)["volume"]["owner"]

    state = dst.import_handover(package(src))
    assert row(state, 2)["volume"]["data"]["mounts"] == mounts_before
    assert row(state, 2)["volume"]["owner"] == owner_before
    assert pod(state, 2)["uid"] == owner_before


def test_volume_data_is_carried_over_verbatim(src, dst, tmp_path):
    state = src.start_upgrade(BAD)
    src.report_ready(2, pod(state, 2)["uid"])
    state = src.state()
    expected = {o: row(state, o)["volume"]["data"] for o in range(3)}

    state = dst.import_handover(package(src))
    for o in range(3):
        assert row(state, o)["volume"]["data"] == expected[o]

    # Durable files on the target hold the same payload.
    restarted = RehearsalController(str(tmp_path / "dst"), instance_id="rehearsal-b")
    for o in range(3):
        assert row(restarted.state(), o)["volume"]["data"]["checksum"] == \
            expected[o]["checksum"]


def test_two_rehearsals_advance_independently(src, dst):
    state = src.start_upgrade(BAD)
    src_uid = pod(state, 2)["uid"]
    dst.import_handover(package(src))

    # Advance the target only.
    state = dst.report_ready(2, src_uid, epoch=dst.epoch)
    assert state["rollout"]["current"] == 1
    # Source is untouched at its own step.
    src_state = src.state()
    assert src_state["rollout"]["current"] == 2
    assert pod(src_state, 2)["uid"] == src_uid
    # Source keeps its own epoch and has no handover record.
    assert src_state["handover"] is None
    assert src_state["epoch"] != dst.state()["epoch"]


# ------------------------------------------------------------- stale epochs


def test_pre_import_page_commands_are_rejected_after_takeover(src, dst):
    state = src.start_upgrade(BAD, pause_between=True)
    stale_epoch = dst.epoch
    dst.import_handover(package(src))
    assert dst.epoch != stale_epoch

    # Continue and ready requests rendered by the pre-import page cannot move
    # the taken-over rehearsal.
    with pytest.raises(RehearsalError) as exc:
        dst.continue_rollout(rollout_id=state["rollout"]["id"], epoch=stale_epoch)
    assert exc.value.status == 409
    with pytest.raises(RehearsalError):
        dst.start_upgrade("registry.example.com/payments-api:1.5.0", epoch=stale_epoch)
    # State did not move.
    assert dst.state()["rollout"]["stage"] == "awaiting_create"
    # Current epoch still works.
    ok = dst.continue_rollout(epoch=dst.epoch)
    assert ok["rollout"]["stage"] == "awaiting_ready"


def test_stale_ready_report_after_takeover_is_rejected(src, dst):
    state = src.start_upgrade(BAD)
    uid = pod(state, 2)["uid"]
    stale_epoch = dst.epoch
    dst.import_handover(package(src))
    with pytest.raises(RehearsalError):
        dst.report_ready(2, uid, epoch=stale_epoch)
    assert dst.state()["rollout"]["current"] == 2


def test_source_page_requests_do_not_reach_target(src, dst):
    state = src.start_upgrade(BAD)
    uid = pod(state, 2)["uid"]
    src_epoch = src.epoch
    dst.import_handover(package(src))
    # A source-rendered epoch must never be accepted by the target.
    assert src_epoch != dst.epoch
    with pytest.raises(RehearsalError):
        dst.report_ready(2, uid, epoch=src_epoch)


def test_rollout_id_alone_is_not_enough_after_takeover(src, dst):
    state = src.start_upgrade(BAD, pause_between=True)
    rid = state["rollout"]["id"]
    dst.import_handover(package(src))
    # Missing epoch keeps backwards compatibility, but a wrong rollout id is
    # still refused; an explicit stale epoch always loses regardless of id.
    with pytest.raises(RehearsalError):
        dst.continue_rollout(rollout_id=rid + 99, epoch=dst.epoch)
    with pytest.raises(RehearsalError):
        dst.continue_rollout(rollout_id=rid, epoch="deadbeefdeadbeef")


# ------------------------------------------------------------ invalid input


def test_invalid_packages_are_rejected_and_target_is_untouched(src, dst):
    dst.start_upgrade(BAD)
    before = dst.state()
    good_pkg = package(src)

    bad_inputs = [
        b"not-json",
        json.dumps({"format": "nope"}).encode(),
        json.dumps({**good_pkg, "version": 99}).encode(),
        json.dumps({**good_pkg, "checksum": "sha256:0"}).encode(),
    ]
    for raw in bad_inputs:
        with pytest.raises(RehearsalError) as exc:
            dst.import_handover(raw, epoch=dst.epoch)
        assert exc.value.status == 400
        after = dst.state()
        assert after["rollout"] == before["rollout"]
        assert after["epoch"] == before["epoch"]
        assert after["handover"] is None


def test_mismatched_statefulset_is_rejected(tmp_path):
    src = RehearsalController(str(tmp_path / "s"), statefulset="payments")
    dst = RehearsalController(str(tmp_path / "d"), statefulset="orders")
    with pytest.raises(RehearsalError) as exc:
        dst.import_handover(package(src))
    assert exc.value.status == 400
    assert dst.state()["handover"] is None


def test_handover_with_no_active_rollout_restores_idle_topology(src, dst):
    state = dst.import_handover(package(src))
    assert state["rollout"] is None
    assert all(p["pod"]["ready"] for p in state["pods"])
    assert state["invariants"]["ok"]


def test_completed_rollout_handover_keeps_finished_state(src, dst):
    state = src.start_upgrade(BAD)
    for o in (2, 1, 0):
        state = src.report_ready(o, pod(state, o)["uid"])
    assert state["rollout"]["phase"] == "completed"
    state = dst.import_handover(package(src))
    assert state["rollout"]["phase"] == "completed"
    assert {p["pod"]["image"] for p in state["pods"]} == {BAD}
    # A new upgrade on the target gets a fresh sequence number.
    state = dst.start_rollback(epoch=dst.epoch)
    assert state["rollout"]["id"] == 2


# ------------------------------------------------------------- failure atomics


def test_write_failure_preserves_pre_import_progress_and_volumes(src, dst, monkeypatch):
    dst.start_upgrade(BAD)
    pre_state = dst.state()
    pre_files = sorted(p.name for p in dst.store.root.glob("data-*.json"))
    pre_contents = {p.name: p.read_text() for p in dst.store.root.glob("data-*.json")}

    def boom(_volumes):
        raise OSError("disk full")

    monkeypatch.setattr(dst.store, "restore_all", boom)
    with pytest.raises(RehearsalError) as exc:
        dst.import_handover(package(src), epoch=dst.epoch)
    assert exc.value.status == 500

    post = dst.state()
    assert post["epoch"] == pre_state["epoch"]
    assert post["rollout"] == pre_state["rollout"]
    assert post["handover"] is None
    files = sorted(p.name for p in dst.store.root.glob("data-*.json"))
    assert files == pre_files
    for name, text in pre_contents.items():
        assert (dst.store.root / name).read_text() == text


def test_restore_all_rolls_back_files_on_failure(tmp_path):
    from rehearsal.store import VolumeStore

    store = VolumeStore(str(tmp_path / "vol"), "payments")
    for o in range(3):
        store.seed(o, RehearsalController._sample_data(o))
    originals = {p.name: p.read_text() for p in store.root.glob("data-*.json")}

    good = {o: store.get(o).to_dict() for o in range(3)}
    # Fail on the *second* swap: the first claim has already been replaced.
    calls = {"n": 0}
    real_replace = __import__("os").replace

    def flaky_replace(src_path, dst_path):
        calls["n"] += 1
        if calls["n"] > 1:
            raise OSError("simulated swap failure")
        return real_replace(src_path, dst_path)

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr("rehearsal.store.os.replace", flaky_replace)
    try:
        with pytest.raises(OSError):
            store.restore_all(good)
    finally:
        monkeypatch.undo()

    # Live files are exactly the pre-restore ones, no staging leftovers.
    after = {p.name: p.read_text() for p in store.root.glob("data-*.json")}
    assert after == originals
    assert not (store.root / ".handover-staging").exists()
    assert not (store.root / ".handover-backup").exists()
    # In-memory state was not replaced after the failed swap.
    assert store.get(0).data["tenant"] == "tenant-01"


def test_restore_all_replaces_every_claim(tmp_path):
    from rehearsal.store import VolumeStore

    store = VolumeStore(str(tmp_path / "vol"), "payments")
    for o in range(3):
        store.seed(o, RehearsalController._sample_data(o))
    target = {}
    for o in range(3):
        snap = store.get(o).to_dict()
        snap["data"]["tenant"] = f"imported-{o}"
        snap["owner"] = f"imported-uid-{o}"
        snap["generation"] = 42
        target[o] = snap
    store.restore_all(target)
    for o in range(3):
        vol = store.get(o)
        assert vol.data["tenant"] == f"imported-{o}"
        assert vol.owner == f"imported-uid-{o}"
        assert vol.generation == 42
    # Durable files carry the imported payload.
    on_disk = json.loads((store.root / "data-payments-1.json").read_text())
    assert on_disk["data"]["tenant"] == "imported-1"
