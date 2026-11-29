"""End-to-end self-test for the two-rehearsal handover flow.

Runs two real Flask apps (the equivalent of the rehearsal-a / rehearsal-b
Compose services, each with its own volume root) and drives a full shift
handover through the public HTTP API:

1. awaiting-create handover (old pod torn down, volume still unmounted);
2. awaiting-ready handover (new pod waiting for readiness);
3. stale-page requests from source and pre-import target pages;
4. invalid package / failed write leave the target untouched;
5. the two rehearsals keep advancing independently.

Usage: python -I scripts/selftest_handover.py
"""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rehearsal.app import create_app  # noqa: E402

BAD = "registry.example.com/payments-api:1.5.0-rc3"
GOOD = "registry.example.com/payments-api:1.4.2"

PASS = 0
FAIL = 0


def check(name, condition, detail=""):
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {detail}")


def make_client(root, instance):
    app = create_app(
        {"VOLUME_ROOT": root, "TESTING": True, "INSTANCE_ID": instance}
    )
    return app.test_client()


def state(client):
    return client.get("/api/state").get_json()


def pod(s, ordinal):
    return next(p for p in s["pods"] if p["ordinal"] == ordinal)["pod"]


def row(s, ordinal):
    return next(p for p in s["pods"] if p["ordinal"] == ordinal)


def export_pkg(client):
    res = client.get("/api/handover/export")
    assert res.status_code == 200, res.get_data(as_text=True)
    return res.get_data()


def import_pkg(client, blob, epoch):
    return client.post(
        "/api/handover/import",
        data={"package": (io.BytesIO(blob), "handover.json"), "epoch": epoch},
        content_type="multipart/form-data",
    )


def main():
    tmp = tempfile.mkdtemp(prefix="handover-selftest-")
    src = make_client(os.path.join(tmp, "a-vol"), "rehearsal-a")
    dst = make_client(os.path.join(tmp, "b-vol"), "rehearsal-b")

    print("== 场景 1：拆旧待建（awaiting_create）交接 ==")
    s = src.post(
        "/api/upgrade", json={"image": BAD, "pause_between": True,
                              "epoch": state(src)["epoch"]}
    ).get_json()["state"]
    rid = s["rollout"]["id"]
    check("源端停在序号 2 拆旧待建", s["rollout"]["stage"] == "awaiting_create"
          and s["rollout"]["current"] == 2)
    check("待建序号 2 无运行 Pod", row(s, 2)["pod"] is None)
    check("待建序号 2 卷未挂载", row(s, 2)["volume"]["owner"] is None)
    pre_epoch_b = state(dst)["epoch"]
    blob = export_pkg(src)
    pkg = json.loads(blob)
    check("现场包含 Pod/卷/进度三部分",
          all(k in pkg["payload"] for k in ("pods", "volumes", "rollout")))
    check("现场包带校验和", pkg["checksum"].startswith("sha256:"))

    res = import_pkg(dst, blob, pre_epoch_b)
    check("导入返回 200", res.status_code == 200, res.get_data(as_text=True))
    t = res.get_json()["state"]
    check("接手后停在同序号同步骤",
          t["rollout"]["current"] == 2 and t["rollout"]["stage"] == "awaiting_create"
          and t["rollout"]["id"] == rid)
    check("待建序号 2 卷仍未挂载", row(t, 2)["volume"]["owner"] is None
          and row(t, 2)["pod"] is None)
    check("已完成序号 1/0 的挂载未重做",
          all(row(t, o)["pod"] and row(t, o)["volume"]["owner"] == row(t, o)["pod"]["uid"]
              for o in (0, 1)))
    check("命令纪元已轮换", t["epoch"] != pre_epoch_b)
    check("页面记录来源演练", t["handover"]["source_instance_id"] == "rehearsal-a")

    print("== 场景 2：旧请求不能推进接手后的演练 ==")
    res = dst.post("/api/continue", json={"rollout_id": rid, "epoch": pre_epoch_b})
    check("导入前页面的继续请求被拒（409）", res.status_code == 409)
    src_epoch = state(src)["epoch"]
    res = dst.post("/api/upgrade", json={"image": BAD, "epoch": src_epoch})
    check("源演练页面的请求被目标拒绝（409）", res.status_code == 409)
    check("目标进度未被旧请求推进", state(dst)["rollout"]["stage"] == "awaiting_create")

    res = dst.post("/api/continue", json={"rollout_id": rid, "epoch": t["epoch"]})
    check("新页面继续建新成功", res.status_code == 200)
    t = res.get_json()["state"]
    check("序号 2 进入待就绪", t["rollout"]["stage"] == "awaiting_ready")
    uid2 = pod(t, 2)["uid"]
    check("新 Pod 已挂载序号 2 的卷", row(t, 2)["volume"]["owner"] == uid2)

    print("== 场景 3：待就绪（awaiting_ready）二次交接 ==")
    blob2 = export_pkg(dst)
    # A fresh third rehearsal acts as the next successor.
    dst2 = make_client(os.path.join(tmp, "c-vol"), "rehearsal-c")
    pre_c = state(dst2)["epoch"]
    res = import_pkg(dst2, blob2, pre_c)
    check("二次交接返回 200", res.status_code == 200)
    t2 = res.get_json()["state"]
    check("二次交接仍停在序号 2 待就绪",
          t2["rollout"]["stage"] == "awaiting_ready" and t2["rollout"]["current"] == 2)
    check("等待中的 Pod UID 一致", pod(t2, 2)["uid"] == uid2)
    res = dst2.post(f"/api/pods/2/ready",
                    json={"uid": uid2, "epoch": pre_c})
    check("旧页面的就绪上报被拒（409）", res.status_code == 409)
    res = dst2.post(f"/api/pods/2/ready",
                    json={"uid": uid2, "epoch": t2["epoch"]})
    check("新页面就绪上报成功并推进到序号 1",
          res.status_code == 200 and res.get_json()["state"]["rollout"]["current"] == 1)

    print("== 场景 4：两套演练互不影响 ==")
    # Source A is still parked at its own ordinal-2 brake point.
    sa = state(src)
    check("源演练 A 仍停在自己的刹车点",
          sa["rollout"]["current"] == 2 and sa["rollout"]["stage"] == "awaiting_create")
    res = src.post("/api/continue", json={"rollout_id": rid, "epoch": sa["epoch"]})
    check("源演练 A 可独立继续", res.status_code == 200)
    check("接班演练 C 的进度不受 A 操作影响",
          state(dst2)["rollout"]["current"] == 1)

    print("== 场景 5：无效包与写盘失败保留导入前状态 ==")
    before = state(dst2)
    res = import_pkg(dst2, b"corrupted-package", before["epoch"])
    check("无效 JSON 返回 400", res.status_code == 400)
    check("无效包后纪元不变", state(dst2)["epoch"] == before["epoch"])
    check("无效包后进度不变", state(dst2)["rollout"] == before["rollout"])
    tampered = json.loads(blob2)
    tampered["payload"]["replicas"] = 2
    res = import_pkg(dst2, json.dumps(tampered).encode(), before["epoch"])
    check("篡改包被校验和拒绝（400）", res.status_code == 400)
    check("篡改包后卷数据仍在",
          all(state(dst2)["pods"][o]["volume"]["data"].get("tenant")
              for o in range(3)))

    # Simulated write failure: monkeypatch via a failing store call.
    from rehearsal.controller import RehearsalError  # noqa: F401
    controller = dst2.application.extensions["rehearsal"]

    def boom(_volumes):
        raise OSError("simulated disk failure")

    controller.store.restore_all = boom
    res = import_pkg(dst2, blob, state(dst2)["epoch"])
    check("写盘失败返回 500", res.status_code == 500)
    check("写盘失败后保留导入前进度",
          state(dst2)["rollout"]["current"] == 1)
    check("写盘失败后纪元不变", state(dst2)["epoch"] == before["epoch"])

    print("== 场景 6：收尾——在接班演练完成整个升级 ==")
    s = state(dst2)
    # The handover faithfully kept the source's pause_between setting, so some
    # ordinals park between teardown and create; continue them as the operator.
    while s["rollout"]["phase"] in ("in_progress", "paused"):
        r = s["rollout"]
        if r["stage"] == "awaiting_create":
            res = dst2.post("/api/continue",
                            json={"rollout_id": r["id"], "epoch": s["epoch"]})
            assert res.status_code == 200, res.get_data(as_text=True)
            s = res.get_json()["state"]
            continue
        ordinal = r["current"]
        uid = pod(s, ordinal)["uid"]
        res = dst2.post(f"/api/pods/{ordinal}/ready",
                        json={"uid": uid, "epoch": s["epoch"]})
        check(f"序号 {ordinal} 就绪上报成功", res.status_code == 200)
        s = res.get_json()["state"]
    check("升级在接班演练完成", s["rollout"]["phase"] == "completed")
    check("全部实例运行新镜像", {p["pod"]["image"] for p in s["pods"]} == {BAD})
    check("卷独占不变量成立", s["invariants"]["ok"], s["invariants"]["issues"])
    check("卷内样例数据完整",
          all(p["volume"]["data"].get("orders") for p in s["pods"]))

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
