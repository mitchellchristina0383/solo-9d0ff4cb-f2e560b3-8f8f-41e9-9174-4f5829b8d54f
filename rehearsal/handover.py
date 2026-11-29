"""Shift-handover "site package" for moving a drill between two rehearsals.

A site package is a single JSON document captured at one point in time.  The
payload bundles exactly the three things the successor needs:

* the current pod set (UIDs, images, readiness, ...);
* every per-ordinal volume with its data *and* its current claim owner;
* the in-flight rollout with its current ordinal and stage, so the successor
  continues at the same ordinal and step instead of starting over.

The document carries a SHA-256 checksum over a canonical encoding of the
payload.  Import validation is deliberately strict: a tampered, truncated or
incompatible package raises :class:`HandoverError` before any target state or
volume file is touched.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

PACKAGE_FORMAT = "statefulset-rehearsal-handover"
PACKAGE_VERSION = 1

# Keep this in sync with the documented default; handover is deliberately a
# three-replica feature.
HANDOVER_REPLICAS = 3

_ROLLOUT_PHASES = {"in_progress", "paused", "completed", "aborted"}
_ROLLOUT_STAGES = {"idle", "awaiting_create", "awaiting_ready"}
_ROLLOUT_KINDS = {"upgrade", "rollback"}


class HandoverError(ValueError):
    """Raised when an uploaded site package cannot be accepted."""


def canonical_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def checksum(payload: dict[str, Any]) -> str:
    return "sha256:" + hashlib.sha256(canonical_json(payload)).hexdigest()


def build_package(*, captured_at: str, source: dict[str, Any],
                  payload: dict[str, Any]) -> dict[str, Any]:
    """Assemble a checksummed package document from a point-in-time payload."""
    return {
        "format": PACKAGE_FORMAT,
        "version": PACKAGE_VERSION,
        "captured_at": captured_at,
        "source": dict(source),
        "checksum": checksum(payload),
        "payload": payload,
    }


def parse_package(raw: bytes | str | dict[str, Any], *, max_bytes: int = 16 * 1024 * 1024
                  ) -> dict[str, Any]:
    """Parse and fully validate an uploaded package.

    Returns the validated payload on success; raises :class:`HandoverError`
    otherwise.  Nothing in here mutates any controller state.
    """
    if isinstance(raw, dict):
        doc = raw
    else:
        if isinstance(raw, str):
            raw = raw.encode("utf-8")
        if len(raw) > max_bytes:
            raise HandoverError("现场包超出大小上限，拒绝导入")
        try:
            doc = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HandoverError(f"现场包不是有效的 JSON：{exc}") from exc
    if not isinstance(doc, dict):
        raise HandoverError("现场包结构不合法：顶层必须是对象")
    if doc.get("format") != PACKAGE_FORMAT:
        raise HandoverError("现场包格式标识不匹配，拒绝导入")
    if doc.get("version") != PACKAGE_VERSION:
        raise HandoverError(
            f"现场包版本 {doc.get('version')!r} 不受支持（需要 v{PACKAGE_VERSION}）"
        )

    payload = doc.get("payload")
    if not isinstance(payload, dict):
        raise HandoverError("现场包缺少 payload")
    if checksum(payload) != doc.get("checksum"):
        raise HandoverError("现场包校验和不一致：内容已损坏或被改动，拒绝导入")

    source = doc.get("source")
    if not isinstance(source, dict) or not source.get("instance_id"):
        raise HandoverError("现场包缺少来源演练信息")

    _validate_payload(payload)
    return payload


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise HandoverError(message)


def _validate_payload(payload: dict[str, Any]) -> None:
    replicas = payload.get("replicas")
    _require(
        replicas == HANDOVER_REPLICAS,
        f"现场包副本数必须为 {HANDOVER_REPLICAS}，实际为 {replicas!r}",
    )
    statefulset = payload.get("statefulset")
    _require(isinstance(statefulset, str) and statefulset, "现场包缺少 StatefulSet 名称")
    stable_image = payload.get("stable_image")
    _require(isinstance(stable_image, str) and stable_image, "现场包缺少基线镜像")
    _require(
        payload.get("baseline_image") is None
        or isinstance(payload.get("baseline_image"), str),
        "现场包基线字段不合法",
    )
    _require(
        isinstance(payload.get("rollout_seq"), int) and payload["rollout_seq"] >= 0,
        "现场包 rollout 序号不合法",
    )
    _require(
        isinstance(payload.get("revision_seq"), int) and payload["revision_seq"] >= 0,
        "现场包 revision 序号不合法",
    )

    pod_map = _validate_pods(payload.get("pods"), replicas, statefulset)
    volume_map = _validate_volumes(payload.get("volumes"), replicas, statefulset)
    _validate_ownership(pod_map, volume_map)
    _validate_rollout(payload.get("rollout"), replicas, pod_map)
    _validate_string_list(payload.get("history"), "history")
    _validate_event_list(payload.get("events"))


def _validate_pods(raw: Any, replicas: int, statefulset: str) -> dict[int, dict[str, Any]]:
    # A pod may legitimately be absent for the ordinal parked between teardown
    # and create; the volume list still has to cover every ordinal.
    _require(isinstance(raw, list) and len(raw) <= replicas, "现场包 Pod 列表不合法")
    pods: dict[int, dict] = {}
    seen_uids: set[str] = set()
    pod_fields = {
        "uid", "name", "ordinal", "image", "revision", "created_at",
        "ready", "ready_at", "terminated_at",
    }
    for pod in raw:
        _require(isinstance(pod, dict), "现场包 Pod 条目不合法")
        _require(pod_fields <= set(pod), "现场包 Pod 字段不完整")
        ordinal = pod["ordinal"]
        _require(isinstance(ordinal, int) and 0 <= ordinal < replicas, "现场包 Pod 序号越界")
        _require(ordinal not in pods, f"现场包序号 {ordinal} 的 Pod 重复")
        _require(isinstance(pod["uid"], str) and pod["uid"], "现场包 Pod UID 不合法")
        _require(pod["uid"] not in seen_uids, "现场包存在重复的 Pod UID")
        seen_uids.add(pod["uid"])
        _require(pod["name"] == f"{statefulset}-{ordinal}", "现场包 Pod 名称与序号不一致")
        _require(isinstance(pod["image"], str) and pod["image"], "现场包 Pod 镜像不合法")
        _require(isinstance(pod["revision"], str) and pod["revision"], "现场包 revision 不合法")
        _require(isinstance(pod["created_at"], str) and pod["created_at"], "现场包创建时间不合法")
        _require(isinstance(pod["ready"], bool), "现场包就绪字段不合法")
        _require(pod["ready_at"] is None or isinstance(pod["ready_at"], str),
                 "现场包就绪时间不合法")
        _require(pod["terminated_at"] is None or isinstance(pod["terminated_at"], str),
                 "现场包拆除时间不合法")
        pods[ordinal] = pod
    return pods


def _validate_volumes(raw: Any, replicas: int, statefulset: str) -> dict[int, dict[str, Any]]:
    _require(isinstance(raw, dict), "现场包卷列表不合法")
    volumes: dict[int, dict] = {}
    for key, vol in raw.items():
        _require(key.isdigit(), "现场包卷键必须是数字序号")
        ordinal = int(key)
        _require(0 <= ordinal < replicas, "现场包卷序号越界")
        _require(isinstance(vol, dict), "现场包卷条目不合法")
        _require(
            vol.get("claim") == f"data-{statefulset}-{ordinal}",
            f"现场包卷 {key} 的 claim 名称不匹配",
        )
        _require(vol.get("ordinal") == ordinal, "现场包卷 ordinal 不匹配")
        _require(isinstance(vol.get("data"), dict), "现场包卷数据不合法")
        _require(vol["owner"] is None or isinstance(vol["owner"], str),
                 "现场包卷归属字段不合法")
        _require(isinstance(vol.get("generation"), int) and vol["generation"] >= 0,
                 "现场包卷 generation 不合法")
        volumes[ordinal] = vol
    _require(len(volumes) == replicas, "现场包卷数量与副本数不一致")
    return volumes


def _validate_ownership(pods: dict[int, dict], volumes: dict[int, dict]) -> None:
    for ordinal, vol in volumes.items():
        owner = vol["owner"]
        if owner is None:
            continue
        pod = pods.get(ordinal)
        _require(pod is not None, f"现场包卷 {ordinal} 归属的 Pod 不存在")
        _require(pod["uid"] == owner, f"现场包卷 {ordinal} 未绑定到同序号 Pod")
    # A claim is owned by at most one pod.
    owners = [v["owner"] for v in volumes.values() if v["owner"]]
    _require(len(owners) == len(set(owners)), "现场包违反卷独占：同一 UID 绑定多个卷")


def _validate_rollout(raw: Any, replicas: int, pods: dict[int, dict]) -> None:
    if raw is None:
        return
    _require(isinstance(raw, dict), "现场包 rollout 不合法")
    required = {
        "id", "kind", "target_image", "from_image", "targets", "pause_between",
        "started_at", "phase", "stage", "current", "awaiting_uid",
        "remaining", "completed", "finished_at",
    }
    _require(required <= set(raw), "现场包 rollout 字段不完整")
    _require(raw["kind"] in _ROLLOUT_KINDS, "现场包 rollout 类型不合法")
    _require(raw["phase"] in _ROLLOUT_PHASES, "现场包 rollout 阶段不合法")
    _require(raw["stage"] in _ROLLOUT_STAGES, "现场包 rollout 步骤不合法")
    _require(isinstance(raw["id"], int) and raw["id"] > 0, "现场包 rollout id 不合法")
    for name in ("targets", "remaining", "completed"):
        value = raw[name]
        _require(
            isinstance(value, list) and all(isinstance(o, int) and 0 <= o < replicas for o in value),
            f"现场包 rollout {name} 不合法",
        )
    ordinals = set(range(replicas))
    _require(set(raw["targets"]) <= ordinals and len(raw["targets"]) == len(set(raw["targets"])),
             "现场包 rollout targets 不合法")
    _require(set(raw["remaining"]).isdisjoint(raw["completed"]),
             "现场包 rollout 剩余与已完成序号冲突")
    _require(set(raw["remaining"]) | set(raw["completed"]) == set(raw["targets"]),
             "现场包 rollout 进度与目标序号不一致")
    _require(isinstance(raw["pause_between"], bool), "现场包暂停标志不合法")

    current = raw["current"]
    if raw["phase"] in ("in_progress", "paused"):
        _require(current in raw["remaining"], "现场包活动 rollout 的当前序号不在剩余列表中")
        if raw["stage"] == "awaiting_create":
            _require(raw["phase"] == "paused", "现场包：等待建新必须处于暂停态")
            _require(raw["awaiting_uid"] is None, "现场包：等待建新时不应有等待 UID")
            _require(current not in pods, "现场包：等待建新时该序号不应存在 Pod")
        elif raw["stage"] == "awaiting_ready":
            pod = pods.get(current)
            _require(pod is not None, "现场包：等待就绪的 Pod 不存在")
            _require(raw["awaiting_uid"] == pod["uid"], "现场包：等待 UID 与 Pod 不匹配")
            _require(not pod["ready"], "现场包：等待就绪的 Pod 已是就绪态")
        else:
            raise HandoverError("现场包活动 rollout 的步骤不合法")
    else:
        _require(current is None and raw["awaiting_uid"] is None,
                 "现场包：已结束的 rollout 不应残留当前步骤")
        _require(raw["stage"] == "idle", "现场包：已结束的 rollout 步骤应为 idle")


def _validate_string_list(raw: Any, name: str) -> None:
    _require(isinstance(raw, list), f"现场包 {name} 不合法")
    for item in raw:
        _require(isinstance(item, dict), f"现场包 {name} 条目不合法")


def _validate_event_list(raw: Any) -> None:
    _require(isinstance(raw, list), "现场包事件列表不合法")
    for event in raw:
        _require(isinstance(event, dict), "现场包事件条目不合法")
        _require(isinstance(event.get("at"), str) and event.get("at"), "现场包事件时间不合法")
        _require(isinstance(event.get("message"), str) and event.get("message"),
                 "现场包事件消息不合法")
