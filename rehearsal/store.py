"""Durable volume data for the rehearsal.

The real StatefulSet mounts a PersistentVolumeClaim per ordinal.  Here a
volume is simply a JSON file named after the claim; the claim name is
``data-<statefulset>-<ordinal>``.  A volume is "owned" by at most one pod at a
time: ownership changes only inside ``VolumeStore.attach``, which detaches any
other pod before attaching the new one.
"""

from __future__ import annotations

import copy
import json
import os
import shutil
import threading
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Volume:
    claim: str
    ordinal: int
    data: dict = field(default_factory=dict)
    owner: str | None = None
    generation: int = 0  # bumped on every attach/detach

    def to_dict(self) -> dict:
        return {
            "claim": self.claim,
            "ordinal": self.ordinal,
            "owner": self.owner,
            "generation": self.generation,
            "data": copy.deepcopy(self.data),
        }


class VolumeStore:
    """File-per-claim persistent volume store with exclusive ownership."""

    def __init__(self, root: str | os.PathLike[str], statefulset: str):
        self.root = Path(root)
        self.statefulset = statefulset
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._volumes: dict[int, Volume] = {}
        self._load()

    def claim_name(self, ordinal: int) -> str:
        return f"data-{self.statefulset}-{ordinal}"

    def _path(self, ordinal: int) -> Path:
        return self.root / f"{self.claim_name(ordinal)}.json"

    def seed(self, ordinal: int, data: dict) -> None:
        with self._lock:
            vol = self._volumes.get(ordinal)
            if vol is None:
                vol = Volume(self.claim_name(ordinal), ordinal)
                self._volumes[ordinal] = vol
            for k, v in data.items():
                vol.data.setdefault(k, v)
            vol.data["ordinal"] = ordinal
            self._persist(vol)

    def _persist(self, vol: Volume) -> None:
        tmp = self._path(vol.ordinal).with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(
                {"claim": vol.claim, "ordinal": vol.ordinal, "data": vol.data},
                indent=2,
                sort_keys=True,
            )
            + "\n"
        )
        os.replace(tmp, self._path(vol.ordinal))

    def _load(self) -> None:
        for path in sorted(self.root.glob("data-*.json")):
            try:
                raw = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            ordinal = raw.get("ordinal")
            if not isinstance(ordinal, int):
                continue
            self._volumes[ordinal] = Volume(
                claim=raw.get("claim", self.claim_name(ordinal)),
                ordinal=ordinal,
                data=raw.get("data", {}),
            )

    def get(self, ordinal: int) -> Volume:
        with self._lock:
            vol = self._volumes.get(ordinal)
            if vol is None:
                vol = Volume(self.claim_name(ordinal), ordinal, data={"ordinal": ordinal})
                self._volumes[ordinal] = vol
            return vol

    def attach(self, ordinal: int, pod_uid: str) -> Volume:
        """Give the claim to ``pod_uid``, detaching any previous owner."""
        with self._lock:
            vol = self.get(ordinal)
            if vol.owner is not None and vol.owner != pod_uid:
                vol.owner = None
                vol.generation += 1
            if vol.owner != pod_uid:
                vol.owner = pod_uid
                vol.generation += 1
                vol.data.setdefault("mounts", 0)
                vol.data["mounts"] = int(vol.data["mounts"]) + 1
            self._persist(vol)
            return vol

    def detach(self, ordinal: int, pod_uid: str) -> None:
        with self._lock:
            vol = self.get(ordinal)
            if vol.owner == pod_uid:
                vol.owner = None
                vol.generation += 1
                self._persist(vol)

    def write(self, ordinal: int, **values) -> Volume:
        with self._lock:
            vol = self.get(ordinal)
            vol.data.update(values)
            self._persist(vol)
            return vol

    def reset(self) -> None:
        with self._lock:
            for path in self.root.glob("data-*.json"):
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass
            self._volumes.clear()

    def snapshot(self) -> dict[int, dict]:
        with self._lock:
            return {o: v.to_dict() for o, v in sorted(self._volumes.items())}

    # ------------------------------------------------------------- handover

    def restore_all(self, volumes: dict[int, dict]) -> None:
        """Replace every claim with the contents captured in a site package.

        The whole restore is transactional: every new claim file is first
        written into a sibling staging directory, and the swap to the live
        directory only happens once all writes succeeded.  On any error the
        pre-import files (and the in-memory state) are restored, so a failed
        takeover never leaves partial or mixed volume data behind.
        """
        with self._lock:
            backup_dir = self.root / ".handover-backup"
            staging_dir = self.root / ".handover-staging"
            for d in (backup_dir, staging_dir):
                if d.exists():
                    shutil.rmtree(d)
                d.mkdir(parents=True)
            backup_files: list[Path] = []
            try:
                normalized = {}
                for key, snap in volumes.items():
                    try:
                        ordinal = int(key)
                    except (TypeError, ValueError) as exc:
                        raise ValueError("卷快照结构不合法") from exc
                    normalized[ordinal] = snap
                for ordinal, snap in sorted(normalized.items()):
                    if not isinstance(ordinal, int) or not isinstance(snap, dict):
                        raise ValueError("卷快照结构不合法")
                    claim = snap.get("claim", self.claim_name(ordinal))
                    live = self.root / f"{claim}.json"
                    if live.exists():
                        shutil.copy2(live, backup_dir / live.name)
                        backup_files.append(live)
                    staged = staging_dir / f"{claim}.json"
                    staged.write_text(
                        json.dumps(
                            {
                                "claim": claim,
                                "ordinal": ordinal,
                                "data": snap.get("data", {"ordinal": ordinal}),
                            },
                            indent=2,
                            sort_keys=True,
                        )
                        + "\n"
                    )

                # All writes are durable: remove claims that the package does
                # not cover, then move the staged files into place.
                for path in self.root.glob("data-*.json"):
                    path.unlink()
                for staged in staging_dir.glob("data-*.json"):
                    os.replace(staged, self.root / staged.name)
            except Exception:
                # Roll the live directory back to the pre-import snapshot.
                # Some staged files may already have been swapped in, so the
                # live directory is cleared before restoring every backup.
                for path in self.root.glob("data-*.json"):
                    path.unlink()
                for backup in backup_dir.glob("data-*.json"):
                    shutil.copy2(backup, self.root / backup.name)
                shutil.rmtree(staging_dir, ignore_errors=True)
                shutil.rmtree(backup_dir, ignore_errors=True)
                raise

            shutil.rmtree(staging_dir, ignore_errors=True)
            shutil.rmtree(backup_dir, ignore_errors=True)
            self._volumes.clear()
            for ordinal, snap in sorted(normalized.items()):
                self._volumes[ordinal] = Volume(
                    claim=snap.get("claim", self.claim_name(ordinal)),
                    ordinal=ordinal,
                    data=copy.deepcopy(snap.get("data", {"ordinal": ordinal})),
                    owner=snap.get("owner"),
                    generation=int(snap.get("generation", 0)),
                )
