"""Flask drills UI for a stateful rollout with mid-flight rollback."""

from __future__ import annotations

import io
import json
import os
from datetime import datetime, timezone

from flask import Flask, jsonify, render_template, request, send_file

from .controller import RehearsalController, RehearsalError

DEFAULT_IMAGE = "registry.example.com/payments-api:1.4.2"
BAD_IMAGE_CHOICES = [
    "registry.example.com/payments-api:1.5.0-rc3",
    "registry.example.com/payments-api:1.5.0",
    "registry.example.com/payments-api:1.5.0-canary",
]

MAX_PACKAGE_BYTES = 16 * 1024 * 1024


def create_app(config: dict | None = None) -> Flask:
    app = Flask(__name__)
    app.config.update(
        VOLUME_ROOT=os.environ.get("VOLUME_ROOT", "./data/volumes"),
        STATEFULSET=os.environ.get("STATEFULSET", "payments"),
        REPLICAS=max(1, min(10, int(os.environ.get("REPLICAS", "3")))),
        STABLE_IMAGE=os.environ.get("STABLE_IMAGE", DEFAULT_IMAGE),
        INSTANCE_ID=os.environ.get("INSTANCE_ID", "rehearsal-local"),
        MAX_CONTENT_LENGTH=MAX_PACKAGE_BYTES + 4096,
    )
    if config:
        app.config.update(config)

    controller = RehearsalController(
        app.config["VOLUME_ROOT"],
        replicas=app.config["REPLICAS"],
        statefulset=app.config["STATEFULSET"],
        stable_image=app.config["STABLE_IMAGE"],
        image_choices=[app.config["STABLE_IMAGE"], *BAD_IMAGE_CHOICES],
        instance_id=app.config["INSTANCE_ID"],
    )
    app.extensions["rehearsal"] = controller

    @app.get("/")
    def index():
        return render_template("index.html", state=controller.state())

    @app.get("/api/state")
    def api_state():
        return jsonify(controller.state())

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True, "statefulset": controller.statefulset})

    def run(action):
        try:
            with_action = action()
            return jsonify({"ok": True, "state": with_action})
        except RehearsalError as exc:
            return (
                jsonify(
                    {"ok": False, "error": exc.message, "state": controller.state()}
                ),
                exc.status,
            )

    def _body():
        return request.get_json(silent=True) or request.form

    def _epoch(body):
        value = body.get("epoch")
        return value.strip() if isinstance(value, str) else None

    @app.post("/api/upgrade")
    def api_upgrade():
        body = _body()
        image = (body.get("image") or "").strip()
        pause = str(body.get("pause_between", "")).lower() in {"1", "true", "on", "yes"}
        return run(
            lambda: controller.start_upgrade(
                image, pause_between=pause, epoch=_epoch(body)
            )
        )

    @app.post("/api/rollback")
    def api_rollback():
        body = _body()
        return run(
            lambda: controller.start_rollback(
                expected_rollout_id=_int(body.get("rollout_id")), epoch=_epoch(body)
            )
        )

    @app.post("/api/continue")
    def api_continue():
        body = _body()
        return run(
            lambda: controller.continue_rollout(
                rollout_id=_int(body.get("rollout_id")), epoch=_epoch(body)
            )
        )

    @app.post("/api/pause")
    def api_pause():
        body = _body()
        enabled = str(body.get("enabled", "")).lower() in {"1", "true", "on", "yes"}
        return run(
            lambda: controller.set_pause(
                enabled, rollout_id=_int(body.get("rollout_id")), epoch=_epoch(body)
            )
        )

    @app.post("/api/pods/<int:ordinal>/ready")
    def api_ready(ordinal: int):
        body = _body()
        uid = (body.get("uid") or "").strip()
        return run(
            lambda: controller.report_ready(
                ordinal,
                uid,
                rollout_id=_int(body.get("rollout_id")),
                epoch=_epoch(body),
            )
        )

    @app.post("/api/reset")
    def api_reset():
        body = _body()

        def reset():
            controller.reset(wipe_volumes=True, epoch=_epoch(body))
            return controller.state()

        return run(reset)

    # ------------------------------------------------------------- handover

    @app.get("/api/handover/export")
    def api_handover_export():
        try:
            package = controller.export_handover()
        except RehearsalError as exc:
            return (
                jsonify({"ok": False, "error": exc.message, "state": controller.state()}),
                exc.status,
            )
        blob = json.dumps(package, ensure_ascii=False, indent=2).encode("utf-8")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        return send_file(
            io.BytesIO(blob),
            mimetype="application/json",
            as_attachment=True,
            download_name=(
                f"handover-{controller.statefulset}-{stamp}.json"
            ),
        )

    @app.post("/api/handover/import")
    def api_handover_import():
        if not controller.handover_supported:
            return (
                jsonify(
                    {
                        "ok": False,
                        "error": (
                            f"现场包交接仅支持默认 3 个副本的演练（当前 "
                            f"{controller.replicas} 个）"
                        ),
                        "state": controller.state(),
                    }
                ),
                409,
            )
        raw = None
        upload = request.files.get("package")
        if upload is not None:
            raw = upload.read(MAX_PACKAGE_BYTES + 1)
        else:
            body = request.get_json(silent=True)
            if isinstance(body, dict) and "package" in body:
                pkg = body["package"]
                if isinstance(pkg, dict):
                    raw = pkg
                elif isinstance(pkg, str):
                    raw = pkg.encode("utf-8")
            elif isinstance(body, dict):
                raw = body
        if raw is None or (isinstance(raw, (bytes, bytearray)) and not raw):
            return (
                jsonify(
                    {"ok": False, "error": "未收到现场包文件", "state": controller.state()}
                ),
                400,
            )
        if isinstance(raw, (bytes, bytearray)) and len(raw) > MAX_PACKAGE_BYTES:
            return (
                jsonify(
                    {"ok": False, "error": "现场包超出大小上限", "state": controller.state()}
                ),
                400,
            )
        epoch = None
        if request.form:
            epoch = (request.form.get("epoch") or "").strip() or None
        if epoch is None and isinstance(body := request.get_json(silent=True), dict):
            value = body.get("epoch")
            epoch = value.strip() if isinstance(value, str) else None
        return run(lambda: controller.import_handover(raw, epoch=epoch))

    @app.errorhandler(413)
    def too_large(_err):
        return (
            jsonify(
                {"ok": False, "error": "上传内容超过大小限制", "state": controller.state()}
            ),
            413,
        )

    return app


def _int(value):
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    create_app().run(host="0.0.0.0", port=port, threaded=True)
