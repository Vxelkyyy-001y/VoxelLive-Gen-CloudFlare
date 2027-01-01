"""Provision this Android installation with VoxelLive Cloud Bridge.

The account session is read only from an authenticated local API request,
sent over HTTPS, and never written to disk or logged. Only a SHA-256
fingerprint and the per-device relay URL are saved in the app-private data dir.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from urllib.parse import urlsplit

from relay_client import RelayClient

log = logging.getLogger("VoxelLiveCloudBridge")


class CloudBridgeProvisioner:
    def __init__(self) -> None:
        self.server = None
        self.data_dir: Path | None = None
        self.worker_url = ""
        self.local_port = 6464
        self.relay = RelayClient()
        self._lock = threading.RLock()
        self._provisioning = False
        self._last_attempt = 0.0
        self._handler_classes: set[int] = set()

    def bind(self, server, data_dir: str, worker_url: str, local_port: int = 6464) -> None:
        self.server = server
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.worker_url = worker_url.rstrip("/")
        self.local_port = int(local_port)
        self._ensure_installation_id()
        self.relay.start(str(self.data_dir), self.local_port)
        self._patch_http_server_factory()
        self._patch_logout()

    @property
    def _installation_path(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "cloud_bridge_installation_id.txt"

    @property
    def _state_path(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "cloud_bridge_state.json"

    @property
    def _relay_config_path(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "relay_config.json"

    def _ensure_installation_id(self) -> str:
        path = self._installation_path
        try:
            value = path.read_text(encoding="utf-8").strip()
            if 16 <= len(value) <= 128 and all(c.isalnum() or c in "_-" for c in value):
                return value
        except OSError:
            pass
        value = uuid.uuid4().hex
        self._atomic_write(path, value)
        return value

    @staticmethod
    def _atomic_write(path: Path, content: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_suffix(path.suffix + ".tmp")
        temp.write_text(content, encoding="utf-8")
        os.replace(temp, path)

    def _read_state(self) -> dict:
        try:
            value = json.loads(self._state_path.read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else {}
        except (OSError, ValueError, TypeError):
            return {}

    def _write_state(self, value: dict) -> None:
        self._atomic_write(
            self._state_path,
            json.dumps(value, ensure_ascii=False, separators=(",", ":")),
        )

    def _disable_relay(self) -> None:
        try:
            self._atomic_write(
                self._relay_config_path,
                json.dumps({"enabled": False}, separators=(",", ":")),
            )
        except OSError:
            log.warning("Could not disable the local Cloud Bridge relay.")

    @staticmethod
    def _is_valid_result(result) -> bool:
        if isinstance(result, tuple):
            return bool(result[0]) if result else False
        return bool(result)

    def _observe_request(self, handler) -> None:
        try:
            authorization = str(handler.headers.get("Authorization", ""))
            if not authorization.lower().startswith("bearer "):
                return
            token = authorization[7:].strip()
            if not 20 <= len(token) <= 512:
                return
            validator = getattr(self.server, "validate_local_token", None)
            if not callable(validator):
                return
            if not self._is_valid_result(validator(token)):
                return
            self._schedule_provision(token)
        except Exception:
            # Observing a request must never break the existing local dashboard.
            log.debug("Cloud Bridge request observer skipped.", exc_info=True)

    def _schedule_provision(self, session_token: str) -> None:
        fingerprint = hashlib.sha256(session_token.encode("utf-8")).hexdigest()
        with self._lock:
            state = self._read_state()
            if state.get("status") == "provisioned" and state.get("session_fingerprint") == fingerprint:
                try:
                    relay_data = json.loads(self._relay_config_path.read_text(encoding="utf-8"))
                except (OSError, ValueError, TypeError):
                    relay_data = {}
                if isinstance(relay_data, dict) and relay_data.get("enabled") and relay_data.get("url"):
                    return
            now = time.monotonic()
            if self._provisioning or now - self._last_attempt < 45.0:
                return
            self._provisioning = True
            self._last_attempt = now
            self._disable_relay()

        thread = threading.Thread(
            target=self._provision,
            args=(session_token, fingerprint),
            name="VoxelLive-Cloud-Provision",
            daemon=True,
        )
        thread.start()

    def _provision(self, session_token: str, fingerprint: str) -> None:
        try:
            installation_id = self._ensure_installation_id()
            body = json.dumps({
                "installation_id": installation_id,
                "device_name": "VoxelLive Android",
            }).encode("utf-8")
            request = urllib.request.Request(
                self.worker_url + "/api/devices/provision",
                data=body,
                headers={
                    "Authorization": "Bearer " + session_token,
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
                method="POST",
            )
            with urllib.request.urlopen(request, timeout=15) as response:
                payload = json.loads(response.read(64 * 1024).decode("utf-8"))
            if not isinstance(payload, dict) or payload.get("ok") is not True:
                raise ValueError("Cloud Bridge returned an invalid provisioning response.")

            connector_url = str(payload.get("app_connector_url", "")).strip()
            minecraft_url = str(payload.get("minecraft_websocket_url", "")).strip()
            device_id = str(payload.get("device_id", "")).strip()
            parsed = urlsplit(connector_url)
            expected_host = urlsplit(self.worker_url).hostname
            if (
                parsed.scheme != "wss"
                or parsed.hostname != expected_host
                or not parsed.path.startswith("/ws/device/")
                or not parsed.query
                or not minecraft_url.startswith("wss://" + str(expected_host) + "/ws/minecraft/")
                or not device_id
            ):
                raise ValueError("Cloud Bridge returned invalid device connection details.")

            self._atomic_write(
                self._relay_config_path,
                json.dumps({"enabled": True, "url": connector_url}, separators=(",", ":")),
            )
            self._write_state({
                "status": "provisioned",
                "device_id": device_id,
                "session_fingerprint": fingerprint,
                "minecraft_websocket_url": minecraft_url,
                "minecraft_connect_command": str(payload.get("minecraft_connect_command", "")).strip(),
                "new_installation": bool(payload.get("new_installation")),
                "provisioned_at": int(time.time()),
            })
            log.info("VoxelLive Cloud Bridge provisioned device %s.", device_id)
        except urllib.error.HTTPError as exc:
            # Do not log request headers, session tokens, or response bodies.
            self._write_state({
                "status": "provision_failed",
                "http_status": int(exc.code),
                "session_fingerprint": fingerprint,
                "attempted_at": int(time.time()),
            })
            log.warning("VoxelLive Cloud Bridge provisioning rejected (HTTP %s).", exc.code)
        except Exception as exc:
            self._write_state({
                "status": "provision_failed",
                "error_type": type(exc).__name__,
                "session_fingerprint": fingerprint,
                "attempted_at": int(time.time()),
            })
            log.warning("VoxelLive Cloud Bridge provisioning failed: %s.", type(exc).__name__)
        finally:
            with self._lock:
                self._provisioning = False

    def _patch_http_server_factory(self) -> None:
        original_factory = getattr(self.server, "ThreadingHTTPServer", None)
        if not callable(original_factory) or getattr(original_factory, "_voxellive_cloud_bridge_factory", False):
            return
        manager = self

        def patched_factory(server_address, handler_class, *args, **kwargs):
            manager._patch_handler_class(handler_class)
            return original_factory(server_address, handler_class, *args, **kwargs)

        patched_factory._voxellive_cloud_bridge_factory = True
        self.server.ThreadingHTTPServer = patched_factory

    def _patch_handler_class(self, handler_class) -> None:
        marker = id(handler_class)
        if marker in self._handler_classes:
            return
        original_get = handler_class.do_GET
        original_post = handler_class.do_POST
        manager = self

        def do_get(handler):
            manager._observe_request(handler)
            return original_get(handler)

        def do_post(handler):
            manager._observe_request(handler)
            return original_post(handler)

        handler_class.do_GET = do_get
        handler_class.do_POST = do_post
        self._handler_classes.add(marker)

    def _patch_logout(self) -> None:
        deactivate = getattr(self.server, "deactivate_local_user", None)
        if not callable(deactivate) or getattr(deactivate, "_voxellive_cloud_bridge_logout", False):
            return
        manager = self

        def deactivate_and_disconnect(*args, **kwargs):
            result = deactivate(*args, **kwargs)
            manager._disable_relay()
            manager._write_state({"status": "logged_out", "logged_out_at": int(time.time())})
            return result

        deactivate_and_disconnect._voxellive_cloud_bridge_logout = True
        self.server.deactivate_local_user = deactivate_and_disconnect


CLOUD_BRIDGE = CloudBridgeProvisioner()
