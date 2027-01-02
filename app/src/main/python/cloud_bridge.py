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
                self._write_state({"status": "local_session_validator_missing", "attempted_at": int(time.time())})
                return
            if not self._is_valid_result(validator(token)):
                self._write_state({"status": "local_session_rejected", "attempted_at": int(time.time())})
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
            self._write_state({
                "status": "provisioning",
                "session_fingerprint": fingerprint,
                "attempted_at": int(time.time()),
            })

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

    def _handle_status(self, handler) -> None:
        state = self._read_state()
        relay = self.relay.snapshot()
        payload = {
            "ok": True,
            "status": str(state.get("status", "waiting_for_login")),
            "device_id": str(state.get("device_id", "")),
            "http_status": state.get("http_status"),
            "error_type": str(state.get("error_type", "")),
            "minecraft_connect_command": str(state.get("minecraft_connect_command", "")),
            "relay": {
                "status": str(relay.get("status", "unknown")),
                "connected": bool(relay.get("connected", False)),
                "last_error": str(relay.get("last_error", "")),
            },
        }
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        handler.send_response(200)
        handler.send_header("Content-Type", "application/json; charset=utf-8")
        handler.send_header("Content-Length", str(len(raw)))
        handler.send_header("Cache-Control", "no-store")
        handler.end_headers()
        handler.wfile.write(raw)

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
            if urlsplit(handler.path).path == "/api/cloud-bridge/status":
                manager._handle_status(handler)
                return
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


def install_dashboard_widget(runtime_dir: str) -> None:
    """Inject a small, token-free status panel into the local dashboard."""
    index_path = Path(runtime_dir) / "web" / "index.html"
    marker = "voxellive-cloud-bridge-panel"
    script = '''
<style id="voxellive-cloud-bridge-panel-style">
  #voxellive-cloud-bridge-panel{position:fixed;right:14px;bottom:14px;z-index:2147483000;width:min(340px,calc(100vw - 28px));box-sizing:border-box;color:#f8fafc;background:#111827;border:1px solid #475569;border-radius:14px;box-shadow:0 12px 36px #0007;padding:12px;font:13px/1.45 system-ui,sans-serif}
  #voxellive-cloud-bridge-panel .vxl-head{display:flex;align-items:center;justify-content:space-between;gap:10px;font-weight:700;font-size:14px}
  #voxellive-cloud-bridge-panel button{border:0;border-radius:8px;padding:8px 10px;cursor:pointer;color:#fff;background:#4f46e5;font-weight:700}
  #voxellive-cloud-bridge-panel .vxl-muted{color:#cbd5e1;margin-top:7px}
  #voxellive-cloud-bridge-panel .vxl-command{display:block;max-height:72px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere;margin:8px 0;padding:8px;border-radius:8px;background:#020617;color:#c4b5fd;user-select:text}
  #voxellive-cloud-bridge-panel .vxl-copy{width:100%}
  #voxellive-cloud-bridge-panel .vxl-hidden{display:none}
</style>
<section id="voxellive-cloud-bridge-panel">
  <div class="vxl-head"><span>VoxelLive Cloud Bridge</span><button type="button" id="vxl-cloud-toggle">−</button></div>
  <div id="vxl-cloud-body">
    <div class="vxl-muted" id="vxl-cloud-state">Menunggu login VoxelLive…</div>
    <div id="vxl-cloud-command-wrap" class="vxl-hidden"><div class="vxl-muted">Command Minecraft Cloud</div><code class="vxl-command" id="vxl-cloud-command"></code><button type="button" class="vxl-copy" id="vxl-cloud-copy">Salin Command</button></div>
  </div>
</section>
<script id="voxellive-cloud-bridge-panel-script">
(() => {
  if (window.__voxelliveCloudBridgePanel) return;
  window.__voxelliveCloudBridgePanel = true;
  const panel = document.getElementById("voxellive-cloud-bridge-panel");
  const body = document.getElementById("vxl-cloud-body");
  const toggle = document.getElementById("vxl-cloud-toggle");
  const stateNode = document.getElementById("vxl-cloud-state");
  const commandWrap = document.getElementById("vxl-cloud-command-wrap");
  const commandNode = document.getElementById("vxl-cloud-command");
  const copyButton = document.getElementById("vxl-cloud-copy");
  let command = "";
  toggle.addEventListener("click", () => { body.classList.toggle("vxl-hidden"); toggle.textContent = body.classList.contains("vxl-hidden") ? "+" : "−"; });
  copyButton.addEventListener("click", async () => {
    if (!command) return;
    try { await navigator.clipboard.writeText(command); copyButton.textContent = "Tersalin!"; }
    catch (_) {
      const field = document.createElement("textarea"); field.value = command; field.style.position = "fixed"; field.style.opacity = "0"; document.body.appendChild(field); field.select();
      try { document.execCommand("copy"); copyButton.textContent = "Tersalin!"; } catch (_) { copyButton.textContent = "Gagal menyalin"; }
      field.remove();
    }
    setTimeout(() => { copyButton.textContent = "Salin Command"; }, 1600);
  });
  async function refresh() {
    try {
      const response = await fetch("/api/cloud-bridge/status", {cache:"no-store"});
      const data = await response.json();
      if (!data || data.ok !== true) throw new Error("bad_status");
      const relay = data.relay || {};
      let label = "Menunggu login VoxelLive…";
      let color = "#cbd5e1";
      if (data.status === "provisioned") { label = relay.connected ? "Perangkat terdaftar · Relay CONNECTED" : "Perangkat terdaftar · Relay " + (relay.status || "menghubungkan"); color = relay.connected ? "#86efac" : "#fde68a"; }
      else if (data.status === "provision_failed") { label = data.http_status ? "Auto-provision ditolak Worker (HTTP " + data.http_status + ")" : "Auto-provision gagal (" + (data.error_type || "error") + ")"; color = "#fca5a5"; }
      else if (data.status === "logged_out") { label = "Login akun VoxelLive untuk mendaftarkan perangkat."; }
      else if (data.status === "local_session_rejected") { label = "Session login lokal tidak terdeteksi dengan benar."; color = "#fca5a5"; }
      else if (data.status === "local_session_validator_missing") { label = "Backend akun tidak menyediakan validator session."; color = "#fca5a5"; }
      else if (data.status === "provisioning") { label = "Mendaftarkan perangkat ke Cloud Bridge…"; color = "#fde68a"; }
      stateNode.textContent = label;
      stateNode.style.color = color;
      command = String(data.minecraft_connect_command || "");
      commandNode.textContent = command;
      commandWrap.classList.toggle("vxl-hidden", !command);
    } catch (_) { stateNode.textContent = "Status Cloud Bridge belum tersedia."; stateNode.style.color = "#fca5a5"; }
  }
  refresh();
  window.setInterval(refresh, 2500);
})();
</script>
'''
    try:
        html = index_path.read_text(encoding="utf-8")
        if marker in html:
            return
        lower = html.lower()
        position = lower.rfind("</body>")
        if position >= 0:
            html = html[:position] + script + html[position:]
        else:
            html += script
        index_path.write_text(html, encoding="utf-8")
    except OSError as exc:
        log.warning("Cloud Bridge dashboard panel could not be installed: %s.", type(exc).__name__)
