"""Outbound VoxelLive connector for the Cloud Bridge WebSocket relay."""
from __future__ import annotations

import asyncio
import json
import logging
import threading
from pathlib import Path
from urllib.parse import urlsplit, parse_qs

CONTROL_PREFIX = "\x00VOXELLIVE-CONTROL/1:"
MAX_MESSAGE_SIZE = 8 * 1024 * 1024
log = logging.getLogger("VoxelLiveRelay")


class RelayClient:
    def __init__(self) -> None:
        self._config_path: Path | None = None
        self._local_url = "ws://127.0.0.1:6464"
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.RLock()
        self._status = "not_started"
        self._last_error = ""
        self._endpoint = ""
        self._websockets = None
        self._connection_closed_exc = None

    def start(self, data_dir: str, local_port: int) -> None:
        self._config_path = Path(data_dir) / "relay_config.json"
        self._local_url = "ws://127.0.0.1:%s" % int(local_port)
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._thread_main,
                name="VoxelLive-Outbound-Relay",
                daemon=True,
            )
            self._thread.start()

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "status": self._status,
                "connected": self._status == "connected",
                "last_error": self._last_error,
                "endpoint": self._endpoint,
                "local_url": self._local_url,
            }

    def _set_status(self, status: str, error: str = "", endpoint: str | None = None) -> None:
        with self._lock:
            self._status = status
            self._last_error = error[:80]
            if endpoint is not None:
                self._endpoint = endpoint[:120]

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run_forever())
        except Exception as exc:
            log.exception("Relay worker stopped")
            self._set_status("error", type(exc).__name__)

    def _config_stamp(self) -> tuple[bool, int, int]:
        path = self._config_path
        if path is None:
            return False, 0, 0
        try:
            stat = path.stat()
            return True, stat.st_mtime_ns, stat.st_size
        except OSError:
            return False, 0, 0

    def _read_config(self) -> tuple[bool, str, str]:
        path = self._config_path
        if path is None or not path.is_file():
            return False, "", ""
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return False, "", "invalid_config"
            enabled = bool(data.get("enabled", False))
            url = str(data.get("url", "")).strip()
            if not enabled:
                return False, "", ""
            parsed = urlsplit(url)
            token = parse_qs(parsed.query).get("token", [""])[0]
            if (
                parsed.scheme not in ("ws", "wss")
                or not parsed.hostname
                or not parsed.path.startswith("/ws/device/")
                or not token
            ):
                return False, "", "invalid_config"
            return True, url, ""
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            return False, "", "invalid_config"

    async def _wait_for_config_change(self, old_stamp: tuple[bool, int, int]) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(1.0)
            if self._config_stamp() != old_stamp:
                return

    async def _run_forever(self) -> None:
        import websockets
        from websockets.exceptions import ConnectionClosed

        self._websockets = websockets
        self._connection_closed_exc = ConnectionClosed
        while not self._stop.is_set():
            enabled, remote_url, problem = self._read_config()
            if not enabled:
                self._set_status("invalid_config" if problem else "disabled", problem)
                await asyncio.sleep(1.5)
                continue

            stamp = self._config_stamp()
            parsed = urlsplit(remote_url)
            endpoint = parsed.hostname or "relay"
            if parsed.port:
                endpoint += ":%s" % parsed.port
            self._set_status("connecting", endpoint=endpoint)
            try:
                async with websockets.connect(
                    remote_url,
                    open_timeout=15,
                    close_timeout=3,
                    ping_interval=20,
                    ping_timeout=20,
                    max_size=MAX_MESSAGE_SIZE,
                    max_queue=32,
                ) as remote:
                    self._set_status("connected", endpoint=endpoint)
                    connection_task = asyncio.create_task(self._handle_connection(remote))
                    config_task = asyncio.create_task(self._wait_for_config_change(stamp))
                    done, pending = await asyncio.wait(
                        {connection_task, config_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    if connection_task in done:
                        error = connection_task.exception()
                        if error:
                            raise error
                    if config_task in done:
                        self._set_status("reconfiguring", endpoint=endpoint)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._set_status("reconnecting", type(exc).__name__, endpoint)
                log.warning("Relay connection failed: %s", type(exc).__name__)
            if not self._stop.is_set():
                await asyncio.sleep(2.0)

    @staticmethod
    def _parse_control(message: object) -> dict | None:
        if not isinstance(message, str) or not message.startswith(CONTROL_PREFIX):
            return None
        try:
            value = json.loads(message[len(CONTROL_PREFIX):])
            return value if isinstance(value, dict) else None
        except json.JSONDecodeError:
            return None

    @staticmethod
    async def _send_control(remote, send_lock: asyncio.Lock, event: str, connection_id: str, **extra) -> None:
        payload = {"event": event, "connection_id": connection_id, **extra}
        message = CONTROL_PREFIX + json.dumps(payload, separators=(",", ":"))
        async with send_lock:
            await remote.send(message)

    async def _forward_local_to_remote(self, local, remote, send_lock: asyncio.Lock) -> None:
        async for message in local:
            async with send_lock:
                await remote.send(message)

    async def _handle_connection(self, remote) -> None:
        local = None
        local_sender: asyncio.Task | None = None
        active_connection_id = ""
        send_lock = asyncio.Lock()
        remote_receive = asyncio.create_task(remote.recv())
        try:
            while not self._stop.is_set():
                waiting = {remote_receive}
                if local_sender is not None:
                    waiting.add(local_sender)
                done, _pending = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)

                if local_sender is not None and local_sender in done:
                    try:
                        error = local_sender.exception()
                    except asyncio.CancelledError:
                        error = None
                    local_sender = None
                    if active_connection_id and local is not None:
                        await self._send_control(
                            remote, send_lock, "error", active_connection_id,
                            error=type(error).__name__ if error else "LocalWebSocketClosed",
                        )
                        try:
                            await local.close()
                        except Exception:
                            pass
                        local = None
                        active_connection_id = ""

                if remote_receive in done:
                    try:
                        incoming = remote_receive.result()
                    except self._connection_closed_exc:
                        break
                    remote_receive = asyncio.create_task(remote.recv())
                    control = self._parse_control(incoming)
                    if control is not None:
                        event = str(control.get("event", ""))
                        connection_id = str(control.get("connection_id", ""))
                        if event == "connect" and connection_id:
                            if local_sender is not None:
                                local_sender.cancel()
                                await asyncio.gather(local_sender, return_exceptions=True)
                                local_sender = None
                            if local is not None:
                                try:
                                    await local.close()
                                except Exception:
                                    pass
                                local = None
                            active_connection_id = connection_id
                            try:
                                local = await self._websockets.connect(
                                    self._local_url,
                                    open_timeout=10,
                                    close_timeout=3,
                                    ping_interval=20,
                                    ping_timeout=20,
                                    max_size=MAX_MESSAGE_SIZE,
                                    max_queue=32,
                                )
                                await self._send_control(remote, send_lock, "ready", connection_id)
                                local_sender = asyncio.create_task(
                                    self._forward_local_to_remote(local, remote, send_lock)
                                )
                                self._set_status("connected")
                            except Exception as exc:
                                self._set_status("local_error", type(exc).__name__)
                                await self._send_control(
                                    remote, send_lock, "error", connection_id,
                                    error=type(exc).__name__,
                                )
                                if local is not None:
                                    try:
                                        await local.close()
                                    except Exception:
                                        pass
                                    local = None
                                active_connection_id = ""
                        elif event == "disconnect" and connection_id == active_connection_id:
                            if local_sender is not None:
                                local_sender.cancel()
                                await asyncio.gather(local_sender, return_exceptions=True)
                                local_sender = None
                            if local is not None:
                                try:
                                    await local.close()
                                except Exception:
                                    pass
                                local = None
                            active_connection_id = ""
                            self._set_status("connected")
                        continue
                    if local is not None:
                        await local.send(incoming)
        finally:
            if not remote_receive.done():
                remote_receive.cancel()
                await asyncio.gather(remote_receive, return_exceptions=True)
            if local_sender is not None:
                local_sender.cancel()
                await asyncio.gather(local_sender, return_exceptions=True)
            if local is not None:
                try:
                    await local.close()
                except Exception:
                    pass
