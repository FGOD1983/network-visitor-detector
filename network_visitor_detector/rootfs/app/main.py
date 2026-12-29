
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web
import aiomqtt

from constants import (
    DOMAIN, VERSION, CATEGORIES, DEFAULT_AWAY_DELAY, STARTUP_GRACE,
    BASELINE, MAX_SINGLE_NOTIFICATIONS, EVENT_NEW_DEVICE, ACTION_PREFIX,
)

_LOG = logging.getLogger("nvd")
DATA_DIR = Path("/data")
CONFIG_DIR = Path("/homeassistant")
STATE_FILE = DATA_DIR / "nvd_state.json"
SUPERVISOR_OPTIONS_FILE = Path("/data/options.json")
OPTIONS_FILE = Path("/data/nvd_options.json")
SUPERVISOR_TOKEN = os.getenv("SUPERVISOR_TOKEN", "")
HA_BASE = "http://supervisor/core"
HA_WS = "ws://supervisor/core/websocket"
INGRESS_PROXY = "172.30.32.2"

MAC_RE = re.compile(r"^[0-9a-fA-F]{12}$")
MAC_KEYS = ("mac", "mac_address", "mac-address")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso_now() -> str:
    return utcnow().isoformat()


def normalize_mac(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    compact = re.sub(r"[:.\- ]", "", value)
    if not MAC_RE.fullmatch(compact):
        return None
    compact = compact.upper()
    return ":".join(compact[i:i + 2] for i in range(0, 12, 2))


def make_device_id(identity: str) -> str:
    return "device_" + hashlib.sha256(identity.encode()).hexdigest()[:16]


def load_mqtt_service() -> dict | None:
    try:
        data = json.loads((DATA_DIR / "mqtt_service.json").read_text())
        return data if isinstance(data, dict) and data.get("host") else None
    except Exception:
        return None


def load_options() -> dict:
    defaults = {
        "mqtt_enabled": False, "mqtt_host": "core-mosquitto",
        "mqtt_port": 1883, "mqtt_username": "", "mqtt_password": "",
        "away_delay": DEFAULT_AWAY_DELAY, "notify_services": [],
    }
    try:
        defaults.update(json.loads(SUPERVISOR_OPTIONS_FILE.read_text()))
    except Exception:
        pass
    try:
        defaults.update(json.loads(OPTIONS_FILE.read_text()))
    except Exception:
        pass
    return defaults


class HomeAssistantAPI:
    def __init__(self):
        self.session: aiohttp.ClientSession | None = None
        self.ws: aiohttp.ClientWebSocketResponse | None = None
        self._id = 10
        self._pending: dict[int, asyncio.Future] = {}
        self.events: asyncio.Queue = asyncio.Queue()
        self.connected = asyncio.Event()
        self.reader_task: asyncio.Task | None = None

    async def start(self):
        if self.session is None or self.session.closed:
            self.session = aiohttp.ClientSession(
                headers={
                    "Authorization": f"Bearer {SUPERVISOR_TOKEN}",
                    "Content-Type": "application/json",
                },
                timeout=aiohttp.ClientTimeout(total=20),
            )

        if self.reader_task is None or self.reader_task.done():
            self.reader_task = asyncio.create_task(self._ws_loop())

    async def wait_until_ready(self):
        """Wait until REST API and authenticated WebSocket are available."""
        delay = 2
        last_log = 0.0

        while True:
            try:
                # The HA API root returns a response when Core is available.
                await self.rest("GET", "")

                # The WebSocket must also be authenticated and usable.
                ws = self.ws
                if self.connected.is_set() and ws is not None and not ws.closed:
                    _LOG.info(
                        "Home Assistant REST API and WebSocket are ready."
                    )
                    return

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                now = time.monotonic()
                if now - last_log >= 30:
                    _LOG.warning(
                        "Waiting for Home Assistant API: %s", exc
                    )
                    last_log = now

            # Ensure that the WebSocket reconnect loop is running.
            if self.reader_task is None or self.reader_task.done():
                _LOG.warning(
                    "Home Assistant WebSocket loop is not running; restarting it."
                )
                self.reader_task = asyncio.create_task(self._ws_loop())

            try:
                await asyncio.wait_for(
                    self.connected.wait(),
                    timeout=delay,
                )
            except asyncio.TimeoutError:
                pass

            delay = min(delay * 2, 15)

    async def close(self):
        if self.reader_task:
            self.reader_task.cancel()
            await asyncio.gather(
                self.reader_task,
                return_exceptions=True,
            )

        if self.ws:
            await self.ws.close()

        if self.session:
            await self.session.close()

    async def rest(self, method: str, path: str, data: Any = None):
        if not self.session or self.session.closed:
            raise RuntimeError("Home Assistant API is not initialized")

        async with self.session.request(
            method,
            f"{HA_BASE}/api/{path}",
            json=data,
        ) as r:
            body = await r.text()

            if r.status >= 400:
                raise RuntimeError(
                    f"Home Assistant API {r.status}: {body[:500]}"
                )

            if not body:
                return None

            try:
                return json.loads(body)
            except json.JSONDecodeError:
                return body

    async def call_service(self, domain: str, service: str, data: dict):
        return await self.rest(
            "POST",
            f"services/{domain}/{service}",
            data,
        )

    async def fire_event(self, event_type: str, data: dict):
        return await self.rest(
            "POST",
            f"events/{event_type}",
            data,
        )

    async def ws_command(self, command: dict, timeout: float = 20):
        """Send an idempotent HA WebSocket command, recovering once."""
        last_error = None

        for attempt in range(2):
            await asyncio.wait_for(
                self.connected.wait(),
                timeout=timeout,
            )

            ws = self.ws

            if ws is None or ws.closed:
                self.connected.clear()
                last_error = RuntimeError(
                    "Home Assistant WebSocket is reconnecting"
                )
                continue

            self._id += 1
            msg_id = self._id
            fut = asyncio.get_running_loop().create_future()
            self._pending[msg_id] = fut

            try:
                await ws.send_json({
                    "id": msg_id,
                    **command,
                })

                return await asyncio.wait_for(
                    fut,
                    timeout=timeout,
                )

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                last_error = exc

                if attempt == 0 and (
                    ws.closed or not self.connected.is_set()
                ):
                    _LOG.warning(
                        "HA WebSocket dropped during %s; waiting for reconnect",
                        command.get("type", "command"),
                    )
                    continue

                raise RuntimeError(
                    f"Home Assistant WebSocket command "
                    f"{command.get('type', 'unknown')} failed: {exc}"
                ) from exc

            finally:
                self._pending.pop(msg_id, None)

        raise RuntimeError(
            f"Home Assistant WebSocket unavailable: {last_error}"
        )

    async def _ws_loop(self):
        delay = 2

        while True:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        HA_WS,
                        heartbeat=30,
                        max_msg_size=16 * 1024 * 1024,
                    ) as ws:
                        self.ws = ws

                        first = await ws.receive_json()

                        if first.get("type") != "auth_required":
                            raise RuntimeError(
                                f"Unexpected HA websocket handshake: {first}"
                            )

                        await ws.send_json({
                            "type": "auth",
                            "access_token": SUPERVISOR_TOKEN,
                        })

                        auth = await ws.receive_json()

                        if auth.get("type") != "auth_ok":
                            raise RuntimeError(
                                f"Home Assistant websocket auth failed: {auth}"
                            )

                        self.connected.set()
                        delay = 2

                        await ws.send_json({
                            "id": 1,
                            "type": "subscribe_events",
                            "event_type": "state_changed",
                        })

                        await ws.send_json({
                            "id": 2,
                            "type": "subscribe_events",
                            "event_type": "mobile_app_notification_action",
                        })

                        await ws.send_json({
                            "id": 3,
                            "type": "subscribe_events",
                            "event_type": "entity_registry_updated",
                        })

                        _LOG.info(
                            "Home Assistant WebSocket authenticated."
                        )

                        async for message in ws:
                            if message.type == aiohttp.WSMsgType.TEXT:
                                payload = json.loads(message.data)

                                if payload.get("type") == "result":
                                    fut = self._pending.get(
                                        payload.get("id")
                                    )

                                    if fut and not fut.done():
                                        if payload.get("success"):
                                            fut.set_result(
                                                payload.get("result")
                                            )
                                        else:
                                            fut.set_exception(
                                                RuntimeError(
                                                    str(
                                                        payload.get(
                                                            "error",
                                                            "WebSocket command failed",
                                                        )
                                                    )
                                                )
                                            )

                                elif payload.get("type") == "event":
                                    await self.events.put(
                                        payload.get("event", {})
                                    )

                            elif message.type in (
                                aiohttp.WSMsgType.CLOSED,
                                aiohttp.WSMsgType.ERROR,
                            ):
                                _LOG.warning(
                                    "Home Assistant WebSocket closed "
                                    "(type=%s, code=%s, message=%s)",
                                    message.type,
                                    ws.close_code,
                                    message.data,
                                )
                                break

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                _LOG.warning(
                    "Home Assistant WebSocket connection failed: %s",
                    exc,
                    exc_info=True,
                )

            finally:
                self.connected.clear()
                self.ws = None

                for fut in self._pending.values():
                    if not fut.done():
                        fut.set_exception(
                            RuntimeError(
                                "Home Assistant WebSocket disconnected"
                            )
                        )

            _LOG.info(
                "Retrying Home Assistant WebSocket connection in %s seconds.",
                delay,
            )

            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


class Detector:
    def __init__(self, ha: HomeAssistantAPI):
        self.ha = ha
        self.options = load_options()
        self.devices: dict[str, dict] = {}
        self.separated_trackers: dict[str, str] = {}
        self.baseline = 0
        self.ready = False
        self.tracker_count = 0
        self.last_error = None
        self._lock = asyncio.Lock()
        self._last_scan = 0.0
        self._scan_task: asyncio.Task | None = None
        self._tasks: list[asyncio.Task] = []
        self.mqtt_connected = False
        self.mqtt_error: str | None = None
        self.mqtt_publish_error: str | None = None
        self.mqtt_client = None
        self._mqtt_task: asyncio.Task | None = None
        self._load_state()
        self._try_migrate_entry_options()
        self.options = load_options()

    def _try_migrate_entry_options(self):
        if OPTIONS_FILE.exists():
            return

        entry_file = CONFIG_DIR / ".storage" / "core.config_entries"

        try:
            raw = json.loads(entry_file.read_text())
            entries = raw.get("data", {}).get("entries", [])

            legacy = next(
                (
                    entry for entry in entries
                    if entry.get("domain") == DOMAIN
                ),
                None,
            )

            if not legacy:
                return

            old_options = legacy.get("options", {})

            migrated = {
                "away_delay": int(
                    old_options.get("away_delay", DEFAULT_AWAY_DELAY)
                ),
                "notify_services": list(
                    old_options.get("notify_services", [])
                ),
                "mqtt_enabled": False,
                "mqtt_host": "core-mosquitto",
                "mqtt_port": 1883,
                "mqtt_username": "",
                "mqtt_password": "",
            }

            DATA_DIR.mkdir(parents=True, exist_ok=True)

            OPTIONS_FILE.write_text(
                json.dumps(
                    migrated,
                    ensure_ascii=False,
                    indent=2,
                )
            )

            _LOG.info(
                "Imported legacy Network Visitor Detector settings."
            )

        except Exception:
            _LOG.exception(
                "Could not import legacy integration options"
            )

    def _load_state(self):
        try:
            state = json.loads(STATE_FILE.read_text())
            self.devices = state.get("devices", {})
            self.separated_trackers = state.get(
                "separated_trackers", {}
            )
            self.baseline = int(state.get("baseline", 0))

        except FileNotFoundError:
            self._try_migrate_integration_store()

        except Exception:
            _LOG.exception("Could not read persisted NVD state")

        for identity, device in self.devices.items():
            tracker = identity.removeprefix("split:")

            if (
                tracker != identity
                and tracker in device.get("trackers", [])
            ):
                self.separated_trackers.setdefault(
                    tracker,
                    identity,
                )

    def _try_migrate_integration_store(self):
        """Import the 0.6.x HA Store payload without changing the original file."""
        storage = CONFIG_DIR / ".storage"

        if not storage.exists():
            return

        candidates = sorted(
            storage.glob("network_visitor_detector.*")
        )

        for candidate in candidates:
            try:
                raw = json.loads(candidate.read_text())
                payload = raw.get("data", raw)
                old_devices = payload.get("devices", {})

                if not isinstance(old_devices, dict):
                    continue

                self.devices = old_devices
                self.separated_trackers = payload.get(
                    "separated_trackers", {}
                )
                self.baseline = int(
                    payload.get("baseline", BASELINE)
                )

                self._save_state()

                _LOG.info(
                    "Imported %d devices from legacy 0.6.x storage (%s)",
                    len(self.devices),
                    candidate.name,
                )
                return

            except Exception:
                _LOG.exception(
                    "Could not import legacy store %s",
                    candidate.name,
                )

    def _save_state(self):
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_suffix(".tmp")

        tmp.write_text(
            json.dumps(
                {
                    "version": 2,
                    "devices": self.devices,
                    "baseline": self.baseline,
                    "separated_trackers": self.separated_trackers,
                },
                ensure_ascii=False,
                indent=2,
            )
        )

        tmp.replace(STATE_FILE)

    async def start(self):
        # Start event processing and polling.
        # The polling loop waits for HA before attempting its first scan.
        if not self._tasks:
            self._tasks = [
                asyncio.create_task(self._event_loop()),
                asyncio.create_task(self._poll_loop()),
            ]

        # MQTT recovery remains independent of HA availability.
        if self._mqtt_task is None or self._mqtt_task.done():
            self._mqtt_task = asyncio.create_task(
                self._mqtt_loop()
            )

        _LOG.info(
            "Network Visitor Detector started. "
            "Waiting for Home Assistant API."
        )

    async def stop(self):
        for task in self._tasks:
            task.cancel()

        if self._scan_task:
            self._scan_task.cancel()

        if self._mqtt_task:
            self._mqtt_task.cancel()

        pending = [
            t for t in self._tasks + [
                self._scan_task,
                self._mqtt_task,
            ] if t
        ]

        if pending:
            await asyncio.gather(
                *pending,
                return_exceptions=True,
            )

    async def _poll_loop(self):
        await asyncio.sleep(STARTUP_GRACE)

        # Always perform a successful scan after startup.
        # An existing baseline must not bypass this scan.
        while True:
            try:
                await self.ha.wait_until_ready()

                _LOG.info(
                    "Home Assistant is ready. "
                    "Starting initial device scan."
                )

                await self.scan()

                if self.baseline < BASELINE:
                    for device in self.devices.values():
                        device["notified"] = bool(
                            device.get("is_home")
                        )

                    self.baseline = BASELINE
                    self._save_state()

                    _LOG.info(
                        "Initial device baseline established "
                        "with %d devices.",
                        len(self.devices),
                    )

                self.ready = True
                self.last_error = None

                _LOG.info(
                    "Network Visitor Detector is ready. "
                    "Discovered %d devices.",
                    len(self.devices),
                )

                break

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                self.ready = False
                self.last_error = str(exc)

                _LOG.warning(
                    "Initial device scan failed. "
                    "Retrying in 15 seconds: %s",
                    exc,
                    exc_info=True,
                )

                await asyncio.sleep(15)

        # Normal periodic scanning, with automatic HA recovery.
        while True:
            try:
                await self.ha.wait_until_ready()
                await self.scan()

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                self.last_error = str(exc)

                _LOG.warning(
                    "Periodic device scan failed. "
                    "Retrying in 15 seconds: %s",
                    exc,
                    exc_info=True,
                )

                await asyncio.sleep(15)
                continue

            await asyncio.sleep(60)

    async def _event_loop(self):
        while True:
            event = await self.ha.events.get()
            event_type = event.get("event_type")
            data = event.get("data", {})

            if event_type == "mobile_app_notification_action":
                parts = str(
                    data.get("action", "")
                ).split("|")

                if (
                    len(parts) == 3
                    and parts[0] == ACTION_PREFIX
                    and parts[1] in CATEGORIES
                ):
                    await self.classify(
                        [parts[2]],
                        parts[1],
                    )

            elif event_type in (
                "state_changed",
                "entity_registry_updated",
            ):
                entity_id = data.get("entity_id", "")

                if (
                    event_type == "entity_registry_updated"
                    or entity_id.startswith("device_tracker.")
                ):
                    if (
                        self._scan_task is None
                        or self._scan_task.done()
                    ):
                        self._scan_task = asyncio.create_task(
                            self._debounced_scan()
                        )

    async def _debounced_scan(self):
        await asyncio.sleep(1)

        try:
            await self.ha.wait_until_ready()
            await self.scan()

        except asyncio.CancelledError:
            raise

        except Exception:
            _LOG.exception(
                "Event-triggered device scan failed"
            )

    async def _registry(self, command_type: str, **kwargs):
        return await self.ha.ws_command(
            {
                "type": command_type,
                **kwargs,
            }
        )

    async def scan(self):
        async with self._lock:
            states = await self.ha.rest("GET", "states")

            registry = await self._registry(
                "config/entity_registry/list"
            )

            devices_registry = await self._registry(
                "config/device_registry/list"
            )

            registry_by_id = {
                e["entity_id"]: e for e in registry
            }

            device_by_id = {
                d["id"]: d for d in devices_registry
            }

            known_tracker = {
                tracker: identity
                for identity, device in self.devices.items()
                for tracker in device.get("trackers", [])
            }

            alias_of = {
                alias: identity
                for identity, device in self.devices.items()
                for alias in device.get("aliases", [])
            }

            state_by_id = {
                s["entity_id"]: s for s in states
            }

            current: dict[str, dict] = {}
            excluded: set[str] = set()
            count = 0
            now = iso_now()

            for entity_id, entry in registry_by_id.items():
                if not entity_id.startswith("device_tracker."):
                    continue

                if (
                    entry.get("platform") == DOMAIN
                    or entry.get("disabled_by") is not None
                ):
                    continue

                state = state_by_id.get(entity_id)
                attrs = (
                    state.get("attributes", {})
                    if state else {}
                )

                source_type = attrs.get("source_type")
                previous = known_tracker.get(entity_id)

                if (
                    source_type is not None
                    and source_type != "router"
                ):
                    excluded.add(entity_id)
                    continue

                mac = next(
                    (
                        normalize_mac(attrs.get(k))
                        for k in MAC_KEYS
                        if normalize_mac(attrs.get(k))
                    ),
                    None,
                )

                device_reg = device_by_id.get(
                    entry.get("device_id")
                )

                if not mac and device_reg:
                    macs = {
                        normalize_mac(conn[1])
                        for conn in device_reg.get("connections", [])
                        if len(conn) == 2 and conn[0] == "mac"
                    } - {None}

                    if len(macs) == 1:
                        mac = macs.pop()

                separated_identity = self.separated_trackers.get(
                    entity_id
                )

                if separated_identity:
                    identity = separated_identity

                elif mac:
                    identity = f"mac:{mac}"
                    identity = alias_of.get(identity, identity)

                elif previous:
                    identity = previous

                elif source_type == "router":
                    identity = f"tracker:{entity_id}"
                    identity = alias_of.get(identity, identity)

                else:
                    continue

                old_identity = f"tracker:{entity_id}"

                if (
                    not separated_identity
                    and old_identity != identity
                    and old_identity in self.devices
                ):
                    self._absorb(
                        identity,
                        old_identity,
                        mac,
                    )

                count += 1

                item = current.setdefault(
                    identity,
                    {
                        "mac": mac,
                        "name": None,
                        "trackers": [],
                        "platforms": set(),
                        "is_home": False,
                    },
                )

                item["trackers"].append(entity_id)
                item["platforms"].add(
                    entry.get("platform", "unknown")
                )

                item["name"] = (
                    item["name"]
                    or attrs.get("friendly_name")
                    or entry.get("name")
                    or entry.get("original_name")
                )

                if state and state.get("state") == "home":
                    item["is_home"] = True

            for identity, item in current.items():
                device = self.devices.get(identity)

                if device is None:
                    device = self.devices[identity] = {
                        "device_id": make_device_id(identity),
                        "mac_address": item["mac"],
                        "name": item["name"] or item["trackers"][0],
                        "classification": "unknown",
                        "first_seen": now,
                        "trackers": [],
                        "last_seen": None,
                        "custom_name": None,
                        "aliases": [],
                        "platforms": [],
                        "notified": False,
                        "is_home": False,
                    }

                device["mac_address"] = (
                    device.get("mac_address") or item["mac"]
                )

                if identity.startswith("split:") and item["mac"]:
                    device["mac_address"] = item["mac"]

                device["name"] = (
                    item["name"] or device.get("name")
                )

                device["trackers"] = sorted(item["trackers"])
                device["platforms"] = sorted(item["platforms"])
                device["is_home"] = item["is_home"]

                if item["is_home"]:
                    device["last_seen"] = now

            for identity, device in list(self.devices.items()):
                if identity in current:
                    continue

                device["is_home"] = False

                device["trackers"] = [
                    t for t in device.get("trackers", [])
                    if t not in excluded
                ]

                exists = any(
                    t in registry_by_id
                    for t in device["trackers"]
                )

                if (
                    device.get("classification", "unknown") == "unknown"
                    and not exists
                ):
                    del self.devices[identity]

            self.tracker_count = count
            self._states_cache = state_by_id

            self._save_state()

            if self.ready:
                await self._notify_new()

            await self.publish_mqtt_update()
            self._last_scan = time.time()
            self.last_error = None

    def _absorb(
        self,
        target: str,
        old: str,
        mac: str | None,
    ):
        source = self.devices.pop(old)
        device = self.devices.get(target)

        if device is None:
            source["mac_address"] = mac
            source["device_id"] = make_device_id(target)
            self.devices[target] = source

        else:
            if device.get("classification") == "unknown":
                device["classification"] = source.get(
                    "classification",
                    "unknown",
                )

            device["custom_name"] = (
                device.get("custom_name")
                or source.get("custom_name")
            )

            device["aliases"] = sorted(
                set(
                    device.get("aliases", [])
                    + [old]
                    + source.get("aliases", [])
                )
            )

    def find_identity(self, reference: str):
        for identity, device in self.devices.items():
            if reference in (
                device.get("device_id"),
                *device.get("trackers", []),
            ):
                return identity

            mac = device.get("mac_address")

            if mac and normalize_mac(reference) == mac:
                return identity

        return None

    def is_present(self, device):
        if device.get("is_home"):
            return True

        last_seen = device.get("last_seen")

        if not last_seen:
            return False

        try:
            age = utcnow() - datetime.fromisoformat(last_seen)

            return age < timedelta(
                minutes=int(
                    self.options.get(
                        "away_delay",
                        DEFAULT_AWAY_DELAY,
                    )
                )
            )

        except Exception:
            return False

    def is_stale(self, device):
        if device.get("is_home"):
            return False

        states = getattr(self, "_states_cache", {})

        for entity_id in device.get("trackers", []):
            state = states.get(entity_id)

            if (
                state
                and not state.get("attributes", {}).get("restored")
            ):
                return False

        return True

    async def _notify_new(self):
        new = [
            d for d in self.devices.values()
            if d.get("classification") == "unknown"
            and not d.get("notified")
            and d.get("is_home")
        ]

        for d in new:
            d["notified"] = True

            try:
                await self.ha.fire_event(
                    EVENT_NEW_DEVICE,
                    {
                        "device_id": d["device_id"],
                        "name": d.get("custom_name") or d.get("name"),
                        "mac_address": d.get("mac_address"),
                        "trackers": d.get("trackers", []),
                    },
                )

            except Exception:
                _LOG.exception(
                    "Could not fire new-device event"
                )

        if len(new) > MAX_SINGLE_NOTIFICATIONS:
            lang = await self._language()

            message = (
                f"{len(new)} nieuwe apparaten gevonden. "
                "Deel ze in via Network Visitor Detector."
                if lang == "nl"
                else
                f"{len(new)} new devices detected. "
                "Classify them under Network Visitor Detector."
            )

            await self._send("summary", message)

        else:
            for d in new:
                await self._ask(d)

    async def _language(self):
        try:
            config = await self.ha.rest("GET", "config")
            return config.get("language", "en")

        except Exception:
            return "en"

    async def _ask(self, device):
        dutch = await self._language() == "nl"
        name = device.get("custom_name") or device.get("name")
        mac = (
            device.get("mac_address")
            or ", ".join(device.get("trackers", []))
        )

        message = (
            f"Nieuw apparaat gevonden: {name} ({mac}). Vast of tijdelijk?"
            if dutch
            else
            f"New device detected: {name} ({mac}). Home or visitor?"
        )

        labels = (
            ("Vast", "Tijdelijk", "Negeren")
            if dutch
            else ("Home", "Visitor", "Ignore")
        )

        actions = [
            {
                "action": (
                    f"{ACTION_PREFIX}|{category}|{device['device_id']}"
                ),
                "title": label,
            }
            for category, label in zip(
                ("permanent", "visitor", "ignored"),
                labels,
            )
        ]

        await self._send(
            device["device_id"],
            message,
            actions,
        )

    async def _send(
        self,
        tag: str,
        message: str,
        actions=None,
    ):
        try:
            await self.ha.call_service(
                "persistent_notification",
                "create",
                {
                    "message": (
                        message
                        + "\n\n[Network Visitor Detector]"
                    ),
                    "title": "Network Visitor Detector",
                    "notification_id": f"{DOMAIN}_{tag}",
                },
            )

        except Exception:
            _LOG.exception(
                "Persistent notification failed"
            )

        payload = {
            "title": "Network Visitor Detector",
            "message": message,
            "data": {"tag": tag},
        }

        if actions:
            payload["data"]["actions"] = actions

        for service in self.options.get("notify_services", []):
            try:
                await self.ha.call_service(
                    "notify",
                    service,
                    payload,
                )

            except Exception:
                _LOG.exception(
                    "Notify service %s failed",
                    service,
                )

    async def _dismiss(self, device_id: str):
        try:
            await self.ha.call_service(
                "persistent_notification",
                "dismiss",
                {
                    "notification_id": f"{DOMAIN}_{device_id}",
                },
            )

        except Exception:
            pass

        for service in self.options.get("notify_services", []):
            try:
                await self.ha.call_service(
                    "notify",
                    service,
                    {
                        "message": "clear_notification",
                        "data": {"tag": device_id},
                    },
                )

            except Exception:
                pass

    async def classify(self, references, category):
        if category not in CATEGORIES:
            raise web.HTTPBadRequest(
                text="Invalid category"
            )

        for ref in references:
            identity = self.find_identity(ref)

            if identity:
                d = self.devices[identity]
                d["classification"] = category
                d["notified"] = True

                await self._dismiss(d["device_id"])

        self._save_state()

    async def rename(self, reference, name):
        identity = self.find_identity(reference)

        if identity:
            self.devices[identity]["custom_name"] = (
                (name or "").strip() or None
            )
            self._save_state()

    async def merge(self, target_ref, references):
        target = self.find_identity(target_ref)

        if not target:
            return

        for ref in references:
            identity = self.find_identity(ref)

            if not identity or identity == target:
                continue

            source = self.devices.pop(identity)
            target_device = self.devices[target]

            for tracker, pinned in list(
                self.separated_trackers.items()
            ):
                if pinned == identity:
                    self.separated_trackers[tracker] = target

            target_device["aliases"] = sorted(
                set(
                    target_device.get("aliases", [])
                    + [identity]
                    + source.get("aliases", [])
                )
            )

            await self._dismiss(source["device_id"])

        self._save_state()
        await self.scan()

    async def split(self, device_ref, tracker):
        """Detach one tracker from a grouped device, even if its MAC is shared."""
        identity = self.find_identity(device_ref)

        if not identity:
            return

        source = self.devices[identity]
        trackers = source.get("trackers", [])

        if tracker not in trackers or len(trackers) <= 1:
            return

        split_identity = f"split:{tracker}"

        state = getattr(
            self,
            "_states_cache",
            {},
        ).get(tracker, {})

        registry = await self._registry(
            "config/entity_registry/list"
        )

        entry = next(
            (
                e for e in registry
                if e.get("entity_id") == tracker
            ),
            {},
        )

        name = (
            state.get("attributes", {}).get("friendly_name")
            or entry.get("name")
            or entry.get("original_name")
            or tracker
        )

        now = iso_now()

        devices_registry = await self._registry(
            "config/device_registry/list"
        )

        device_by_id = {
            d["id"]: d for d in devices_registry
        }

        entry_by_id = {
            e["entity_id"]: e for e in registry
        }

        def mac_of(entity_id):
            attrs = (
                getattr(self, "_states_cache", {})
                .get(entity_id, {})
                .get("attributes", {})
            )

            for key in MAC_KEYS:
                if normalize_mac(attrs.get(key)):
                    return normalize_mac(attrs.get(key))

            device_id = entry_by_id.get(
                entity_id,
                {},
            ).get("device_id")

            macs = {
                normalize_mac(c[1])
                for c in device_by_id.get(
                    device_id,
                    {},
                ).get("connections", [])
                if len(c) == 2 and c[0] == "mac"
            } - {None}

            return macs.pop() if len(macs) == 1 else None

        source["trackers"] = [
            t for t in trackers
            if t != tracker
        ]

        remaining = [
            mac for mac in map(mac_of, source["trackers"])
            if mac
        ]

        if (
            remaining
            and source.get("mac_address") not in remaining
        ):
            source["mac_address"] = remaining[0]

        source["platforms"] = sorted({
            next(
                (
                    e.get("platform", "unknown")
                    for e in registry
                    if e.get("entity_id") == t
                ),
                "unknown",
            )
            for t in source["trackers"]
        })

        is_home = state.get("state") == "home"

        self.devices[split_identity] = {
            "device_id": make_device_id(split_identity),
            "mac_address": mac_of(tracker),
            "name": name,
            "classification": "unknown",
            "first_seen": now,
            "trackers": [tracker],
            "last_seen": now if is_home else None,
            "custom_name": None,
            "aliases": [],
            "platforms": [
                entry.get("platform", "unknown")
            ],
            "notified": True,
            "is_home": is_home,
        }

        self.separated_trackers[tracker] = split_identity
        self._save_state()
        await self.scan()

    async def forget(self, references):
        for ref in references:
            identity = self.find_identity(ref)

            if identity:
                device = self.devices.pop(identity)
                await self._dismiss(device["device_id"])

        self._save_state()
        await self.scan()

    async def delete(self, references):
        # Only away devices are eligible.
        for ref in references:
            identity = self.find_identity(ref)

            if not identity:
                continue

            device = self.devices[identity]

            if device.get("is_home"):
                continue

            for entity_id in device.get("trackers", []):
                try:
                    await self._registry(
                        "config/entity_registry/remove",
                        entity_id=entity_id,
                    )

                except Exception:
                    _LOG.warning(
                        "Could not remove tracker entity %s",
                        entity_id,
                    )

            await self.forget([ref])

    def category_devices(self, category):
        return [
            d for d in self.devices.values()
            if d.get("classification") == category
        ]

    @property
    def visitors(self):
        return [
            d for d in self.category_devices("visitor")
            if self.is_present(d)
        ]

    def summary(self, devices):
        return [
            {
                "name": d.get("custom_name") or d.get("name"),
                "mac_address": d.get("mac_address"),
                "trackers": d.get("trackers", []),
                "present": self.is_present(d),
            }
            for d in devices
        ]

    async def sensor_values(self):
        return {
            "discovered_devices": len(self.devices),
            "tracked_entities": self.tracker_count,
            "unknown_devices": len(
                self.category_devices("unknown")
            ),
            "visitor_count": len(self.visitors),
            "category_permanent": len(
                self.category_devices("permanent")
            ),
            "category_visitor": len(
                self.category_devices("visitor")
            ),
            "category_ignored": len(
                self.category_devices("ignored")
            ),
            "visitor_present": len(self.visitors) > 0,
        }

    async def _mqtt_loop(self):
        while True:
            self.options = load_options()

            if not self.options.get("mqtt_enabled"):
                self.mqtt_connected = False
                self.mqtt_error = None
                self.mqtt_publish_error = None
                await asyncio.sleep(15)
                continue

            try:
                mqtt_options = dict(self.options)

                if (
                    mqtt_options.get("mqtt_host")
                    in ("", "core-mosquitto")
                    and not mqtt_options.get("mqtt_username")
                    and not mqtt_options.get("mqtt_password")
                ):
                    service = load_mqtt_service()

                    if service:
                        mqtt_options["mqtt_host"] = (
                            service.get("host")
                            or mqtt_options["mqtt_host"]
                        )
                        mqtt_options["mqtt_port"] = (
                            service.get("port")
                            or mqtt_options["mqtt_port"]
                        )
                        mqtt_options["mqtt_username"] = (
                            service.get("username") or ""
                        )
                        mqtt_options["mqtt_password"] = (
                            service.get("password") or ""
                        )

                host = (
                    mqtt_options.get("mqtt_host")
                    or "core-mosquitto"
                )

                port = int(
                    mqtt_options.get("mqtt_port", 1883)
                )

                username = (
                    mqtt_options.get("mqtt_username") or None
                )

                password = (
                    mqtt_options.get("mqtt_password") or None
                )

                async with aiomqtt.Client(
                    hostname=host,
                    port=port,
                    username=username,
                    password=password,
                    identifier="network-visitor-detector",
                    will=aiomqtt.Will(
                        topic="network_visitor_detector/availability",
                        payload="offline",
                        qos=1,
                        retain=True,
                    ),
                ) as client:
                    self.mqtt_client = client
                    self.mqtt_connected = True
                    self.mqtt_error = None
                    connected_options = dict(self.options)

                    try:
                        await self._mqtt_publish_all(
                            client,
                            online=True,
                        )
                        self.mqtt_publish_error = None

                    except asyncio.CancelledError:
                        raise

                    except Exception as exc:
                        self.mqtt_publish_error = str(exc)
                        _LOG.exception(
                            "MQTT connected, but initial sensor "
                            "publication failed"
                        )

                    while True:
                        await asyncio.sleep(15)

                        refreshed = load_options()

                        if (
                            not refreshed.get("mqtt_enabled")
                            or any(
                                refreshed.get(k)
                                != connected_options.get(k)
                                for k in (
                                    "mqtt_host",
                                    "mqtt_port",
                                    "mqtt_username",
                                    "mqtt_password",
                                )
                            )
                        ):
                            break

                        self.options = refreshed

                        try:
                            await self._mqtt_publish_all(
                                client,
                                online=True,
                            )
                            self.mqtt_publish_error = None

                        except asyncio.CancelledError:
                            raise

                        except Exception as exc:
                            self.mqtt_publish_error = str(exc)
                            _LOG.exception(
                                "MQTT sensor publication failed; "
                                "connection remains active"
                            )

                    try:
                        await self._mqtt_publish(
                            client,
                            "network_visitor_detector/availability",
                            "offline",
                        )

                    except Exception:
                        pass

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                self.mqtt_connected = False
                self.mqtt_error = str(exc)

                _LOG.warning(
                    "MQTT broker unavailable; detector remains "
                    "operational: %s",
                    exc,
                )

                await asyncio.sleep(20)

            finally:
                self.mqtt_client = None
                self.mqtt_connected = False

    async def _mqtt_publish(
        self,
        client,
        topic,
        payload,
        retain=True,
    ):
        await client.publish(
            topic,
            payload,
            qos=1,
            retain=retain,
        )

    async def _mqtt_publish_all(
        self,
        client,
        online=True,
    ):
        values = await self.sensor_values()
        prefix = "network_visitor_detector"
        availability_topic = f"{prefix}/availability"

        await self._mqtt_publish(
            client,
            availability_topic,
            "online" if online else "offline",
        )

        specs = {
            "discovered_devices": (
                "Discovered devices", "devices",
                "mdi:devices", "measurement",
                "discovered_devices",
            ),
            "tracked_entities": (
                "Tracked entities", "entities",
                "mdi:access-point-network", "measurement",
                "tracked_entities",
            ),
            "unknown_devices": (
                "Unknown devices", "devices",
                "mdi:help-network", "measurement",
                "unknown_devices",
            ),
            "visitor_count": (
                "Visitor count", "devices",
                "mdi:account-group", "measurement",
                "visitor_count",
            ),
            "category_permanent": (
                "Home network devices", "devices",
                "mdi:home-group", "measurement",
                "home_network_devices",
            ),
            "category_visitor": (
                "Temporary devices", "devices",
                "mdi:account-clock", "measurement",
                "temporary_devices",
            ),
            "category_ignored": (
                "Ignored devices", "devices",
                "mdi:eye-off", "measurement",
                "ignored_devices",
            ),
            "visitor_present": (
                "Visitor present", None,
                "mdi:account-group", None,
                "visitor_present",
            ),
        }

        for key, (
            name,
            unit,
            icon,
            state_class,
            entity_object_id,
        ) in specs.items():

            component = (
                "binary_sensor"
                if key == "visitor_present"
                else "sensor"
            )

            config = {
                "name": name,
                "unique_id": f"network_visitor_detector_{key}",
                "default_entity_id": (
                    f"{component}.network_visitor_detector_"
                    f"{entity_object_id}"
                ),
                "state_topic": f"{prefix}/{key}/state",
                "availability_topic": availability_topic,
                "payload_available": "online",
                "payload_not_available": "offline",
                "device": {
                    "identifiers": [
                        "network_visitor_detector"
                    ],
                    "name": "Network Visitor Detector",
                    "manufacturer": "Network Visitor Detector",
                    "model": VERSION,
                },
                "icon": icon,
            }

            if unit:
                config["unit_of_measurement"] = unit

            if state_class:
                config["state_class"] = state_class

            if key in (
                "unknown_devices",
                "visitor_count",
                "category_permanent",
                "category_visitor",
                "category_ignored",
                "visitor_present",
            ):
                config["json_attributes_topic"] = (
                    f"{prefix}/{key}/attributes"
                )

            if key == "visitor_present":
                config["device_class"] = "presence"
                config["payload_on"] = "ON"
                config["payload_off"] = "OFF"

            await self._mqtt_publish(
                client,
                (
                    f"homeassistant/"
                    f"{'binary_sensor' if key == 'visitor_present' else 'sensor'}"
                    f"/{prefix}/{key}/config"
                ),
                json.dumps(
                    config,
                    ensure_ascii=False,
                ),
            )

            state = values[key]

            if key == "visitor_present":
                state = "ON" if state else "OFF"

            await self._mqtt_publish(
                client,
                config["state_topic"],
                str(state),
            )

            if "json_attributes_topic" in config:
                if key == "unknown_devices":
                    attr_devices = self.summary(
                        self.category_devices("unknown")
                    )

                elif key == "visitor_count":
                    attr_devices = self.summary(
                        self.visitors
                    )

                elif key == "category_permanent":
                    attr_devices = self.summary(
                        self.category_devices("permanent")
                    )

                elif key == "category_visitor":
                    attr_devices = self.summary(
                        self.category_devices("visitor")
                    )

                elif key == "category_ignored":
                    attr_devices = self.summary(
                        self.category_devices("ignored")
                    )

                else:
                    attr_devices = self.summary(
                        self.visitors
                    )

                await self._mqtt_publish(
                    client,
                    config["json_attributes_topic"],
                    json.dumps(
                        {"devices": attr_devices},
                        ensure_ascii=False,
                    ),
                )

    async def publish_mqtt_update(self):
        if self.mqtt_client and self.mqtt_connected:
            try:
                await self._mqtt_publish_all(
                    self.mqtt_client,
                    online=True,
                )
                self.mqtt_publish_error = None

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                self.mqtt_publish_error = str(exc)

                _LOG.exception(
                    "MQTT sensor update failed; "
                    "broker connection remains active"
                )

    def public_devices(self):
        result = []

        for d in self.devices.values():
            result.append({
                "id": d["device_id"],
                "name": d.get("custom_name") or d.get("name"),
                "mac": d.get("mac_address"),
                "trackers": d.get("trackers", []),
                "source": d.get("platforms", []),
                "category": d.get("classification", "unknown"),
                "present": self.is_present(d),
                "stale": self.is_stale(d),
                "at_home": bool(d.get("is_home")),
            })

        return result


async def create_app():
    ha = HomeAssistantAPI()
    detector = Detector(ha)

    # Initialize the REST session and start the WebSocket reconnect loop.
    # Do not wait here: the web server must be able to start even if HA Core
    # is still booting. Detector._poll_loop() waits for actual readiness.
    await ha.start()

    async def startup(app):
        app["core_start_task"] = asyncio.create_task(
            detector.start()
        )

    async def cleanup(app):
        if app.get("core_start_task"):
            app["core_start_task"].cancel()

            await asyncio.gather(
                app["core_start_task"],
                return_exceptions=True,
            )

        await detector.stop()
        await ha.close()

    app = web.Application(
        middlewares=[ingress_only]
    )

    app["ha"] = ha
    app["detector"] = detector

    app.on_startup.append(startup)
    app.on_cleanup.append(cleanup)

    async def status(request):
        return web.json_response({
            "version": VERSION,
            "home_assistant_connected": ha.connected.is_set(),
            "mqtt_enabled": bool(
                detector.options.get("mqtt_enabled")
            ),
            "mqtt_available": bool(
                load_mqtt_service()
            ),
            "mqtt_connected": detector.mqtt_connected,
            "mqtt_error": detector.mqtt_error,
            "mqtt_publish_error": detector.mqtt_publish_error,
            "device_count": len(detector.devices),
            "last_error": detector.last_error,
        })

    async def devices(request):
        try:
            await ha.wait_until_ready()
            await detector.scan()

        except Exception as exc:
            detector.last_error = str(exc)

            _LOG.warning(
                "Device list scan failed: %s",
                exc,
            )

            return web.json_response(
                {
                    "message": (
                        "Home Assistant is temporarily unavailable; "
                        "the device list could not be refreshed."
                    ),
                    "detail": str(exc),
                },
                status=503,
            )

        return web.json_response(
            detector.public_devices()
        )

    async def classify(request):
        body = await request.json()

        await detector.classify(
            body.get("devices", []),
            body.get("category"),
        )

        await detector.publish_mqtt_update()

        return web.json_response(
            detector.public_devices()
        )

    async def rename(request):
        body = await request.json()

        await detector.rename(
            body.get("device", ""),
            body.get("name", ""),
        )

        await detector.publish_mqtt_update()

        return web.json_response(
            detector.public_devices()
        )

    async def merge(request):
        body = await request.json()

        await detector.merge(
            body.get("target", ""),
            body.get("devices", []),
        )

        await detector.publish_mqtt_update()

        return web.json_response(
            detector.public_devices()
        )

    async def split(request):
        body = await request.json()

        await detector.split(
            body.get("device", ""),
            body.get("tracker", ""),
        )

        await detector.publish_mqtt_update()

        return web.json_response(
            detector.public_devices()
        )

    async def forget(request):
        body = await request.json()

        await detector.forget(
            body.get("devices", [])
        )

        await detector.publish_mqtt_update()

        return web.json_response(
            detector.public_devices()
        )

    async def delete(request):
        body = await request.json()

        await detector.delete(
            body.get("devices", [])
        )

        await detector.publish_mqtt_update()

        return web.json_response(
            detector.public_devices()
        )

    async def settings(request):
        if request.method == "GET":
            opts = dict(detector.options)

            if opts.get("mqtt_password"):
                opts["mqtt_password_set"] = True
                opts["mqtt_password"] = ""

            return web.json_response(opts)

        body = await request.json()

        allowed = {
            "mqtt_enabled",
            "mqtt_host",
            "mqtt_port",
            "mqtt_username",
            "mqtt_password",
            "away_delay",
            "notify_services",
        }

        updated = dict(detector.options)

        for key in allowed:
            if key in body:
                updated[key] = body[key]

        updated["away_delay"] = max(
            0,
            min(
                120,
                int(updated.get("away_delay", 5)),
            ),
        )

        updated["mqtt_port"] = max(
            1,
            min(
                65535,
                int(updated.get("mqtt_port", 1883)),
            ),
        )

        DATA_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        OPTIONS_FILE.write_text(
            json.dumps(
                updated,
                ensure_ascii=False,
                indent=2,
            )
        )

        detector.options = updated

        return web.json_response(
            {"saved": True}
        )

    async def mqtt_test(request):
        opts = detector.options

        if not opts.get("mqtt_enabled"):
            return web.json_response({
                "ok": False,
                "message": "MQTT is disabled",
            })

        try:
            test_options = dict(opts)

            if (
                test_options.get("mqtt_host")
                in ("", "core-mosquitto")
                and not test_options.get("mqtt_username")
                and not test_options.get("mqtt_password")
            ):
                service = load_mqtt_service()

                if service:
                    test_options["mqtt_host"] = (
                        service.get("host")
                        or test_options["mqtt_host"]
                    )
                    test_options["mqtt_port"] = (
                        service.get("port")
                        or test_options["mqtt_port"]
                    )
                    test_options["mqtt_username"] = (
                        service.get("username") or ""
                    )
                    test_options["mqtt_password"] = (
                        service.get("password") or ""
                    )

            async with aiomqtt.Client(
                hostname=(
                    test_options.get("mqtt_host")
                    or "core-mosquitto"
                ),
                port=int(
                    test_options.get("mqtt_port", 1883)
                ),
                username=(
                    test_options.get("mqtt_username") or None
                ),
                password=(
                    test_options.get("mqtt_password") or None
                ),
                identifier="nvd-connection-test",
            ):
                return web.json_response({
                    "ok": True,
                    "message": "MQTT connection successful",
                })

        except Exception as exc:
            return web.json_response({
                "ok": False,
                "message": str(exc),
            })

    async def index(request):
        return web.FileResponse(
            Path("/app/www/index.html")
        )

    app.router.add_get("/", index)
    app.router.add_get("/api/status", status)
    app.router.add_get("/api/devices", devices)
    app.router.add_post("/api/classify", classify)
    app.router.add_post("/api/rename", rename)
    app.router.add_post("/api/merge", merge)
    app.router.add_post("/api/split", split)
    app.router.add_post("/api/forget", forget)
    app.router.add_post("/api/delete", delete)
    app.router.add_get("/api/settings", settings)
    app.router.add_post("/api/settings", settings)
    app.router.add_post("/api/mqtt-test", mqtt_test)

    app.router.add_static(
        "/",
        "/app/www",
        show_index=False,
    )

    return app


@web.middleware
async def ingress_only(request, handler):
    # Ingress is the only supported entry point.
    # Docker's internal health checks use loopback and are allowed.
    remote = request.remote or ""

    if remote not in (
        INGRESS_PROXY,
        "127.0.0.1",
        "::1",
    ):
        raise web.HTTPForbidden(
            text="Use the Home Assistant Ingress panel"
        )

    return await handler(request)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    web.run_app(
        create_app(),
        host="0.0.0.0",
        port=8099,
    )
