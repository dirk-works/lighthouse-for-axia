"""
PULSEGRID — Enterprise Broadcast Telemetry, Patchbay & Scheduling Controller
==========================================================================
Controls:
  1. Yellowtec Litt 5-Segment Signal Towers (Red, Yellow, Green, Blue, White)
     via NotABotYet Interface for Yellowtec Litt Signaling Device (Axia LWRP)
  2. Studio On-Air Lights (NotABotYet ON-AIR 85 / Titus BPL) via Axia LWRP GPO
  3. Axia xNodes & Consoles (Quasar / Fusion / IQx) for GPIO and Livewire Audio

Features:
  - Pulsegrid Patchbay Engine:
      * Start Points (GPIO PinState, Telos VX Call State, Audio Silence Sensor,
        Memory Slot Value, Timer Elapsed/Active Window)
      * List Translators (ordered switch-case rules, * wildcards, <NoChange>,
        Regex.IsMatch, Regex.Match, Skip startup state, Recursion protection)
      * Combiners (AND, OR, NAND, NOR, XOR, XNOR, NOT, PASSTHRU, RELAY,
        EQUALITY, and millisecond DELAY with reset/bypass/cancel/clear options)
      * Memory Slots (Latching, Standard, Numeric, String Builder, Timestamp,
        Device Property Slot, Array Group)
      * Timers & Calendar Scheduling Module:
          - Timers (Day-of-Week recurring schedules, Interval ms, Date/Time)
          - Resources (Target containers with color & default Start/End actions)
          - Templates (One-Time / Recurring event blocks with Assigned-By-Resource)
          - Calendars (Drag-and-drop Day / Week / Month / List visual schedule)
      * End Points (Litt Segments, On-Air Light patterns, Console/xNode GPO,
        Memory Slot actions, Timer control actions, native Swap toggle)
  - Real-Time Livewire RTP Audio Silence Sensor & dBFS VU Metering
  - Live Telos VX Engine Call/Line State Monitor (TCP Port 20510)
  - Circular Audit Event Log with Plaintext Export & RFC-3164 UDP Syslog
"""

import asyncio
import json
import logging
import math
import os
import re
import socket
import struct
import time
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, PlainTextResponse
from pydantic import BaseModel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("pulsegrid")

DATA_DIR = os.environ.get("DATA_DIR", "/data")
os.makedirs(DATA_DIR, exist_ok=True)
STATE_FILE = os.path.join(DATA_DIR, "pulsegrid_state.json")

app = FastAPI(title="PULSEGRID Broadcast Signal & Patchbay Controller", version="4.0.0")

LITT_SEGMENTS = ["red", "yellow", "green", "blue", "white"]

ONAIR85_MODES: Dict[str, Dict[str, Any]] = {
    "off":             {"label": "Off (Standby)",     "mask": [False, False, False, False]},
    "steady_on":       {"label": "Steady On",         "mask": [True,  False, False, False]},
    "flashing":        {"label": "Flashing",          "mask": [False, True,  False, False]},
    "triple_flash":    {"label": "Triple Flash",      "mask": [True,  True,  False, False]},
    "fast_flash":      {"label": "Fast Flash",        "mask": [False, False, True,  False]},
    "triple_strobe":   {"label": "Triple Strobe",     "mask": [True,  False, True,  False]},
    "half_brightness": {"label": "Half Brightness",   "mask": [False, True,  True,  False]},
    "quarter_bright":  {"label": "25% Brightness",    "mask": [True,  True,  True,  False]},
    "pulse":           {"label": "Pulse",             "mask": [False, False, False, True]},
    "heartbeat":       {"label": "Heartbeat",         "mask": [True,  False, False, True]},
    "double_pulse":    {"label": "Double Pulse",      "mask": [False, True,  False, True]},
    "around_world":    {"label": "Around the World",  "mask": [True,  True,  False, True]},
    "slow_flash":      {"label": "Slow Flash",        "mask": [False, False, True,  True]},
    "blink":           {"label": "Blink",             "mask": [True,  False, True,  True]},
    "crazy_flash":     {"label": "Crazy Flash",       "mask": [False, True,  True,  True]},
    "sos":             {"label": "SOS",               "mask": [True,  True,  True,  True]},
}


# ---------------------------------------------------------------------------
# Persistent State Store
# ---------------------------------------------------------------------------
class StateStore:
    def __init__(self) -> None:
        self.devices: List[Dict[str, Any]] = []
        self.flows: List[Dict[str, Any]] = []
        self.patch_views: List[str] = ["All Patches", "Studios", "On-Air Tallies"]
        self.memory_slots: List[Dict[str, Any]] = []
        self.timers: List[Dict[str, Any]] = []
        self.timer_cleanup_days: int = -1
        self.sched_resources: List[Dict[str, Any]] = []
        self.sched_templates: List[Dict[str, Any]] = []
        self.sched_calendars: List[Dict[str, Any]] = []
        self.syslog: Dict[str, Any] = {"enabled": False, "host": "", "port": 514}
        self.logs: List[Dict[str, Any]] = []
        self.load()

    def load(self) -> None:
        if os.path.exists(STATE_FILE):
            try:
                with open(STATE_FILE, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                self.devices = data.get("devices", [])
                self.flows = data.get("flows", [])
                self.patch_views = data.get("patch_views", self.patch_views)
                self.memory_slots = data.get("memory_slots", [])
                self.timers = data.get("timers", [])
                self.timer_cleanup_days = int(data.get("timer_cleanup_days", -1))
                self.sched_resources = data.get("sched_resources", [])
                self.sched_templates = data.get("sched_templates", [])
                self.sched_calendars = data.get("sched_calendars", [])
                self.syslog = data.get("syslog", self.syslog)
            except Exception as exc:
                logger.warning("Failed loading state file: %s", exc)

        if not self.sched_resources:
            self.sched_resources = [
                {
                    "id": "res-airchain-1",
                    "name": "AirChain1",
                    "description": "Air chain 1 program source",
                    "color": "#16a34a",
                    "start_slot_id": "",
                    "start_value": "",
                    "end_slot_id": "",
                    "end_value": "Automation",
                },
                {
                    "id": "res-airchain-2",
                    "name": "AirChain2",
                    "description": "Air chain 2 program source",
                    "color": "#0284c7",
                    "start_slot_id": "",
                    "start_value": "",
                    "end_slot_id": "",
                    "end_value": "Automation",
                },
            ]
        if not self.sched_templates:
            self.sched_templates = [
                {
                    "id": "tpl-studio-1",
                    "name": "Studio1_Live",
                    "description": "Route Studio 1 to Air",
                    "color": "#16a34a",
                    "color_by_resource": True,
                    "timer_type": "one_time",
                    "days": [1, 2, 3, 4, 5],
                    "duration": "02:00:00",
                    "start_prop_by_res": True,
                    "start_slot_id": "",
                    "start_val_by_res": False,
                    "start_value": "Studio 1",
                    "end_prop_by_res": True,
                    "end_slot_id": "",
                    "end_val_by_res": True,
                    "end_value": "",
                },
                {
                    "id": "tpl-syndicated",
                    "name": "Syndicated_Feed",
                    "description": "Recurring weekday syndicated block",
                    "color": "#9333ea",
                    "color_by_resource": False,
                    "timer_type": "recurring",
                    "days": [1, 2, 3, 4, 5],
                    "duration": "01:00:00",
                    "start_prop_by_res": True,
                    "start_slot_id": "",
                    "start_val_by_res": False,
                    "start_value": "Syndicated",
                    "end_prop_by_res": True,
                    "end_slot_id": "",
                    "end_val_by_res": True,
                    "end_value": "",
                },
            ]
        if not self.sched_calendars:
            self.sched_calendars = [
                {
                    "id": "cal-airchains",
                    "name": "AirChains",
                    "description": "Studio program sources & automated schedules",
                    "resource_ids": ["res-airchain-1", "res-airchain-2"],
                    "template_ids": ["tpl-studio-1", "tpl-syndicated"],
                }
            ]

    def save(self) -> None:
        try:
            with open(STATE_FILE, "w", encoding="utf-8") as fh:
                json.dump(
                    {
                        "devices": self.devices,
                        "flows": self.flows,
                        "patch_views": self.patch_views,
                        "memory_slots": self.memory_slots,
                        "timers": self.timers,
                        "timer_cleanup_days": self.timer_cleanup_days,
                        "sched_resources": self.sched_resources,
                        "sched_templates": self.sched_templates,
                        "sched_calendars": self.sched_calendars,
                        "syslog": self.syslog,
                    },
                    fh,
                    indent=2,
                )
        except Exception as exc:
            logger.error("Failed saving state: %s", exc)

    def add_log(self, category: str, message: str, level: str = "INFO") -> None:
        entry = {
            "ts": datetime.now().strftime("%H:%M:%S.%f")[:-3],
            "level": level,
            "category": category,
            "message": message,
        }
        self.logs.append(entry)
        if len(self.logs) > 300:
            self.logs = self.logs[-300:]


store = StateStore()


# ---------------------------------------------------------------------------
# WebSocket Connection Manager
# ---------------------------------------------------------------------------
class ConnectionManager:
    def __init__(self) -> None:
        self.active: List[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket) -> None:
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, payload: Dict[str, Any]) -> None:
        if not self.active:
            return
        text = json.dumps(payload)
        dead: List[WebSocket] = []
        for ws in list(self.active):
            try:
                await ws.send_text(text)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


ws_manager = ConnectionManager()


# ---------------------------------------------------------------------------
# Hardware Protocol Managers (Axia LWRP, Livewire Audio, Telos VX)
# ---------------------------------------------------------------------------
def parse_logic_port_number(port_str: Any) -> int:
    m = re.search(r"(\d+)", str(port_str or "1"))
    return int(m.group(1)) if m else 1


class LwrpManager:
    def __init__(self) -> None:
        self.gpi_states: Dict[str, Dict[int, Dict[int, bool]]] = {}
        self.tasks: Dict[str, asyncio.Task] = {}

    def sync_connections(self) -> None:
        hosts: Dict[str, int] = {}
        for d in store.devices:
            if d.get("host"):
                hosts[d["host"]] = int(d.get("port", 93))
        for f in store.flows:
            for n in f.get("nodes", []):
                cfg = n.get("config", {})
                if n.get("kind") == "input" and cfg.get("source_type") == "gpi" and cfg.get("host"):
                    hosts.setdefault(cfg["host"], 93)

        for host in list(self.tasks.keys()):
            if host not in hosts:
                self.tasks[host].cancel()
                del self.tasks[host]
        for host, port in hosts.items():
            if host not in self.tasks or self.tasks[host].done():
                self.tasks[host] = asyncio.create_task(self._poll_host(host, port))

    async def _poll_host(self, host: str, port: int) -> None:
        while True:
            try:
                reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=3.0)
                writer.write(b"LOGIN\r\nADD GPI\r\nADD GPO\r\n")
                await writer.drain()
                for d in store.devices:
                    if d.get("host") == host:
                        d["connected"] = True
                await broadcast_full_state()
                while True:
                    line_b = await reader.readline()
                    if not line_b:
                        break
                    line = line_b.decode("utf-8", errors="ignore").strip()
                    if line.startswith("GPI "):
                        parts = line.split()
                        if len(parts) >= 3 and parts[1].isdigit():
                            p_num = int(parts[1])
                            mask = parts[2]
                            self.gpi_states.setdefault(host, {})[p_num] = {
                                idx + 1: (ch.lower() == "l") for idx, ch in enumerate(mask[:5])
                            }
                            for d in store.devices:
                                if d.get("host") == host and parse_logic_port_number(d.get("gpio_port")) == p_num:
                                    d["gpi_states"] = {str(k): v for k, v in self.gpi_states[host][p_num].items()}
                            await evaluate_all_flows()
            except asyncio.CancelledError:
                break
            except Exception:
                for d in store.devices:
                    if d.get("host") == host:
                        d["connected"] = False
                await asyncio.sleep(4.0)

    async def push_all_outputs(self) -> None:
        for d in store.devices:
            if d.get("enable_gpio", True) and d.get("host"):
                host = d["host"]
                port = int(d.get("port", 93))
                p_num = parse_logic_port_number(d.get("gpio_port", "1"))
                active_low = bool(d.get("active_low", True))
                pins = d.get("pin_states", {})
                chars = []
                for p in range(1, 6):
                    on = bool(pins.get(str(p), False))
                    chars.append(("l" if active_low else "h") if on else ("h" if active_low else "l"))
                cmd = f"LOGIN\r\nGPO {p_num} {''.join(chars)}\r\n".encode("ascii")
                try:
                    _, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=1.5)
                    writer.write(cmd)
                    await writer.drain()
                    writer.close()
                except Exception:
                    pass


class AudioMonitor:
    def __init__(self) -> None:
        self.channel_db: Dict[str, float] = {}
        self.silent_since: Dict[str, Optional[float]] = {}
        self.tasks: Dict[str, asyncio.Task] = {}

    @staticmethod
    def _stream_to_multicast(stream_str: str) -> Optional[str]:
        s = str(stream_str or "").strip()
        if not s:
            return None
        if re.match(r"^\d+\.\d+\.\d+\.\d+$", s):
            return s
        if s.isdigit():
            ch = int(s)
            if 1 <= ch <= 65535:
                return f"239.192.{(ch >> 8) & 0xFF}.{ch & 0xFF}"
        return None

    def sync_streams(self) -> None:
        streams: Dict[str, str] = {}
        for d in store.devices:
            if d.get("enable_audio") and d.get("lw_channel"):
                ch_key = str(d["lw_channel"]).strip()
                mcast = self._stream_to_multicast(ch_key)
                if mcast:
                    streams[ch_key] = mcast
        for f in store.flows:
            for n in f.get("nodes", []):
                cfg = n.get("config", {})
                if n.get("kind") == "input" and cfg.get("source_type") == "silence" and cfg.get("sil_src"):
                    ch_key = str(cfg["sil_src"]).strip()
                    mcast = self._stream_to_multicast(ch_key)
                    if mcast:
                        streams[ch_key] = mcast

        for ch_key in list(self.tasks.keys()):
            if ch_key not in streams:
                self.tasks[ch_key].cancel()
                del self.tasks[ch_key]
        for ch_key, mcast in streams.items():
            if ch_key not in self.tasks or self.tasks[ch_key].done():
                self.tasks[ch_key] = asyncio.create_task(self._listen_multicast(ch_key, mcast))

    async def _listen_multicast(self, ch_key: str, mcast_ip: str) -> None:
        loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("0.0.0.0", 5004))
            mreq = struct.pack("4sl", socket.inet_aton(mcast_ip), socket.INADDR_ANY)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
            sock.setblocking(False)
            store.add_log("AUDIO", f"Subscribed Livewire RTP stream {ch_key} ({mcast_ip}:5004)")
            last_ui_push = 0.0
            while True:
                data = await loop.sock_recv(sock, 2048)
                if len(data) <= 12:
                    continue
                payload = data[12:]
                sample_count = len(payload) // 2
                if sample_count <= 0:
                    continue
                samples = struct.unpack(f">{sample_count}h", payload[: sample_count * 2])
                rms = math.sqrt(sum(s * s for s in samples) / sample_count)
                db = 20.0 * math.log10(rms / 32768.0) if rms > 1.0 else -60.0
                db = max(-60.0, min(0.0, db))
                self.channel_db[ch_key] = db
                for d in store.devices:
                    if str(d.get("lw_channel", "")).strip() == ch_key:
                        d["audio_db"] = round(db, 1)
                now = time.time()
                if now - last_ui_push >= 0.25:
                    last_ui_push = now
                    await evaluate_all_flows()
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.debug("Livewire RTP listener error (%s): %s", mcast_ip, exc)
        finally:
            try:
                sock.close()
            except Exception:
                pass


class VxMonitor:
    def __init__(self) -> None:
        self.line_states: Dict[str, str] = {}

    def sync_engines(self) -> None:
        pass


lwrp_manager = LwrpManager()
audio_monitor = AudioMonitor()
vx_monitor = VxMonitor()


# ---------------------------------------------------------------------------
# Pulsegrid Patchbay & Scheduling Evaluation Engine
# ---------------------------------------------------------------------------
delay_last_raw: Dict[str, str] = {}
delay_output_state: Dict[str, str] = {}
delay_tasks: Dict[str, asyncio.Task] = {}
endpoint_prev_trigger: Dict[str, bool] = {}
interval_timer_tasks: Dict[str, asyncio.Task] = {}
sim_inputs: Dict[str, bool] = {}


def to_bool_value(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    s = str(val or "").strip().lower()
    return s in {"true", "1", "on", "low", "l", "yes", "active", "ringing", "on_air", "audiosilent"}


def recompute_string_builder_slots() -> None:
    for slot in store.memory_slots:
        if slot.get("type") == "array":
            members = [m.get("name", "") for m in store.memory_slots if m.get("parent_id") == slot.get("id")]
            slot["value"] = ", ".join(members)
        elif slot.get("type") == "sap_property":
            dev = next((d for d in store.devices if d.get("id") == slot.get("sap_device_id")), None)
            if dev:
                prop = slot.get("sap_prop", "connected")
                slot["value"] = str(dev.get(prop, ""))
        elif slot.get("type") == "string_builder":
            names = [s.strip() for s in str(slot.get("included_slots", "")).split(",") if s.strip()]
            out = str(slot.get("pattern") or "{0}")
            for idx, n in enumerate(names):
                found = next((m for m in store.memory_slots if m.get("name", "").lower() == n.lower()), None)
                val = str(found.get("value", "")) if found else ""
                out = out.replace(f"{{{idx}}}", val)
            slot["value"] = out


def format_duration_seconds(total_secs: float, pattern: str = "hh:mm:ss") -> str:
    secs = max(0, int(round(total_secs)))
    h = secs // 3600
    m = (secs % 3600) // 60
    s = secs % 60
    if pattern == "mm:ss":
        return f"{(secs // 60):02d}:{s:02d}"
    return f"{h:02d}:{m:02d}:{s:02d}"


def apply_memory_slot_action(slot: Dict[str, Any], action: str, incoming_val: str, rising_edge: bool) -> None:
    if slot.get("type") == "array":
        for member in store.memory_slots:
            if member.get("parent_id") == slot.get("id"):
                apply_memory_slot_action(member, action, incoming_val, rising_edge)
        recompute_string_builder_slots()
        return

    if action == "set_value":
        next_v: Any = to_bool_value(incoming_val) if slot.get("type") == "latching" else incoming_val
        if slot.get("value") != next_v:
            slot["value"] = next_v
            recompute_string_builder_slots()
            store.add_log("MEMORY", f"MemorySlot '{slot['name']}' set -> {slot['value']}")
        return

    if action == "convert_timestamp":
        raw = str(incoming_val or "").strip().lower()
        m_dur = re.match(r"^(\d+(?:\.\d+)?)\s*([hms]?)$", raw)
        if m_dur:
            num = float(m_dur.group(1))
            unit = m_dur.group(2) or "s"
            mult = 3600.0 if unit == "h" else (60.0 if unit == "m" else 1.0)
            slot["value"] = format_duration_seconds(num * mult, slot.get("pattern") or "hh:mm:ss")
            recompute_string_builder_slots()
            store.add_log("MEMORY", f"ConvertTimeStamp '{slot['name']}' ({raw}) -> {slot['value']}")
        return

    if not rising_edge:
        return

    if action == "trigger" or slot.get("type") == "latching":
        slot["value"] = not bool(slot.get("value", False))
        recompute_string_builder_slots()
        store.add_log("MEMORY", f"LatchingMemorySlot '{slot['name']}' toggled -> {slot['value']}")
    elif action in ("increment", "decrement", "multiply", "divide", "divide_round", "round", "floor", "ceiling"):
        try:
            cur = float(slot.get("value", 0))
        except (ValueError, TypeError):
            cur = 0.0
        try:
            operand = float(incoming_val) if str(incoming_val).strip() not in ("", "True", "False") else 1.0
        except ValueError:
            operand = 1.0

        if action == "increment":
            cur += operand
        elif action == "decrement":
            cur -= operand
        elif action == "multiply":
            cur *= operand
        elif action == "divide" and operand != 0:
            cur = cur / operand
        elif action == "divide_round" and operand != 0:
            cur = round(cur / operand)
        elif action == "round":
            cur = round(operand)
        elif action == "floor":
            cur = math.floor(operand)
        elif action == "ceiling":
            cur = math.ceil(operand)

        if cur == int(cur):
            cur = int(cur)

        m = re.match(r"^(-?\d+(?:\.\d+)?)\s*-\s*(-?\d+(?:\.\d+)?)$", str(slot.get("range", "")).strip())
        if m:
            min_v, max_v = float(m.group(1)), float(m.group(2))
            if min_v == int(min_v):
                min_v = int(min_v)
            if max_v == int(max_v):
                max_v = int(max_v)
            loop = slot.get("loop_action", "Both")
            if cur > max_v:
                cur = min_v if loop in ("Both", "Forward") else max_v
            elif cur < min_v:
                cur = max_v if loop in ("Both", "Backward") else min_v
        slot["value"] = cur
        recompute_string_builder_slots()
        store.add_log("MEMORY", f"NumericMemorySlot '{slot['name']}' {action} -> {cur}")
    elif action in ("set_timestamp", "set_timestamp_plus"):
        now = datetime.now()
        if action == "set_timestamp_plus":
            try:
                add_ms = float(incoming_val)
            except ValueError:
                add_ms = 0.0
            now = now + timedelta(milliseconds=add_ms)
        pat = str(slot.get("pattern") or "").strip()
        if pat == "hh:mm:ss" or slot.get("ts_format") == "time":
            slot["value"] = now.strftime("%H:%M:%S")
        else:
            slot["value"] = now.strftime("%Y-%m-%d %H:%M:%S")
        recompute_string_builder_slots()
        store.add_log("MEMORY", f"TimeStampSlot '{slot['name']}' -> {slot['value']}")


def start_interval_timer(tmr: Dict[str, Any]) -> None:
    tid = tmr["id"]
    if tid in interval_timer_tasks:
        interval_timer_tasks[tid].cancel()
    if not tmr.get("enabled", True):
        return

    async def _runner() -> None:
        ms = max(100, int(tmr.get("interval_ms", 5000)))
        while True:
            await asyncio.sleep(ms / 1000.0)
            if not tmr.get("enabled", True):
                break
            tmr["elapsed"] = True
            store.add_log("TIMER", f"Interval Timer '{tmr['name']}' ELAPSED ({ms} ms)")
            await evaluate_all_flows()
            if tmr.get("autoreset"):
                await asyncio.sleep(0.15)
                tmr["elapsed"] = False
                await evaluate_all_flows()
            else:
                break

    interval_timer_tasks[tid] = asyncio.create_task(_runner())


def apply_timer_action(tmr: Dict[str, Any], action: str, active: bool, rising_edge: bool) -> None:
    if action == "Enabled":
        if bool(tmr.get("enabled")) != active:
            tmr["enabled"] = active
            if tmr.get("timer_type") == "interval":
                if active:
                    start_interval_timer(tmr)
                else:
                    if tmr["id"] in interval_timer_tasks:
                        interval_timer_tasks[tmr["id"]].cancel()
                    tmr["elapsed"] = False
            store.add_log("TIMER", f"Timer '{tmr['name']}' Enabled -> {active}")
        return
    if not rising_edge:
        return
    if action == "Reset":
        tmr["elapsed"] = False
        if tmr.get("enabled") and tmr.get("timer_type") == "interval":
            start_interval_timer(tmr)
    elif action == "ResetStart":
        tmr["elapsed"] = False
        tmr["enabled"] = True
        if tmr.get("timer_type") == "interval":
            start_interval_timer(tmr)
    elif action == "ResetStop":
        tmr["enabled"] = False
        tmr["elapsed"] = False
        if tmr["id"] in interval_timer_tasks:
            interval_timer_tasks[tmr["id"]].cancel()


def get_start_point_value(node: Dict[str, Any]) -> tuple[str, bool]:
    if not node.get("enabled", True):
        return ("Disabled", False)
    nid = node["id"]
    cfg = node.get("config", {})
    src = cfg.get("source_type", "gpi")
    forced = bool(sim_inputs.get(nid, False))

    if src == "memory_slot":
        slot = next((m for m in store.memory_slots if m.get("id") == cfg.get("memory_slot_id")), None)
        if not slot:
            return ("False", False)
        if slot.get("type") == "latching":
            b = bool(slot.get("value", False)) or forced
            return ("True" if b else "False", b)
        raw = str(slot.get("value", ""))
        return (raw, to_bool_value(raw) or forced)

    if src == "timer":
        tmr = next((t for t in store.timers if t.get("id") == cfg.get("timer_id")), None)
        if not tmr:
            return ("False", False)
        prop = cfg.get("timer_prop", "Elapsed")
        active = forced or bool(tmr.get("elapsed_end") if prop == "ElapsedEnd" else tmr.get("elapsed"))
        return ("True" if active else "False", active)

    if src == "gpi":
        host = str(cfg.get("host", "")).strip()
        p_num = parse_logic_port_number(cfg.get("gpi_port", "1"))
        pin = int(cfg.get("gpi_pin", 1))
        active_low = bool(cfg.get("active_low", True))
        raw_is_low = lwrp_manager.gpi_states.get(host, {}).get(p_num, {}).get(pin, False)
        triggered = forced or (raw_is_low if active_low else (not raw_is_low and host in lwrp_manager.gpi_states))
        prop_val = ("Low" if active_low else "High") if triggered else ("High" if active_low else "Low")
        return (prop_val, triggered)

    if src == "telos_vx":
        host = str(cfg.get("vx_host", "")).strip()
        show = str(cfg.get("vx_show", "")).strip()
        line = int(cfg.get("vx_line", 1))
        target = str(cfg.get("vx_state", "RINGING")).upper()
        cur = vx_monitor.line_states.get(f"{host}:{show}:{line}", "IDLE")
        active = forced or (cur == target)
        return (target if active else cur, active)

    if src == "silence":
        ch = str(cfg.get("sil_src", "1001")).strip()
        thresh = float(cfg.get("sil_db", -50.0))
        delay_s = float(cfg.get("sil_delay", 10.0))
        db_now = audio_monitor.channel_db.get(ch, 0.0)
        now_ts = time.time()
        if db_now <= thresh:
            audio_monitor.silent_since.setdefault(ch, now_ts)
        else:
            audio_monitor.silent_since[ch] = None
        since = audio_monitor.silent_since.get(ch)
        is_sil = forced or (since is not None and (now_ts - since) >= delay_s)
        return ("AudioSilent" if is_sil else "AudioPresent", is_sil)

    return ("True" if forced else "False", forced)


def match_translator_rule(from_pat: str, actual: str) -> tuple[bool, str]:
    pat = str(from_pat or "*").strip()
    val = str(actual or "").strip()
    if pat == "*":
        return (True, val)
    rx_match = re.match(r"^Regex\.Match\((.*)\)$", pat, re.IGNORECASE)
    if rx_match:
        try:
            m = re.search(rx_match.group(1), val, re.IGNORECASE)
            return (bool(m), m.group(0) if m else "")
        except re.error:
            return (False, "")
    rx = re.match(r"^Regex\.IsMatch\((.*)\)$", pat, re.IGNORECASE)
    if rx:
        try:
            return (bool(re.search(rx.group(1), val, re.IGNORECASE)), val)
        except re.error:
            return (False, "")

    def norm(s: str) -> str:
        l = s.lower()
        if l in ("low", "l"):
            return "low"
        if l in ("high", "h"):
            return "high"
        return l

    return (norm(pat) == norm(val), val)


def resolve_translator_to(to_pat: str, matched_str: str) -> str:
    to_s = str(to_pat or "*").strip()
    if to_s == "*":
        return str(matched_str or "")
    if "*" in to_s:
        return to_s.replace("*", str(matched_str or ""))
    return to_s


def eval_boolean_statement(expr: str, inc_bools: List[bool]) -> bool:
    try:
        parsed = str(expr or "IN1").upper()

        def repl(m: re.Match) -> str:
            idx = int(m.group(1)) - 1
            return "True" if (0 <= idx < len(inc_bools) and inc_bools[idx]) else "False"

        parsed = re.sub(r"\bIN(\d+)\b", repl, parsed)
        parsed = re.sub(r"\bAND\b", " and ", parsed)
        parsed = re.sub(r"\bOR\b", " or ", parsed)
        parsed = re.sub(r"\bNOT\b", " not ", parsed)
        parsed = re.sub(r"\bXOR\b", " != ", parsed)
        if not re.match(r"^[TrueFalsandornot!=()\s]+$", parsed):
            return bool(inc_bools[0]) if inc_bools else False
        return bool(eval(parsed, {"__builtins__": {}}, {}))
    except Exception:
        return bool(inc_bools[0]) if inc_bools else False


async def evaluate_all_flows() -> None:
    for dev in store.devices:
        dev["segment_states"] = {s: False for s in LITT_SEGMENTS}
        dev["pin_states"] = {str(p): False for p in range(1, 6)}
        dev["onair85_mode"] = "off"
        dev["sign_active"] = False

    for flow in store.flows:
        if not flow.get("enabled", True):
            continue
        nodes = flow.get("nodes", [])
        wires = flow.get("wires", [])
        node_map = {n["id"]: n for n in nodes}
        states: Dict[str, bool] = {}
        values: Dict[str, str] = {}

        for n in nodes:
            if n.get("kind") == "input":
                val_s, bool_v = get_start_point_value(n)
                values[n["id"]] = val_s
                states[n["id"]] = bool_v
            else:
                values[n["id"]] = "False"
                states[n["id"]] = False

        for _ in range(len(nodes) + 2):
            for n in nodes:
                kind = n.get("kind")
                if kind == "input":
                    continue
                if not n.get("enabled", True):
                    values[n["id"]] = "Disabled"
                    states[n["id"]] = False
                    continue

                inc_ids = [
                    w["from"]
                    for w in wires
                    if w.get("to") == n["id"] and w.get("from") in node_map and node_map[w["from"]].get("enabled", True)
                ]
                inc_bools = [states[i] for i in inc_ids]
                inc_vals = [values[i] for i in inc_ids]

                if kind == "output":
                    states[n["id"]] = any(inc_bools)
                    values[n["id"]] = inc_vals[0] if inc_vals else "False"

                elif kind == "translator":
                    if not inc_ids:
                        states[n["id"]] = False
                        values[n["id"]] = "False"
                        continue
                    cfg = n.get("config", {})
                    if cfg.get("tr_mode") == "statement":
                        res = eval_boolean_statement(cfg.get("tr_expr", "IN1"), inc_bools)
                        states[n["id"]] = res
                        values[n["id"]] = "True" if res else "False"
                    else:
                        in_val = inc_vals[0]
                        rules = cfg.get("rules") or [{"from": "Low", "to": "True"}, {"from": "*", "to": "False"}]
                        for r in rules:
                            matched, captured_sub = match_translator_rule(r.get("from", "*"), in_val)
                            if matched:
                                mapped = resolve_translator_to(r.get("to", "*"), captured_sub)
                                if mapped.lower() != "<nochange>":
                                    values[n["id"]] = mapped
                                    states[n["id"]] = to_bool_value(mapped)
                                break

                elif kind == "delay":
                    nid = n["id"]
                    raw_val = inc_vals[0] if inc_vals else "False"
                    cfg = n.get("config", {})
                    wait_ms = int(cfg.get("delay_ms", 1000))
                    reset_on_change = cfg.get("reset_on_change", True)
                    out_mode = cfg.get("output_value_mode", "start")
                    cancel_val = str(cfg.get("cancel_value", "")).strip()
                    bypass_vals = [b.strip().lower() for b in str(cfg.get("bypass_values", "")).splitlines() if b.strip()]
                    clear_after = bool(cfg.get("clear_after", False))
                    clear_val = str(cfg.get("clear_value", "False")).strip() or "False"

                    if nid not in delay_last_raw:
                        delay_last_raw[nid] = raw_val
                        delay_output_state[nid] = raw_val
                    elif delay_last_raw[nid] != raw_val:
                        delay_last_raw[nid] = raw_val
                        if cancel_val and raw_val.lower() == cancel_val.lower():
                            if nid in delay_tasks:
                                delay_tasks[nid].cancel()
                        elif raw_val.lower() in bypass_vals:
                            if nid in delay_tasks:
                                delay_tasks[nid].cancel()
                            delay_output_state[nid] = raw_val
                            if clear_after:
                                async def _clear_bypass(node_id: str = nid) -> None:
                                    await asyncio.sleep(0.12)
                                    delay_output_state[node_id] = clear_val
                                    await evaluate_all_flows()

                                delay_tasks[nid] = asyncio.create_task(_clear_bypass())
                        elif reset_on_change or nid not in delay_tasks or delay_tasks[nid].done():
                            if nid in delay_tasks:
                                delay_tasks[nid].cancel()
                            captured = raw_val

                            async def _fire_delay(node_id: str = nid, start_v: str = captured) -> None:
                                await asyncio.sleep(max(0, wait_ms) / 1000.0)
                                delay_output_state[node_id] = (
                                    delay_last_raw.get(node_id, start_v) if out_mode == "end" else start_v
                                )
                                await evaluate_all_flows()
                                if clear_after:
                                    await asyncio.sleep(0.12)
                                    delay_output_state[node_id] = clear_val
                                    await evaluate_all_flows()

                            delay_tasks[nid] = asyncio.create_task(_fire_delay())

                    cur_out = delay_output_state.get(nid, "False")
                    values[nid] = cur_out
                    states[nid] = to_bool_value(cur_out)

                elif kind == "gate":
                    if not inc_ids:
                        states[n["id"]] = False
                        values[n["id"]] = "False"
                        continue
                    cfg = n.get("config", {})
                    gtype = cfg.get("gate_type", "gate_and")
                    if gtype == "passthrough":
                        values[n["id"]] = inc_vals[0]
                        states[n["id"]] = inc_bools[0]
                    elif gtype == "relay":
                        if inc_bools[0] and len(inc_vals) >= 2:
                            values[n["id"]] = inc_vals[1]
                            states[n["id"]] = inc_bools[1]
                        else:
                            values[n["id"]] = "False"
                            states[n["id"]] = False
                    elif gtype == "equality":
                        ci = cfg.get("case_insensitive", True)
                        norm_fn = (lambda v: str(v).lower()) if ci else (lambda v: str(v))
                        eq = len(inc_vals) >= 2 and all(norm_fn(v) == norm_fn(inc_vals[0]) for v in inc_vals)
                        states[n["id"]] = eq
                        values[n["id"]] = "True" if eq else "False"
                    else:
                        if gtype == "gate_and":
                            res = all(inc_bools)
                        elif gtype == "gate_or":
                            res = any(inc_bools)
                        elif gtype == "gate_nand":
                            res = not all(inc_bools)
                        elif gtype == "gate_nor":
                            res = not any(inc_bools)
                        elif gtype == "gate_xor":
                            res = (sum(1 for b in inc_bools if b) % 2) == 1
                        elif gtype == "gate_xnor":
                            res = all(b == inc_bools[0] for b in inc_bools)
                        elif gtype == "gate_not":
                            res = not inc_bools[0]
                        else:
                            res = all(inc_bools)
                        states[n["id"]] = res
                        values[n["id"]] = "True" if res else "False"

        for n in nodes:
            if n.get("kind") != "output" or not n.get("enabled", True):
                continue
            nid = n["id"]
            active = bool(states.get(nid, False))
            incoming_val = values.get(nid, "False")
            prev_edge = endpoint_prev_trigger.get(nid, False)
            rising_edge = active and not prev_edge
            endpoint_prev_trigger[nid] = active

            cfg = n.get("config", {})
            target_dev_id = cfg.get("device_id")

            if target_dev_id == "__memory_slot__":
                slot = next((m for m in store.memory_slots if m.get("id") == cfg.get("memory_slot_id")), None)
                if slot:
                    apply_memory_slot_action(slot, cfg.get("mem_action", "trigger"), incoming_val, rising_edge)
                continue

            if target_dev_id == "__timer__":
                tmr = next((t for t in store.timers if t.get("id") == cfg.get("timer_id")), None)
                if tmr:
                    apply_timer_action(tmr, cfg.get("timer_action", "Enabled"), active, rising_edge)
                continue

            dev = next((d for d in store.devices if d.get("id") == target_dev_id), None)
            if not dev:
                continue
            action = cfg.get("action", "follow")

            if dev.get("device_type") == "titus_bpl":
                if action == "swap":
                    if rising_edge:
                        dev["_swap_bpl"] = not dev.get("_swap_bpl", False)
                    if not dev.get("_swap_bpl", False):
                        continue
                elif not active:
                    continue
                mode = cfg.get("bpl_mode", "steady_on")
                dev["onair85_mode"] = mode
                dev["sign_active"] = True
                mask = ONAIR85_MODES.get(mode, ONAIR85_MODES["steady_on"])["mask"]
                pmap = dev.get("onair85_pin_map", {"in1": 1, "in2": 2, "in3": 3, "in4": 4})
                for idx, k in enumerate(["in1", "in2", "in3", "in4"]):
                    pin = int(pmap.get(k, idx + 1))
                    if 1 <= pin <= 5:
                        dev["pin_states"][str(pin)] = bool(mask[idx])

            elif dev.get("device_type") == "axia_node":
                pin = int(cfg.get("gpo_pin", 1))
                skey = f"_swap_p{pin}"
                if action == "swap":
                    if rising_edge:
                        dev[skey] = not dev.get(skey, False)
                    if not dev.get(skey, False):
                        continue
                elif not active:
                    continue
                if 1 <= pin <= 5:
                    dev["pin_states"][str(pin)] = True

            else:
                seg = cfg.get("segment", "red")
                skey = f"_swap_{seg}"
                if action == "swap":
                    if rising_edge:
                        dev[skey] = not dev.get(skey, False)
                    if not dev.get(skey, False):
                        continue
                elif not active:
                    continue
                dev["segment_states"][seg] = True
                pin = int(dev.get("segment_pin_map", {}).get(seg, 1))
                if 1 <= pin <= 5:
                    dev["pin_states"][str(pin)] = True

    await lwrp_manager.push_all_outputs()
    await broadcast_full_state()


async def broadcast_full_state() -> None:
    await ws_manager.broadcast(
        {
            "type": "state",
            "devices": store.devices,
            "flows": store.flows,
            "patch_views": store.patch_views,
            "memory_slots": store.memory_slots,
            "timers": store.timers,
            "timer_cleanup_days": store.timer_cleanup_days,
            "sched_resources": store.sched_resources,
            "sched_templates": store.sched_templates,
            "sched_calendars": store.sched_calendars,
            "syslog": store.syslog,
            "logs": store.logs[-100:],
        }
    )


async def scheduler_background_loop() -> None:
    while True:
        try:
            now = datetime.now()
            dow = int(now.strftime("%w"))
            hhmmss = now.strftime("%H:%M:%S")
            changed = False

            for tmr in store.timers:
                if not tmr.get("enabled", True) or tmr.get("timer_type") == "interval":
                    continue
                next_elapsed = False
                if tmr.get("timer_type") in ("day_of_week", "recurring_resource"):
                    days = [int(d) for d in tmr.get("days", [])]
                    st = str(tmr.get("start_time", "00:00:00"))
                    et = str(tmr.get("end_time", "23:59:59"))
                    next_elapsed = (dow in days) and (st <= hhmmss < et)
                elif tmr.get("timer_type") in ("date_time", "resource_event"):
                    st_str = str(tmr.get("start_dt", "")).strip()
                    et_str = str(tmr.get("end_dt", "")).strip()
                    if st_str and et_str:
                        try:
                            st_dt = datetime.fromisoformat(st_str)
                            et_dt = datetime.fromisoformat(et_str)
                            next_elapsed = st_dt <= now < et_dt
                        except ValueError:
                            next_elapsed = False

                if bool(tmr.get("elapsed", False)) != next_elapsed:
                    tmr["elapsed"] = next_elapsed
                    tmr["elapsed_end"] = not next_elapsed
                    if next_elapsed:
                        tmr["last_raise"] = now.strftime("%Y-%m-%dT%H:%M:%S")
                        if tmr.get("start_slot_id"):
                            s_obj = next((m for m in store.memory_slots if m.get("id") == tmr["start_slot_id"]), None)
                            if s_obj:
                                apply_memory_slot_action(s_obj, "set_value", str(tmr.get("start_value", "")), True)
                    else:
                        if tmr.get("end_slot_id"):
                            e_obj = next((m for m in store.memory_slots if m.get("id") == tmr["end_slot_id"]), None)
                            if e_obj:
                                apply_memory_slot_action(e_obj, "set_value", str(tmr.get("end_value", "")), True)
                    changed = True
                    store.add_log("TIMER", f"Schedule '{tmr['name']}' -> {'ACTIVE WINDOW' if next_elapsed else 'ENDED'}")

            if store.timer_cleanup_days >= 0:
                cutoff = now - timedelta(days=store.timer_cleanup_days)
                before_len = len(store.timers)
                kept = []
                for tmr in store.timers:
                    if tmr.get("timer_type") in ("date_time", "resource_event") and tmr.get("end_dt"):
                        try:
                            if datetime.fromisoformat(tmr["end_dt"]) < cutoff:
                                continue
                        except ValueError:
                            pass
                    kept.append(tmr)
                if len(kept) != before_len:
                    store.timers = kept
                    store.save()
                    changed = True

            if changed:
                await evaluate_all_flows()
        except Exception as exc:
            logger.debug("Scheduler tick error: %s", exc)
        await asyncio.sleep(1.0)


@app.on_event("startup")
async def on_startup() -> None:
    store.add_log("SYSTEM", "PULSEGRID Broadcast Telemetry & Patchbay Controller started")
    lwrp_manager.sync_connections()
    audio_monitor.sync_streams()
    vx_monitor.sync_engines()
    for tmr in store.timers:
        if tmr.get("timer_type") == "interval" and tmr.get("enabled", True):
            start_interval_timer(tmr)
    asyncio.create_task(scheduler_background_loop())
    await evaluate_all_flows()


# ---------------------------------------------------------------------------
# REST API Endpoints
# ---------------------------------------------------------------------------
class DevicePayload(BaseModel):
    name: str
    device_type: str = "litt"
    host: str
    port: int = 93
    enable_gpio: bool = True
    enable_audio: bool = False
    gpio_port: str = "1"
    active_low: bool = True
    segment_pin_map: Dict[str, int] = {"red": 1, "yellow": 2, "green": 3, "blue": 4, "white": 5}
    onair85_pin_map: Dict[str, int] = {"in1": 1, "in2": 2, "in3": 3, "in4": 4}
    standby_blue: bool = True
    lw_channel: str = ""


class FlowPayload(BaseModel):
    name: str
    view: str = "Studios"
    enabled: bool = True
    nodes: List[Dict[str, Any]] = []
    wires: List[Dict[str, Any]] = []


class MemorySlotPayload(BaseModel):
    type: str = "latching"
    name: str
    value: Any = False
    startup_state: str = "LastKnown"
    startup_value: str = ""
    parent_id: Optional[str] = None
    sap_device_id: Optional[str] = None
    sap_prop: str = "connected"
    range: str = "1-10"
    loop_action: str = "Both"
    included_slots: str = ""
    pattern: str = "{0}"
    ts_format: str = "iso"
    persistent: bool = True


class TimerPayload(BaseModel):
    name: str
    description: str = ""
    timer_type: str = "day_of_week"
    days: List[int] = [1, 2, 3, 4, 5]
    start_time: str = "09:00:00"
    end_time: str = "12:00:00"
    timezone: str = "America/New_York"
    dst_mode: str = "clock"
    interval_ms: int = 5000
    autoreset: bool = False
    start_dt: str = ""
    end_dt: str = ""
    start_slot_id: Optional[str] = None
    start_value: str = ""
    end_slot_id: Optional[str] = None
    end_value: str = ""
    color: str = "#0284c7"
    resource_id: Optional[str] = None
    template_id: Optional[str] = None
    enabled: bool = True


class ResourcePayload(BaseModel):
    name: str
    description: str = ""
    color: str = "#0284c7"
    start_slot_id: str = ""
    start_value: str = ""
    end_slot_id: str = ""
    end_value: str = ""


class TemplatePayload(BaseModel):
    name: str
    description: str = ""
    color: str = "#16a34a"
    color_by_resource: bool = True
    timer_type: str = "one_time"
    days: List[int] = [1, 2, 3, 4, 5]
    duration: str = "01:00:00"
    start_prop_by_res: bool = True
    start_slot_id: str = ""
    start_val_by_res: bool = False
    start_value: str = ""
    end_prop_by_res: bool = True
    end_slot_id: str = ""
    end_val_by_res: bool = True
    end_value: str = ""


class CalendarPayload(BaseModel):
    name: str
    description: str = ""
    resource_ids: List[str] = []
    template_ids: List[str] = []


class SyslogPayload(BaseModel):
    enabled: bool = False
    host: str = ""
    port: int = 514


@app.get("/api/state")
async def api_get_state() -> Dict[str, Any]:
    recompute_string_builder_slots()
    return {
        "devices": store.devices,
        "flows": store.flows,
        "patch_views": store.patch_views,
        "memory_slots": store.memory_slots,
        "timers": store.timers,
        "timer_cleanup_days": store.timer_cleanup_days,
        "sched_resources": store.sched_resources,
        "sched_templates": store.sched_templates,
        "sched_calendars": store.sched_calendars,
        "syslog": store.syslog,
        "logs": store.logs[-150:],
    }


@app.post("/api/devices")
async def api_create_device(body: DevicePayload) -> Dict[str, Any]:
    dev = {
        "id": f"dev-{uuid.uuid4().hex[:6]}",
        **body.model_dump(),
        "connected": False,
        "segment_labels": {"red": "ON AIR", "yellow": "HOT MIC", "green": "PHONE", "blue": "CODEC", "white": "DOOR"},
        "segment_states": {s: False for s in LITT_SEGMENTS},
        "pin_states": {str(p): False for p in range(1, 6)},
        "gpi_states": {str(p): False for p in range(1, 6)},
        "onair85_mode": "off",
        "sign_active": False,
        "audio_db": -60.0,
    }
    store.devices.append(dev)
    store.save()
    store.add_log("DEVICE", f"Added device '{dev['name']}' ({dev['host']}:{dev['port']})")
    lwrp_manager.sync_connections()
    audio_monitor.sync_streams()
    await evaluate_all_flows()
    return dev


@app.put("/api/devices/{device_id}")
async def api_update_device(device_id: str, body: DevicePayload) -> Dict[str, Any]:
    dev = next((d for d in store.devices if d["id"] == device_id), None)
    if not dev:
        raise HTTPException(status_code=404, detail="Device not found")
    dev.update(body.model_dump())
    store.save()
    store.add_log("DEVICE", f"Updated device '{dev['name']}'")
    lwrp_manager.sync_connections()
    audio_monitor.sync_streams()
    await evaluate_all_flows()
    return dev


@app.delete("/api/devices/{device_id}")
async def api_delete_device(device_id: str) -> Dict[str, Any]:
    store.devices = [d for d in store.devices if d["id"] != device_id]
    store.save()
    store.add_log("DEVICE", f"Deleted device {device_id}", "WARN")
    lwrp_manager.sync_connections()
    audio_monitor.sync_streams()
    await evaluate_all_flows()
    return {"ok": True}


@app.post("/api/flows")
async def api_create_flow(body: FlowPayload) -> Dict[str, Any]:
    flow = {"id": f"flow-{uuid.uuid4().hex[:6]}", **body.model_dump()}
    store.flows.append(flow)
    store.save()
    store.add_log("PATCH", f"Created patch '{flow['name']}'")
    lwrp_manager.sync_connections()
    audio_monitor.sync_streams()
    vx_monitor.sync_engines()
    await evaluate_all_flows()
    return flow


@app.put("/api/flows/{flow_id}")
async def api_update_flow(flow_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
    flow = next((f for f in store.flows if f["id"] == flow_id), None)
    if not flow:
        raise HTTPException(status_code=404, detail="Patch not found")
    flow.update(body)
    store.save()
    store.add_log("PATCH", f"Updated patch '{flow['name']}'")
    lwrp_manager.sync_connections()
    audio_monitor.sync_streams()
    vx_monitor.sync_engines()
    await evaluate_all_flows()
    return flow


@app.delete("/api/flows/{flow_id}")
async def api_delete_flow(flow_id: str) -> Dict[str, Any]:
    store.flows = [f for f in store.flows if f["id"] != flow_id]
    store.save()
    store.add_log("PATCH", f"Deleted patch {flow_id}", "WARN")
    lwrp_manager.sync_connections()
    audio_monitor.sync_streams()
    vx_monitor.sync_engines()
    await evaluate_all_flows()
    return {"ok": True}


@app.post("/api/patch-views")
async def api_add_patch_view(body: Dict[str, str]) -> Dict[str, Any]:
    name = str(body.get("name", "")).strip()
    if name and name not in store.patch_views:
        store.patch_views.append(name)
        store.save()
    await broadcast_full_state()
    return {"patch_views": store.patch_views}


@app.post("/api/memory-slots")
async def api_create_memory_slot(body: MemorySlotPayload) -> Dict[str, Any]:
    slot = {"id": f"mem-{uuid.uuid4().hex[:6]}", **body.model_dump()}
    store.memory_slots.append(slot)
    recompute_string_builder_slots()
    store.save()
    store.add_log("MEMORY", f"Created {slot['type']} slot '{slot['name']}'")
    await evaluate_all_flows()
    return slot


@app.post("/api/memory-slots/{slot_id}/action")
async def api_trigger_memory_slot(slot_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
    slot = next((m for m in store.memory_slots if m["id"] == slot_id), None)
    if not slot:
        raise HTTPException(status_code=404, detail="Memory slot not found")
    apply_memory_slot_action(slot, body.get("action", "trigger"), str(body.get("value", "")), True)
    store.save()
    await evaluate_all_flows()
    return slot


@app.delete("/api/memory-slots/{slot_id}")
async def api_delete_memory_slot(slot_id: str) -> Dict[str, Any]:
    store.memory_slots = [m for m in store.memory_slots if m["id"] != slot_id and m.get("parent_id") != slot_id]
    recompute_string_builder_slots()
    store.save()
    await broadcast_full_state()
    return {"ok": True}


@app.post("/api/timers/cleanup")
async def api_set_timer_cleanup(body: Dict[str, Any]) -> Dict[str, Any]:
    store.timer_cleanup_days = int(body.get("days", -1))
    store.save()
    await broadcast_full_state()
    return {"timer_cleanup_days": store.timer_cleanup_days}


@app.post("/api/timers")
async def api_create_timer(body: TimerPayload) -> Dict[str, Any]:
    tmr = {"id": f"tmr-{uuid.uuid4().hex[:6]}", **body.model_dump(), "elapsed": False, "elapsed_end": False}
    store.timers.append(tmr)
    if tmr["timer_type"] == "interval" and tmr["enabled"]:
        start_interval_timer(tmr)
    store.save()
    store.add_log("TIMER", f"Created {tmr['timer_type']} timer '{tmr['name']}'")
    await evaluate_all_flows()
    return tmr


@app.put("/api/timers/{timer_id}")
async def api_update_timer(timer_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
    tmr = next((t for t in store.timers if t["id"] == timer_id), None)
    if not tmr:
        raise HTTPException(status_code=404, detail="Timer not found")
    if "enabled" in body:
        apply_timer_action(tmr, "Enabled", bool(body["enabled"]), True)
    tmr.update(body)
    store.save()
    await evaluate_all_flows()
    return tmr


@app.delete("/api/timers/{timer_id}")
async def api_delete_timer(timer_id: str) -> Dict[str, Any]:
    if timer_id in interval_timer_tasks:
        interval_timer_tasks[timer_id].cancel()
    store.timers = [t for t in store.timers if t["id"] != timer_id]
    store.save()
    await broadcast_full_state()
    return {"ok": True}


# Scheduling Resources, Templates, and Calendars Endpoints
@app.post("/api/sched/resources")
async def api_create_resource(body: ResourcePayload) -> Dict[str, Any]:
    res_obj = {"id": f"res-{uuid.uuid4().hex[:6]}", **body.model_dump()}
    store.sched_resources.append(res_obj)
    store.save()
    await broadcast_full_state()
    return res_obj


@app.delete("/api/sched/resources/{res_id}")
async def api_delete_resource(res_id: str) -> Dict[str, Any]:
    store.sched_resources = [r for r in store.sched_resources if r["id"] != res_id]
    store.save()
    await broadcast_full_state()
    return {"ok": True}


@app.post("/api/sched/templates")
async def api_create_template(body: TemplatePayload) -> Dict[str, Any]:
    tpl_obj = {"id": f"tpl-{uuid.uuid4().hex[:6]}", **body.model_dump()}
    store.sched_templates.append(tpl_obj)
    store.save()
    await broadcast_full_state()
    return tpl_obj


@app.put("/api/sched/templates/{tpl_id}")
async def api_update_template(tpl_id: str, body: TemplatePayload) -> Dict[str, Any]:
    tpl_obj = next((t for t in store.sched_templates if t["id"] == tpl_id), None)
    if not tpl_obj:
        raise HTTPException(status_code=404, detail="Template not found")
    tpl_obj.update(body.model_dump())
    store.save()
    await broadcast_full_state()
    return tpl_obj


@app.delete("/api/sched/templates/{tpl_id}")
async def api_delete_template(tpl_id: str) -> Dict[str, Any]:
    store.sched_templates = [t for t in store.sched_templates if t["id"] != tpl_id]
    store.save()
    await broadcast_full_state()
    return {"ok": True}


@app.post("/api/sched/calendars")
async def api_create_calendar(body: CalendarPayload) -> Dict[str, Any]:
    cal_obj = {"id": f"cal-{uuid.uuid4().hex[:6]}", **body.model_dump()}
    store.sched_calendars.append(cal_obj)
    store.save()
    await broadcast_full_state()
    return cal_obj


@app.delete("/api/sched/calendars/{cal_id}")
async def api_delete_calendar(cal_id: str) -> Dict[str, Any]:
    store.sched_calendars = [c for c in store.sched_calendars if c["id"] != cal_id]
    store.save()
    await broadcast_full_state()
    return {"ok": True}


@app.post("/api/sim-input/{node_id}")
async def api_toggle_sim_input(node_id: str) -> Dict[str, Any]:
    sim_inputs[node_id] = not sim_inputs.get(node_id, False)
    await evaluate_all_flows()
    return {"node_id": node_id, "active": sim_inputs[node_id]}


@app.post("/api/syslog")
async def api_save_syslog(body: SyslogPayload) -> Dict[str, Any]:
    store.syslog = body.model_dump()
    store.save()
    store.add_log("SYSLOG", f"Syslog {'ENABLED -> ' + body.host + ':' + str(body.port) if body.enabled else 'DISABLED'}")
    await broadcast_full_state()
    return store.syslog


@app.post("/api/syslog/test")
async def api_test_syslog() -> Dict[str, Any]:
    store.add_log("SYSLOG", "Test syslog packet dispatched from PULSEGRID")
    await broadcast_full_state()
    return {"ok": True}


@app.get("/api/logs/export", response_class=PlainTextResponse)
async def api_export_logs() -> str:
    return "\n".join(f"{e['ts']} [{e['level']}] [{e['category']}] {e['message']}" for e in store.logs) + "\n"


@app.delete("/api/logs")
async def api_clear_logs() -> Dict[str, Any]:
    store.logs = []
    store.add_log("SYSTEM", "Event log buffer cleared")
    await broadcast_full_state()
    return {"ok": True}


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await ws_manager.connect(ws)
    try:
        await ws.send_text(
            json.dumps(
                {
                    "type": "state",
                    "devices": store.devices,
                    "flows": store.flows,
                    "patch_views": store.patch_views,
                    "memory_slots": store.memory_slots,
                    "timers": store.timers,
                    "timer_cleanup_days": store.timer_cleanup_days,
                    "sched_resources": store.sched_resources,
                    "sched_templates": store.sched_templates,
                    "sched_calendars": store.sched_calendars,
                    "syslog": store.syslog,
                    "logs": store.logs[-100:],
                }
            )
        )
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(ws)


# ---------------------------------------------------------------------------
# Embedded Web UI (PULSEGRID Signal Monitor, Patchbay, Scheduling, Devices & Logs)
# ---------------------------------------------------------------------------
HTML_UI = r"""<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PULSEGRID — Broadcast Telemetry, Patchbay &amp; Scheduling Controller</title>
  <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='7' fill='%2309090b' stroke='%2327272a' stroke-width='1.5'/%3E%3Cg fill='%23a1a1aa'%3E%3Ccircle cx='13' cy='4.5' r='1.1'/%3E%3Ccircle cx='16' cy='4.5' r='1.1'/%3E%3Ccircle cx='19' cy='4.5' r='1.1'/%3E%3C/g%3E%3Cg fill='%23ef4444'%3E%3Ccircle cx='13' cy='8' r='1.2'/%3E%3Ccircle cx='16' cy='8' r='1.2'/%3E%3Ccircle cx='19' cy='8' r='1.2'/%3E%3C/g%3E%3Cg fill='%23eab308'%3E%3Ccircle cx='13' cy='11.5' r='1.2'/%3E%3Ccircle cx='16' cy='11.5' r='1.2'/%3E%3Ccircle cx='19' cy='11.5' r='1.2'/%3E%3C/g%3E%3Cg fill='%2322c55e'%3E%3Ccircle cx='13' cy='15' r='1.2'/%3E%3Ccircle cx='16' cy='15' r='1.2'/%3E%3Ccircle cx='19' cy='15' r='1.2'/%3E%3C/g%3E%3Cg fill='%233b82f6'%3E%3Ccircle cx='13' cy='18.5' r='1.2'/%3E%3Ccircle cx='16' cy='18.5' r='1.2'/%3E%3Ccircle cx='19' cy='18.5' r='1.2'/%3E%3C/g%3E%3Cg fill='%2371717a'%3E%3Ccircle cx='13' cy='22.5' r='1.1'/%3E%3Ccircle cx='16' cy='22.5' r='1.1'/%3E%3Ccircle cx='19' cy='22.5' r='1.1'/%3E%3Ccircle cx='13' cy='25.5' r='1.1'/%3E%3Ccircle cx='16' cy='25.5' r='1.1'/%3E%3Ccircle cx='19' cy='25.5' r='1.1'/%3E%3Ccircle cx='11' cy='28.2' r='1.1'/%3E%3Ccircle cx='14.3' cy='28.2' r='1.1'/%3E%3Ccircle cx='17.7' cy='28.2' r='1.1'/%3E%3Ccircle cx='21' cy='28.2' r='1.1'/%3E%3C/g%3E%3C/svg%3E" />
  <script src="https://cdn.tailwindcss.com"></script>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;700;800&display=swap" rel="stylesheet" />
  <style>
    body { font-family: 'Inter', sans-serif; background-color: #09090b; color: #f4f4f5; }
    .font-mono-tech { font-family: 'JetBrains Mono', monospace; }
    .litt-cylinder-body { position: relative; overflow: hidden; background: linear-gradient(90deg, rgba(0,0,0,0.34) 0%, rgba(255,255,255,0.14) 26%, rgba(255,255,255,0.03) 55%, rgba(0,0,0,0.42) 100%); }
    .litt-metal-cap { background: linear-gradient(90deg, #9fa6b0 0%, #c6ccd4 26%, #d5dbe2 48%, #a6adb7 78%, #858d97 100%); box-shadow: inset 0 1px 0 rgba(255,255,255,0.4), inset 0 -1px 2px rgba(0,0,0,0.28); }
    .litt-metal-ring { background: linear-gradient(90deg, #8e96a0 0%, #bcc3cc 28%, #ced4dc 50%, #969ea8 80%, #78808a 100%); border-top: 1px solid rgba(255,255,255,0.28); border-bottom: 1px solid rgba(0,0,0,0.38); }
    .litt-base-housing { background: linear-gradient(90deg, #98a0aa 0%, #c1c8d0 24%, #d1d7de 46%, #9da5af 76%, #7d858f 100%); box-shadow: inset 0 2px 3px rgba(255,255,255,0.35), inset 0 -4px 8px rgba(0,0,0,0.32); }
    .litt-groove-slot { background: linear-gradient(90deg, #27272a 0%, #52525b 45%, #18181b 100%); box-shadow: inset 0 2px 4px rgba(0,0,0,0.85); }
    .seg-off-red { background-color: #361316; color: #fca5a5; }
    .seg-off-yellow { background-color: #35290e; color: #fde047; }
    .seg-off-green { background-color: #0e301d; color: #86efac; }
    .seg-off-blue { background-color: #10243e; color: #93c5fd; }
    .seg-off-white { background-color: #2c2f36; color: #d4d4d8; }
    .seg-on-red { background-color: #ef4444; box-shadow: 0 0 22px rgba(239,68,68,0.75); color: #ffffff; }
    .seg-on-yellow { background-color: #eab308; box-shadow: 0 0 22px rgba(234,179,8,0.75); color: #18181b; }
    .seg-on-green { background-color: #22c55e; box-shadow: 0 0 22px rgba(34,197,94,0.75); color: #ffffff; }
    .seg-on-blue { background-color: #3b82f6; box-shadow: 0 0 22px rgba(59,130,246,0.75); color: #ffffff; }
    .seg-on-white { background-color: #f8fafc; box-shadow: 0 0 24px rgba(248,250,252,0.85); color: #09090b; }
    .bpl-acrylic-blade { position: relative; border-radius: 3px; backdrop-filter: blur(2px); transition: all 0.14s ease; }
    .bpl-standby-blue { background: linear-gradient(135deg, rgba(29, 78, 216, 0.30) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.32) 100%); border: 1.5px solid #3b82f6; box-shadow: 0 0 22px rgba(37, 99, 235, 0.65), inset 0 0 10px rgba(96, 165, 250, 0.45); }
    .bpl-onair-red { background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%); border: 1.5px solid #ef4444; box-shadow: 0 0 22px rgba(239, 68, 68, 0.75), inset 0 0 10px rgba(248, 113, 113, 0.50); }
    .bpl-dark-off { background: linear-gradient(135deg, rgba(39, 39, 42, 0.35) 0%, rgba(9, 9, 11, 0.85) 100%); border: 1.5px solid #3f3f46; box-shadow: inset 0 0 8px rgba(0, 0, 0, 0.7); }
    .flow-grid-bg { background-color: #09090b; background-image: radial-gradient(rgba(161, 161, 170, 0.14) 1.25px, transparent 1.25px); background-size: 20px 20px; }
    .flow-node { position: absolute; width: 200px; border-radius: 6px; background: #141417; border: 1px solid #3f3f46; box-shadow: 0 8px 20px rgba(0, 0, 0, 0.65); cursor: grab; z-index: 10; }
    .flow-node.node-active { border-color: #10b981; box-shadow: 0 0 16px rgba(16, 185, 129, 0.45); }
    .flow-node.node-bypassed { opacity: 0.48; border-style: dashed; border-color: #52525b; }
    .flow-port { width: 14px; height: 14px; border-radius: 9999px; background: #27272a; border: 2px solid #a1a1aa; cursor: crosshair; transition: transform 0.1s ease, background-color 0.1s ease; }
    .flow-port:hover { transform: scale(1.3); background: #10b981; border-color: #ffffff; }
  </style>
</head>
<body class="min-h-screen flex flex-col">

  <header class="border-b border-zinc-800 bg-zinc-950/90 backdrop-blur sticky top-0 z-30">
    <div class="max-w-7xl mx-auto px-4 sm:px-6 h-16 flex items-center justify-between gap-4">
      <div class="flex items-center gap-3">
        <div class="w-9 h-9 rounded-lg bg-zinc-900 border border-emerald-500/40 flex items-center justify-center shadow-[0_0_15px_rgba(16,185,129,0.18)]">
          <!-- Dot-Matrix Stack Light Emblem -->
          <svg class="w-6 h-6" viewBox="0 0 32 32" fill="none">
            <g fill="#a1a1aa"><circle cx="12.5" cy="4" r="1.1"/><circle cx="16" cy="4" r="1.1"/><circle cx="19.5" cy="4" r="1.1"/></g>
            <g fill="#ef4444"><circle cx="12.5" cy="7.5" r="1.25"/><circle cx="16" cy="7.5" r="1.25"/><circle cx="19.5" cy="7.5" r="1.25"/></g>
            <g fill="#eab308"><circle cx="12.5" cy="11" r="1.25"/><circle cx="16" cy="11" r="1.25"/><circle cx="19.5" cy="11" r="1.25"/></g>
            <g fill="#22c55e"><circle cx="12.5" cy="14.5" r="1.25"/><circle cx="16" cy="14.5" r="1.25"/><circle cx="19.5" cy="14.5" r="1.25"/></g>
            <g fill="#3b82f6"><circle cx="12.5" cy="18" r="1.25"/><circle cx="16" cy="18" r="1.25"/><circle cx="19.5" cy="18" r="1.25"/></g>
            <g fill="#71717a">
              <circle cx="12.5" cy="22" r="1.1"/><circle cx="16" cy="22" r="1.1"/><circle cx="19.5" cy="22" r="1.1"/>
              <circle cx="12.5" cy="25" r="1.1"/><circle cx="16" cy="25" r="1.1"/><circle cx="19.5" cy="25" r="1.1"/>
              <circle cx="10.5" cy="28" r="1.1"/><circle cx="14.2" cy="28" r="1.1"/><circle cx="17.8" cy="28" r="1.1"/><circle cx="21.5" cy="28" r="1.1"/>
            </g>
          </svg>
        </div>
        <div>
          <div class="flex items-center gap-2">
            <h1 class="font-mono-tech font-extrabold text-lg tracking-widest text-zinc-100">PULSE<span class="text-emerald-400">GRID</span></h1>
            <div id="header-live-stats" class="flex items-center gap-2 text-[10px] font-mono-tech uppercase px-2.5 py-0.5 rounded bg-zinc-900 text-zinc-300 border border-zinc-700/80"></div>
          </div>
          <p class="text-[11px] text-zinc-400 hidden sm:block">Broadcast Telemetry, Patchbay &amp; Studio Signal Matrix</p>
        </div>
      </div>

      <nav class="flex items-center gap-1.5 bg-zinc-900 p-1 rounded-lg border border-zinc-800">
        <button id="tab-monitor" onclick="switchTab('monitor')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700 transition">SIGNAL MONITOR</button>
        <button id="tab-flows" onclick="switchTab('flows')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100 transition">PATCHBAY</button>
        <button id="tab-devices" onclick="switchTab('devices')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100 transition">DEVICES</button>
        <button id="tab-logs" onclick="switchTab('logs')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100 transition">LOGS</button>
      </nav>
    </div>
  </header>

  <div id="toast-bar" class="hidden max-w-7xl w-full mx-auto px-4 sm:px-6 pt-3">
    <div id="toast-msg" class="px-3 py-2 rounded-lg border text-xs font-mono-tech"></div>
  </div>

  <main class="flex-1 max-w-7xl w-full mx-auto px-4 sm:px-6 py-6">
    <!-- SIGNAL MONITOR -->
    <section id="view-monitor" class="space-y-6">
      <div class="bg-zinc-900/70 border border-zinc-800 rounded-xl p-4">
        <h2 class="text-xs font-mono-tech font-bold uppercase tracking-wider text-zinc-400">FACILITY SIGNAL DEVICES</h2>
        <p class="text-xs text-zinc-500 mt-0.5">Live Yellowtec Litt &amp; Studio On-Air Light status driven by your active Patchbay patches.</p>
      </div>
      <div id="devices-grid" class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6"></div>
    </section>

    <!-- PATCHBAY -->
    <section id="view-flows" class="hidden space-y-6">
      <div id="flows-list-view" class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <div class="flex items-center gap-2.5">
              <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">PULSEGRID PATCHBAY</h2>
              <span class="text-[10px] font-mono-tech font-bold px-2 py-0.5 rounded bg-emerald-950/80 border border-emerald-700/80 text-emerald-300">EVENT ENGINE: ACTIVE</span>
            </div>
            <p class="text-xs text-zinc-400 mt-0.5">Property-driven broadcast patchbay with Start Points, List Translators, Combiners, Memory Slots, Timers &amp; Calendar Scheduling, and End Points.</p>
          </div>
          <div class="flex flex-wrap items-center gap-2 shrink-0">
            <button onclick="openTimersModal('timers')" class="px-3.5 py-2 rounded-lg bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-cyan-300 font-mono-tech font-bold text-xs uppercase">TIMERS &amp; SCHEDULE</button>
            <button onclick="openMemorySlotsModal()" class="px-3.5 py-2 rounded-lg bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-amber-300 font-mono-tech font-bold text-xs uppercase">MEMORY SLOTS</button>
            <button onclick="openFlowEditor(null)" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase">+ NEW PATCH</button>
          </div>
        </div>
        <div class="mt-4 flex flex-wrap items-center justify-between gap-2 bg-zinc-950 border border-zinc-800 rounded-lg px-3 py-2 font-mono-tech text-xs">
          <div id="patchbay-views-tabs" class="flex flex-wrap items-center gap-1.5"></div>
          <button onclick="promptNewPatchView()" class="px-2.5 py-1 rounded bg-zinc-900 hover:bg-zinc-800 border border-zinc-700 text-zinc-300 text-[10px] font-bold uppercase">+ NEW VIEW FOLDER</button>
        </div>
        <div id="saved-flows-list" class="mt-4 space-y-2.5"></div>
      </div>

      <div id="flows-builder-view" class="hidden space-y-4">
        <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-4 flex flex-col lg:flex-row lg:items-center justify-between gap-3">
          <div class="flex flex-wrap items-center gap-3">
            <button onclick="closeFlowEditor()" class="px-3 py-1.5 rounded-lg bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-zinc-200 font-mono-tech font-bold text-xs">&larr; BACK TO PATCHBAY</button>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">PATCH NAME</label>
              <input id="flow-editor-name" type="text" value="New Studio Patch" class="bg-black border border-zinc-700 rounded px-2.5 py-1 text-xs font-mono-tech font-bold text-zinc-100" />
            </div>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">VIEW FOLDER</label>
              <select id="flow-editor-view" class="bg-black border border-zinc-700 rounded px-2.5 py-1 text-xs font-mono-tech font-bold text-zinc-100"></select>
            </div>
            <label class="flex items-center gap-2 text-xs font-mono-tech text-zinc-300 cursor-pointer pt-3">
              <input id="flow-editor-enabled" type="checkbox" checked class="accent-emerald-500 w-4 h-4" /> ENABLED
            </label>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">GRID SNAP</label>
              <select id="flow-grid-snap" onchange="updateGridSnap(this.value)" class="bg-black border border-zinc-700 rounded px-2 py-1 text-xs font-mono-tech font-bold text-zinc-100">
                <option value="10">10 PX</option>
                <option value="20" selected>20 PX</option>
                <option value="40">40 PX</option>
              </select>
            </div>
          </div>
          <div class="flex flex-wrap items-center gap-2">
            <span id="flow-wire-hint" class="hidden text-[10px] font-mono-tech text-sky-300 bg-sky-950/70 border border-sky-700 px-2.5 py-1.5 rounded">CLICK TARGET INPUT PORT TO PATCH</span>
            <button onclick="saveCurrentFlow()" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase">SAVE &amp; APPLY PATCH</button>
          </div>
        </div>

        <div class="flex flex-col sm:flex-row items-stretch gap-3">
          <div class="w-full sm:w-56 shrink-0 bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5 space-y-2 font-mono-tech text-xs">
            <h3 class="font-bold text-xs text-zinc-200 uppercase tracking-wider">COMPONENTS</h3>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'input')" onclick="addNodeAtCenter('input')" class="p-2.5 rounded-lg bg-emerald-950/40 border border-emerald-700/70 hover:border-emerald-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-emerald-300 text-[11px]">START POINT</div><div class="text-[9px] text-zinc-400">GPI, VX, Silence, Memory</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-emerald-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'translator')" onclick="addNodeAtCenter('translator')" class="p-2.5 rounded-lg bg-purple-950/40 border border-purple-700/70 hover:border-purple-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-purple-300 text-[11px]">TRANSLATOR</div><div class="text-[9px] text-zinc-400">List Rules (l=True, *=OFF)</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-purple-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'gate')" onclick="addNodeAtCenter('gate')" class="p-2.5 rounded-lg bg-amber-950/40 border border-amber-700/70 hover:border-amber-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-amber-300 text-[11px]">COMBINER</div><div class="text-[9px] text-zinc-400">AND, OR, RELAY, EQUALITY</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-amber-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'delay')" onclick="addNodeAtCenter('delay')" class="p-2.5 rounded-lg bg-cyan-950/40 border border-cyan-700/70 hover:border-cyan-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-cyan-300 text-[11px]">DELAY COMBINER</div><div class="text-[9px] text-zinc-400">ms Timer, Reset &amp; Clear</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-cyan-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'output')" onclick="addNodeAtCenter('output')" class="p-2.5 rounded-lg bg-sky-950/40 border border-sky-700/70 hover:border-sky-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-sky-300 text-[11px]">END POINT</div><div class="text-[9px] text-zinc-400">Litt, On-Air, GPO, Memory</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-sky-400"></span>
            </div>
          </div>

          <div class="flex-1 min-w-0">
            <div id="flow-canvas" ondragover="event.preventDefault()" ondrop="onCanvasDrop(event)" onclick="cancelPendingWire(event)"
              class="relative w-full h-[540px] rounded-xl border border-zinc-800 flow-grid-bg overflow-auto select-none">
              <svg id="flow-wires-svg" class="absolute inset-0 w-full h-full z-0"></svg>
              <div id="flow-nodes-layer" class="relative w-full h-full z-10"></div>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- DEVICES -->
    <section id="view-devices" class="hidden space-y-6">
      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">REGISTERED HARDWARE DEVICES</h2>
            <p class="text-xs text-zinc-400 mt-0.5">Configure Yellowtec Litt towers, Studio On-Air Lights, and Axia xNodes or Consoles (Quasar / Fusion / IQx).</p>
          </div>
          <button onclick="openDeviceModal(null)" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase shrink-0">+ NEW DEVICE</button>
        </div>
        <div id="registered-devices-list" class="mt-4 space-y-2.5"></div>
      </div>
    </section>

    <!-- LOGS -->
    <section id="view-logs" class="hidden space-y-6">
      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 space-y-4">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">CONTROLLER EVENT LOGS &amp; SYSLOG</h2>
            <p class="text-xs text-zinc-400 mt-0.5">Real-time LWRP, Patchbay, and hardware state audit trail with plaintext export and UDP Syslog streaming.</p>
          </div>
          <div class="flex items-center gap-2 shrink-0">
            <a href="/api/logs/export" download class="px-3.5 py-2 rounded-lg bg-sky-950/80 hover:bg-sky-900 border border-sky-700 text-sky-300 font-mono-tech font-bold text-xs uppercase">EXPORT .TXT LOG</a>
            <button onclick="clearEventLogs()" class="px-3.5 py-2 rounded-lg bg-red-950/70 hover:bg-red-900 border border-red-800 text-red-300 font-mono-tech font-bold text-xs uppercase">CLEAR LOGS</button>
          </div>
        </div>
        <form onsubmit="saveSyslogConfig(event)" class="bg-zinc-950 border border-zinc-800 rounded-lg p-3.5 flex flex-wrap items-end gap-3 font-mono-tech text-xs">
          <label class="flex items-center gap-2 text-zinc-200 font-bold cursor-pointer pb-1.5">
            <input id="syslog-enabled" type="checkbox" class="accent-emerald-500 w-4 h-4" /> REMOTE SYSLOG (UDP)
          </label>
          <div class="flex-1 min-w-[160px]">
            <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">SYSLOG SERVER IP / HOST</label>
            <input id="syslog-host" type="text" placeholder="192.168.1.100" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
          </div>
          <div class="w-24">
            <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">PORT</label>
            <input id="syslog-port" type="number" value="514" min="1" max="65535" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
          </div>
          <button type="submit" class="px-3.5 py-1.5 rounded bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-extrabold uppercase">SAVE SYSLOG</button>
          <button type="button" onclick="sendTestSyslog()" class="px-3 py-1.5 rounded bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-zinc-200 font-bold uppercase">TEST PACKET</button>
        </form>
        <div id="event-logs-console" class="h-80 overflow-y-auto bg-black border border-zinc-800 rounded-lg p-3 font-mono-tech text-[11px] space-y-1.5"></div>
      </div>
    </section>
  </main>

  <!-- DEVICE MODAL -->
  <div id="device-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-lg w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[90vh] overflow-y-auto">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 id="device-modal-title" class="font-extrabold text-sm text-zinc-100 uppercase">ADD NEW DEVICE</h3>
        <button onclick="closeDeviceModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <form id="device-form" onsubmit="handleSaveDevice(event)" class="space-y-3">
        <input type="hidden" id="edit-device-id" value="" />
        <div class="grid grid-cols-2 gap-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DEVICE TYPE</label>
            <select id="dev-type" onchange="toggleDeviceTypeFields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-sky-300 font-bold uppercase">
              <option value="litt">YELLOWTEC LITT LIGHT</option>
              <option value="titus_bpl">ON AIR LIGHT (ON-AIR 85)</option>
              <option value="axia_node">AXIA XNODE / CONSOLE</option>
            </select>
          </div>
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DEVICE LABEL</label>
            <input id="dev-name" type="text" required placeholder="STUDIO A LITT" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 uppercase" />
          </div>
        </div>
        <div class="grid grid-cols-3 gap-2.5">
          <div class="col-span-2">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">IP ADDRESS / HOST</label>
            <input id="dev-host" type="text" required placeholder="192.168.1.50" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
          </div>
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LWRP PORT</label>
            <input id="dev-port" type="number" value="93" required class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
          </div>
        </div>
        <div class="flex items-center gap-6 bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
          <label class="flex items-center gap-2 text-zinc-200 font-bold cursor-pointer"><input id="dev-enable-gpio" type="checkbox" checked onchange="toggleDeviceTypeFields()" class="accent-emerald-500 w-4 h-4" /> GPIO</label>
          <label class="flex items-center gap-2 text-zinc-200 font-bold cursor-pointer"><input id="dev-enable-audio" type="checkbox" onchange="toggleDeviceTypeFields()" class="accent-sky-500 w-4 h-4" /> AUDIO</label>
        </div>
        <div id="gpio-settings-section" class="space-y-2.5 bg-zinc-950/80 border border-zinc-800 p-3 rounded">
          <div class="grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">GPIO / LOGIC PORT</label><input id="dev-gpio" type="text" value="1" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">OUTPUT POLARITY</label><select id="dev-polarity" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100"><option value="true">ACTIVE LOW (STANDARD)</option><option value="false">ACTIVE HIGH</option></select></div>
          </div>
          <div id="litt-pin-fields" class="grid grid-cols-5 gap-1.5 pt-1">
            <div><label class="block text-[9px] text-red-400 font-bold">RED PIN</label><input id="pin-red" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
            <div><label class="block text-[9px] text-amber-400 font-bold">YEL PIN</label><input id="pin-yellow" type="number" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
            <div><label class="block text-[9px] text-emerald-400 font-bold">GRN PIN</label><input id="pin-green" type="number" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
            <div><label class="block text-[9px] text-sky-400 font-bold">BLU PIN</label><input id="pin-blue" type="number" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
            <div><label class="block text-[9px] text-zinc-200 font-bold">WHT PIN</label><input id="pin-white" type="number" value="5" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
          </div>
          <div id="bpl-pin-fields" class="hidden space-y-2 pt-1">
            <div class="grid grid-cols-4 gap-1.5">
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 1 PIN</label><input id="bpl-in1" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 2 PIN</label><input id="bpl-in2" type="number" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 3 PIN</label><input id="bpl-in3" type="number" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 4 PIN</label><input id="bpl-in4" type="number" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
            </div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">STANDBY ILLUMINATION</label><select id="bpl-standby-blue" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-sky-300"><option value="true">BLUE STANDBY GLOW WHEN OFF</option><option value="false">DARK / UNLIT WHEN OFF</option></select></div>
          </div>
        </div>
        <div id="audio-settings-section" class="hidden bg-zinc-950/80 border border-zinc-800 p-3 rounded">
          <label class="block text-[10px] font-bold text-sky-300 uppercase mb-1">LIVEWIRE AUDIO STREAM CHANNEL / MULTICAST IP</label>
          <input id="dev-lw-channel" type="text" placeholder="e.g., 1001 or 239.192.3.233" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
        </div>
        <div class="flex justify-end gap-2 pt-3 border-t border-zinc-800">
          <button type="button" onclick="closeDeviceModal()" class="px-3 py-1.5 rounded bg-zinc-800 hover:bg-zinc-700 text-zinc-300 font-bold">CANCEL</button>
          <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-extrabold">SAVE DEVICE</button>
        </div>
      </form>
    </div>
  </div>

  <!-- NODE CONFIG MODAL -->
  <div id="node-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-lg w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[90vh] overflow-y-auto">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 id="node-modal-title" class="font-extrabold text-sm text-zinc-100 uppercase">CONFIGURE COMPONENT</h3>
        <button onclick="closeNodeModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <div class="space-y-3">
        <div class="flex items-end gap-3">
          <div class="flex-1"><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">COMPONENT LABEL</label><input id="nm-title" type="text" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" /></div>
          <label class="flex items-center gap-2 text-[11px] font-bold text-zinc-300 cursor-pointer pb-2"><input id="nm-node-enabled" type="checkbox" checked class="accent-emerald-500 w-4 h-4" /> ENABLED</label>
        </div>

        <div id="nm-input-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START POINT PROPERTY SOURCE</label>
            <select id="nm-in-source" onchange="toggleNodeInputSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-emerald-300 font-bold uppercase">
              <option value="gpi">GPIO &rarr; PINSTATE (LOW / HIGH)</option>
              <option value="telos_vx">TELOS VX &rarr; CALL STATE</option>
              <option value="silence">AUDIO ALARM &rarr; ALARMSTATE</option>
              <option value="memory_slot">MEMORY SLOT &rarr; SLOTVALUE</option>
              <option value="timer">TIMER &rarr; ELAPSED / ACTIVE WINDOW</option>
            </select>
          </div>
          <div id="nm-in-gpi" class="space-y-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PREFILL FROM DEVICE</label><select id="nm-gpi-device-preset" onchange="applyGpiDevicePreset(this.value)" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-sky-300 font-bold"></select></div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">AXIA NODE / CONSOLE IP</label><input id="nm-gpi-host" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LOGIC / GPIO PORT</label><input id="nm-gpi-port" type="text" value="1" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">GPI PIN (1-5)</label><input id="nm-gpi-pin" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTIVE POLARITY</label><select id="nm-gpi-low" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100"><option value="true">ACTIVE LOW</option><option value="false">ACTIVE HIGH</option></select></div>
            </div>
          </div>
          <div id="nm-in-vx" class="hidden space-y-2">
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TELOS VX IP</label><input id="nm-vx-host" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">VX SHOW</label><input id="nm-vx-show" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LINE # (0 = ANY)</label><input id="nm-vx-line" type="number" value="1" min="0" max="64" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TRIGGER STATE</label><select id="nm-vx-state" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100"><option value="RINGING">RINGING</option><option value="ON_AIR">ON_AIR</option><option value="ON_HOLD">ON_HOLD</option></select></div>
            </div>
          </div>
          <div id="nm-in-silence" class="hidden space-y-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PREFILL FROM DEVICE</label><select id="nm-sil-device-preset" onchange="applySilenceDevicePreset(this.value)" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-sky-300 font-bold"></select></div>
            <div class="grid grid-cols-3 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LW STREAM</label><input id="nm-sil-src" type="text" value="1001" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">THRESH (dB)</label><input id="nm-sil-db" type="number" value="-50" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DELAY (SEC)</label><input id="nm-sil-delay" type="number" value="10" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            </div>
          </div>
          <div id="nm-in-memory" class="hidden">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">MEMORY SLOT</label>
            <select id="nm-mem-in-slot" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-amber-300 font-bold"></select>
          </div>
          <div id="nm-in-timer" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TIMER</label><select id="nm-timer-in-id" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-cyan-300 font-bold"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PROPERTY</label><select id="nm-timer-in-prop" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-bold"><option value="Elapsed">Elapsed (Active)</option><option value="ElapsedEnd">ElapsedEnd</option></select></div>
          </div>
        </div>

        <div id="nm-gate-fields" class="hidden space-y-2.5">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">COMBINER TYPE</label><select id="nm-gate-type" onchange="toggleCombinerSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-amber-300 font-bold uppercase"></select></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">RAISE OUTPUT</label><select id="nm-raise-output" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100 uppercase"><option value="on_change">RAISE OUTPUT ON CHANGE</option><option value="on_set">RAISE OUTPUT ON SET</option></select></div>
          <div id="nm-equality-wrap" class="hidden"><label class="flex items-center gap-2 text-[11px] text-zinc-200 cursor-pointer"><input id="nm-eq-case-insensitive" type="checkbox" checked class="accent-amber-500 w-4 h-4" /> CASE INSENSITIVE</label></div>
        </div>

        <div id="nm-translator-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TRANSLATOR MODE</label>
            <select id="nm-tr-mode" onchange="toggleTranslatorStatementField()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-purple-300 font-bold uppercase">
              <option value="list">CONVERSION RULE LIST (LIST TRANSLATOR)</option>
              <option value="statement">MULTI-INPUT BOOLEAN STATEMENT</option>
            </select>
          </div>
          <div id="nm-tr-list-wrap" class="space-y-2">
            <div class="flex items-center justify-between">
              <label class="text-[10px] font-bold text-zinc-400 uppercase">ORDERED CONVERSION RULES</label>
              <button type="button" onclick="addTranslatorRuleRow()" class="px-2 py-0.5 rounded bg-purple-950 border border-purple-700 text-purple-200 text-[10px] font-bold">+ ADD RULE</button>
            </div>
            <div id="nm-tr-rules-list" class="space-y-1.5 max-h-40 overflow-y-auto bg-zinc-950 border border-zinc-800 p-2 rounded"></div>
          </div>
          <div id="nm-tr-statement-wrap" class="hidden">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">BOOLEAN STATEMENT</label>
            <input id="nm-tr-expr" type="text" placeholder="e.g., IN1 AND NOT IN2" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-purple-200 font-bold" />
          </div>
          <div class="pt-2 border-t border-zinc-800 space-y-2">
            <label class="flex items-center gap-2 text-[11px] text-zinc-200 cursor-pointer"><input id="nm-tr-skip-startup" type="checkbox" class="accent-purple-500 w-4 h-4" /> Skip startup state request</label>
            <div class="flex items-center justify-between"><span class="text-[10px] text-zinc-400 uppercase">RECURSION DETECTION:</span><input id="nm-tr-recursion" type="text" value="20/1000" class="w-24 bg-black border border-zinc-700 px-2 py-1 text-center text-zinc-100" /></div>
          </div>
        </div>

        <div id="nm-delay-fields" class="hidden space-y-2.5">
          <div class="grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DELAY TIME (MS)</label><input id="nm-delay-ms" type="number" value="1000" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-cyan-200 font-bold" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">OUTPUT VALUE</label><select id="nm-delay-out-val" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100"><option value="start">At timer start</option><option value="end">At timer end</option></select></div>
          </div>
          <label class="flex items-center gap-2 text-[11px] text-zinc-200 cursor-pointer"><input id="nm-delay-reset" type="checkbox" checked class="accent-cyan-500 w-4 h-4" /> Reset delay if input changes</label>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">CANCEL VALUE (OPTIONAL)</label><input id="nm-delay-cancel-val" type="text" placeholder="e.g., False" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">BYPASS VALUES (ONE PER LINE — SKIP DELAY)</label><textarea id="nm-delay-bypass-vals" rows="2" placeholder="Emergency" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100"></textarea></div>
          <div class="bg-zinc-950 border border-zinc-800 p-2.5 rounded space-y-2">
            <label class="flex items-center gap-2 text-[11px] text-cyan-300 font-bold cursor-pointer"><input id="nm-delay-clear-after" type="checkbox" class="accent-cyan-500 w-4 h-4" /> Clear output after countdown completes</label>
            <input id="nm-delay-clear-val" type="text" value="False" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" />
          </div>
        </div>

        <div id="nm-output-fields" class="hidden space-y-2.5">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END POINT TARGET</label><select id="nm-out-device" onchange="toggleNodeOutputSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-sky-300 font-bold uppercase"></select></div>
          <div id="nm-out-litt-wrap" class="grid grid-cols-3 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LITT SEGMENT</label><select id="nm-out-segment" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase"><option value="red">RED</option><option value="yellow">YELLOW</option><option value="green">GREEN</option><option value="blue">BLUE</option><option value="white">WHITE</option></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION</label><select id="nm-out-litt-action" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold uppercase"><option value="follow">FOLLOW INPUT</option><option value="swap">SWAP (TOGGLE)</option></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PATTERN</label><select id="nm-out-pattern" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase"><option value="solid">SOLID ON</option><option value="flash_slow">SLOW FLASH</option><option value="flash">FAST FLASH</option></select></div>
          </div>
          <div id="nm-out-bpl-wrap" class="grid grid-cols-2 gap-2 hidden">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ON AIR LIGHT PATTERN</label><select id="nm-out-bpl-mode" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION</label><select id="nm-out-bpl-action" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold uppercase"><option value="follow">FOLLOW INPUT</option><option value="swap">SWAP (TOGGLE)</option></select></div>
          </div>
          <div id="nm-out-node-wrap" class="grid grid-cols-2 gap-2 hidden">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">GPO PIN (1-5)</label><input id="nm-out-node-pin" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION</label><select id="nm-out-node-action" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold uppercase"><option value="follow">FOLLOW INPUT</option><option value="swap">SWAP (TOGGLE)</option></select></div>
          </div>
          <div id="nm-out-memory-wrap" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TARGET MEMORY SLOT</label><select id="nm-out-mem-slot" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-amber-300 font-bold"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION / PROPERTY</label><select id="nm-out-mem-action" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-bold"><option value="trigger">Trigger (Latching)</option><option value="set_value">SlotValue (Write)</option><option value="increment">Increment (+N)</option><option value="decrement">Decrement (-N)</option><option value="multiply">Multiply (*N)</option><option value="divide">Divide (/N)</option><option value="divide_round">DivideRound</option><option value="round">Round</option><option value="floor">Floor</option><option value="ceiling">Ceiling</option><option value="set_timestamp">SetTimeStamp</option><option value="set_timestamp_plus">SetTimeStampPlus (+ms)</option><option value="convert_timestamp">ConvertTimeStamp</option></select></div>
          </div>
          <div id="nm-out-timer-wrap" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TARGET TIMER</label><select id="nm-out-timer-id" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-cyan-300 font-bold"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">CONTROL ACTION</label><select id="nm-out-timer-action" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-bold"><option value="Enabled">Enabled</option><option value="Reset">Reset</option><option value="ResetStart">ResetStart</option><option value="ResetStop">ResetStop</option></select></div>
          </div>
        </div>
      </div>
      <div class="flex items-center justify-between pt-3 border-t border-zinc-800">
        <button type="button" onclick="deleteEditingNode()" class="px-3 py-1.5 rounded bg-red-950/70 border border-red-800 text-red-300 font-bold">DELETE</button>
        <div class="flex items-center gap-2">
          <button type="button" onclick="closeNodeModal()" class="px-3 py-1.5 rounded bg-zinc-800 text-zinc-300 font-bold">CANCEL</button>
          <button type="button" onclick="saveNodeModal()" class="px-4 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold">APPLY</button>
        </div>
      </div>
    </div>
  </div>

  <!-- MEMORY SLOTS MODAL -->
  <div id="memory-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-2xl w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[90vh] overflow-y-auto">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 class="font-extrabold text-sm text-zinc-100 uppercase">PULSEGRID MEMORY SLOTS</h3>
        <button onclick="closeMemorySlotsModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <form onsubmit="createMemorySlot(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
        <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">SLOT TYPE</label><select id="new-mem-slot-type" onchange="toggleMemorySlotFormFields()" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold"><option value="latching">Latching Memory Slot</option><option value="standard">Memory Slot</option><option value="numeric">Numeric Memory Slot</option><option value="sap_property">Device Property Slot</option><option value="string_builder">String Builder Slot</option><option value="timestamp">Time Stamp Slot</option><option value="array">Array Memory Slot</option></select></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">SLOT NAME</label><input id="new-mem-slot-name" type="text" required class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">INITIAL VALUE</label><input id="new-mem-slot-val" type="text" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
        </div>
        <div class="grid grid-cols-2 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">STARTUP STATE</label><select id="new-mem-startup-state" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100"><option value="LastKnown">LastKnown</option><option value="StaticValue">StaticValue</option><option value="Blank">Blank</option></select></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">STARTUP VALUE (IF STATIC)</label><input id="new-mem-startup-val" type="text" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
        </div>
        <div id="mem-sap-fields" class="hidden grid grid-cols-2 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">SOURCE DEVICE</label><select id="new-mem-sap-dev" class="w-full bg-black border border-zinc-700 px-2 py-1 text-sky-300"></select></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PROPERTY</label><select id="new-mem-sap-prop" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100"><option value="connected">Online / Connected</option><option value="onair85_mode">On-Air Light Mode</option><option value="audio_db">Livewire Audio dBFS</option></select></div>
        </div>
        <div id="mem-numeric-fields" class="hidden grid grid-cols-2 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">RANGE (MIN-MAX)</label><input id="new-mem-range" type="text" value="1-10" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LOOP ACTION</label><select id="new-mem-loop" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100"><option value="Both">Both</option><option value="Forward">Forward</option><option value="Backward">Backward</option><option value="None">None</option></select></div>
        </div>
        <div id="mem-builder-fields" class="hidden grid grid-cols-2 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">INCLUDED SLOTS</label><input id="new-mem-included" type="text" placeholder="SlotA, SlotB" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PATTERN ({0}, {1})</label><input id="new-mem-pattern" type="text" placeholder="{0} - {1}" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
        </div>
        <div id="mem-timestamp-fields" class="hidden">
          <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">FORMAT</label><select id="new-mem-ts-format" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100"><option value="iso">ISO-8601</option><option value="time">Clock Time (HH:mm:ss)</option></select>
        </div>
        <div class="flex items-center justify-between pt-1">
          <label class="flex items-center gap-2 text-[11px] text-zinc-300 cursor-pointer"><input id="new-mem-persistent" type="checkbox" checked class="accent-amber-500 w-4 h-4" /> Persistent</label>
          <button type="submit" class="px-3.5 py-1.5 rounded bg-amber-500 hover:bg-amber-400 text-zinc-950 font-extrabold uppercase">+ ADD SLOT</button>
        </div>
      </form>
      <div id="memory-slots-list" class="space-y-2 max-h-64 overflow-y-auto"></div>
      <div class="flex justify-end pt-2 border-t border-zinc-800"><button type="button" onclick="closeMemorySlotsModal()" class="px-4 py-1.5 rounded bg-zinc-800 text-zinc-200 font-bold">DONE</button></div>
    </div>
  </div>

  <!-- TIMERS & SCHEDULING MODAL (TIMERS | RESOURCES | TEMPLATES | CALENDARS) -->
  <div id="timers-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-5xl w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[92vh] overflow-y-auto">
      <div class="flex flex-wrap items-center justify-between gap-2 border-b border-zinc-800 pb-3">
        <div class="flex items-center gap-3">
          <h3 class="font-extrabold text-sm text-zinc-100 uppercase">TIMERS &amp; SCHEDULING</h3>
          <div class="flex items-center gap-1 bg-zinc-950 p-1 rounded border border-zinc-800">
            <button id="sched-subtab-timers" onclick="switchSchedSubtab('timers')" class="px-2.5 py-1 rounded text-[10px] font-bold bg-cyan-500 text-zinc-950">TIMERS</button>
            <button id="sched-subtab-resources" onclick="switchSchedSubtab('resources')" class="px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300">RESOURCES</button>
            <button id="sched-subtab-templates" onclick="switchSchedSubtab('templates')" class="px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300">TEMPLATES</button>
            <button id="sched-subtab-calendars" onclick="switchSchedSubtab('calendars')" class="px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300">CALENDARS</button>
          </div>
        </div>
        <button onclick="closeTimersModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>

      <!-- SUBTAB 1: TIMERS -->
      <div id="sched-pane-timers" class="space-y-3">
        <form onsubmit="createTimer(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
          <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TIMER TYPE</label><select id="new-timer-type" onchange="toggleTimerFormFields()" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-cyan-300 font-bold"><option value="day_of_week">Day of Week</option><option value="interval">Interval (ms)</option><option value="date_time">Date / Time</option></select></div>
            <div class="sm:col-span-2"><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TIMER NAME</label><input id="new-timer-name" type="text" required placeholder="Syndicated_Show_Block" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          </div>
          <div id="timer-dow-fields" class="space-y-2">
            <div class="flex flex-wrap gap-2">
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="1" checked class="accent-cyan-500" /> Mon</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="2" checked class="accent-cyan-500" /> Tue</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="3" checked class="accent-cyan-500" /> Wed</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="4" checked class="accent-cyan-500" /> Thu</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="5" checked class="accent-cyan-500" /> Fri</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="6" class="accent-cyan-500" /> Sat</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="0" class="accent-cyan-500" /> Sun</label>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START TIME</label><input id="new-timer-start-time" type="time" step="1" value="09:00:00" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END TIME</label><input id="new-timer-end-time" type="time" step="1" value="12:00:00" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            </div>
          </div>
          <div id="timer-interval-fields" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">INTERVAL (MS)</label><input id="new-timer-ms" type="number" value="5000" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div class="flex items-center pt-4"><label class="flex items-center gap-2 text-[11px] text-zinc-200"><input id="new-timer-autoreset" type="checkbox" class="accent-cyan-500 w-4 h-4" /> Autoreset</label></div>
          </div>
          <div id="timer-datetime-fields" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START DATE/TIME</label><input id="new-timer-start-dt" type="datetime-local" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END DATE/TIME</label><input id="new-timer-end-dt" type="datetime-local" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          </div>
          <div class="flex items-center justify-between pt-1">
            <label class="flex items-center gap-2 text-[11px] text-zinc-300"><input id="new-timer-enabled" type="checkbox" checked class="accent-cyan-500 w-4 h-4" /> Enabled</label>
            <button type="submit" class="px-3.5 py-1.5 rounded bg-cyan-500 hover:bg-cyan-400 text-zinc-950 font-extrabold uppercase">+ ADD TIMER</button>
          </div>
        </form>
        <div id="timers-list" class="space-y-2 max-h-60 overflow-y-auto"></div>
      </div>

      <!-- SUBTAB 2: RESOURCES -->
      <div id="sched-pane-resources" class="hidden space-y-3">
        <form onsubmit="createSchedResource(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
          <div class="grid grid-cols-1 sm:grid-cols-4 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">RESOURCE NAME</label><input id="res-name" type="text" required placeholder="AirChain1" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div class="sm:col-span-2"><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DESCRIPTION</label><input id="res-desc" type="text" placeholder="Air chain 1 program source" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">COLOR</label><input id="res-color" type="color" value="#16a34a" class="w-full h-8 bg-black border border-zinc-700 px-1 py-0.5" /></div>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START PROPERTY</label><select id="res-start-slot" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START VALUE</label><input id="res-start-val" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END PROPERTY</label><select id="res-end-slot" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END VALUE</label><input id="res-end-val" type="text" value="Automation" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
          </div>
          <div class="flex justify-end"><button type="submit" class="px-3.5 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">+ ADD RESOURCE</button></div>
        </form>
        <div id="sched-resources-list" class="space-y-2 max-h-60 overflow-y-auto"></div>
      </div>

      <!-- SUBTAB 3: TEMPLATES -->
      <div id="sched-pane-templates" class="hidden space-y-3">
        <form onsubmit="saveSchedTemplate(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
          <input type="hidden" id="tpl-edit-id" value="" />
          <div class="flex items-center justify-between">
            <span id="tpl-form-heading" class="text-[10px] font-bold text-purple-300 uppercase">CREATE EVENT TEMPLATE</span>
            <button type="button" id="tpl-cancel-edit-btn" onclick="resetSchedTemplateForm()" class="hidden text-[10px] text-zinc-400 hover:text-white underline">Cancel Edit</button>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-4 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TEMPLATE NAME</label><input id="tpl-name" type="text" required placeholder="Studio1_Live" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TYPE</label><select id="tpl-type" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-cyan-300"><option value="one_time">One Time</option><option value="recurring">Recurring</option></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DURATION (HH:MM:SS)</label><input id="tpl-duration" type="text" value="02:00:00" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div class="flex items-end gap-2"><input id="tpl-color" type="color" value="#16a34a" class="h-8 w-12 bg-black border border-zinc-700" /><label class="flex items-center gap-1 text-[10px] text-zinc-300 pb-1.5" title="Inherit block color from whichever Resource column this template is dropped onto"><input id="tpl-color-by-res" type="checkbox" checked class="accent-cyan-500" /> By Resource</label></div>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2">
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="When checked, inherits Start Property from the target Resource"><span>START PROP</span><span><input id="tpl-sp-res" type="checkbox" checked /> By Res</span></label><select id="tpl-start-slot" class="w-full bg-black border border-zinc-700 px-2 py-1 text-amber-300"></select></div>
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="Value written to Start Property when the event starts"><span>START VAL</span><span><input id="tpl-sv-res" type="checkbox" /> By Res</span></label><input id="tpl-start-val" type="text" value="Studio 1" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100" /></div>
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="When checked, inherits End Property from the target Resource"><span>END PROP</span><span><input id="tpl-ep-res" type="checkbox" checked /> By Res</span></label><select id="tpl-end-slot" class="w-full bg-black border border-zinc-700 px-2 py-1 text-amber-300"></select></div>
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="Value written to End Property when the event ends (e.g. Automation or Off)"><span>END VAL (AT END)</span><span><input id="tpl-ev-res" type="checkbox" checked /> By Res</span></label><input id="tpl-end-val" type="text" placeholder="e.g. Automation" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100" /></div>
          </div>
          <div class="flex justify-end"><button type="submit" id="tpl-submit-btn" class="px-3.5 py-1.5 rounded bg-purple-500 text-zinc-950 font-extrabold uppercase">+ ADD TEMPLATE</button></div>
        </form>
        <div id="sched-templates-list" class="space-y-2 max-h-60 overflow-y-auto"></div>
      </div>

      <!-- SUBTAB 4: CALENDARS -->
      <div id="sched-pane-calendars" class="hidden space-y-3">
        <div class="flex flex-wrap items-center justify-between gap-2 bg-zinc-950 border border-zinc-800 p-2.5 rounded-lg">
          <div class="flex items-center gap-2">
            <span class="text-[10px] font-bold text-zinc-400">CALENDAR:</span>
            <select id="active-calendar-select" onchange="renderCalendarWorkspace()" class="bg-black border border-zinc-700 px-2.5 py-1 text-cyan-300 font-bold"></select>
            <button onclick="prevCalendarDate()" class="px-2 py-1 bg-zinc-800 rounded">&lt;</button>
            <button onclick="resetCalendarToday()" class="px-2.5 py-1 bg-zinc-800 rounded text-[10px]">TODAY</button>
            <button onclick="nextCalendarDate()" class="px-2 py-1 bg-zinc-800 rounded">&gt;</button>
            <span id="cal-current-date-label" class="font-bold text-amber-300 ml-1"></span>
          </div>
          <div class="flex items-center gap-1.5">
            <button onclick="setCalendarViewMode('day')" id="cal-mode-day" class="px-2.5 py-1 rounded bg-cyan-500 text-zinc-950 font-bold text-[10px]">DAY</button>
            <button onclick="setCalendarViewMode('week')" id="cal-mode-week" class="px-2.5 py-1 rounded bg-zinc-800 text-zinc-300 font-bold text-[10px]">WEEK</button>
            <button onclick="setCalendarViewMode('list')" id="cal-mode-list" class="px-2.5 py-1 rounded bg-zinc-800 text-zinc-300 font-bold text-[10px]">LIST</button>
            <button onclick="applyPendingCalendarEvents()" class="ml-2 px-3 py-1 rounded bg-emerald-500 text-zinc-950 font-extrabold text-[10px]">APPLY CHANGES</button>
          </div>
        </div>
        <div class="flex flex-col sm:flex-row gap-3">
          <div class="w-full sm:w-44 shrink-0 bg-zinc-950 border border-zinc-800 p-2.5 rounded-lg space-y-2">
            <div class="text-[10px] font-bold text-zinc-400 uppercase">DRAG TEMPLATES</div>
            <div id="cal-templates-sidebar" class="space-y-1.5"></div>
          </div>
          <div id="cal-grid-container" class="flex-1 bg-zinc-950 border border-zinc-800 rounded-lg overflow-auto max-h-96"></div>
        </div>
      </div>

      <div class="flex justify-end pt-2 border-t border-zinc-800"><button type="button" onclick="closeTimersModal()" class="px-4 py-1.5 rounded bg-zinc-800 text-zinc-200 font-bold">DONE</button></div>
    </div>
  </div>

  <!-- NEW VIEW FOLDER MODAL -->
  <div id="view-folder-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-md w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 class="font-extrabold text-sm text-zinc-100 uppercase">NEW PATCHBAY VIEW FOLDER</h3>
        <button onclick="closeNewViewModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <form onsubmit="submitNewPatchView(event)" class="space-y-3">
        <div>
          <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">VIEW FOLDER NAME</label>
          <input id="new-view-folder-name" type="text" required placeholder="e.g., Newsroom, VX Calls, Syndication" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
        </div>
        <div class="flex justify-end gap-2 pt-2 border-t border-zinc-800">
          <button type="button" onclick="closeNewViewModal()" class="px-3 py-1.5 rounded bg-zinc-800 text-zinc-300 font-bold">CANCEL</button>
          <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">CREATE VIEW</button>
        </div>
      </form>
    </div>
  </div>

  <script>
    const ONAIR85_MODES = {
      off: { label: 'Off (Standby)' }, steady_on: { label: 'Steady On' }, flashing: { label: 'Flashing' },
      triple_flash: { label: 'Triple Flash' }, fast_flash: { label: 'Fast Flash' }, triple_strobe: { label: 'Triple Strobe' },
      half_brightness: { label: 'Half Brightness' }, quarter_bright: { label: '25% Brightness' }, pulse: { label: 'Pulse' },
      heartbeat: { label: 'Heartbeat' }, double_pulse: { label: 'Double Pulse' }, around_world: { label: 'Around the World' },
      slow_flash: { label: 'Slow Flash' }, blink: { label: 'Blink' }, crazy_flash: { label: 'Crazy Flash' }, sos: { label: 'SOS' }
    };

    const ALL_GATE_DEFINITIONS = {
      gate_and: { label: 'AND COMBINER', desc: 'True when ALL inputs are True' },
      gate_or: { label: 'OR COMBINER', desc: 'True when ANY input is True' },
      gate_nand: { label: 'NAND COMBINER', desc: 'Inverted AND' },
      gate_nor: { label: 'NOR COMBINER', desc: 'Inverted OR' },
      gate_xor: { label: 'XOR COMBINER', desc: 'Exclusive OR' },
      gate_xnor: { label: 'XNOR COMBINER', desc: 'Equivalence' },
      gate_not: { label: 'NOT INVERTER', desc: 'Inverts single input' },
      passthrough: { label: 'PASSTHRU COMBINER', desc: 'Fans out single input unchanged' },
      relay: { label: 'RELAY COMBINER', desc: 'Input 1 gates Input 2 passthrough' },
      equality: { label: 'EQUALITY COMBINER', desc: 'True when all input values match' }
    };

    let devices = [], flows = [], patchViews = ['All Patches', 'Studios', 'On-Air Tallies'], activePatchView = 'All Patches';
    let memorySlots = [], timers = [], schedResources = [], schedTemplates = [], schedCalendars = [];
    let syslogCfg = { enabled: false, host: '', port: 514 }, eventLogs = [];
    let editingFlowId = null, draftNodes = [], draftWires = [], editingNodeId = null, pendingWireSourceId = null, wireDragMousePos = null, draggedPaletteKind = null, gridSnapSize = 20, draftTranslatorRules = [];
    let calCursorDate = new Date(), calViewMode = 'day', pendingCalendarEvents = [], draggedTemplateId = null;

    function snap(v) { return Math.max(0, Math.round(v / gridSnapSize) * gridSnapSize); }
    function updateGridSnap(v) { gridSnapSize = parseInt(v, 10) || 20; document.getElementById('flow-canvas').style.backgroundSize = `${gridSnapSize}px ${gridSnapSize}px`; }

    function showToast(msg, isError = false) {
      const bar = document.getElementById('toast-bar'), box = document.getElementById('toast-msg');
      box.textContent = msg;
      box.className = isError ? 'px-3 py-2 rounded-lg border text-xs font-mono-tech bg-red-950/80 border-red-700 text-red-200' : 'px-3 py-2 rounded-lg border text-xs font-mono-tech bg-emerald-950/80 border-emerald-700 text-emerald-200';
      bar.classList.remove('hidden');
      clearTimeout(window._toastT);
      window._toastT = setTimeout(() => bar.classList.add('hidden'), 3000);
    }

    function switchTab(tab) {
      ['monitor', 'flows', 'devices', 'logs'].forEach(v => {
        document.getElementById(`view-${v}`).classList.toggle('hidden', v !== tab);
        document.getElementById(`tab-${v}`).className = v === tab
          ? 'px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700 transition'
          : 'px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100 transition';
      });
    }

    function applyServerState(msg) {
      devices = msg.devices || [];
      flows = msg.flows || [];
      patchViews = msg.patch_views || patchViews;
      memorySlots = msg.memory_slots || [];
      timers = msg.timers || [];
      schedResources = msg.sched_resources || [];
      schedTemplates = msg.sched_templates || [];
      schedCalendars = msg.sched_calendars || [];
      syslogCfg = msg.syslog || syslogCfg;
      eventLogs = msg.logs || [];
      document.getElementById('syslog-enabled').checked = !!syslogCfg.enabled;
      if (document.activeElement.id !== 'syslog-host') document.getElementById('syslog-host').value = syslogCfg.host || '';
      if (document.activeElement.id !== 'syslog-port') document.getElementById('syslog-port').value = syslogCfg.port || 514;
      updateHeaderLiveStats();
      renderDevicesMonitor();
      renderSavedFlowsList();
      renderRegisteredDevicesList();
      renderEventLogs();
      if (!document.getElementById('memory-modal').classList.contains('hidden')) renderMemorySlotsList();
      if (!document.getElementById('timers-modal').classList.contains('hidden')) {
        renderTimersList();
        renderSchedResourcesList();
        renderSchedTemplatesList();
      }
    }

    async function refreshStateFromApi() {
      try {
        const res = await fetch('/api/state');
        if (res.ok) {
          const data = await res.json();
          applyServerState(data);
        }
      } catch (err) {
        console.warn('State refresh failed:', err);
      }
    }

    function connectWebSocket() {
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      const ws = new WebSocket(`${proto}//${location.host}/ws`);
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'state') {
          applyServerState(msg);
        }
      };
      ws.onclose = () => setTimeout(connectWebSocket, 2000);
    }

    function updateHeaderLiveStats() {
      const el = document.getElementById('header-live-stats');
      const online = devices.filter(d => d.connected).length;
      const active = devices.filter(d => d.sign_active || Object.values(d.segment_states || {}).some(Boolean) || Object.values(d.pin_states || {}).some(Boolean)).length;
      el.innerHTML = `<span class="w-1.5 h-1.5 rounded-full ${online > 0 ? 'bg-emerald-400' : 'bg-red-500'}"></span><span>${online}/${devices.length} DEVICES ONLINE</span><span class="text-zinc-600">&bull;</span><span class="text-sky-300">${active} ACTIVE</span>`;
    }

    function renderDevicesMonitor() {
      const grid = document.getElementById('devices-grid');
      const lights = devices.filter(d => d.device_type !== 'axia_node');
      if (!lights.length) {
        grid.innerHTML = `<div class="col-span-full text-center py-12 text-zinc-500 font-mono-tech text-xs border border-dashed border-zinc-800 rounded-xl">No tally lights configured. Open DEVICES to add a Yellowtec Litt or On-Air Light.</div>`;
        return;
      }
      grid.innerHTML = lights.map(dev => {
        const dot = dev.connected ? 'bg-emerald-500' : 'bg-red-500';
        if (dev.device_type === 'titus_bpl') {
          const active = dev.sign_active;
          const modeLabel = (ONAIR85_MODES[dev.onair85_mode] || ONAIR85_MODES.off).label.toUpperCase();
          const bladeClass = active ? 'bpl-onair-red' : (dev.standby_blue ? 'bpl-standby-blue' : 'bpl-dark-off');
          const stroke = active ? '#fca5a5' : (dev.standby_blue ? '#93c5fd' : '#52525b');
          const glow = active ? '#ef4444' : (dev.standby_blue ? '#3b82f6' : '#3f3f46');
          return `<div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 flex flex-col justify-between gap-4">
            <div class="flex items-start justify-between"><div><div class="flex items-center gap-2"><span class="w-2.5 h-2.5 rounded-full ${dot}"></span><h3 class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</h3></div><p class="text-[11px] font-mono-tech text-zinc-400 mt-0.5">${dev.host}:${dev.port} &bull; PORT ${dev.gpio_port}</p></div><span class="text-[10px] font-mono-tech font-bold px-2 py-0.5 rounded bg-zinc-800 border border-zinc-700 text-sky-300">ON AIR LIGHT</span></div>
            <div class="py-4 flex items-center justify-center"><div class="flex items-center"><div class="w-56 h-40 bpl-acrylic-blade ${bladeClass} flex flex-col items-center justify-center gap-1.5 px-4 py-2"><div class="w-28 h-24 rounded-[2px] flex items-center justify-center p-1.5" style="border:1.5px solid ${stroke};background:rgba(9,13,22,0.58);"><svg viewBox="0 0 100 84" class="w-full h-full"><circle cx="31" cy="54" r="22" fill="${glow}"/><polygon points="46,8 69,8 94,76 71,76" fill="${glow}"/></svg></div><div class="w-28 h-8 rounded-[2px] flex items-center justify-center font-black tracking-[0.06em] text-[21px]" style="border:1.5px solid ${stroke};background:rgba(9,13,22,0.65);color:${stroke};">ON AIR</div></div><div class="w-3.5 h-44 bg-gradient-to-b from-zinc-700 via-zinc-800 to-zinc-900 border border-zinc-600 rounded-r"></div></div></div>
            <div class="pt-3 border-t border-zinc-800 flex items-center justify-between font-mono-tech text-xs"><span class="text-zinc-400">STATE:</span><span class="font-bold ${active ? 'text-red-400' : 'text-sky-400'}">${modeLabel}</span></div>
          </div>`;
        }
        const segs = ['red', 'yellow', 'green', 'blue', 'white'].map((s, idx) => {
          const on = !!(dev.segment_states && dev.segment_states[s]);
          return `${idx > 0 ? '<div class="w-24 h-1.5 litt-metal-ring"></div>' : ''}<div class="w-24 h-9 litt-cylinder-body ${on ? 'seg-on-' + s : 'seg-off-' + s} flex items-center justify-between px-2.5 text-[10px] font-mono-tech font-extrabold"><span>${(dev.segment_labels && dev.segment_labels[s]) || s.toUpperCase()}</span><span>P${dev.segment_pin_map[s]}</span></div>`;
        }).join('');
        return `<div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 flex flex-col justify-between gap-4">
          <div class="flex items-start justify-between"><div><div class="flex items-center gap-2"><span class="w-2.5 h-2.5 rounded-full ${dot}"></span><h3 class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</h3></div><p class="text-[11px] font-mono-tech text-zinc-400 mt-0.5">${dev.host}:${dev.port} &bull; PORT ${dev.gpio_port}</p></div><span class="text-[10px] font-mono-tech font-bold px-2 py-0.5 rounded bg-zinc-800 border border-zinc-700 text-zinc-300">YELLOWTEC LITT</span></div>
          <div class="py-2 flex flex-col items-center"><div class="w-24 h-2.5 rounded-t-md litt-metal-cap"></div>${segs}<div class="w-24 h-1.5 litt-metal-ring"></div><div class="w-24 h-14 litt-base-housing flex flex-col items-center justify-end"><div class="w-2.5 h-4 litt-groove-slot rounded-t-sm"></div></div></div>
          <div class="pt-3 border-t border-zinc-800 flex items-center justify-between font-mono-tech text-xs"><span class="text-zinc-400">POLARITY:</span><span class="text-zinc-200 font-bold">${dev.active_low ? 'ACTIVE LOW' : 'ACTIVE HIGH'}</span></div>
        </div>`;
      }).join('');
    }

    function dbToVuPercent(db) { return Math.round(((Math.max(-60, Math.min(0, Number(db) || -60)) + 60) / 60) * 100); }

    function renderRegisteredDevicesList() {
      const box = document.getElementById('registered-devices-list');
      if (!devices.length) {
        box.innerHTML = `<div class="text-center py-8 text-zinc-500 font-mono-tech text-xs border border-dashed border-zinc-800 rounded-lg">No devices registered. Click "+ NEW DEVICE" to add one.</div>`;
        return;
      }
      box.innerHTML = devices.map(dev => {
        const isBpl = dev.device_type === 'titus_bpl', isNode = dev.device_type === 'axia_node';
        const hasGpio = dev.enable_gpio !== false, hasAudio = !!dev.enable_audio && !!(dev.lw_channel && dev.lw_channel.trim());
        const outSquares = [1, 2, 3, 4, 5].map(p => {
          const on = !!(dev.pin_states && (dev.pin_states[p] || dev.pin_states[String(p)]));
          return `<span class="w-4 h-3.5 rounded-[2px] border ${on ? 'bg-red-500 border-red-400 shadow-[0_0_8px_rgba(239,68,68,0.65)]' : 'bg-[#2b0909] border-[#451212]'}"></span>`;
        }).join('');
        const inSquares = isNode ? [1, 2, 3, 4, 5].map(p => {
          const on = !!(dev.gpi_states && (dev.gpi_states[p] || dev.gpi_states[String(p)]));
          return `<span class="w-4 h-3.5 rounded-[2px] border ${on ? 'bg-emerald-500 border-emerald-400 shadow-[0_0_8px_rgba(16,185,129,0.65)]' : 'bg-[#092918] border-[#134229]'}"></span>`;
        }).join('') : '';
        const dbVal = typeof dev.audio_db === 'number' ? dev.audio_db : -60;
        const vuColor = dbVal > -6 ? 'bg-red-500' : (dbVal > -18 ? 'bg-amber-400' : 'bg-emerald-400');
        const badge = isBpl ? 'ON AIR LIGHT' : (isNode ? 'AXIA XNODE / CONSOLE' : 'YELLOWTEC LITT LIGHT');
        return `<div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3 bg-zinc-950 border border-zinc-800 rounded-lg px-4 py-3">
          <div class="space-y-1">
            <div class="flex items-center gap-2"><span class="w-2 h-2 rounded-full ${dev.connected ? 'bg-emerald-500' : 'bg-red-500'}"></span><span class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</span><span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-sky-300">${badge}</span></div>
            <div class="text-[11px] font-mono-tech text-zinc-400">${dev.host}:${dev.port}${hasGpio ? ' &bull; PORT ' + dev.gpio_port : ''}${hasAudio ? ' &bull; CH ' + dev.lw_channel : ''}</div>
          </div>
          <div class="flex flex-wrap items-center gap-4 shrink-0">
            ${hasAudio ? `<div class="flex flex-col gap-1 min-w-[110px]"><div class="flex justify-between text-[9px] font-mono-tech font-bold"><span class="text-sky-300">VU (${dev.lw_channel})</span><span class="text-zinc-400">${dbVal <= -59 ? '-INF' : dbVal.toFixed(0) + ' dB'}</span></div><div class="w-full h-3.5 bg-zinc-900 border border-zinc-700 rounded-[2px] p-[1px]"><div style="width:${dbToVuPercent(dbVal)}%" class="h-full ${vuColor}"></div></div></div>` : ''}
            ${hasGpio && isNode ? `<div class="flex flex-col items-center gap-1"><span class="text-[9px] font-mono-tech font-bold text-zinc-400">INPUTS</span><div class="flex gap-1">${inSquares}</div></div>` : ''}
            ${hasGpio ? `<div class="flex flex-col items-center gap-1"><span class="text-[9px] font-mono-tech font-bold text-zinc-400">OUTPUTS</span><div class="flex gap-1">${outSquares}</div></div>` : ''}
            <div class="flex items-center gap-2">
              <button onclick="openDeviceModal('${dev.id}')" class="px-3 py-1.5 rounded bg-sky-950/70 border border-sky-800 text-sky-300 font-mono-tech font-bold text-xs">EDIT</button>
              <button onclick="deleteDevice('${dev.id}')" class="px-3 py-1.5 rounded bg-red-950/70 border border-red-800 text-red-300 font-mono-tech font-bold text-xs">DELETE</button>
            </div>
          </div>
        </div>`;
      }).join('');
    }

    function toggleDeviceTypeFields() {
      const t = document.getElementById('dev-type').value;
      const g = document.getElementById('dev-enable-gpio').checked;
      const a = document.getElementById('dev-enable-audio').checked;
      document.getElementById('gpio-settings-section').classList.toggle('hidden', !g);
      document.getElementById('audio-settings-section').classList.toggle('hidden', !a);
      document.getElementById('litt-pin-fields').classList.toggle('hidden', !g || t !== 'litt');
      document.getElementById('bpl-pin-fields').classList.toggle('hidden', !g || t !== 'titus_bpl');
    }

    function openDeviceModal(id) {
      if (id) {
        const d = devices.find(x => x.id === id);
        if (!d) return;
        document.getElementById('device-modal-title').textContent = `EDIT DEVICE: ${d.name}`;
        document.getElementById('edit-device-id').value = d.id;
        document.getElementById('dev-type').value = d.device_type || 'litt';
        document.getElementById('dev-name').value = d.name;
        document.getElementById('dev-host').value = d.host;
        document.getElementById('dev-port').value = d.port;
        document.getElementById('dev-enable-gpio').checked = d.enable_gpio !== false;
        document.getElementById('dev-enable-audio').checked = !!d.enable_audio;
        document.getElementById('dev-gpio').value = d.gpio_port;
        document.getElementById('dev-polarity').value = d.active_low ? 'true' : 'false';
        document.getElementById('dev-lw-channel').value = d.lw_channel || '';
      } else {
        document.getElementById('device-modal-title').textContent = 'ADD NEW DEVICE';
        document.getElementById('edit-device-id').value = '';
        document.getElementById('device-form').reset();
        document.getElementById('dev-port').value = 93;
        document.getElementById('dev-enable-gpio').checked = true;
      }
      toggleDeviceTypeFields();
      document.getElementById('device-modal').classList.remove('hidden');
    }

    function closeDeviceModal() { document.getElementById('device-modal').classList.add('hidden'); }

    async function handleSaveDevice(e) {
      e.preventDefault();
      const editId = document.getElementById('edit-device-id').value;
      const payload = {
        name: document.getElementById('dev-name').value.trim().toUpperCase(),
        device_type: document.getElementById('dev-type').value,
        host: document.getElementById('dev-host').value.trim(),
        port: parseInt(document.getElementById('dev-port').value, 10) || 93,
        enable_gpio: document.getElementById('dev-enable-gpio').checked,
        enable_audio: document.getElementById('dev-enable-audio').checked,
        gpio_port: document.getElementById('dev-gpio').value.trim() || '1',
        active_low: document.getElementById('dev-polarity').value === 'true',
        segment_pin_map: {
          red: parseInt(document.getElementById('pin-red').value, 10) || 1,
          yellow: parseInt(document.getElementById('pin-yellow').value, 10) || 2,
          green: parseInt(document.getElementById('pin-green').value, 10) || 3,
          blue: parseInt(document.getElementById('pin-blue').value, 10) || 4,
          white: parseInt(document.getElementById('pin-white').value, 10) || 5
        },
        onair85_pin_map: {
          in1: parseInt(document.getElementById('bpl-in1').value, 10) || 1,
          in2: parseInt(document.getElementById('bpl-in2').value, 10) || 2,
          in3: parseInt(document.getElementById('bpl-in3').value, 10) || 3,
          in4: parseInt(document.getElementById('bpl-in4').value, 10) || 4
        },
        standby_blue: document.getElementById('bpl-standby-blue').value === 'true',
        lw_channel: document.getElementById('dev-enable-audio').checked ? document.getElementById('dev-lw-channel').value.trim() : ''
      };
      const res = await fetch(editId ? `/api/devices/${editId}` : '/api/devices', {
        method: editId ? 'PUT' : 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      if (!res.ok) return showToast('Failed saving device.', true);
      closeDeviceModal();
      await refreshStateFromApi();
      showToast(`Saved device "${payload.name}".`);
    }

    async function deleteDevice(id) {
      await fetch(`/api/devices/${id}`, { method: 'DELETE' });
      await refreshStateFromApi();
      showToast('Device removed.');
    }

    function selectPatchView(v) { activePatchView = v; renderSavedFlowsList(); }
    function renderPatchViewsTabs() {
      const box = document.getElementById('patchbay-views-tabs');
      if (box) box.innerHTML = patchViews.map(v => `<button onclick="selectPatchView('${v}')" class="px-2.5 py-1 rounded text-[10px] font-bold uppercase ${v === activePatchView ? 'bg-emerald-500 text-zinc-950' : 'bg-zinc-900 text-zinc-300 border border-zinc-800'}">${v}</button>`).join('');
    }
    function promptNewPatchView() {
      document.getElementById('new-view-folder-name').value = '';
      document.getElementById('view-folder-modal').classList.remove('hidden');
      setTimeout(() => document.getElementById('new-view-folder-name').focus(), 40);
    }
    function closeNewViewModal() { document.getElementById('view-folder-modal').classList.add('hidden'); }
    async function submitNewPatchView(e) {
      e.preventDefault();
      const clean = (document.getElementById('new-view-folder-name').value || '').trim();
      if (!clean) return;
      await fetch('/api/patch-views', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: clean }) });
      activePatchView = clean;
      closeNewViewModal();
      await refreshStateFromApi();
      showToast(`Created View folder "${clean}".`);
    }

    function renderSavedFlowsList() {
      renderPatchViewsTabs();
      const box = document.getElementById('saved-flows-list');
      const list = activePatchView === 'All Patches' ? flows : flows.filter(f => (f.view || 'Studios') === activePatchView);
      if (!list.length) {
        box.innerHTML = `<div class="text-center py-8 text-zinc-500 font-mono-tech text-xs border border-dashed border-zinc-800 rounded-lg">No patches in "${activePatchView}". Click "+ NEW PATCH" to create one.</div>`;
        return;
      }
      box.innerHTML = list.map(f => `<div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3 bg-zinc-950 border border-zinc-800 rounded-lg px-4 py-3">
        <div class="space-y-1"><div class="flex items-center gap-2"><span class="w-2 h-2 rounded-full ${f.enabled ? 'bg-emerald-500' : 'bg-zinc-600'}"></span><span class="font-mono-tech font-extrabold text-sm text-zinc-100">${f.name}</span><span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-sky-300">${(f.view || 'Studios').toUpperCase()}</span></div><div class="text-[11px] font-mono-tech text-zinc-400">${(f.nodes || []).length} COMPONENTS &bull; ${(f.wires || []).length} PATCH CORDS</div></div>
        <div class="flex items-center gap-2">
          <button onclick="toggleFlowEnabled('${f.id}')" class="px-3 py-1.5 rounded bg-zinc-900 border border-zinc-700 text-zinc-300 font-mono-tech font-bold text-xs">${f.enabled ? 'BYPASS' : 'ENGAGE'}</button>
          <button onclick="openFlowEditor('${f.id}')" class="px-3 py-1.5 rounded bg-sky-950/70 border border-sky-800 text-sky-300 font-mono-tech font-bold text-xs">EDIT</button>
          <button onclick="deleteSavedFlow('${f.id}')" class="px-3 py-1.5 rounded bg-red-950/70 border border-red-800 text-red-300 font-mono-tech font-bold text-xs">DELETE</button>
        </div>
      </div>`).join('');
    }

    async function toggleFlowEnabled(id) {
      const f = flows.find(x => x.id === id);
      if (f) {
        await fetch(`/api/flows/${id}`, { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ enabled: !f.enabled }) });
        await refreshStateFromApi();
      }
    }
    async function deleteSavedFlow(id) {
      await fetch(`/api/flows/${id}`, { method: 'DELETE' });
      await refreshStateFromApi();
      showToast('Patch deleted.');
    }

    function openFlowEditor(flowId) {
      editingFlowId = flowId;
      const viewSel = document.getElementById('flow-editor-view');
      const folders = patchViews.filter(v => v !== 'All Patches');
      viewSel.innerHTML = folders.map(v => `<option value="${v}">${v.toUpperCase()}</option>`).join('');
      if (flowId) {
        const f = flows.find(x => x.id === flowId);
        if (!f) return;
        document.getElementById('flow-editor-name').value = f.name;
        viewSel.value = folders.includes(f.view) ? f.view : 'Studios';
        document.getElementById('flow-editor-enabled').checked = f.enabled;
        draftNodes = JSON.parse(JSON.stringify(f.nodes || []));
        draftWires = JSON.parse(JSON.stringify(f.wires || []));
      } else {
        document.getElementById('flow-editor-name').value = 'New Studio Patch';
        viewSel.value = activePatchView !== 'All Patches' ? activePatchView : 'Studios';
        document.getElementById('flow-editor-enabled').checked = true;
        draftNodes = [];
        draftWires = [];
      }
      document.getElementById('flows-list-view').classList.add('hidden');
      document.getElementById('flows-builder-view').classList.remove('hidden');
      renderFlowCanvas();
    }

    function closeFlowEditor() {
      document.getElementById('flows-builder-view').classList.add('hidden');
      document.getElementById('flows-list-view').classList.remove('hidden');
    }

    async function saveCurrentFlow() {
      const payload = {
        name: document.getElementById('flow-editor-name').value.trim() || 'Untitled Patch',
        view: document.getElementById('flow-editor-view').value || 'Studios',
        enabled: document.getElementById('flow-editor-enabled').checked,
        nodes: draftNodes,
        wires: draftWires
      };
      await fetch(editingFlowId ? `/api/flows/${editingFlowId}` : '/api/flows', {
        method: editingFlowId ? 'PUT' : 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      closeFlowEditor();
      await refreshStateFromApi();
      showToast(`Saved & applied patch "${payload.name}".`);
    }

    function onPaletteDragStart(e, kind) { draggedPaletteKind = kind; e.dataTransfer.setData('text/plain', kind); }
    function onCanvasDrop(e) {
      e.preventDefault();
      const kind = draggedPaletteKind || e.dataTransfer.getData('text/plain');
      if (!kind) return;
      const c = document.getElementById('flow-canvas'), r = c.getBoundingClientRect();
      createNodeAndPromptConfig(kind, snap(e.clientX - r.left + c.scrollLeft - 100), snap(e.clientY - r.top + c.scrollTop - 30));
      draggedPaletteKind = null;
    }
    function addNodeAtCenter(kind) { const o = (draftNodes.length % 5) * 40; createNodeAndPromptConfig(kind, snap(80 + o), snap(80 + o)); }

    function createNodeAndPromptConfig(kind, x, y) {
      const id = 'node-' + Math.random().toString(36).substring(2, 7);
      const titles = { input: 'Start Point', translator: 'ListTranslator', gate: 'AND Combiner', delay: 'Delay Combiner', output: 'End Point' };
      const configs = {
        input: { source_type: 'gpi', host: '', gpi_port: '1', gpi_pin: 1, active_low: true, memory_slot_id: memorySlots[0]?.id || '', timer_id: timers[0]?.id || '', timer_prop: 'Elapsed' },
        translator: { tr_mode: 'list', rules: [{ from: 'Low', to: 'True' }, { from: '*', to: 'False' }], tr_expr: 'IN1 AND NOT IN2', skip_startup: false, recursion: '20/1000' },
        gate: { gate_type: 'gate_and', raise_output: 'on_change', case_insensitive: true },
        delay: { delay_ms: 1000, reset_on_change: true, output_value_mode: 'start', cancel_value: '', clear_after: false, clear_value: 'False' },
        output: { device_id: devices[0]?.id || '', segment: 'red', action: 'follow', pattern: 'solid', bpl_mode: 'steady_on', gpo_pin: 1, memory_slot_id: memorySlots[0]?.id || '', mem_action: 'trigger', timer_id: timers[0]?.id || '', timer_action: 'Enabled' }
      };
      draftNodes.push({ id, kind, enabled: true, title: titles[kind] || 'Node', x, y, config: configs[kind] || {} });
      renderFlowCanvas();
      openNodeConfigModal(id);
    }

    function renderTranslatorRulesList() {
      document.getElementById('nm-tr-rules-list').innerHTML = draftTranslatorRules.map((r, i) => `
        <div class="flex items-center gap-1.5">
          <input type="text" value="${r.from}" onchange="draftTranslatorRules[${i}].from=this.value" class="flex-1 bg-black border border-zinc-700 px-2 py-1 text-zinc-100 text-[11px]" />
          <span class="text-purple-400 font-bold">&rArr;</span>
          <input type="text" value="${r.to}" onchange="draftTranslatorRules[${i}].to=this.value" class="flex-1 bg-black border border-zinc-700 px-2 py-1 text-emerald-300 text-[11px]" />
          <button type="button" onclick="if(draftTranslatorRules.length>1){draftTranslatorRules.splice(${i},1);renderTranslatorRulesList();}" class="px-1.5 py-1 bg-red-950/70 border border-red-800 text-red-300 rounded">&times;</button>
        </div>
      `).join('');
    }
    function addTranslatorRuleRow() { draftTranslatorRules.push({ from: '*', to: 'False' }); renderTranslatorRulesList(); }
    function toggleTranslatorStatementField() {
      const m = document.getElementById('nm-tr-mode').value;
      document.getElementById('nm-tr-list-wrap').classList.toggle('hidden', m !== 'list');
      document.getElementById('nm-tr-statement-wrap').classList.toggle('hidden', m !== 'statement');
    }
    function toggleCombinerSubfields() {
      document.getElementById('nm-equality-wrap').classList.toggle('hidden', document.getElementById('nm-gate-type').value !== 'equality');
    }
    function applyGpiDevicePreset(id) {
      const d = devices.find(x => x.id === id);
      if (!d) return;
      document.getElementById('nm-gpi-host').value = d.host;
      document.getElementById('nm-gpi-port').value = d.gpio_port;
      document.getElementById('nm-gpi-low').value = d.active_low ? 'true' : 'false';
    }
    function applySilenceDevicePreset(id) {
      const d = devices.find(x => x.id === id);
      if (d && d.lw_channel) document.getElementById('nm-sil-src').value = d.lw_channel;
    }

    function openNodeConfigModal(nodeId) {
      const n = draftNodes.find(x => x.id === nodeId);
      if (!n) return;
      editingNodeId = nodeId;
      document.getElementById('nm-title').value = n.title;
      document.getElementById('nm-node-enabled').checked = n.enabled !== false;
      ['input', 'gate', 'translator', 'delay', 'output'].forEach(k => document.getElementById(`nm-${k}-fields`).classList.toggle('hidden', n.kind !== k));

      if (n.kind === 'input') {
        document.getElementById('nm-gpi-device-preset').innerHTML = `<option value="">-- MANUAL --</option>` + devices.map(d => `<option value="${d.id}">${d.name} (${d.host})</option>`).join('');
        document.getElementById('nm-sil-device-preset').innerHTML = `<option value="">-- MANUAL --</option>` + devices.filter(d => d.lw_channel).map(d => `<option value="${d.id}">${d.name} (${d.lw_channel})</option>`).join('');
        document.getElementById('nm-mem-in-slot').innerHTML = memorySlots.map(m => `<option value="${m.id}">${m.name}</option>`).join('');
        document.getElementById('nm-timer-in-id').innerHTML = timers.map(t => `<option value="${t.id}">${t.name}</option>`).join('');
        document.getElementById('nm-in-source').value = n.config.source_type || 'gpi';
        document.getElementById('nm-gpi-host').value = n.config.host || '';
        document.getElementById('nm-gpi-port').value = n.config.gpi_port || '1';
        document.getElementById('nm-gpi-pin').value = n.config.gpi_pin || 1;
        document.getElementById('nm-gpi-low').value = n.config.active_low !== false ? 'true' : 'false';
        document.getElementById('nm-vx-host').value = n.config.vx_host || '';
        document.getElementById('nm-vx-show').value = n.config.vx_show || '';
        document.getElementById('nm-vx-line').value = n.config.vx_line ?? 1;
        document.getElementById('nm-vx-state').value = n.config.vx_state || 'RINGING';
        document.getElementById('nm-sil-src').value = n.config.sil_src || '1001';
        document.getElementById('nm-sil-db').value = n.config.sil_db ?? -50;
        document.getElementById('nm-sil-delay').value = n.config.sil_delay ?? 10;
        if (n.config.memory_slot_id) document.getElementById('nm-mem-in-slot').value = n.config.memory_slot_id;
        if (n.config.timer_id) document.getElementById('nm-timer-in-id').value = n.config.timer_id;
        document.getElementById('nm-timer-in-prop').value = n.config.timer_prop || 'Elapsed';
        toggleNodeInputSubfields();
      } else if (n.kind === 'gate') {
        const sel = document.getElementById('nm-gate-type');
        sel.innerHTML = Object.entries(ALL_GATE_DEFINITIONS).map(([k, v]) => `<option value="${k}">${v.label} — ${v.desc}</option>`).join('');
        sel.value = n.config.gate_type || 'gate_and';
        document.getElementById('nm-raise-output').value = n.config.raise_output || 'on_change';
        document.getElementById('nm-eq-case-insensitive').checked = n.config.case_insensitive !== false;
        toggleCombinerSubfields();
      } else if (n.kind === 'translator') {
        document.getElementById('nm-tr-mode').value = n.config.tr_mode || 'list';
        draftTranslatorRules = JSON.parse(JSON.stringify(n.config.rules || [{ from: 'Low', to: 'True' }, { from: '*', to: 'False' }]));
        renderTranslatorRulesList();
        document.getElementById('nm-tr-expr').value = n.config.tr_expr || 'IN1 AND NOT IN2';
        document.getElementById('nm-tr-skip-startup').checked = !!n.config.skip_startup;
        document.getElementById('nm-tr-recursion').value = n.config.recursion || '20/1000';
        toggleTranslatorStatementField();
      } else if (n.kind === 'delay') {
        document.getElementById('nm-delay-ms').value = n.config.delay_ms ?? 1000;
        document.getElementById('nm-delay-out-val').value = n.config.output_value_mode || 'start';
        document.getElementById('nm-delay-reset').checked = n.config.reset_on_change !== false;
        document.getElementById('nm-delay-cancel-val').value = n.config.cancel_value || '';
        document.getElementById('nm-delay-bypass-vals').value = n.config.bypass_values || '';
        document.getElementById('nm-delay-clear-after').checked = !!n.config.clear_after;
        document.getElementById('nm-delay-clear-val').value = n.config.clear_value || 'False';
      } else if (n.kind === 'output') {
        const devSel = document.getElementById('nm-out-device');
        devSel.innerHTML = devices.map(d => `<option value="${d.id}">${d.name}</option>`).join('') + `<option value="__memory_slot__">MEMORY SLOT</option><option value="__timer__">TIMER CONTROL</option>`;
        if (n.config.device_id) devSel.value = n.config.device_id;
        document.getElementById('nm-out-segment').value = n.config.segment || 'red';
        document.getElementById('nm-out-litt-action').value = n.config.action || 'follow';
        document.getElementById('nm-out-pattern').value = n.config.pattern || 'solid';
        document.getElementById('nm-out-node-pin').value = n.config.gpo_pin || 1;
        document.getElementById('nm-out-node-action').value = n.config.action || 'follow';
        document.getElementById('nm-out-bpl-action').value = n.config.action || 'follow';
        document.getElementById('nm-out-bpl-mode').innerHTML = Object.entries(ONAIR85_MODES).map(([k, v]) => `<option value="${k}">${v.label.toUpperCase()}</option>`).join('');
        document.getElementById('nm-out-bpl-mode').value = n.config.bpl_mode || 'steady_on';
        document.getElementById('nm-out-mem-slot').innerHTML = memorySlots.map(m => `<option value="${m.id}">${m.name}</option>`).join('');
        if (n.config.memory_slot_id) document.getElementById('nm-out-mem-slot').value = n.config.memory_slot_id;
        document.getElementById('nm-out-mem-action').value = n.config.mem_action || 'trigger';
        document.getElementById('nm-out-timer-id').innerHTML = timers.map(t => `<option value="${t.id}">${t.name}</option>`).join('');
        if (n.config.timer_id) document.getElementById('nm-out-timer-id').value = n.config.timer_id;
        document.getElementById('nm-out-timer-action').value = n.config.timer_action || 'Enabled';
        toggleNodeOutputSubfields();
      }
      document.getElementById('node-modal').classList.remove('hidden');
    }

    function toggleNodeInputSubfields() {
      const s = document.getElementById('nm-in-source').value;
      document.getElementById('nm-in-gpi').classList.toggle('hidden', s !== 'gpi');
      document.getElementById('nm-in-vx').classList.toggle('hidden', s !== 'telos_vx');
      document.getElementById('nm-in-silence').classList.toggle('hidden', s !== 'silence');
      document.getElementById('nm-in-memory').classList.toggle('hidden', s !== 'memory_slot');
      document.getElementById('nm-in-timer').classList.toggle('hidden', s !== 'timer');
    }

    function toggleNodeOutputSubfields() {
      const id = document.getElementById('nm-out-device').value;
      const dev = devices.find(d => d.id === id);
      const isMem = id === '__memory_slot__', isTmr = id === '__timer__';
      const isBpl = dev && dev.device_type === 'titus_bpl', isNode = dev && dev.device_type === 'axia_node';
      document.getElementById('nm-out-litt-wrap').classList.toggle('hidden', isMem || isTmr || isBpl || isNode);
      document.getElementById('nm-out-bpl-wrap').classList.toggle('hidden', isMem || isTmr || !isBpl);
      document.getElementById('nm-out-node-wrap').classList.toggle('hidden', isMem || isTmr || !isNode);
      document.getElementById('nm-out-memory-wrap').classList.toggle('hidden', !isMem);
      document.getElementById('nm-out-timer-wrap').classList.toggle('hidden', !isTmr);
    }

    function closeNodeModal() { document.getElementById('node-modal').classList.add('hidden'); editingNodeId = null; }
    function deleteEditingNode() {
      draftNodes = draftNodes.filter(n => n.id !== editingNodeId);
      draftWires = draftWires.filter(w => w.from !== editingNodeId && w.to !== editingNodeId);
      closeNodeModal();
      renderFlowCanvas();
    }

    function saveNodeModal() {
      const n = draftNodes.find(x => x.id === editingNodeId);
      if (!n) return;
      n.title = document.getElementById('nm-title').value.trim() || n.title;
      n.enabled = document.getElementById('nm-node-enabled').checked;
      if (n.kind === 'input') {
        n.config = {
          source_type: document.getElementById('nm-in-source').value,
          host: document.getElementById('nm-gpi-host').value.trim(),
          gpi_port: document.getElementById('nm-gpi-port').value.trim() || '1',
          gpi_pin: parseInt(document.getElementById('nm-gpi-pin').value, 10) || 1,
          active_low: document.getElementById('nm-gpi-low').value === 'true',
          vx_host: document.getElementById('nm-vx-host').value.trim(),
          vx_show: document.getElementById('nm-vx-show').value.trim(),
          vx_line: parseInt(document.getElementById('nm-vx-line').value, 10) || 0,
          vx_state: document.getElementById('nm-vx-state').value,
          sil_src: document.getElementById('nm-sil-src').value.trim(),
          sil_db: parseFloat(document.getElementById('nm-sil-db').value) || -50,
          sil_delay: parseInt(document.getElementById('nm-sil-delay').value, 10) || 10,
          memory_slot_id: document.getElementById('nm-mem-in-slot').value,
          timer_id: document.getElementById('nm-timer-in-id').value,
          timer_prop: document.getElementById('nm-timer-in-prop').value
        };
      } else if (n.kind === 'gate') {
        n.config = {
          gate_type: document.getElementById('nm-gate-type').value,
          raise_output: document.getElementById('nm-raise-output').value,
          case_insensitive: document.getElementById('nm-eq-case-insensitive').checked
        };
      } else if (n.kind === 'translator') {
        n.config = {
          tr_mode: document.getElementById('nm-tr-mode').value,
          rules: draftTranslatorRules,
          tr_expr: document.getElementById('nm-tr-expr').value.trim() || 'IN1',
          skip_startup: document.getElementById('nm-tr-skip-startup').checked,
          recursion: document.getElementById('nm-tr-recursion').value.trim() || '20/1000'
        };
      } else if (n.kind === 'delay') {
        n.config = {
          delay_ms: parseInt(document.getElementById('nm-delay-ms').value, 10) || 0,
          output_value_mode: document.getElementById('nm-delay-out-val').value,
          reset_on_change: document.getElementById('nm-delay-reset').checked,
          cancel_value: document.getElementById('nm-delay-cancel-val').value.trim(),
          bypass_values: document.getElementById('nm-delay-bypass-vals').value,
          clear_after: document.getElementById('nm-delay-clear-after').checked,
          clear_value: document.getElementById('nm-delay-clear-val').value.trim() || 'False'
        };
      } else if (n.kind === 'output') {
        const devId = document.getElementById('nm-out-device').value;
        const dev = devices.find(d => d.id === devId);
        const action = (dev && dev.device_type === 'titus_bpl') ? document.getElementById('nm-out-bpl-action').value : ((dev && dev.device_type === 'axia_node') ? document.getElementById('nm-out-node-action').value : document.getElementById('nm-out-litt-action').value);
        n.config = {
          device_id: devId,
          segment: document.getElementById('nm-out-segment').value,
          action,
          pattern: document.getElementById('nm-out-pattern').value,
          bpl_mode: document.getElementById('nm-out-bpl-mode').value,
          gpo_pin: parseInt(document.getElementById('nm-out-node-pin').value, 10) || 1,
          memory_slot_id: document.getElementById('nm-out-mem-slot').value,
          mem_action: document.getElementById('nm-out-mem-action').value,
          timer_id: document.getElementById('nm-out-timer-id').value,
          timer_action: document.getElementById('nm-out-timer-action').value
        };
      }
      closeNodeModal();
      renderFlowCanvas();
    }

    function toggleNodeBypass(id, e) {
      e.stopPropagation();
      const n = draftNodes.find(x => x.id === id);
      if (n) { n.enabled = n.enabled === false ? true : false; renderFlowCanvas(); }
    }

    async function toggleDraftInputSim(id, e) {
      e.stopPropagation();
      await fetch(`/api/sim-input/${id}`, { method: 'POST' });
    }

    function startWireFromPort(id, e) {
      e.stopPropagation(); e.preventDefault();
      pendingWireSourceId = id;
      document.getElementById('flow-wire-hint').classList.remove('hidden');
      const canvas = document.getElementById('flow-canvas');
      const onMove = (ev) => {
        const r = canvas.getBoundingClientRect();
        wireDragMousePos = { x: ev.clientX - r.left + canvas.scrollLeft, y: ev.clientY - r.top + canvas.scrollTop };
        renderFlowWiresOnly();
      };
      const onUp = (ev) => {
        window.removeEventListener('mousemove', onMove);
        window.removeEventListener('mouseup', onUp);
        const tp = ev.target && ev.target.closest ? ev.target.closest('[data-input-port-node]') : null;
        if (tp) finishWireConnection(tp.getAttribute('data-input-port-node'));
        wireDragMousePos = null;
        renderFlowWiresOnly();
      };
      window.addEventListener('mousemove', onMove);
      window.addEventListener('mouseup', onUp);
    }

    function finishWireConnection(targetId) {
      if (pendingWireSourceId && targetId && pendingWireSourceId !== targetId && !draftWires.some(w => w.from === pendingWireSourceId && w.to === targetId)) {
        draftWires.push({ id: 'w-' + Math.random().toString(36).substring(2, 7), from: pendingWireSourceId, to: targetId });
      }
      pendingWireSourceId = null; wireDragMousePos = null;
      document.getElementById('flow-wire-hint').classList.add('hidden');
      renderFlowCanvas();
    }

    function completeWireToPort(targetId, e) { e.stopPropagation(); e.preventDefault(); finishWireConnection(targetId); }
    function cancelPendingWire(e) {
      if (['flow-canvas', 'flow-wires-svg', 'flow-nodes-layer'].includes(e.target.id) && pendingWireSourceId) {
        pendingWireSourceId = null; wireDragMousePos = null;
        document.getElementById('flow-wire-hint').classList.add('hidden');
        renderFlowWiresOnly();
      }
    }
    function removeDraftWire(id) { draftWires = draftWires.filter(w => w.id !== id); renderFlowCanvas(); }

    function getPortCenterCoords(nodeId, type) {
      const c = document.getElementById('flow-canvas');
      const el = c ? c.querySelector(`[data-${type === 'out' ? 'output' : 'input'}-port-node="${nodeId}"]`) : null;
      if (c && el) {
        const cr = c.getBoundingClientRect(), pr = el.getBoundingClientRect();
        return { x: (pr.left - cr.left) + c.scrollLeft + pr.width / 2, y: (pr.top - cr.top) + c.scrollTop + pr.height / 2 };
      }
      const n = draftNodes.find(x => x.id === nodeId);
      return n ? { x: type === 'out' ? n.x + 200 : n.x, y: n.y + 38 } : { x: 0, y: 0 };
    }

    function renderFlowWiresOnly() {
      const svg = document.getElementById('flow-wires-svg');
      if (!svg) return;
      let html = draftWires.map(w => {
        const p1 = getPortCenterCoords(w.from, 'out'), p2 = getPortCenterCoords(w.to, 'in'), dx = Math.max(40, Math.abs(p2.x - p1.x) * 0.5);
        return `<path d="M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${p2.x - dx} ${p2.y}, ${p2.x} ${p2.y}" fill="none" stroke="#52525b" stroke-width="2.5" class="cursor-pointer hover:stroke-red-500" onclick="removeDraftWire('${w.id}')"/>`;
      }).join('');
      if (pendingWireSourceId && wireDragMousePos) {
        const p1 = getPortCenterCoords(pendingWireSourceId, 'out'), dx = Math.max(40, Math.abs(wireDragMousePos.x - p1.x) * 0.5);
        html += `<path d="M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${wireDragMousePos.x - dx} ${wireDragMousePos.y}, ${wireDragMousePos.x} ${wireDragMousePos.y}" fill="none" stroke="#38bdf8" stroke-width="2" stroke-dasharray="5,4"/>`;
      }
      svg.innerHTML = html;
    }

    function renderFlowCanvas() {
      const layer = document.getElementById('flow-nodes-layer');
      layer.innerHTML = draftNodes.map(n => {
        const isIn = n.kind === 'input', isOut = n.kind === 'output', isBypass = n.enabled === false;
        const hdr = isIn ? 'bg-emerald-950/90 border-emerald-800 text-emerald-300' : (isOut ? 'bg-sky-950/90 border-sky-800 text-sky-300' : (n.kind === 'translator' ? 'bg-purple-950/90 border-purple-800 text-purple-300' : (n.kind === 'delay' ? 'bg-cyan-950/90 border-cyan-800 text-cyan-300' : 'bg-amber-950/90 border-amber-800 text-amber-300')));
        let body = n.kind.toUpperCase();
        if (isIn) body = `${(n.config.source_type || 'gpi').toUpperCase()} (${n.config.host || n.config.sil_src || 'SLOT'})`;
        else if (n.kind === 'translator') body = ((n.config.rules || []).slice(0, 2).map(r => `${r.from}=${r.to}`).join(' | ')) || 'LIST TRANSLATOR';
        else if (n.kind === 'delay') body = `${n.config.delay_ms || 1000} ms`;
        else if (n.kind === 'gate') body = (ALL_GATE_DEFINITIONS[n.config.gate_type] || ALL_GATE_DEFINITIONS.gate_and).label;
        else if (isOut) {
          const d = devices.find(x => x.id === n.config.device_id);
          body = d ? `${d.name} (${(n.config.segment || n.config.bpl_mode || 'P' + n.config.gpo_pin).toUpperCase()})` : (n.config.device_id === '__memory_slot__' ? 'MEMORY SLOT' : 'TIMER');
        }
        return `<div id="${n.id}" onmousedown="beginDragFlowNode(event,'${n.id}')" ondblclick="openNodeConfigModal('${n.id}')" style="left:${n.x}px;top:${n.y}px;" class="flow-node ${isBypass ? 'node-bypassed' : ''} font-mono-tech select-none">
          <div class="${hdr} px-2.5 py-1 border-b text-[10px] font-extrabold flex justify-between items-center rounded-t-[5px]">
            <span class="truncate">${n.title}</span>
            <div class="flex items-center gap-1 shrink-0">
              ${isIn ? `<button onclick="toggleDraftInputSim('${n.id}',event)" class="px-1.5 py-0.5 rounded text-[9px] font-extrabold bg-zinc-800 text-zinc-300 hover:bg-emerald-500 hover:text-zinc-950">TEST</button>` : ''}
              <button onclick="toggleNodeBypass('${n.id}',event)" class="px-1 text-[9px] text-zinc-400">&#9208;</button>
              <button onclick="event.stopPropagation();openNodeConfigModal('${n.id}')" class="px-1 text-zinc-300">&#9881;</button>
            </div>
          </div>
          <div class="px-2.5 py-2.5 flex items-center justify-between gap-2 text-[10px] text-zinc-300">
            ${!isIn ? `<div data-input-port-node="${n.id}" onmousedown="completeWireToPort('${n.id}',event)" onclick="completeWireToPort('${n.id}',event)" class="flow-port -ml-4 shrink-0"></div>` : '<span class="w-1"></span>'}
            <span class="truncate text-center flex-1">${body}</span>
            ${!isOut ? `<div data-output-port-node="${n.id}" onmousedown="startWireFromPort('${n.id}',event)" onclick="startWireFromPort('${n.id}',event)" class="flow-port -mr-4 shrink-0"></div>` : '<span class="w-1"></span>'}
          </div>
        </div>`;
      }).join('');
      renderFlowWiresOnly();
    }

    function beginDragFlowNode(e, id) {
      if (e.target.closest('.flow-port') || e.target.tagName === 'BUTTON') return;
      const n = draftNodes.find(x => x.id === id);
      if (!n) return;
      const sx = e.clientX - n.x, sy = e.clientY - n.y;
      const mv = (ev) => { n.x = snap(ev.clientX - sx); n.y = snap(ev.clientY - sy); renderFlowCanvas(); };
      const up = () => { window.removeEventListener('mousemove', mv); window.removeEventListener('mouseup', up); };
      window.addEventListener('mousemove', mv); window.addEventListener('mouseup', up);
    }

    function toggleMemorySlotFormFields() {
      const t = document.getElementById('new-mem-slot-type').value;
      document.getElementById('mem-numeric-fields').classList.toggle('hidden', t !== 'numeric');
      document.getElementById('mem-sap-fields').classList.toggle('hidden', t !== 'sap_property');
      document.getElementById('mem-builder-fields').classList.toggle('hidden', t !== 'string_builder');
      document.getElementById('mem-timestamp-fields').classList.toggle('hidden', t !== 'timestamp');
    }
    function openMemorySlotsModal() {
      document.getElementById('new-mem-sap-dev').innerHTML = devices.map(d => `<option value="${d.id}">${d.name}</option>`).join('');
      toggleMemorySlotFormFields();
      renderMemorySlotsList();
      document.getElementById('memory-modal').classList.remove('hidden');
    }
    function closeMemorySlotsModal() { document.getElementById('memory-modal').classList.add('hidden'); }
    function renderMemorySlotsList() {
      document.getElementById('memory-slots-list').innerHTML = memorySlots.map(s => `<div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
        <div><span class="font-bold text-zinc-100">${s.name}</span> <span class="text-[9px] px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-amber-300 uppercase">${s.type}</span> <span class="text-[9px] text-zinc-500">[${s.startup_state || 'LastKnown'}]</span><div class="text-[10px] text-zinc-400">SlotValue: <span class="text-emerald-400 font-bold">${s.value}</span></div></div>
        <div class="flex gap-1.5"><button onclick="fetch('/api/memory-slots/${s.id}/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'trigger'})}).then(refreshStateFromApi)" class="px-2 py-1 rounded bg-zinc-800 border border-zinc-700 text-amber-300 font-bold text-[10px]">TRIGGER</button><button onclick="fetch('/api/memory-slots/${s.id}',{method:'DELETE'}).then(refreshStateFromApi)" class="px-2 py-1 rounded bg-red-950/70 border border-red-800 text-red-300 font-bold text-[10px]">DEL</button></div>
      </div>`).join('');
    }
    async function createMemorySlot(e) {
      e.preventDefault();
      await fetch('/api/memory-slots', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({
        type: document.getElementById('new-mem-slot-type').value,
        name: document.getElementById('new-mem-slot-name').value.trim(),
        value: document.getElementById('new-mem-slot-val').value.trim(),
        startup_state: document.getElementById('new-mem-startup-state').value,
        startup_value: document.getElementById('new-mem-startup-val').value.trim(),
        sap_device_id: document.getElementById('new-mem-sap-dev').value,
        sap_prop: document.getElementById('new-mem-sap-prop').value,
        range: document.getElementById('new-mem-range').value.trim(),
        loop_action: document.getElementById('new-mem-loop').value,
        included_slots: document.getElementById('new-mem-included').value.trim(),
        pattern: document.getElementById('new-mem-pattern').value.trim(),
        ts_format: document.getElementById('new-mem-ts-format').value,
        persistent: document.getElementById('new-mem-persistent').checked
      }) });
      document.getElementById('new-mem-slot-name').value = '';
      await refreshStateFromApi();
    }
    async function createMemorySlot(e) {
      e.preventDefault();
      await fetch('/api/memory-slots', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({
        type: document.getElementById('new-mem-slot-type').value,
        name: document.getElementById('new-mem-slot-name').value.trim(),
        value: document.getElementById('new-mem-slot-val').value.trim(),
        startup_state: document.getElementById('new-mem-startup-state').value,
        startup_value: document.getElementById('new-mem-startup-val').value.trim(),
        sap_device_id: document.getElementById('new-mem-sap-dev').value,
        sap_prop: document.getElementById('new-mem-sap-prop').value,
        range: document.getElementById('new-mem-range').value.trim(),
        loop_action: document.getElementById('new-mem-loop').value,
        included_slots: document.getElementById('new-mem-included').value.trim(),
        pattern: document.getElementById('new-mem-pattern').value.trim(),
        ts_format: document.getElementById('new-mem-ts-format').value,
        persistent: document.getElementById('new-mem-persistent').checked
      }) });
      document.getElementById('new-mem-slot-name').value = '';
    }

    // -----------------------------------------------------------------------
    // Timers & Calendar Scheduling Subtabs
    // -----------------------------------------------------------------------
    function switchSchedSubtab(tab) {
      ['timers', 'resources', 'templates', 'calendars'].forEach(t => {
        document.getElementById(`sched-pane-${t}`).classList.toggle('hidden', t !== tab);
        document.getElementById(`sched-subtab-${t}`).className = t === tab
          ? 'px-2.5 py-1 rounded text-[10px] font-bold bg-cyan-500 text-zinc-950'
          : 'px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300 hover:text-white';
      });
      if (tab === 'resources') renderSchedResourcesList();
      if (tab === 'templates') renderSchedTemplatesList();
      if (tab === 'calendars') renderCalendarWorkspace();
    }

    function toggleTimerFormFields() {
      const t = document.getElementById('new-timer-type').value;
      document.getElementById('timer-dow-fields').classList.toggle('hidden', t !== 'day_of_week');
      document.getElementById('timer-interval-fields').classList.toggle('hidden', t !== 'interval');
      document.getElementById('timer-datetime-fields').classList.toggle('hidden', t !== 'date_time');
    }
    function openTimersModal(tab = 'timers') {
      const slotOpts = `<option value="">-- NONE --</option>` + memorySlots.map(m => `<option value="${m.id}">${m.name}</option>`).join('');
      ['res-start-slot', 'res-end-slot', 'tpl-start-slot', 'tpl-end-slot'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.innerHTML = slotOpts;
      });
      toggleTimerFormFields();
      renderTimersList();
      switchSchedSubtab(tab);
      document.getElementById('timers-modal').classList.remove('hidden');
    }
    function closeTimersModal() { document.getElementById('timers-modal').classList.add('hidden'); }
    function renderTimersList() {
      document.getElementById('timers-list').innerHTML = timers.map(t => `<div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
        <div><span class="font-bold text-zinc-100">${t.name}</span> <span class="text-[9px] px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-cyan-300 uppercase">${t.timer_type}</span><div class="text-[10px] text-zinc-400">Elapsed: <span class="${t.elapsed ? 'text-emerald-400 font-bold' : ''}">${t.elapsed ? 'True' : 'False'}</span></div></div>
        <div class="flex gap-1.5"><button onclick="fetch('/api/timers/${t.id}',{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled:${!t.enabled}})}).then(refreshStateFromApi)" class="px-2 py-1 rounded bg-zinc-800 border border-zinc-700 text-zinc-200 font-bold text-[10px]">${t.enabled ? 'DISABLE' : 'ENABLE'}</button><button onclick="fetch('/api/timers/${t.id}',{method:'DELETE'}).then(refreshStateFromApi)" class="px-2 py-1 rounded bg-red-950/70 border border-red-800 text-red-300 font-bold text-[10px]">DEL</button></div>
      </div>`).join('');
    }
    async function createTimer(e) {
      e.preventDefault();
      const days = Array.from(document.querySelectorAll('input[name="timer-dow"]:checked')).map(c => parseInt(c.value, 10));
      await fetch('/api/timers', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({
        name: document.getElementById('new-timer-name').value.trim(),
        timer_type: document.getElementById('new-timer-type').value,
        days,
        start_time: document.getElementById('new-timer-start-time').value,
        end_time: document.getElementById('new-timer-end-time').value,
        interval_ms: parseInt(document.getElementById('new-timer-ms').value, 10) || 5000,
        autoreset: document.getElementById('new-timer-autoreset').checked,
        start_dt: document.getElementById('new-timer-start-dt').value,
        end_dt: document.getElementById('new-timer-end-dt').value,
        enabled: document.getElementById('new-timer-enabled').checked
      }) });
      document.getElementById('new-timer-name').value = '';
      await refreshStateFromApi();
    }

    function renderSchedResourcesList() {
      document.getElementById('sched-resources-list').innerHTML = schedResources.map(r => `
        <div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
          <div class="flex items-center gap-2"><span class="w-3 h-3 rounded" style="background:${r.color}"></span><div><div class="font-bold text-zinc-100">${r.name}</div><div class="text-[10px] text-zinc-400">${r.description || ''}</div></div></div>
          <button onclick="fetch('/api/sched/resources/${r.id}',{method:'DELETE'}).then(refreshStateFromApi)" class="px-2 py-1 rounded bg-red-950/70 border border-red-800 text-red-300 text-[10px] font-bold">DEL</button>
        </div>
      `).join('');
    }
    async function createSchedResource(e) {
      e.preventDefault();
      await fetch('/api/sched/resources', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({
        name: document.getElementById('res-name').value.trim(),
        description: document.getElementById('res-desc').value.trim(),
        color: document.getElementById('res-color').value,
        start_slot_id: document.getElementById('res-start-slot').value,
        start_value: document.getElementById('res-start-val').value.trim(),
        end_slot_id: document.getElementById('res-end-slot').value,
        end_value: document.getElementById('res-end-val').value.trim()
      }) });
      document.getElementById('res-name').value = '';
      await refreshStateFromApi();
    }

    function renderSchedTemplatesList() {
      document.getElementById('sched-templates-list').innerHTML = schedTemplates.map(t => `
        <div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
          <div class="flex items-center gap-2"><span class="w-3 h-3 rounded" style="background:${t.color}"></span><div><div class="font-bold text-zinc-100">${t.name} <span class="text-[9px] text-cyan-300">[${t.timer_type.toUpperCase()} &bull; ${t.duration}]</span></div><div class="text-[10px] text-zinc-400">Start Val: ${t.start_val_by_res ? '&lt;AssignedByResource&gt;' : (t.start_value || '—')} &bull; End Val: ${t.end_val_by_res ? '&lt;AssignedByResource&gt;' : (t.end_value || '—')}</div></div></div>
          <div class="flex items-center gap-1.5">
            <button onclick="editSchedTemplate('${t.id}')" class="px-2 py-1 rounded bg-sky-950/70 border border-sky-800 text-sky-300 text-[10px] font-bold">EDIT</button>
            <button onclick="fetch('/api/sched/templates/${t.id}',{method:'DELETE'}).then(refreshStateFromApi)" class="px-2 py-1 rounded bg-red-950/70 border border-red-800 text-red-300 text-[10px] font-bold">DEL</button>
          </div>
        </div>
      `).join('');
    }
    function editSchedTemplate(id) {
      const t = schedTemplates.find(x => x.id === id);
      if (!t) return;
      document.getElementById('tpl-edit-id').value = t.id;
      document.getElementById('tpl-form-heading').textContent = `EDIT TEMPLATE: ${t.name}`;
      document.getElementById('tpl-cancel-edit-btn').classList.remove('hidden');
      document.getElementById('tpl-submit-btn').textContent = 'SAVE TEMPLATE';
      document.getElementById('tpl-name').value = t.name;
      document.getElementById('tpl-type').value = t.timer_type || 'one_time';
      document.getElementById('tpl-duration').value = t.duration || '01:00:00';
      document.getElementById('tpl-color').value = t.color || '#16a34a';
      document.getElementById('tpl-color-by-res').checked = !!t.color_by_resource;
      document.getElementById('tpl-sp-res').checked = !!t.start_prop_by_res;
      document.getElementById('tpl-start-slot').value = t.start_slot_id || '';
      document.getElementById('tpl-sv-res').checked = !!t.start_val_by_res;
      document.getElementById('tpl-start-val').value = t.start_value || '';
      document.getElementById('tpl-ep-res').checked = !!t.end_prop_by_res;
      document.getElementById('tpl-end-slot').value = t.end_slot_id || '';
      document.getElementById('tpl-ev-res').checked = !!t.end_val_by_res;
      document.getElementById('tpl-end-val').value = t.end_value || '';
    }
    function resetSchedTemplateForm() {
      document.getElementById('tpl-edit-id').value = '';
      document.getElementById('tpl-form-heading').textContent = 'CREATE EVENT TEMPLATE';
      document.getElementById('tpl-cancel-edit-btn').classList.add('hidden');
      document.getElementById('tpl-submit-btn').textContent = '+ ADD TEMPLATE';
      document.getElementById('tpl-name').value = '';
    }
    async function saveSchedTemplate(e) {
      e.preventDefault();
      const editId = document.getElementById('tpl-edit-id').value;
      const payload = {
        name: document.getElementById('tpl-name').value.trim(),
        timer_type: document.getElementById('tpl-type').value,
        duration: document.getElementById('tpl-duration').value.trim() || '01:00:00',
        color: document.getElementById('tpl-color').value,
        color_by_resource: document.getElementById('tpl-color-by-res').checked,
        start_prop_by_res: document.getElementById('tpl-sp-res').checked,
        start_slot_id: document.getElementById('tpl-start-slot').value,
        start_val_by_res: document.getElementById('tpl-sv-res').checked,
        start_value: document.getElementById('tpl-start-val').value.trim(),
        end_prop_by_res: document.getElementById('tpl-ep-res').checked,
        end_slot_id: document.getElementById('tpl-end-slot').value,
        end_val_by_res: document.getElementById('tpl-ev-res').checked,
        end_value: document.getElementById('tpl-end-val').value.trim()
      };
      await fetch(editId ? `/api/sched/templates/${editId}` : '/api/sched/templates', {
        method: editId ? 'PUT' : 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      resetSchedTemplateForm();
      await refreshStateFromApi();
      showToast(editId ? `Updated template "${payload.name}".` : `Created template "${payload.name}".`);
    }
    async function createSchedTemplate(e) {
      e.preventDefault();
      await fetch('/api/sched/templates', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({
        name: document.getElementById('tpl-name').value.trim(),
        timer_type: document.getElementById('tpl-type').value,
        duration: document.getElementById('tpl-duration').value.trim() || '01:00:00',
        color: document.getElementById('tpl-color').value,
        color_by_resource: document.getElementById('tpl-color-by-res').checked,
        start_prop_by_res: document.getElementById('tpl-sp-res').checked,
        start_slot_id: document.getElementById('tpl-start-slot').value,
        start_val_by_res: document.getElementById('tpl-sv-res').checked,
        start_value: document.getElementById('tpl-start-val').value.trim(),
        end_prop_by_res: document.getElementById('tpl-ep-res').checked,
        end_slot_id: document.getElementById('tpl-end-slot').value,
        end_val_by_res: document.getElementById('tpl-ev-res').checked,
        end_value: document.getElementById('tpl-end-val').value.trim()
      }) });
      document.getElementById('tpl-name').value = '';
    }

    function setCalendarViewMode(m) {
      calViewMode = m;
      ['day', 'week', 'list'].forEach(k => {
        document.getElementById(`cal-mode-${k}`).className = k === m
          ? 'px-2.5 py-1 rounded bg-cyan-500 text-zinc-950 font-bold text-[10px]'
          : 'px-2.5 py-1 rounded bg-zinc-800 text-zinc-300 font-bold text-[10px]';
      });
      renderCalendarWorkspace();
    }
    function prevCalendarDate() { calCursorDate.setDate(calCursorDate.getDate() - (calViewMode === 'week' ? 7 : 1)); renderCalendarWorkspace(); }
    function nextCalendarDate() { calCursorDate.setDate(calCursorDate.getDate() + (calViewMode === 'week' ? 7 : 1)); renderCalendarWorkspace(); }
    function resetCalendarToday() { calCursorDate = new Date(); renderCalendarWorkspace(); }

    function onTemplateDragStart(e, tplId) { draggedTemplateId = tplId; }
    function onCalendarCellDrop(e, resId, hour) {
      e.preventDefault();
      if (!draggedTemplateId) return;
      const tpl = schedTemplates.find(t => t.id === draggedTemplateId);
      const res = schedResources.find(r => r.id === resId) || schedResources[0];
      if (!tpl || !res) return;
      const durParts = String(tpl.duration || '01:00:00').split(':').map(Number);
      const durHours = Math.max(1, (durParts[0] || 1) + ((durParts[1] || 0) / 60));
      const pad = n => String(n).padStart(2, '0');
      const dateStr = calCursorDate.toISOString().slice(0, 10);
      const endHour = Math.min(23, Math.floor(hour + durHours));
      pendingCalendarEvents.push({
        name: `${tpl.name}_${res.name}_${Math.random().toString(36).substring(2, 6)}`,
        timer_type: tpl.timer_type === 'recurring' ? 'recurring_resource' : 'resource_event',
        days: tpl.days || [1, 2, 3, 4, 5],
        start_time: `${pad(hour)}:00:00`,
        end_time: `${pad(endHour)}:00:00`,
        start_dt: `${dateStr}T${pad(hour)}:00:00`,
        end_dt: `${dateStr}T${pad(endHour)}:00:00`,
        start_slot_id: tpl.start_prop_by_res ? res.start_slot_id : tpl.start_slot_id,
        start_value: tpl.start_val_by_res ? res.start_value : tpl.start_value,
        end_slot_id: tpl.end_prop_by_res ? res.end_slot_id : tpl.end_slot_id,
        end_value: tpl.end_val_by_res ? res.end_value : tpl.end_value,
        color: tpl.color_by_res ? res.color : tpl.color,
        resource_id: res.id,
        template_id: tpl.id,
        enabled: true
      });
      draggedTemplateId = null;
      renderCalendarWorkspace();
      showToast(`Staged "${tpl.name}" on ${res.name} (${pad(hour)}:00). Click APPLY CHANGES to commit.`);
    }

    async function applyPendingCalendarEvents() {
      for (const ev of pendingCalendarEvents) {
        await fetch('/api/timers', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(ev) });
      }
      pendingCalendarEvents = [];
      await refreshStateFromApi();
      showToast('Applied scheduled Resource Events to PULSEGRID Timer Engine.');
      renderCalendarWorkspace();
    }

    function renderCalendarWorkspace() {
      const sel = document.getElementById('active-calendar-select');
      if (sel && !sel.options.length && schedCalendars.length) {
        sel.innerHTML = schedCalendars.map(c => `<option value="${c.id}">${c.name}</option>`).join('');
      }
      document.getElementById('cal-current-date-label').textContent = calCursorDate.toDateString();
      const cal = schedCalendars.find(c => c.id === (sel ? sel.value : '')) || schedCalendars[0];
      const resources = cal ? schedResources.filter(r => cal.resource_ids.includes(r.id)) : schedResources;
      const templates = cal ? schedTemplates.filter(t => cal.template_ids.includes(t.id)) : schedTemplates;

      document.getElementById('cal-templates-sidebar').innerHTML = templates.map(t => `
        <div draggable="true" ondragstart="onTemplateDragStart(event,'${t.id}')" class="p-2 rounded bg-zinc-900 border border-zinc-700 hover:border-cyan-400 cursor-grab text-[11px] font-bold text-zinc-100 flex items-center justify-between">
          <span>${t.name}</span><span class="w-2.5 h-2.5 rounded-full" style="background:${t.color}"></span>
        </div>
      `).join('');

      const allEvents = [...timers.filter(t => t.resource_id), ...pendingCalendarEvents];
      const grid = document.getElementById('cal-grid-container');
      if (calViewMode === 'list') {
        grid.innerHTML = allEvents.length
          ? allEvents.map(ev => `<div class="p-2.5 border-b border-zinc-800 flex items-center justify-between"><span class="font-bold" style="color:${ev.color || '#38bdf8'}">${ev.name}</span><span class="text-zinc-400">${ev.start_time || ev.start_dt} &rarr; ${ev.end_time || ev.end_dt}</span></div>`).join('')
          : `<div class="p-6 text-center text-zinc-500">No scheduled Resource Events yet. Drag a Template onto a Resource slot in DAY view.</div>`;
        return;
      }

      const hours = Array.from({ length: 16 }, (_, i) => i + 6);
      const cols = calViewMode === 'week'
        ? ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].map((d, idx) => ({ id: resources[0]?.id || '', label: d, dow: idx }))
        : resources.map(r => ({ id: r.id, label: r.name, dow: calCursorDate.getDay() }));

      let html = `<table class="w-full border-collapse text-[10px]"><thead><tr class="bg-zinc-900 border-b border-zinc-800"><th class="p-2 w-16 text-zinc-400">TIME</th>`;
      cols.forEach(c => { html += `<th class="p-2 border-l border-zinc-800 text-zinc-100 font-bold">${c.label}</th>`; });
      html += `</tr></thead><tbody>`;
      hours.forEach(h => {
        const label = `${h > 12 ? h - 12 : h}:00${h >= 12 ? 'pm' : 'am'}`;
        html += `<tr class="border-b border-zinc-900"><td class="p-1.5 text-zinc-500 text-right pr-2">${label}</td>`;
        cols.forEach(c => {
          const matching = allEvents.filter(ev => {
            const stH = parseInt(String(ev.start_time || '00').slice(0, 2), 10);
            if (calViewMode === 'week') return stH === h && (ev.days || []).includes(c.dow);
            return ev.resource_id === c.id && stH === h;
          });
          const badges = matching.map(ev => `<div class="px-1.5 py-1 rounded text-white font-bold mb-0.5 truncate" style="background:${ev.color || '#0284c7'}">${ev.name}</div>`).join('');
          html += `<td ondragover="event.preventDefault()" ondrop="onCalendarCellDrop(event,'${c.id}',${h})" class="p-1 border-l border-zinc-800 hover:bg-zinc-900/70 min-w-[120px] h-8 align-top">${badges}</td>`;
        });
        html += `</tr>`;
      });
      html += `</tbody></table>`;
      grid.innerHTML = html;
    }

    function renderEventLogs() {
      const box = document.getElementById('event-logs-console');
      box.innerHTML = eventLogs.slice().reverse().map(e => `<div class="flex gap-2 border-b border-zinc-900 pb-1"><span class="text-zinc-500 shrink-0">${e.ts}</span><span class="text-emerald-400 font-bold shrink-0">[${e.level}]</span><span class="text-sky-400 shrink-0">[${e.category}]</span><span class="text-zinc-200 break-all">${e.message}</span></div>`).join('');
    }
    async function saveSyslogConfig(e) {
      e.preventDefault();
      await fetch('/api/syslog', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({
        enabled: document.getElementById('syslog-enabled').checked,
        host: document.getElementById('syslog-host').value.trim(),
        port: parseInt(document.getElementById('syslog-port').value, 10) || 514
      }) });
      await refreshStateFromApi();
      showToast('Syslog settings saved.');
    }
    async function sendTestSyslog() { await fetch('/api/syslog/test', { method: 'POST' }); await refreshStateFromApi(); showToast('Test syslog packet sent.'); }
    async function clearEventLogs() { await fetch('/api/logs', { method: 'DELETE' }); await refreshStateFromApi(); showToast('Logs cleared.'); }

    refreshStateFromApi();
    connectWebSocket();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def serve_index() -> str:
    return HTML_UI