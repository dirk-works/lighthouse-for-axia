"""
LIGHTHOUSE — Multi-Device Broadcast Signal Controller for Axia LWRP & Telos VX
Supports:
- Yellowtec Litt 5-Segment Signal Towers
- Titus Technological Laboratories BPL Series On-Air Signs via NotABotYet ON-AIR 85
- Axia LWRP GPI Logic Rules (IQx / Quasar SR / GPIO & Mixed Signal Nodes)
- Livewire RTP Audio Silence Sensor (Channel # or Direct Multicast IP)
- Telos VX LWCP Call / Line State Rules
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
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration & Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("lighthouse")

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
CONFIG_FILE = DATA_DIR / "devices.json"

DEFAULT_SEGMENT_MAP = {
    "red": 1,
    "yellow": 2,
    "green": 3,
    "blue": 4,
    "white": 5,
}

DEFAULT_SEGMENT_LABELS = {
    "red": "ON AIR",
    "yellow": "HOT MIC",
    "green": "PHONE",
    "blue": "CODEC",
    "white": "DOOR",
}

# NotABotYet ON-AIR 85 RJ45 Control IN Pinout -> Axia GPO Pins 1-4
DEFAULT_ONAIR85_PIN_MAP = {
    "in1": 1,
    "in2": 2,
    "in3": 3,
    "in4": 4,
}

# Complete 16-state truth table from NotABotYet ON-AIR 85 Manual (Table 1)
# Tuple = (In1_active, In2_active, In3_active, In4_active) where True = Grounded/Active
ONAIR85_MODES: Dict[str, dict] = {
    "off":              {"label": "Off (Standby)",    "pins": (False, False, False, False), "sim": {"mode": "off"}},
    "steady_on":        {"label": "Steady On",        "pins": (True,  False, False, False), "sim": {"mode": "solid"}},
    "flashing":         {"label": "Flashing",         "pins": (False, True,  False, False), "sim": {"mode": "flash", "on_ms": 500, "off_ms": 500}},
    "triple_flash":     {"label": "Triple Flash",     "pins": (True,  True,  False, False), "sim": {"mode": "pulse_sequence", "sequence_ms": [120, 100, 120, 100, 120, 600]}},
    "fast_flash":       {"label": "Fast Flash",       "pins": (False, False, True,  False), "sim": {"mode": "flash", "on_ms": 180, "off_ms": 180}},
    "triple_strobe":    {"label": "Triple Strobe",    "pins": (True,  False, True,  False), "sim": {"mode": "pulse_sequence", "sequence_ms": [70, 80, 70, 80, 70, 650]}},
    "half_brightness":  {"label": "Half Brightness",  "pins": (False, True,  True,  False), "sim": {"mode": "dim", "level": 0.55}},
    "quarter_bright":   {"label": "25% Brightness",   "pins": (True,  True,  True,  False), "sim": {"mode": "dim", "level": 0.30}},
    "pulse":            {"label": "Pulse",            "pins": (False, False, False, True),  "sim": {"mode": "pulse", "period_ms": 1400}},
    "heartbeat":        {"label": "Heartbeat",        "pins": (True,  False, False, True),  "sim": {"mode": "pulse_sequence", "sequence_ms": [120, 110, 140, 850]}},
    "double_pulse":     {"label": "Double Pulse",     "pins": (False, True,  False, True),  "sim": {"mode": "pulse_sequence", "sequence_ms": [180, 150, 180, 750]}},
    "around_world":     {"label": "Around the World", "pins": (True,  True,  False, True),  "sim": {"mode": "pulse_sequence", "sequence_ms": [400, 150, 200, 150, 100, 400]}},
    "slow_flash":       {"label": "Slow Flash",       "pins": (False, False, True,  True),  "sim": {"mode": "flash", "on_ms": 1000, "off_ms": 1000}},
    "blink":            {"label": "Blink",            "pins": (True,  False, True,  True),  "sim": {"mode": "pulse_sequence", "sequence_ms": [100, 1200]}},
    "crazy_flash":      {"label": "Crazy Flash",      "pins": (False, True,  True,  True),  "sim": {"mode": "pulse_sequence", "sequence_ms": [80, 70, 220, 60, 90, 140, 60, 80]}},
    "sos":              {"label": "SOS",              "pins": (True,  True,  True,  True),  "sim": {"mode": "pulse_sequence", "sequence_ms": [140, 120, 140, 120, 140, 320, 420, 120, 420, 120, 420, 320, 140, 120, 140, 120, 140, 900]}},
}

PATTERN_PRESETS: Dict[str, dict] = {
    "off": {"mode": "off"},
    "solid": {"mode": "solid"},
    "flash_slow": {"mode": "flash", "on_ms": 600, "off_ms": 600},
    "flash": {"mode": "flash", "on_ms": 250, "off_ms": 250},
    "pulse_sequence": {"mode": "pulse_sequence", "sequence_ms": [150, 100, 150, 100, 500, 1000]},
}


# ---------------------------------------------------------------------------
# Pydantic Models
# ---------------------------------------------------------------------------
class SegmentPattern(BaseModel):
    mode: str = Field("off", description="off, solid, flash, pulse_sequence, dim, pulse")
    on_ms: int = Field(500, ge=20, le=60000)
    off_ms: int = Field(500, ge=20, le=60000)
    sequence_ms: Optional[List[int]] = Field(default=None)
    level: float = Field(1.0, ge=0.0, le=1.0)
    period_ms: int = Field(1200, ge=100, le=10000)


class LogicRule(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    name: str = Field(..., min_length=1, max_length=40)
    enabled: bool = Field(default=True)
    rule_type: str = Field(..., description="'gpi', 'silence', or 'telos_vx'")
    target_segment: str = Field(default="red", description="Litt segment ('red'..'white') or 'sign' for BPL")
    pattern_key: str = Field(default="solid", description="Litt pattern key or ON-AIR 85 mode key")
    # GPI Rule fields
    source_host: Optional[str] = Field(default=None)
    source_port: int = Field(default=93, ge=1, le=65535)
    gpi_port: int = Field(default=1, ge=1, le=16)
    gpi_pin: int = Field(default=1, ge=1, le=5)
    trigger_active_low: bool = Field(default=True)
    # Livewire Silence Sensor fields
    lw_source_mode: str = Field(default="channel")
    lw_channel: int = Field(default=1001, ge=1, le=32767)
    multicast_ip: Optional[str] = Field(default=None)
    multicast_port: int = Field(default=5004, ge=1, le=65535)
    silence_threshold_db: float = Field(default=-50.0, ge=-90.0, le=0.0)
    trigger_delay_sec: float = Field(default=10.0, ge=0.5, le=600.0)
    restore_delay_sec: float = Field(default=2.0, ge=0.0, le=300.0)
    # Telos VX LWCP fields
    vx_host: Optional[str] = Field(default=None)
    vx_port: int = Field(default=20510, ge=1, le=65535)
    vx_show: str = Field(default="")
    vx_line: int = Field(default=1, ge=0, le=64)
    vx_trigger_state: str = Field(default="RINGING")


class LogicRuleCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=40)
    rule_type: str
    target_segment: str = "red"
    pattern_key: str = "solid"
    source_host: Optional[str] = None
    source_port: int = 93
    gpi_port: int = 1
    gpi_pin: int = 1
    trigger_active_low: bool = True
    lw_source_mode: str = "channel"
    lw_channel: int = 1001
    multicast_ip: Optional[str] = None
    multicast_port: int = 5004
    silence_threshold_db: float = -50.0
    trigger_delay_sec: float = 10.0
    restore_delay_sec: float = 2.0
    vx_host: Optional[str] = None
    vx_port: int = 20510
    vx_show: str = ""
    vx_line: int = 1
    vx_trigger_state: str = "RINGING"


class AlertRequest(BaseModel):
    alert_name: Optional[str] = None
    segments: Optional[Dict[str, SegmentPattern]] = None
    onair85_mode: Optional[str] = None


class DeviceConfig(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    name: str = Field(..., min_length=1, max_length=40)
    device_type: str = Field(default="litt", description="'litt' or 'titus_bpl'")
    host: str = Field(...)
    port: int = Field(default=93, ge=1, le=65535)
    gpio_port: int = Field(default=1, ge=1, le=16)
    active_low: bool = Field(default=True)
    # Litt specific
    segment_pin_map: Dict[str, int] = Field(default_factory=lambda: dict(DEFAULT_SEGMENT_MAP))
    segment_labels: Dict[str, str] = Field(default_factory=lambda: dict(DEFAULT_SEGMENT_LABELS))
    # Titus BPL + NotABotYet ON-AIR 85 specific
    onair85_pin_map: Dict[str, int] = Field(default_factory=lambda: dict(DEFAULT_ONAIR85_PIN_MAP))
    standby_blue: bool = Field(default=True, description="True = illuminate Standby Blue when sign is idle/off")
    rules: List[LogicRule] = Field(default_factory=list)


class DeviceCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=40)
    device_type: str = Field(default="litt")
    host: str = Field(..., min_length=1)
    port: int = Field(default=93, ge=1, le=65535)
    gpio_port: int = Field(default=1, ge=1, le=16)
    active_low: bool = Field(default=True)
    segment_pin_map: Optional[Dict[str, int]] = None
    segment_labels: Optional[Dict[str, str]] = None
    onair85_pin_map: Optional[Dict[str, int]] = None
    standby_blue: bool = Field(default=True)


class SegmentLabelsUpdateRequest(BaseModel):
    segment_labels: Dict[str, str]


ALERT_PRESETS: Dict[str, Dict[str, SegmentPattern]] = {
    "off": {},
    "on_air": {"red": SegmentPattern(mode="solid")},
    "mic_hot_standby": {
        "red": SegmentPattern(mode="flash", on_ms=600, off_ms=600),
        "yellow": SegmentPattern(mode="solid"),
    },
    "phone_ringing": {"green": SegmentPattern(mode="flash", on_ms=250, off_ms=250)},
    "doorbell": {"white": SegmentPattern(mode="pulse_sequence", sequence_ms=[150, 100, 150, 100, 500, 1000])},
}


# ---------------------------------------------------------------------------
# WebSocket Broadcaster
# ---------------------------------------------------------------------------
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        if not self.active_connections:
            return
        payload = json.dumps(message)
        stale = []
        for connection in self.active_connections:
            try:
                await connection.send_text(payload)
            except Exception:
                stale.append(connection)
        for conn in stale:
            self.disconnect(conn)


ws_manager = ConnectionManager()


# ---------------------------------------------------------------------------
# Livewire Multicast Audio Silence Monitor, LWRP GPI & Telos VX Subscribers
# ---------------------------------------------------------------------------
def lw_channel_to_multicast(channel: int) -> str:
    hi = (channel >> 8) & 0xFF
    lo = channel & 0xFF
    return f"239.192.{hi}.{lo}"


class LivewireSilenceWorker:
    def __init__(self, multicast_ip: str, port: int = 5004, label: str = ""):
        self.multicast_ip = multicast_ip
        self.port = port
        self.label = label or f"{multicast_ip}:{port}"
        self.current_db: float = -96.0
        self.last_packet_ts: float = 0.0
        self._task: Optional[asyncio.Task] = None
        self._sock: Optional[socket.socket] = None
        self._running = False

    def start(self):
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._listen_loop())

    async def stop(self):
        self._running = False
        if self._sock:
            try:
                self._sock.close()
            except Exception:
                pass
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _listen_loop(self):
        loop = asyncio.get_running_loop()
        while self._running:
            sock = None
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind(("0.0.0.0", self.port))
                mreq = struct.pack("4sl", socket.inet_aton(self.multicast_ip), socket.INADDR_ANY)
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
                sock.setblocking(False)
                self._sock = sock
                logger.info(f"[LW-SILENCE] Joined {self.label} ({self.multicast_ip}:{self.port})")

                while self._running:
                    data = await loop.sock_recv(sock, 2048)
                    if len(data) <= 12:
                        continue
                    pcm = data[12:]
                    if len(pcm) < 3:
                        continue
                    sum_sq = 0.0
                    counted = 0
                    for i in range(0, len(pcm) - 2, 12):
                        val = (pcm[i] << 16) | (pcm[i + 1] << 8) | pcm[i + 2]
                        if val & 0x800000:
                            val -= 0x1000000
                        norm = val / 8388608.0
                        sum_sq += norm * norm
                        counted += 1
                    if counted > 0:
                        rms = math.sqrt(sum_sq / counted)
                        self.current_db = 20.0 * math.log10(max(rms, 1e-5))
                        self.last_packet_ts = time.monotonic()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning(f"[LW-SILENCE] {self.label} socket error: {e}")
                await asyncio.sleep(3.0)
            finally:
                if sock:
                    try:
                        sock.close()
                    except Exception:
                        pass


class LwrpGpiSubscriber:
    def __init__(self, host: str, port: int = 93):
        self.host = host
        self.port = port
        self.gpi_states: Dict[int, Dict[int, bool]] = {}
        self.connected = False
        self._running = False
        self._task: Optional[asyncio.Task] = None

    def start(self):
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._read_loop())

    async def stop(self):
        self._running = False
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    def is_pin_triggered(self, gpi_port: int, pin: int, trigger_active_low: bool) -> bool:
        port_map = self.gpi_states.get(gpi_port, {})
        pin_is_low = port_map.get(pin, False)
        return pin_is_low if trigger_active_low else (not pin_is_low)

    async def _read_loop(self):
        while self._running:
            writer = None
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.host, self.port), timeout=3.0
                )
                self.connected = True
                writer.write(b"ADD GPI\r\n")
                await writer.drain()
                logger.info(f"[LWRP-GPI] Subscribed to GPI events on {self.host}:{self.port}")

                while self._running:
                    line_bytes = await reader.readline()
                    if not line_bytes:
                        break
                    line = line_bytes.decode("ascii", errors="ignore").strip()
                    if line.startswith("GPI "):
                        parts = line.split()
                        if len(parts) >= 3 and parts[1].isdigit():
                            p_num = int(parts[1])
                            mask = parts[2]
                            self.gpi_states[p_num] = {
                                idx + 1: (ch.lower() == "l")
                                for idx, ch in enumerate(mask[:5])
                            }
            except asyncio.CancelledError:
                break
            except Exception:
                self.connected = False
                await asyncio.sleep(3.0)
            finally:
                self.connected = False
                if writer:
                    try:
                        writer.close()
                    except Exception:
                        pass


class TelosVxLwcpSubscriber:
    def __init__(self, host: str, port: int = 20510, show_name: str = ""):
        self.host = host
        self.port = port
        self.show_name = show_name.strip()
        self.line_states: Dict[int, str] = {}
        self.connected = False
        self._running = False
        self._task: Optional[asyncio.Task] = None

    def start(self):
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._read_loop())

    async def stop(self):
        self._running = False
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    def is_line_in_state(self, line_num: int, target_state: str) -> bool:
        target = target_state.upper()
        if line_num == 0:
            return any(st == target for st in self.line_states.values())
        return self.line_states.get(line_num, "IDLE") == target

    async def _read_loop(self):
        while self._running:
            writer = None
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.host, self.port), timeout=3.0
                )
                self.connected = True
                if self.show_name:
                    writer.write(f'SELECT show="{self.show_name}"\r\n'.encode("ascii"))
                writer.write(b"EVENT line state\r\n")
                writer.write(b"GET line state\r\n")
                await writer.drain()
                logger.info(
                    f"[TELOS-VX] Connected to {self.host}:{self.port} (Show: '{self.show_name or 'DEFAULT'}')"
                )

                while self._running:
                    line_bytes = await reader.readline()
                    if not line_bytes:
                        break
                    line = line_bytes.decode("ascii", errors="ignore").strip()
                    m = re.search(r"line#(\d+)\s+state=\"?([A-Za-z0-9_]+)\"?", line)
                    if m:
                        l_idx = int(m.group(1))
                        l_state = m.group(2).upper()
                        self.line_states[l_idx] = l_state
            except asyncio.CancelledError:
                break
            except Exception:
                self.connected = False
                await asyncio.sleep(3.0)
            finally:
                self.connected = False
                if writer:
                    try:
                        writer.close()
                    except Exception:
                        pass


# ---------------------------------------------------------------------------
# Axia LWRP Device Driver (Supports Yellowtec Litt & Titus BPL / ON-AIR 85)
# ---------------------------------------------------------------------------
class AxiaLittDriver:
    def __init__(self, config: DeviceConfig):
        self.config = config
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self._conn_lock = asyncio.Lock()
        self._reconnect_task: Optional[asyncio.Task] = None
        self._rule_eval_task: Optional[asyncio.Task] = None

        self.pin_states: Dict[int, bool] = {pin: False for pin in range(1, 6)}
        self.segment_states: Dict[str, bool] = {seg: False for seg in self.config.segment_pin_map}
        self.active_tasks: Dict[str, asyncio.Task] = {}
        self.current_alert: str = "off"

        # Titus BPL + ON-AIR 85 runtime state
        self.onair85_mode: str = "off"
        self.manual_onair85_mode: str = "off"
        self.sign_active: bool = False  # Visual instantaneous state for live BPL preview

        self.manual_patterns: Dict[str, SegmentPattern] = {
            seg: SegmentPattern(mode="off") for seg in self.config.segment_pin_map
        }
        self.current_patterns: Dict[str, SegmentPattern] = {
            seg: SegmentPattern(mode="off") for seg in self.config.segment_pin_map
        }
        self.rule_runtime: Dict[str, dict] = {}
        self.last_error: Optional[str] = None
        self._running = True

    @property
    def connected(self) -> bool:
        return self.writer is not None and not self.writer.is_closing()

    def get_snapshot(self) -> dict:
        rules_out = []
        for r in self.config.rules:
            rt = self.rule_runtime.get(r.id, {})
            r_dict = r.model_dump()
            r_dict["active"] = bool(rt.get("active", False))
            r_dict["current_db"] = rt.get("current_db")
            r_dict["silent_for_sec"] = round(rt.get("silent_for_sec", 0.0), 1)
            rules_out.append(r_dict)

        return {
            "id": self.config.id,
            "name": self.config.name,
            "device_type": self.config.device_type,
            "host": self.config.host,
            "port": self.config.port,
            "gpio_port": self.config.gpio_port,
            "active_low": self.config.active_low,
            "segment_pin_map": self.config.segment_pin_map,
            "segment_labels": self.config.segment_labels,
            "onair85_pin_map": self.config.onair85_pin_map,
            "standby_blue": self.config.standby_blue,
            "onair85_mode": self.onair85_mode,
            "sign_active": self.sign_active,
            "connected": self.connected,
            "last_error": self.last_error,
            "current_alert": self.current_alert,
            "segment_states": dict(self.segment_states),
            "pin_states": dict(self.pin_states),
            "patterns": {k: v.model_dump() for k, v in self.current_patterns.items()},
            "rules": rules_out,
        }

    async def start(self):
        await self.connect()
        if self.config.device_type == "titus_bpl":
            await self.apply_onair85_mode("off", alert_label="off", is_manual=True)
        else:
            await self.apply_patterns(ALERT_PRESETS["off"], alert_label="off", is_manual=True)
        self._reconnect_task = asyncio.create_task(self._keepalive_loop())
        self._rule_eval_task = asyncio.create_task(self._rule_evaluation_loop())

    async def _keepalive_loop(self):
        while self._running:
            await asyncio.sleep(5.0)
            if not self.connected and self._running:
                await self.connect()
                if self.connected:
                    await self._flush_gpo_state()

    def _evaluate_single_rule(self, rule: LogicRule, now: float) -> tuple[bool, bool]:
        """Returns (triggered, state_changed)."""
        rt = self.rule_runtime.setdefault(rule.id, {
            "active": False,
            "silence_start": None,
            "audio_return_start": None,
            "current_db": None,
            "silent_for_sec": 0.0,
        })

        if not rule.enabled:
            changed = rt["active"]
            rt["active"] = False
            return False, changed

        triggered = False
        if rule.rule_type == "gpi":
            target_host = (rule.source_host or self.config.host).strip()
            sub = registry.get_or_create_gpi_subscriber(target_host, rule.source_port)
            triggered = sub.is_pin_triggered(
                rule.gpi_port, rule.gpi_pin, rule.trigger_active_low
            )
        elif rule.rule_type == "silence":
            if rule.lw_source_mode == "multicast" and rule.multicast_ip:
                m_ip = rule.multicast_ip.strip()
                m_port = rule.multicast_port
                lbl = f"{m_ip}:{m_port}"
            else:
                m_ip = lw_channel_to_multicast(rule.lw_channel)
                m_port = 5004
                lbl = f"LW Ch {rule.lw_channel}"
            worker = registry.get_or_create_silence_worker(m_ip, m_port, lbl)
            rt["current_db"] = round(worker.current_db, 1)
            no_stream = (now - worker.last_packet_ts) > 1.5
            is_silent_now = no_stream or (worker.current_db < rule.silence_threshold_db)

            if is_silent_now:
                rt["audio_return_start"] = None
                if rt["silence_start"] is None:
                    rt["silence_start"] = now
                elapsed_silence = now - rt["silence_start"]
                rt["silent_for_sec"] = elapsed_silence
                triggered = True if elapsed_silence >= rule.trigger_delay_sec else rt["active"]
            else:
                rt["silence_start"] = None
                rt["silent_for_sec"] = 0.0
                if rt["active"]:
                    if rt["audio_return_start"] is None:
                        rt["audio_return_start"] = now
                    triggered = (now - rt["audio_return_start"]) < rule.restore_delay_sec
                else:
                    triggered = False
        elif rule.rule_type == "telos_vx" and rule.vx_host:
            vx_sub = registry.get_or_create_vx_subscriber(
                rule.vx_host.strip(), rule.vx_port, rule.vx_show
            )
            triggered = vx_sub.is_line_in_state(rule.vx_line, rule.vx_trigger_state)

        changed = (triggered != rt["active"])
        rt["active"] = triggered
        return triggered, changed

    async def _rule_evaluation_loop(self):
        while self._running:
            await asyncio.sleep(0.2)
            if not self.config.rules:
                continue

            now = time.monotonic()

            if self.config.device_type == "titus_bpl":
                target_mode = self.manual_onair85_mode
                active_names: List[str] = []
                any_changed = False
                for rule in self.config.rules:
                    trig, chg = self._evaluate_single_rule(rule, now)
                    if chg:
                        any_changed = True
                    if trig:
                        target_mode = rule.pattern_key if rule.pattern_key in ONAIR85_MODES else "steady_on"
                        active_names.append(rule.name)

                if target_mode != self.onair85_mode or any_changed:
                    lbl = " + ".join(active_names) if active_names else (
                        "off" if target_mode == "off" else self.current_alert
                    )
                    await self.apply_onair85_mode(target_mode, alert_label=lbl, is_manual=False)
            else:
                effective_patterns: Dict[str, SegmentPattern] = {
                    seg: SegmentPattern(**pat.model_dump())
                    for seg, pat in self.manual_patterns.items()
                }
                active_rule_names: List[str] = []
                state_changed = False

                for rule in self.config.rules:
                    trig, chg = self._evaluate_single_rule(rule, now)
                    if chg:
                        state_changed = True
                    if trig and rule.target_segment in effective_patterns:
                        pat_cfg = PATTERN_PRESETS.get(rule.pattern_key, {"mode": "solid"})
                        effective_patterns[rule.target_segment] = SegmentPattern(**pat_cfg)
                        active_rule_names.append(rule.name)

                patterns_differ = any(
                    effective_patterns[s].model_dump() != self.current_patterns[s].model_dump()
                    for s in self.config.segment_pin_map
                )
                if patterns_differ or state_changed:
                    label = " + ".join(active_rule_names) if active_rule_names else self.current_alert
                    if not active_rule_names and all(p.mode == "off" for p in effective_patterns.values()):
                        label = "off"
                    await self.apply_patterns(effective_patterns, alert_label=label, is_manual=False)

    async def connect(self):
        async with self._conn_lock:
            if self.connected:
                return
            try:
                self.reader, self.writer = await asyncio.wait_for(
                    asyncio.open_connection(self.config.host, self.config.port), timeout=2.5
                )
                try:
                    await asyncio.wait_for(self.reader.read(1024), timeout=0.3)
                except asyncio.TimeoutError:
                    pass
                self.last_error = None
                logger.info(f"[{self.config.name}] Connected to Axia LWRP at {self.config.host}:{self.config.port}")
                await ws_manager.broadcast({"type": "device_update", "device": self.get_snapshot()})
            except Exception as e:
                self.last_error = str(e)
                self.writer = None
                self.reader = None
                await ws_manager.broadcast({"type": "device_update", "device": self.get_snapshot()})

    async def disconnect(self):
        self._running = False
        if self._reconnect_task:
            self._reconnect_task.cancel()
        if self._rule_eval_task:
            self._rule_eval_task.cancel()
        await self.stop_all_tasks()
        for pin in self.pin_states:
            self.pin_states[pin] = False
        for seg in self.segment_states:
            self.segment_states[seg] = False
        self.sign_active = False
        await self._flush_gpo_state()

        if self.writer:
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except Exception:
                pass
            self.writer = None
            logger.info(f"[{self.config.name}] Disconnected.")

    def _format_lwrp_gpo_command(self) -> str:
        chars = []
        for pin in range(1, 6):
            is_on = self.pin_states.get(pin, False)
            if self.config.active_low:
                chars.append("l" if is_on else "H")
            else:
                chars.append("h" if is_on else "L")
        return f"GPO {self.config.gpio_port} {''.join(chars)}\r\n"

    async def _flush_gpo_state(self):
        cmd = self._format_lwrp_gpo_command()
        if not self.connected:
            return

        async with self._conn_lock:
            try:
                self.writer.write(cmd.encode("ascii"))
                await self.writer.drain()
            except Exception as e:
                logger.error(f"[{self.config.name}] LWRP write error ({e}), marking offline.")
                self.last_error = str(e)
                self.writer = None
                await ws_manager.broadcast({"type": "device_update", "device": self.get_snapshot()})

    async def _set_segment_state(self, segment: str, pin: int, state: bool):
        changed = (
            self.pin_states.get(pin) != state
            or self.segment_states.get(segment) != state
        )
        if changed:
            self.pin_states[pin] = state
            self.segment_states[segment] = state
            await self._flush_gpo_state()
            await ws_manager.broadcast({
                "type": "segment_tick",
                "device_id": self.config.id,
                "segment_states": dict(self.segment_states),
                "connected": self.connected,
            })

    async def _set_sign_visual_state(self, is_lit: bool):
        if self.sign_active != is_lit:
            self.sign_active = is_lit
            await ws_manager.broadcast({
                "type": "sign_tick",
                "device_id": self.config.id,
                "sign_active": self.sign_active,
                "onair85_mode": self.onair85_mode,
                "connected": self.connected,
            })

    async def stop_all_tasks(self):
        for task in self.active_tasks.values():
            task.cancel()
        if self.active_tasks:
            await asyncio.gather(*self.active_tasks.values(), return_exceptions=True)
        self.active_tasks.clear()

    async def _run_visual_simulator(self, sim_cfg: dict, callback):
        """Drives live UI preview timing for either a Litt segment or a BPL sign."""
        try:
            mode = sim_cfg.get("mode", "off")
            if mode == "off":
                await callback(False)
            elif mode in ("solid", "dim", "pulse"):
                await callback(True)
            elif mode == "flash":
                on_s = sim_cfg.get("on_ms", 500) / 1000.0
                off_s = sim_cfg.get("off_ms", 500) / 1000.0
                while True:
                    await callback(True)
                    await asyncio.sleep(on_s)
                    await callback(False)
                    await asyncio.sleep(off_s)
            elif mode == "pulse_sequence":
                seq = sim_cfg.get("sequence_ms") or [250, 250]
                idx = 0
                while True:
                    await callback(idx % 2 == 0)
                    await asyncio.sleep(seq[idx % len(seq)] / 1000.0)
                    idx += 1
        except asyncio.CancelledError:
            pass

    async def apply_onair85_mode(
        self,
        mode_key: str,
        alert_label: str = "off",
        is_manual: bool = True,
    ):
        """Sets the 4-bit In1..In4 binary state for NotABotYet ON-AIR 85 and updates BPL preview."""
        await self.stop_all_tasks()

        if mode_key not in ONAIR85_MODES:
            mode_key = "off"

        if is_manual:
            self.manual_onair85_mode = mode_key

        self.onair85_mode = mode_key
        self.current_alert = alert_label

        mode_def = ONAIR85_MODES[mode_key]
        in1, in2, in3, in4 = mode_def["pins"]
        pmap = self.config.onair85_pin_map or DEFAULT_ONAIR85_PIN_MAP

        # Reset all 5 pins then apply the 4 ON-AIR 85 control inputs
        for p in range(1, 6):
            self.pin_states[p] = False
        self.pin_states[pmap.get("in1", 1)] = in1
        self.pin_states[pmap.get("in2", 2)] = in2
        self.pin_states[pmap.get("in3", 3)] = in3
        self.pin_states[pmap.get("in4", 4)] = in4

        await self._flush_gpo_state()

        # Start visual simulator for the Titus BPL sign preview
        sim_cfg = mode_def["sim"]
        self.active_tasks["sign"] = asyncio.create_task(
            self._run_visual_simulator(sim_cfg, self._set_sign_visual_state)
        )

        await ws_manager.broadcast({"type": "device_update", "device": self.get_snapshot()})

    async def apply_patterns(
        self,
        patterns: Dict[str, SegmentPattern],
        alert_label: str = "custom",
        is_manual: bool = True,
    ):
        await self.stop_all_tasks()

        full_patterns: Dict[str, SegmentPattern] = {
            seg: patterns.get(seg, SegmentPattern(mode="off"))
            for seg in self.config.segment_pin_map
        }

        if is_manual:
            self.manual_patterns = {
                seg: SegmentPattern(**pat.model_dump())
                for seg, pat in full_patterns.items()
            }

        self.current_alert = alert_label
        self.current_patterns = full_patterns

        for segment, pattern in full_patterns.items():
            pin = self.config.segment_pin_map.get(segment)
            if pin is None:
                continue
            sim_cfg = pattern.model_dump()
            task = asyncio.create_task(
                self._run_visual_simulator(
                    sim_cfg,
                    lambda st, s=segment, p=pin: self._set_segment_state(s, p, st),
                )
            )
            self.active_tasks[segment] = task

        await ws_manager.broadcast({"type": "device_update", "device": self.get_snapshot()})


# ---------------------------------------------------------------------------
# Multi-Device Registry & Persistence
# ---------------------------------------------------------------------------
class LighthouseRegistry:
    def __init__(self):
        self.drivers: Dict[str, AxiaLittDriver] = {}
        self.gpi_subscribers: Dict[str, LwrpGpiSubscriber] = {}
        self.silence_workers: Dict[str, LivewireSilenceWorker] = {}
        self.vx_subscribers: Dict[str, TelosVxLwcpSubscriber] = {}

    def get_or_create_vx_subscriber(
        self, host: str, port: int = 20510, show_name: str = ""
    ) -> TelosVxLwcpSubscriber:
        key = f"{host}:{port}:{show_name.strip().lower()}"
        sub = self.vx_subscribers.get(key)
        if not sub:
            sub = TelosVxLwcpSubscriber(host, port, show_name)
            self.vx_subscribers[key] = sub
            sub.start()
        return sub

    def get_or_create_gpi_subscriber(self, host: str, port: int = 93) -> LwrpGpiSubscriber:
        key = f"{host}:{port}"
        sub = self.gpi_subscribers.get(key)
        if not sub:
            sub = LwrpGpiSubscriber(host, port)
            self.gpi_subscribers[key] = sub
            sub.start()
        return sub

    def get_or_create_silence_worker(
        self, multicast_ip: str, port: int = 5004, label: str = ""
    ) -> LivewireSilenceWorker:
        key = f"{multicast_ip}:{port}"
        worker = self.silence_workers.get(key)
        if not worker:
            worker = LivewireSilenceWorker(multicast_ip, port, label)
            self.silence_workers[key] = worker
            worker.start()
        return worker

    def _load_configs(self) -> List[DeviceConfig]:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        if CONFIG_FILE.exists():
            try:
                raw = json.loads(CONFIG_FILE.read_text())
                return [DeviceConfig(**item) for item in raw]
            except Exception as e:
                logger.error(f"Failed to read {CONFIG_FILE}: {e}")
        return []

    def _save_configs(self, configs: List[DeviceConfig]):
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        CONFIG_FILE.write_text(json.dumps([c.model_dump() for c in configs], indent=2))

    def persist_current(self):
        self._save_configs([d.config for d in self.drivers.values()])

    async def startup(self):
        configs = self._load_configs()
        for cfg in configs:
            drv = AxiaLittDriver(cfg)
            self.drivers[cfg.id] = drv
            await drv.start()

    async def shutdown(self):
        for drv in list(self.drivers.values()):
            await drv.disconnect()
        self.drivers.clear()
        for sub in list(self.gpi_subscribers.values()):
            await sub.stop()
        self.gpi_subscribers.clear()
        for worker in list(self.silence_workers.values()):
            await worker.stop()
        self.silence_workers.clear()
        for vx in list(self.vx_subscribers.values()):
            await vx.stop()
        self.vx_subscribers.clear()

    async def add_device(self, req: DeviceCreateRequest) -> AxiaLittDriver:
        cfg = DeviceConfig(
            name=req.name.strip().upper(),
            device_type=req.device_type,
            host=req.host.strip(),
            port=req.port,
            gpio_port=req.gpio_port,
            active_low=req.active_low,
            segment_pin_map=req.segment_pin_map or dict(DEFAULT_SEGMENT_MAP),
            segment_labels=req.segment_labels or dict(DEFAULT_SEGMENT_LABELS),
            onair85_pin_map=req.onair85_pin_map or dict(DEFAULT_ONAIR85_PIN_MAP),
            standby_blue=req.standby_blue,
        )
        drv = AxiaLittDriver(cfg)
        self.drivers[cfg.id] = drv
        self.persist_current()
        await drv.start()
        await ws_manager.broadcast({"type": "devices_sync", "devices": self.list_snapshots()})
        return drv

    async def remove_device(self, device_id: str):
        drv = self.drivers.pop(device_id, None)
        if not drv:
            raise KeyError(device_id)
        await drv.disconnect()
        self.persist_current()
        await ws_manager.broadcast({"type": "devices_sync", "devices": self.list_snapshots()})

    def list_snapshots(self) -> List[dict]:
        return [drv.get_snapshot() for drv in self.drivers.values()]


registry = LighthouseRegistry()


# ---------------------------------------------------------------------------
# FastAPI Lifespan & Routes
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    await registry.startup()
    yield
    await registry.shutdown()


app = FastAPI(
    title="LIGHTHOUSE — Broadcast Signal Controller",
    description="Yellowtec Litt & Titus BPL Series On-Air Sign controller for Axia GPIO & Telos VX.",
    version="3.0.0",
    lifespan=lifespan,
)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await ws_manager.connect(websocket)
    try:
        await websocket.send_text(
            json.dumps({
                "type": "init",
                "devices": registry.list_snapshots(),
                "onair85_modes": {k: v["label"] for k, v in ONAIR85_MODES.items()},
            })
        )
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception:
        ws_manager.disconnect(websocket)


@app.get("/api/state")
async def get_state():
    return {
        "app": "LIGHTHOUSE",
        "devices": registry.list_snapshots(),
        "onair85_modes": {k: v["label"] for k, v in ONAIR85_MODES.items()},
    }


@app.post("/api/devices")
async def create_device(payload: DeviceCreateRequest):
    drv = await registry.add_device(payload)
    return {"status": "created", "device": drv.get_snapshot()}


@app.delete("/api/devices/{device_id}")
async def delete_device(device_id: str):
    try:
        await registry.remove_device(device_id)
        return {"status": "deleted", "id": device_id}
    except KeyError:
        raise HTTPException(status_code=404, detail="Device not found")


@app.patch("/api/devices/{device_id}/labels")
async def update_device_labels(device_id: str, payload: SegmentLabelsUpdateRequest):
    drv = registry.drivers.get(device_id)
    if not drv:
        raise HTTPException(status_code=404, detail="Device not found")
    for seg, lbl in payload.segment_labels.items():
        if seg in drv.config.segment_labels and lbl.strip():
            drv.config.segment_labels[seg] = lbl.strip().upper()[:14]
    registry.persist_current()
    await ws_manager.broadcast({"type": "device_update", "device": drv.get_snapshot()})
    return {"status": "updated", "device": drv.get_snapshot()}


@app.post("/api/devices/{device_id}/rules")
async def add_device_rule(device_id: str, payload: LogicRuleCreateRequest):
    drv = registry.drivers.get(device_id)
    if not drv:
        raise HTTPException(status_code=404, detail="Device not found")
    rule = LogicRule(
        name=payload.name.strip().upper(),
        rule_type=payload.rule_type,
        target_segment=payload.target_segment,
        pattern_key=payload.pattern_key,
        source_host=(payload.source_host.strip() if payload.source_host else None),
        source_port=payload.source_port,
        gpi_port=payload.gpi_port,
        gpi_pin=payload.gpi_pin,
        trigger_active_low=payload.trigger_active_low,
        lw_source_mode=payload.lw_source_mode,
        lw_channel=payload.lw_channel,
        multicast_ip=(payload.multicast_ip.strip() if payload.multicast_ip else None),
        multicast_port=payload.multicast_port,
        silence_threshold_db=payload.silence_threshold_db,
        trigger_delay_sec=payload.trigger_delay_sec,
        restore_delay_sec=payload.restore_delay_sec,
        vx_host=(payload.vx_host.strip() if payload.vx_host else None),
        vx_port=payload.vx_port,
        vx_show=payload.vx_show.strip(),
        vx_line=payload.vx_line,
        vx_trigger_state=payload.vx_trigger_state.upper(),
    )
    drv.config.rules.append(rule)
    registry.persist_current()
    await ws_manager.broadcast({"type": "device_update", "device": drv.get_snapshot()})
    return {"status": "created", "rule": rule.model_dump(), "device": drv.get_snapshot()}


@app.delete("/api/devices/{device_id}/rules/{rule_id}")
async def delete_device_rule(device_id: str, rule_id: str):
    drv = registry.drivers.get(device_id)
    if not drv:
        raise HTTPException(status_code=404, detail="Device not found")
    drv.config.rules = [r for r in drv.config.rules if r.id != rule_id]
    drv.rule_runtime.pop(rule_id, None)
    registry.persist_current()
    if drv.config.device_type == "titus_bpl":
        await drv.apply_onair85_mode(drv.manual_onair85_mode, alert_label="off", is_manual=True)
    else:
        await drv.apply_patterns(drv.manual_patterns, alert_label="off", is_manual=True)
    await ws_manager.broadcast({"type": "device_update", "device": drv.get_snapshot()})
    return {"status": "deleted", "rule_id": rule_id}


@app.post("/api/devices/{device_id}/alert")
async def trigger_device_custom(device_id: str, payload: AlertRequest):
    drv = registry.drivers.get(device_id)
    if not drv:
        raise HTTPException(status_code=404, detail="Device not found")
    if drv.config.device_type == "titus_bpl" and payload.onair85_mode:
        lbl = payload.alert_name or ONAIR85_MODES.get(payload.onair85_mode, {}).get("label", payload.onair85_mode)
        await drv.apply_onair85_mode(payload.onair85_mode, alert_label=lbl, is_manual=True)
        return {"status": "applied", "device_id": device_id, "onair85_mode": payload.onair85_mode}
    if payload.segments:
        label = payload.alert_name or "custom"
        await drv.apply_patterns(payload.segments, alert_label=label, is_manual=True)
        return {"status": "applied", "device_id": device_id, "alert": label}
    raise HTTPException(status_code=400, detail="Provide 'segments' or 'onair85_mode'")


# ---------------------------------------------------------------------------
# Broadcast Studio UI (Single-File Embedded HTML/Tailwind/JS)
# ---------------------------------------------------------------------------
STUDIO_HTML = """<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>LIGHTHOUSE — Studio Signal Control</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@500;600;700;800&family=JetBrains+Mono:wght@500;700;800&display=swap" rel="stylesheet">
  <style>
    :root {
      --bg-void: #000000;
      --bg-panel: #0d0d0d;
      --bg-panel-alt: #141414;
      --border-hairline: #262626;
    }
    * { box-sizing: border-box; }
    body {
      background-color: var(--bg-void);
      color: #e4e4e7;
      font-family: 'Inter', -apple-system, sans-serif;
      margin: 0;
      overflow-x: hidden;
      user-select: none;
    }
    .font-mono-tech {
      font-family: 'JetBrains Mono', monospace;
      font-variant-numeric: tabular-nums;
    }
    .studio-panel {
      background-color: var(--bg-panel);
      border: 1px solid var(--border-hairline);
    }
    .studio-header-bar {
      background-color: var(--bg-panel-alt);
      border-bottom: 1px solid var(--border-hairline);
      font-size: 0.7rem;
      font-weight: 800;
      letter-spacing: 0.08em;
      text-transform: uppercase;
    }

    /* Yellowtec Litt Segment Glow States */
    .litt-segment {
      transition: background 0.06s linear, box-shadow 0.06s linear, border-color 0.06s linear;
    }
    .litt-alu-ring {
      background: linear-gradient(90deg, #6b7280 0%, #9ca3af 28%, #b4b8c0 50%, #8e939d 75%, #5b6068 100%);
    }
    .litt-alu-body {
      background: linear-gradient(90deg, #6b7280 0%, #9ca3af 26%, #aeb3bc 50%, #8b909a 76%, #5b6068 100%);
    }
    /* Dimmed color-tinted cylindrical diffusers when OFF */
    .seg-red-off {
      background: linear-gradient(90deg, #33181a 0%, #4d2225 24%, #5c282c 50%, #471f22 76%, #2b1315 100%);
      border-color: transparent;
      box-shadow: inset 0 1px 1px rgba(255,255,255,0.12), inset 0 -1px 2px rgba(0,0,0,0.45);
    }
    .seg-yellow-off {
      background: linear-gradient(90deg, #332914 0%, #4d3d1c 24%, #5c4921 50%, #473819 76%, #2b2210 100%);
      border-color: transparent;
      box-shadow: inset 0 1px 1px rgba(255,255,255,0.12), inset 0 -1px 2px rgba(0,0,0,0.45);
    }
    .seg-green-off {
      background: linear-gradient(90deg, #132e25 0%, #1c4738 24%, #225744 50%, #194032 76%, #0f261e 100%);
      border-color: transparent;
      box-shadow: inset 0 1px 1px rgba(255,255,255,0.12), inset 0 -1px 2px rgba(0,0,0,0.45);
    }
    .seg-blue-off {
      background: linear-gradient(90deg, #142738 0%, #1d3b54 24%, #234766 50%, #1b354d 76%, #10202e 100%);
      border-color: transparent;
      box-shadow: inset 0 1px 1px rgba(255,255,255,0.12), inset 0 -1px 2px rgba(0,0,0,0.45);
    }
    .seg-white-off {
      background: linear-gradient(90deg, #35383f 0%, #4c5059 24%, #585d66 50%, #464a52 76%, #2c2f36 100%);
      border-color: transparent;
      box-shadow: inset 0 1px 1px rgba(255,255,255,0.14), inset 0 -1px 2px rgba(0,0,0,0.45);
    }

    .seg-red-on      { background: linear-gradient(90deg, #dc2626 0%, #ef4444 25%, #f87171 50%, #ef4444 75%, #b91c1c 100%); border-color: #fca5a5; box-shadow: 0 0 22px rgba(239, 68, 68, 0.85), inset 0 0 10px rgba(255,255,255,0.35); }
    .seg-yellow-on   { background: linear-gradient(90deg, #d97706 0%, #f59e0b 25%, #fde047 50%, #f59e0b 75%, #b45309 100%); border-color: #fde68a; box-shadow: 0 0 22px rgba(245, 158, 11, 0.85), inset 0 0 10px rgba(255,255,255,0.35); }
    .seg-green-on    { background: linear-gradient(90deg, #059669 0%, #10b981 25%, #34d399 50%, #10b981 75%, #047857 100%); border-color: #6ee7b7; box-shadow: 0 0 22px rgba(16, 185, 129, 0.85), inset 0 0 10px rgba(255,255,255,0.35); }
    .seg-blue-on     { background: linear-gradient(90deg, #0284c7 0%, #38bdf8 25%, #7dd3fc 50%, #38bdf8 75%, #0369a1 100%); border-color: #bae6fd; box-shadow: 0 0 22px rgba(56, 189, 248, 0.85), inset 0 0 10px rgba(255,255,255,0.35); }
    .seg-white-on    { background: linear-gradient(90deg, #cbd5e1 0%, #f8fafc 25%, #ffffff 50%, #f8fafc 75%, #94a3b8 100%); border-color: #ffffff; box-shadow: 0 0 24px rgba(255, 255, 255, 0.9), inset 0 0 10px rgba(255,255,255,0.8); }

    /* Titus Technological Laboratories BPL Edge-Lit Acrylic Sign */
    .bpl-acrylic {
      transition: all 0.08s linear;
    }
    .bpl-standby-blue {
      background: linear-gradient(135deg, rgba(29, 78, 216, 0.34) 0%, rgba(37, 99, 235, 0.24) 50%, rgba(30, 64, 175, 0.30) 100%);
      border: 1.5px solid #3b82f6;
      box-shadow: 0 0 22px rgba(37, 99, 235, 0.8), inset 0 0 12px rgba(96, 165, 250, 0.45);
      color: #3b82f6;
    }
    .bpl-standby-blue svg,
    .bpl-standby-blue .bpl-onair-text {
      filter: drop-shadow(0 0 4px rgba(59, 130, 246, 0.75));
    }
    .bpl-onair-red {
      background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(220, 38, 38, 0.24) 50%, rgba(185, 28, 28, 0.30) 100%);
      border: 1.5px solid #fca5a5;
      box-shadow: 0 0 22px rgba(239, 68, 68, 0.85), inset 0 0 10px rgba(255, 255, 255, 0.4);
      color: #ef4444;
    }
    .bpl-onair-red svg,
    .bpl-onair-red .bpl-onair-text {
      filter: drop-shadow(0 0 4px rgba(239, 68, 68, 0.8));
    }
    .bpl-dark-off {
      background: rgba(24, 24, 27, 0.4);
      border: 1.5px solid #27272a;
      box-shadow: none;
      color: #3f3f46;
    }
  </style>
</head>
<body class="min-h-screen flex flex-col justify-between bg-black text-zinc-200">

  <!-- MAIN WORKSPACE -->
  <div class="flex-1 flex flex-col p-1.5 gap-1.5">

    <!-- Top Navigation & Telemetry Header -->
    <div class="studio-panel px-3 py-2 flex flex-wrap items-center justify-between gap-2">
      <div class="flex items-center gap-3">
        <div class="flex items-center gap-2">
          <span class="w-2.5 h-2.5 rounded-full bg-emerald-500 inline-block"></span>
          <span class="font-mono-tech font-extrabold text-sm tracking-widest text-white">LIGHTHOUSE</span>
        </div>
        <span class="text-zinc-600">|</span>
        <span id="view-title" class="text-xs font-mono-tech font-bold text-zinc-400 tracking-wider uppercase">
          LIVE SIGNAL INDICATORS // REAL-TIME TELEMETRY
        </span>
      </div>

      <div class="flex items-center gap-3">
        <div class="hidden md:flex items-center gap-3 text-[11px] font-mono-tech text-zinc-400 mr-2">
          <span>ONLINE: <strong id="stat-online-count" class="text-emerald-400">0 / 0</strong></span>
          <span class="text-zinc-700">|</span>
          <span id="banner-device-count" class="text-zinc-300">0 DEVICES</span>
        </div>
        <button id="btn-nav-main" onclick="switchView('main')"
          class="px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-200 text-black border border-white transition">
          SIGNAL MONITOR
        </button>
        <button id="btn-nav-setup" onclick="switchView('setup')"
          class="px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-900 text-zinc-300 hover:bg-zinc-800 border border-zinc-700 transition">
          DEVICE SETUP
        </button>
      </div>
    </div>

    <!-- VIEW 1: LIVE SIGNAL MONITOR -->
    <div id="view-main" class="flex-1 flex flex-col">
      <div id="devices-grid" class="flex-1 grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 gap-1.5"></div>
    </div>

    <!-- VIEW 2: DEDICATED DEVICE SETUP & AUTOMATION LOGIC RULES SCREEN -->
    <div id="view-setup" class="hidden flex-1 grid grid-cols-1 xl:grid-cols-12 gap-1.5">
      <div class="xl:col-span-5 flex flex-col gap-1.5">

        <!-- Add Device Form -->
        <div class="studio-panel flex flex-col">
          <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
            <span>ADD SIGNAL DEVICE (LITT TOWER OR TITUS BPL SIGN)</span>
            <span class="text-emerald-400 font-mono-tech">+ NEW</span>
          </div>
          <form id="add-device-form" onsubmit="handleAddDevice(event)" class="p-3.5 space-y-3 text-xs">
            <div>
              <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">HARDWARE DEVICE TYPE</label>
              <select id="dev-type" onchange="toggleDeviceTypeFields()"
                class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-emerald-300 font-mono-tech font-bold uppercase focus:outline-none focus:border-emerald-500">
                <option value="litt">YELLOWTEC LITT 5-SEGMENT TOWER</option>
                <option value="titus_bpl">TITUS LABS BPL SERIES SIGN (ON-AIR 85)</option>
              </select>
            </div>

            <div>
              <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">DEVICE / STUDIO LABEL</label>
              <input type="text" id="dev-name" required placeholder="e.g. STUDIO A ON-AIR SIGN"
                class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech uppercase focus:outline-none focus:border-emerald-500" />
            </div>

            <div class="grid grid-cols-3 gap-2">
              <div class="col-span-2">
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">AXIA NODE IP ADDRESS</label>
                <input type="text" id="dev-host" required placeholder="e.g. 10.10.50.25"
                  class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500" />
              </div>
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LWRP PORT</label>
                <input type="number" id="dev-port" value="93" required min="1" max="65535"
                  class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500" />
              </div>
            </div>

            <div class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">AXIA GPIO PORT (1-8)</label>
                <input type="number" id="dev-gpio-port" value="1" required min="1" max="16"
                  class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500" />
              </div>
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">POLARITY</label>
                <select id="dev-active-low" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500">
                  <option value="true">ACTIVE LOW (SINK GND)</option>
                  <option value="false">ACTIVE HIGH (+5V)</option>
                </select>
              </div>
            </div>

            <!-- Litt Pin Mapping -->
            <div id="setup-litt-pins" class="border-t border-zinc-800 pt-2.5">
              <div class="text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-2">LITT SEGMENT TO AXIA GPO PIN (1-5)</div>
              <div class="grid grid-cols-5 gap-1.5 font-mono-tech text-center">
                <div>
                  <span class="block text-[10px] text-red-400 mb-1">RED</span>
                  <input type="number" id="pin-red" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                </div>
                <div>
                  <span class="block text-[10px] text-amber-400 mb-1">YEL</span>
                  <input type="number" id="pin-yellow" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                </div>
                <div>
                  <span class="block text-[10px] text-emerald-400 mb-1">GRN</span>
                  <input type="number" id="pin-green" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                </div>
                <div>
                  <span class="block text-[10px] text-sky-400 mb-1">BLU</span>
                  <input type="number" id="pin-blue" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                </div>
                <div>
                  <span class="block text-[10px] text-zinc-200 mb-1">WHT</span>
                  <input type="number" id="pin-white" value="5" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                </div>
              </div>
            </div>

            <!-- Titus BPL + NotABotYet ON-AIR 85 Pin Mapping -->
            <div id="setup-bpl-pins" class="hidden border-t border-zinc-800 pt-2.5 space-y-2.5">
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">IDLE / STANDBY ILLUMINATION</label>
                <select id="dev-standby-blue" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-sky-300 font-mono-tech focus:outline-none focus:border-sky-500">
                  <option value="true">STANDBY BLUE ILLUMINATED WHEN IDLE</option>
                  <option value="false">DARK / OFF WHEN IDLE</option>
                </select>
              </div>
              <div>
                <div class="text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1.5">NOTABOTYET ON-AIR 85 CONTROL IN &rarr; AXIA GPO PIN</div>
                <div class="grid grid-cols-4 gap-1.5 font-mono-tech text-center">
                  <div>
                    <span class="block text-[10px] text-sky-400 mb-1">IN 1 (RJ-2)</span>
                    <input type="number" id="oa85-in1" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                  </div>
                  <div>
                    <span class="block text-[10px] text-sky-400 mb-1">IN 2 (RJ-3)</span>
                    <input type="number" id="oa85-in2" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                  </div>
                  <div>
                    <span class="block text-[10px] text-sky-400 mb-1">IN 3 (RJ-4)</span>
                    <input type="number" id="oa85-in3" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                  </div>
                  <div>
                    <span class="block text-[10px] text-sky-400 mb-1">IN 4 (RJ-5)</span>
                    <input type="number" id="oa85-in4" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
                  </div>
                </div>
              </div>
            </div>

            <button type="submit" class="w-full py-2.5 bg-emerald-600 hover:bg-emerald-500 text-black font-extrabold tracking-widest uppercase transition">
              SAVE &amp; CONNECT DEVICE
            </button>
          </form>
        </div>

        <!-- Logic, Telos VX & Silence Automation Rule Builder -->
        <div class="studio-panel flex flex-col">
          <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
            <span>LOGIC, TELOS VX &amp; SILENCE RULE BUILDER</span>
            <span class="text-sky-400 font-mono-tech">+ RULE</span>
          </div>
          <form id="add-rule-form" onsubmit="handleAddRule(event)" class="p-3.5 space-y-3 text-xs">
            <div class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TARGET DEVICE</label>
                <select id="rule-device-select" onchange="syncRuleTargetOptions()" required class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs focus:outline-none focus:border-sky-500">
                  <option value="">SELECT DEVICE...</option>
                </select>
              </div>
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TRIGGER SOURCE TYPE</label>
                <select id="rule-type-select" onchange="toggleRuleTypeFields()" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs uppercase focus:outline-none focus:border-sky-500">
                  <option value="gpi">AXIA GPI LOGIC (IQX / QUASAR)</option>
                  <option value="telos_vx">TELOS VX CALL / LINE STATE</option>
                  <option value="silence">LIVEWIRE SILENCE SENSOR</option>
                </select>
              </div>
            </div>

            <div>
              <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">RULE NAME</label>
              <input type="text" id="rule-name" required placeholder="e.g. STUDIO MIC ON / REQUEST LINE"
                class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech uppercase focus:outline-none focus:border-sky-500" />
            </div>

            <!-- GPI Logic Fields -->
            <div id="rule-fields-gpi" class="space-y-2 border-t border-zinc-800 pt-2.5">
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">CONSOLE / GPIO NODE IP (LEAVE BLANK FOR DEVICE IP)</label>
                <input type="text" id="rule-source-host" placeholder="e.g. 172.26.172.40 (IQx / Quasar Engine IP)"
                  class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-sky-500" />
              </div>
              <div class="grid grid-cols-3 gap-2">
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">GPI PORT</label>
                  <input type="number" id="rule-gpi-port" value="1" min="1" max="16" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">PIN (1-5)</label>
                  <input type="number" id="rule-gpi-pin" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TRIGGER</label>
                  <select id="rule-gpi-active-low" class="w-full bg-black border border-zinc-700 px-2 py-2 text-zinc-100 font-mono-tech">
                    <option value="true">LOW (ON)</option>
                    <option value="false">HIGH (OFF)</option>
                  </select>
                </div>
              </div>
            </div>

            <!-- Livewire Silence Sensor Fields -->
            <div id="rule-fields-silence" class="hidden space-y-2 border-t border-zinc-800 pt-2.5">
              <div class="grid grid-cols-3 gap-2">
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">STREAM SOURCE</label>
                  <select id="rule-lw-source-mode" onchange="toggleSilenceSourceFields()"
                    class="w-full bg-black border border-zinc-700 px-2 py-2 text-zinc-100 font-mono-tech text-xs">
                    <option value="channel">LW CHANNEL #</option>
                    <option value="multicast">MULTICAST IP</option>
                  </select>
                </div>
                <div id="silence-input-channel">
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LW CHANNEL #</label>
                  <input type="number" id="rule-lw-channel" value="1001" min="1" max="32767" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div id="silence-input-multicast" class="hidden">
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">MULTICAST IP</label>
                  <input type="text" id="rule-multicast-ip" placeholder="239.192.3.233" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">THRESHOLD (DBFS)</label>
                  <input type="number" id="rule-silence-db" value="-50" min="-90" max="0" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
              </div>
              <div class="grid grid-cols-3 gap-2">
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">UDP PORT</label>
                  <input type="number" id="rule-multicast-port" value="5004" min="1" max="65535" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">DELAY ON (SEC)</label>
                  <input type="number" id="rule-trigger-delay" value="10" min="0.5" max="600" step="0.5" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">RESTORE OFF (SEC)</label>
                  <input type="number" id="rule-restore-delay" value="2" min="0" max="300" step="0.5" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
              </div>
            </div>

            <!-- Telos VX Call / Line State Fields -->
            <div id="rule-fields-vx" class="hidden space-y-2 border-t border-zinc-800 pt-2.5">
              <div class="grid grid-cols-3 gap-2">
                <div class="col-span-2">
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TELOS VX ENGINE IP</label>
                  <input type="text" id="rule-vx-host" placeholder="e.g. 172.26.172.50" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-sky-500" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LWCP PORT</label>
                  <input type="number" id="rule-vx-port" value="20510" min="1" max="65535" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
              </div>
              <div class="grid grid-cols-3 gap-2">
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">SHOW NAME</label>
                  <input type="text" id="rule-vx-show" placeholder="e.g. Studio A" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LINE # (0=ANY)</label>
                  <input type="number" id="rule-vx-line" value="1" min="0" max="64" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LINE STATE</label>
                  <select id="rule-vx-state" class="w-full bg-black border border-zinc-700 px-2 py-2 text-zinc-100 font-mono-tech text-xs">
                    <option value="RINGING">RINGING (INCOMING)</option>
                    <option value="ON_AIR">ON AIR (LIVE)</option>
                    <option value="ON_HOLD">ON HOLD</option>
                    <option value="SCREENED">SCREENED</option>
                  </select>
                </div>
              </div>
            </div>

            <!-- Target Output & Flash Pattern -->
            <div class="grid grid-cols-2 gap-2 border-t border-zinc-800 pt-2.5">
              <div id="rule-target-seg-wrap">
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">DRIVE LITT SEGMENT</label>
                <select id="rule-target-seg" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs uppercase">
                  <option value="red">RED SEGMENT</option>
                  <option value="yellow">YELLOW SEGMENT</option>
                  <option value="green">GREEN SEGMENT</option>
                  <option value="blue">BLUE SEGMENT</option>
                  <option value="white">WHITE SEGMENT</option>
                </select>
              </div>
              <div id="rule-pattern-wrap">
                <label id="rule-pattern-label" class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LIGHT PATTERN</label>
                <select id="rule-pattern-key" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs uppercase">
                  <option value="solid">SOLID ON</option>
                  <option value="flash_slow">SLOW FLASH (600MS)</option>
                  <option value="flash">FAST FLASH (250MS)</option>
                  <option value="pulse_sequence">DOUBLE STROBE</option>
                </select>
              </div>
            </div>

            <button type="submit" class="w-full py-2.5 bg-sky-500 hover:bg-sky-400 text-black font-extrabold tracking-widest uppercase transition">
              ADD AUTOMATION RULE
            </button>
          </form>
        </div>

        <!-- Segment Label & Manual Test Override -->
        <div class="studio-panel flex flex-col">
          <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
            <span>MANUAL TEST OVERRIDE &amp; SEGMENT LABELS</span>
            <span class="text-amber-400 font-mono-tech">TEST</span>
          </div>
          <div class="p-3.5 space-y-3 text-xs">
            <div>
              <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TARGET DEVICE</label>
              <select id="custom-device-select" onchange="loadSegmentConfigIntoForm()" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs focus:outline-none focus:border-amber-500">
                <option value="">SELECT DEVICE...</option>
              </select>
            </div>

            <div id="manual-litt-fields" class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">SEGMENT</label>
                <select id="custom-seg-select" onchange="loadSegmentConfigIntoForm()" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs uppercase focus:outline-none focus:border-amber-500">
                  <option value="red">RED SEGMENT</option>
                  <option value="yellow">YELLOW SEGMENT</option>
                  <option value="green">GREEN SEGMENT</option>
                  <option value="blue">BLUE SEGMENT</option>
                  <option value="white">WHITE SEGMENT</option>
                </select>
              </div>
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">SEGMENT STATUS LABEL</label>
                <input type="text" id="custom-seg-label" maxlength="14" placeholder="e.g. ON AIR"
                  class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech uppercase focus:outline-none focus:border-amber-500" />
              </div>
            </div>

            <div>
              <label id="manual-mode-label" class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">MANUAL PATTERN</label>
              <select id="custom-mode-select" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs uppercase focus:outline-none focus:border-amber-500">
                <option value="off">OFF (IDLE)</option>
                <option value="solid">SOLID ON</option>
                <option value="flash_slow">SLOW FLASH (600MS)</option>
                <option value="flash">FAST FLASH (250MS)</option>
                <option value="pulse_sequence">DOUBLE STROBE</option>
              </select>
            </div>

            <button onclick="applySegmentConfig()" class="w-full py-2.5 bg-amber-500 hover:bg-amber-400 text-black font-extrabold tracking-widest uppercase transition">
              APPLY MANUAL TEST STATE
            </button>
          </div>
        </div>
      </div>

      <div class="xl:col-span-7 studio-panel flex flex-col">
        <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
          <span>CONFIGURED DEVICES &amp; ACTIVE LOGIC RULES</span>
          <span id="setup-count-badge" class="font-mono-tech text-zinc-400">0 REGISTERED</span>
        </div>
        <div id="setup-device-list" class="p-3 space-y-2 overflow-y-auto"></div>
      </div>
    </div>

  </div>

  <!-- BOTTOM STUDIO STATUS BAR -->
  <footer class="bg-black border-t border-[#262626] px-3 py-1 flex flex-wrap items-center justify-between text-[11px] font-mono-tech text-zinc-400">
    <div class="flex items-center gap-3">
      <span class="font-extrabold text-zinc-100 tracking-widest">LIGHTHOUSE | AUDACY - HARTFORD | WINDSOR, CT STUDIOS</span>
      <span class="text-zinc-600">|</span>
      <span id="footer-mode-label" class="uppercase">SIGNAL MONITOR</span>
    </div>
    <div class="flex items-center gap-4">
      <span class="flex items-center gap-1.5">
        <span class="w-2 h-2 bg-emerald-500 inline-block"></span>
        <span id="ws-badge">LWRP ENGINE READY</span>
      </span>
      <span id="footer-toast" class="text-amber-400 hidden"></span>
    </div>
  </footer>

  <script>
    let devices = [];
    let currentView = 'main';
    let socket = null;

    const SEGMENT_ORDER = ['red', 'yellow', 'green', 'blue', 'white'];
    const DEFAULT_SEGMENT_LABELS = {
      red: 'ON AIR',
      yellow: 'HOT MIC',
      green: 'PHONE',
      blue: 'CODEC',
      white: 'DOOR'
    };

    const LITT_PATTERN_OPTIONS = [
      { value: 'solid', label: 'SOLID ON' },
      { value: 'flash_slow', label: 'SLOW FLASH (600MS)' },
      { value: 'flash', label: 'FAST FLASH (250MS)' },
      { value: 'pulse_sequence', label: 'DOUBLE STROBE' }
    ];

    const ONAIR85_MODE_LIST = [
      { value: 'off',             label: 'OFF (STANDBY)',          bits: '0000' },
      { value: 'steady_on',       label: 'STEADY ON',              bits: '1000' },
      { value: 'flashing',        label: 'FLASHING',               bits: '0100' },
      { value: 'triple_flash',    label: 'TRIPLE FLASH',           bits: '1100' },
      { value: 'fast_flash',      label: 'FAST FLASH',             bits: '0010' },
      { value: 'triple_strobe',   label: 'TRIPLE STROBE',          bits: '1010' },
      { value: 'half_brightness', label: 'HALF BRIGHTNESS (50%)',  bits: '0110' },
      { value: 'quarter_bright',  label: '25% BRIGHTNESS',         bits: '1110' },
      { value: 'pulse',           label: 'PULSE',                  bits: '0001' },
      { value: 'heartbeat',       label: 'HEARTBEAT',              bits: '1001' },
      { value: 'double_pulse',    label: 'DOUBLE PULSE',           bits: '0101' },
      { value: 'around_world',    label: 'AROUND THE WORLD',       bits: '1101' },
      { value: 'slow_flash',      label: 'SLOW FLASH',             bits: '0011' },
      { value: 'blink',           label: 'BLINK',                  bits: '1011' },
      { value: 'crazy_flash',     label: 'CRAZY FLASH',            bits: '0111' },
      { value: 'sos',             label: 'SOS',                    bits: '1111' }
    ];

    const PATTERN_PRESET_MAP = {
      off: { mode: 'off' },
      solid: { mode: 'solid' },
      flash_slow: { mode: 'flash', on_ms: 600, off_ms: 600 },
      flash: { mode: 'flash', on_ms: 250, off_ms: 250 },
      pulse_sequence: { mode: 'pulse_sequence', sequence_ms: [150, 100, 150, 100, 500, 1000] }
    };

    function showToast(msg) {
      const el = document.getElementById('footer-toast');
      el.textContent = msg;
      el.classList.remove('hidden');
      clearTimeout(el._timer);
      el._timer = setTimeout(() => el.classList.add('hidden'), 3200);
    }

    function getStatusBadgeClass(seg, isOn) {
      const base = 'py-1.5 px-1.5 text-[10px] font-mono-tech font-bold uppercase border text-center truncate transition-colors';
      if (!isOn) return `${base} bg-black/80 border-zinc-800 text-zinc-500`;
      const activeStyles = {
        red: 'bg-red-950/90 border-red-500 text-red-200 shadow-[0_0_8px_rgba(239,68,68,0.4)]',
        yellow: 'bg-amber-950/90 border-amber-400 text-amber-200 shadow-[0_0_8px_rgba(245,158,11,0.4)]',
        green: 'bg-emerald-950/90 border-emerald-400 text-emerald-200 shadow-[0_0_8px_rgba(16,185,129,0.4)]',
        blue: 'bg-sky-950/90 border-sky-400 text-sky-200 shadow-[0_0_8px_rgba(56,189,248,0.4)]',
        white: 'bg-zinc-200 border-white text-black shadow-[0_0_8px_rgba(255,255,255,0.4)]'
      };
      return `${base} ${activeStyles[seg] || activeStyles.white}`;
    }

    function getBplAcrylicClass(dev) {
      const isModeActive = dev.onair85_mode && dev.onair85_mode !== 'off';
      if (isModeActive && dev.sign_active) {
        return 'bpl-onair-red';
      }
      if (dev.standby_blue !== false) {
        return 'bpl-standby-blue';
      }
      return 'bpl-dark-off';
    }

    function renderTitusBplGraphic(dev) {
      const stateClass = getBplAcrylicClass(dev);
      const isModeActive = dev.onair85_mode && dev.onair85_mode !== 'off';
      const strokeColor = (isModeActive && dev.sign_active)
        ? '#ef4444'
        : (dev.standby_blue !== false ? '#3b82f6' : '#3f3f46');

      return `
        <div class="flex items-center justify-center my-2">
          <div id="bpl-blade-${dev.id}" class="bpl-acrylic ${stateClass} w-56 h-36 rounded-l-[2px] py-2.5 px-5 flex flex-col items-center justify-between gap-2 relative overflow-hidden">
            <div class="w-32 flex-1 min-h-0 border-[1.5px] bg-black/55 flex items-center justify-center p-1.5" style="border-color: ${strokeColor}">
              <svg viewBox="0 0 120 76" class="w-full h-full max-h-full">
                <circle cx="38" cy="48" r="20" fill="${strokeColor}" />
                <polygon points="48,10 74,10 105,69 79,69" fill="${strokeColor}" />
              </svg>
            </div>
            <div class="bpl-onair-text w-32 shrink-0 border-[1.5px] bg-black/55 py-1 px-1.5 text-center font-extrabold tracking-wider text-sm leading-none"
                 style="border-color: ${strokeColor}; color: ${strokeColor}; font-family: 'Inter', sans-serif;">
              ON AIR
            </div>
          </div>
          <div class="w-4 h-44 bg-zinc-900 border border-zinc-700 rounded-r-sm flex flex-col justify-between py-2.5 items-center shadow-inner">
            <span class="w-1.5 h-1.5 rounded-full bg-zinc-600"></span>
            <span class="w-1.5 h-1.5 rounded-full bg-zinc-600"></span>
          </div>
        </div>
      `;
    }

    function switchView(view) {
      currentView = view;
      const mainEl = document.getElementById('view-main');
      const setupEl = document.getElementById('view-setup');
      const btnMain = document.getElementById('btn-nav-main');
      const btnSetup = document.getElementById('btn-nav-setup');
      const titleEl = document.getElementById('view-title');
      const footerLabel = document.getElementById('footer-mode-label');

      if (view === 'main') {
        mainEl.classList.remove('hidden');
        setupEl.classList.add('hidden');
        btnMain.className = 'px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-200 text-black border border-white transition';
        btnSetup.className = 'px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-900 text-zinc-300 hover:bg-zinc-800 border border-zinc-700 transition';
        titleEl.textContent = 'LIVE SIGNAL INDICATORS // REAL-TIME TELEMETRY';
        footerLabel.textContent = 'SIGNAL MONITOR';
      } else {
        mainEl.classList.add('hidden');
        setupEl.classList.remove('hidden');
        btnSetup.className = 'px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-200 text-black border border-white transition';
        btnMain.className = 'px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-900 text-zinc-300 hover:bg-zinc-800 border border-zinc-700 transition';
        titleEl.textContent = 'SYSTEM CONFIGURATION // AXIA LWRP & ON-AIR 85';
        footerLabel.textContent = 'DEVICE SETUP';
      }
    }

    function updateTopBanners() {
      const onlineCount = devices.filter(d => d.connected).length;
      document.getElementById('banner-device-count').textContent = `${devices.length} DEVICE${devices.length === 1 ? '' : 'S'}`;
      document.getElementById('stat-online-count').textContent = `${onlineCount} / ${devices.length}`;
    }

    function toggleDeviceTypeFields() {
      const dtype = document.getElementById('dev-type').value;
      document.getElementById('setup-litt-pins').classList.toggle('hidden', dtype !== 'litt');
      document.getElementById('setup-bpl-pins').classList.toggle('hidden', dtype !== 'titus_bpl');
    }

    function syncRuleTargetOptions() {
      const devId = document.getElementById('rule-device-select').value;
      const dev = devices.find(d => d.id === devId);
      const isBpl = dev && dev.device_type === 'titus_bpl';

      const segWrap = document.getElementById('rule-target-seg-wrap');
      const patWrap = document.getElementById('rule-pattern-wrap');
      const patLabel = document.getElementById('rule-pattern-label');
      const patSel = document.getElementById('rule-pattern-key');

      if (isBpl) {
        segWrap.classList.add('hidden');
        patWrap.classList.add('col-span-2');
        patLabel.textContent = 'NOTABOTYET ON-AIR 85 FLASH PATTERN';
        patSel.innerHTML = ONAIR85_MODE_LIST.filter(m => m.value !== 'off')
          .map(m => `<option value="${m.value}">${m.label} [IN:${m.bits}]</option>`).join('');
      } else {
        segWrap.classList.remove('hidden');
        patWrap.classList.remove('col-span-2');
        patLabel.textContent = 'LIGHT PATTERN';
        patSel.innerHTML = LITT_PATTERN_OPTIONS
          .map(m => `<option value="${m.value}">${m.label}</option>`).join('');
      }
    }

    function loadSegmentConfigIntoForm() {
      const devId = document.getElementById('custom-device-select').value;
      const dev = devices.find(d => d.id === devId);
      if (!dev) return;

      const isBpl = dev.device_type === 'titus_bpl';
      document.getElementById('manual-litt-fields').classList.toggle('hidden', isBpl);
      const modeSel = document.getElementById('custom-mode-select');
      const modeLabel = document.getElementById('manual-mode-label');

      if (isBpl) {
        modeLabel.textContent = 'NOTABOTYET ON-AIR 85 TEST MODE';
        modeSel.innerHTML = ONAIR85_MODE_LIST
          .map(m => `<option value="${m.value}">${m.label} [IN:${m.bits}]</option>`).join('');
        modeSel.value = dev.onair85_mode || 'off';
      } else {
        modeLabel.textContent = 'MANUAL PATTERN';
        modeSel.innerHTML = `<option value="off">OFF (IDLE)</option>` +
          LITT_PATTERN_OPTIONS.map(m => `<option value="${m.value}">${m.label}</option>`).join('');
        const seg = document.getElementById('custom-seg-select').value;
        const labels = dev.segment_labels || DEFAULT_SEGMENT_LABELS;
        document.getElementById('custom-seg-label').value = labels[seg] || seg.toUpperCase();

        const pat = (dev.patterns && dev.patterns[seg]) || { mode: 'off' };
        let modeKey = pat.mode || 'off';
        if (pat.mode === 'flash' && pat.on_ms >= 500) modeKey = 'flash_slow';
        modeSel.value = modeKey;
      }
    }

    function renderAllDevices() {
      updateTopBanners();

      const sel = document.getElementById('custom-device-select');
      const ruleSel = document.getElementById('rule-device-select');
      const prevVal = sel.value;
      const prevRuleVal = ruleSel.value;
      const optsHtml = '<option value="">SELECT DEVICE...</option>' +
        devices.map(d => `<option value="${d.id}">${d.name} (${d.device_type === 'titus_bpl' ? 'BPL SIGN' : 'LITT'})</option>`).join('');
      sel.innerHTML = optsHtml;
      ruleSel.innerHTML = optsHtml;

      if (devices.some(d => d.id === prevVal)) {
        sel.value = prevVal;
      } else if (devices.length > 0 && !prevVal) {
        sel.value = devices[0].id;
        loadSegmentConfigIntoForm();
      }
      if (devices.some(d => d.id === prevRuleVal)) {
        ruleSel.value = prevRuleVal;
      } else if (devices.length > 0 && !prevRuleVal) {
        ruleSel.value = devices[0].id;
        syncRuleTargetOptions();
      }

      const grid = document.getElementById('devices-grid');
      if (devices.length === 0) {
        grid.innerHTML = `
          <div class="col-span-full studio-panel flex flex-col items-center justify-center p-10 text-center">
            <div class="text-zinc-500 font-mono-tech text-sm mb-3">NO STUDIO SIGNAL DEVICES CONFIGURED</div>
            <button onclick="switchView('setup')" class="px-4 py-2 bg-emerald-600 hover:bg-emerald-500 text-black font-extrabold text-xs tracking-widest uppercase">
              + ADD LITT TOWER OR TITUS BPL SIGN IN SETUP
            </button>
          </div>
        `;
      } else {
        grid.innerHTML = devices.map(dev => {
          const isOnline = dev.connected;
          const isBpl = dev.device_type === 'titus_bpl';
          const headerClass = isOnline
            ? 'bg-[#18181b] border-b border-[#262626] text-zinc-200'
            : 'bg-[#dc2626] border-b border-red-500 text-white';
          const cardBorder = isOnline ? 'border-[#262626]' : 'border-red-600';

          let centerVisualHtml = '';
          let footerStatusHtml = '';

          if (isBpl) {
            const isModeActive = dev.onair85_mode && dev.onair85_mode !== 'off';
            const modeMeta = ONAIR85_MODE_LIST.find(m => m.value === (dev.onair85_mode || 'off')) || ONAIR85_MODE_LIST[0];
            centerVisualHtml = renderTitusBplGraphic(dev);
            footerStatusHtml = `
              <div class="grid grid-cols-2 gap-1">
                <div id="bpl-badge-state-${dev.id}" class="py-1.5 px-2 text-[10px] font-mono-tech font-bold uppercase border text-center ${isModeActive ? 'bg-red-950/90 border-red-500 text-red-200' : (dev.standby_blue !== false ? 'bg-sky-950/70 border-sky-500/60 text-sky-300' : 'bg-black border-zinc-800 text-zinc-500')}">
                  ${isModeActive ? 'ON AIR (RED)' : (dev.standby_blue !== false ? 'STANDBY (BLUE)' : 'SIGN OFF')}
                </div>
                <div class="py-1.5 px-2 text-[10px] font-mono-tech font-bold uppercase border border-zinc-800 bg-zinc-950 text-zinc-300 text-center truncate">
                  OA-85: ${modeMeta.label}
                </div>
              </div>
            `;
          } else {
            const labels = dev.segment_labels || DEFAULT_SEGMENT_LABELS;
            const segmentsHtml = SEGMENT_ORDER.map((seg, idx) => {
              const isOn = Boolean(dev.segment_states && dev.segment_states[seg]);
              const pinNum = dev.segment_pin_map ? dev.segment_pin_map[seg] : '?';
              const segLabel = labels[seg] || seg.toUpperCase();
              const stateClass = isOn ? `seg-${seg}-on` : `seg-${seg}-off`;
              const spacerRing = idx < SEGMENT_ORDER.length - 1
                ? `<div class="litt-alu-ring w-16 h-[3px] border-y border-zinc-600/50"></div>`
                : '';
              return `
                <div id="seg-${dev.id}-${seg}"
                     class="litt-segment ${stateClass} w-16 h-6 flex items-center justify-between px-1.5 gap-0.5">
                  <span class="text-[8px] font-mono-tech font-extrabold uppercase truncate ${isOn ? 'text-black/85' : 'text-zinc-300/75'}">${segLabel}</span>
                  <span class="text-[8px] font-mono-tech font-bold shrink-0 ${isOn ? 'text-black/70' : 'text-zinc-400/70'}">P${pinNum}</span>
                </div>
                ${spacerRing}
              `;
            }).join('');

            const statusBadgesHtml = SEGMENT_ORDER.map(seg => {
              const isOn = Boolean(dev.segment_states && dev.segment_states[seg]);
              const segLabel = labels[seg] || seg.toUpperCase();
              return `
                <div id="status-badge-${dev.id}-${seg}" class="${getStatusBadgeClass(seg, isOn)}">
                  ${segLabel}
                </div>
              `;
            }).join('');

            centerVisualHtml = `
              <div class="flex flex-col items-center">
                <!-- Brushed Aluminum Top Cap -->
                <div class="litt-alu-ring w-16 h-2 rounded-t-[2px] border-b border-zinc-600/70"></div>
                <!-- 5 Frosted Polycarbonate Segments + Aluminum Spacer Rings -->
                <div class="flex flex-col items-center">
                  ${segmentsHtml}
                </div>
                <!-- Brushed Aluminum Controller Collar -->
                <div class="litt-alu-body w-16 h-10 border-t border-zinc-600/80"></div>
                <!-- Brushed Aluminum Base Column with m!ka center groove -->
                <div class="litt-alu-body w-16 h-6 border-t border-zinc-600/80 rounded-b-[2px] flex justify-center">
                  <div class="w-2.5 h-full bg-gradient-to-r from-zinc-700 via-zinc-900 to-zinc-600 border-x border-zinc-500/60"></div>
                </div>
              </div>
            `;
            footerStatusHtml = `<div class="grid grid-cols-3 gap-1">${statusBadgesHtml}</div>`;
          }

          return `
            <div id="card-${dev.id}" class="bg-[#0d0d0d] border ${cardBorder} flex flex-col justify-between relative">
              <div class="${headerClass} px-2.5 py-1 flex items-center justify-between text-[11px] font-mono-tech font-extrabold tracking-wider">
                <span class="truncate">${dev.name}</span>
                <span>${isBpl ? 'BPL' : 'LITT'} &bull; GPIO ${dev.gpio_port}</span>
              </div>

              <div class="relative flex-1 flex flex-col items-center justify-center py-4 px-3 bg-gradient-to-b from-[#0a0a0a] to-[#111113]">
                ${centerVisualHtml}

                ${!isOnline ? `
                  <div class="absolute inset-0 bg-black/55 flex items-center justify-center pointer-events-none">
                    <div class="px-3 py-1.5 bg-[#dc2626] border border-red-400 text-white font-mono-tech font-extrabold text-xs tracking-widest uppercase shadow-lg">
                      NODE OFFLINE
                    </div>
                  </div>
                ` : ''}
              </div>

              <div class="border-t border-[#262626] p-2 bg-black">
                <div class="flex items-center justify-between text-[10px] font-mono-tech text-zinc-500 mb-2">
                  <span>${dev.host}:${dev.port}</span>
                  <span class="text-zinc-300 uppercase truncate max-w-[55%]">STATE: ${dev.current_alert}</span>
                </div>
                ${footerStatusHtml}
              </div>
            </div>
          `;
        }).join('');
      }

      document.getElementById('setup-count-badge').textContent = `${devices.length} REGISTERED`;
      const setupList = document.getElementById('setup-device-list');
      if (devices.length === 0) {
        setupList.innerHTML = `<div class="text-xs font-mono-tech text-zinc-500 p-4 text-center">No devices registered yet. Add a Yellowtec Litt tower or Titus BPL On-Air Sign on the left.</div>`;
      } else {
        setupList.innerHTML = devices.map(dev => {
          const isBpl = dev.device_type === 'titus_bpl';
          const rulesHtml = (dev.rules && dev.rules.length > 0)
            ? `<div class="mt-2.5 pt-2 border-t border-zinc-800/80 space-y-1.5">
                <div class="text-[10px] font-mono-tech font-bold text-zinc-400 uppercase">AUTOMATION LOGIC RULES (${dev.rules.length})</div>
                ${dev.rules.map(r => {
                  const srcLabel = r.lw_source_mode === 'multicast'
                    ? `MCAST ${r.multicast_ip}:${r.multicast_port || 5004}`
                    : `LW CH ${r.lw_channel}`;
                  let desc = '';
                  if (r.rule_type === 'gpi') {
                    desc = `GPI ${r.source_host || dev.host} PORT ${r.gpi_port} PIN ${r.gpi_pin} (${r.trigger_active_low ? 'LOW' : 'HIGH'})`;
                  } else if (r.rule_type === 'telos_vx') {
                    const lineLbl = r.vx_line === 0 ? 'ANY LINE' : `LINE ${r.vx_line}`;
                    desc = `VX ${r.vx_host} [${r.vx_show || 'DEFAULT'}] ${lineLbl} = ${r.vx_trigger_state}`;
                  } else {
                    desc = `${srcLabel} &lt; ${r.silence_threshold_db}dBFS FOR ${r.trigger_delay_sec}s (RESTORE ${r.restore_delay_sec}s)${r.current_db !== null ? ` [NOW ${r.current_db}dB]` : ''}`;
                  }
                  const targetText = isBpl
                    ? `ON-AIR 85 (${r.pattern_key.toUpperCase()})`
                    : `${r.target_segment.toUpperCase()} (${r.pattern_key.toUpperCase()})`;
                  return `
                    <div class="flex items-center justify-between gap-2 bg-zinc-950 border ${r.active ? 'border-emerald-500/70' : 'border-zinc-800'} px-2.5 py-1.5 font-mono-tech text-[11px]">
                      <div class="truncate">
                        <span class="inline-block w-1.5 h-1.5 rounded-full mr-1.5 ${r.active ? 'bg-emerald-400 animate-ping' : 'bg-zinc-600'}"></span>
                        <strong class="text-zinc-200">${r.name}</strong>
                        <span class="text-zinc-400 ml-1.5">${desc}</span>
                        <span class="text-amber-400 ml-1.5">&rarr; ${targetText}</span>
                      </div>
                      <button onclick="handleDeleteRule('${dev.id}', '${r.id}')" class="text-red-400 hover:text-red-300 text-[10px] font-bold uppercase shrink-0">DEL</button>
                    </div>
                  `;
                }).join('')}
              </div>`
            : '';

          const pinDetail = isBpl
            ? `ON-AIR 85 PINS: IN1=${(dev.onair85_pin_map||{}).in1||1}, IN2=${(dev.onair85_pin_map||{}).in2||2}, IN3=${(dev.onair85_pin_map||{}).in3||3}, IN4=${(dev.onair85_pin_map||{}).in4||4} &bull; IDLE: ${dev.standby_blue !== false ? 'STANDBY BLUE' : 'DARK'}`
            : `PINS: R=${dev.segment_pin_map.red}, Y=${dev.segment_pin_map.yellow}, G=${dev.segment_pin_map.green}, B=${dev.segment_pin_map.blue}, W=${dev.segment_pin_map.white}`;

          return `
            <div class="bg-black border border-zinc-800 p-3">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <div class="flex items-center gap-2">
                    <span class="w-2 h-2 rounded-full ${dev.connected ? 'bg-emerald-500' : 'bg-red-500'}"></span>
                    <span class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</span>
                    <span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-sky-300">
                      ${isBpl ? 'TITUS BPL / ON-AIR 85' : 'YELLOWTEC LITT'}
                    </span>
                    <span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-zinc-400">
                      ${dev.connected ? 'ONLINE' : 'OFFLINE'}
                    </span>
                  </div>
                  <div class="font-mono-tech text-xs text-zinc-400 mt-1">
                    IP: <span class="text-zinc-200">${dev.host}:${dev.port}</span> &bull;
                    GPIO PORT: <span class="text-zinc-200">${dev.gpio_port}</span> &bull;
                    POLARITY: <span class="text-zinc-200">${dev.active_low ? 'ACTIVE-LOW' : 'ACTIVE-HIGH'}</span>
                  </div>
                  <div class="font-mono-tech text-[11px] text-zinc-500 mt-0.5">${pinDetail}</div>
                </div>
                <button onclick="handleDeleteDevice('${dev.id}', '${dev.name}')"
                  class="px-3 py-1.5 bg-red-950/70 hover:bg-red-800 border border-red-800 text-red-300 hover:text-white font-mono-tech font-bold text-xs uppercase transition">
                  REMOVE
                </button>
              </div>
              ${rulesHtml}
            </div>
          `;
        }).join('');
      }
    }

    function toggleRuleTypeFields() {
      const type = document.getElementById('rule-type-select').value;
      document.getElementById('rule-fields-gpi').classList.toggle('hidden', type !== 'gpi');
      document.getElementById('rule-fields-vx').classList.toggle('hidden', type !== 'telos_vx');
      document.getElementById('rule-fields-silence').classList.toggle('hidden', type !== 'silence');
    }

    function toggleSilenceSourceFields() {
      const mode = document.getElementById('rule-lw-source-mode').value;
      document.getElementById('silence-input-channel').classList.toggle('hidden', mode !== 'channel');
      document.getElementById('silence-input-multicast').classList.toggle('hidden', mode !== 'multicast');
    }

    async function handleAddRule(e) {
      e.preventDefault();
      const devId = document.getElementById('rule-device-select').value;
      if (!devId) {
        showToast('SELECT A TARGET DEVICE FIRST');
        return;
      }
      const dev = devices.find(d => d.id === devId);
      const isBpl = dev && dev.device_type === 'titus_bpl';
      const payload = {
        name: document.getElementById('rule-name').value,
        rule_type: document.getElementById('rule-type-select').value,
        target_segment: isBpl ? 'sign' : document.getElementById('rule-target-seg').value,
        pattern_key: document.getElementById('rule-pattern-key').value,
        source_host: document.getElementById('rule-source-host').value.trim() || null,
        gpi_port: parseInt(document.getElementById('rule-gpi-port').value, 10),
        gpi_pin: parseInt(document.getElementById('rule-gpi-pin').value, 10),
        trigger_active_low: document.getElementById('rule-gpi-active-low').value === 'true',
        lw_source_mode: document.getElementById('rule-lw-source-mode').value,
        lw_channel: parseInt(document.getElementById('rule-lw-channel').value, 10),
        multicast_ip: document.getElementById('rule-multicast-ip').value.trim() || null,
        multicast_port: parseInt(document.getElementById('rule-multicast-port').value, 10) || 5004,
        silence_threshold_db: parseFloat(document.getElementById('rule-silence-db').value),
        trigger_delay_sec: parseFloat(document.getElementById('rule-trigger-delay').value),
        restore_delay_sec: parseFloat(document.getElementById('rule-restore-delay').value),
        vx_host: document.getElementById('rule-vx-host').value.trim() || null,
        vx_port: parseInt(document.getElementById('rule-vx-port').value, 10) || 20510,
        vx_show: document.getElementById('rule-vx-show').value.trim(),
        vx_line: parseInt(document.getElementById('rule-vx-line').value, 10),
        vx_trigger_state: document.getElementById('rule-vx-state').value,
      };
      const res = await fetch(`/api/devices/${devId}/rules`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      if (res.ok) {
        document.getElementById('rule-name').value = '';
        showToast(`ADDED RULE ${payload.name.toUpperCase()}`);
      }
    }

    async function handleDeleteRule(deviceId, ruleId) {
      const res = await fetch(`/api/devices/${deviceId}/rules/${ruleId}`, { method: 'DELETE' });
      if (res.ok) {
        showToast('RULE REMOVED');
      }
    }

    function patchSegmentTick(deviceId, segmentStates) {
      const dev = devices.find(d => d.id === deviceId);
      if (!dev) return;
      dev.segment_states = segmentStates;

      SEGMENT_ORDER.forEach(seg => {
        const el = document.getElementById(`seg-${deviceId}-${seg}`);
        if (!el) return;
        const isOn = Boolean(segmentStates[seg]);
        el.classList.remove(`seg-${seg}-on`, `seg-${seg}-off`);
        el.classList.add(isOn ? `seg-${seg}-on` : `seg-${seg}-off`);

        const spans = el.querySelectorAll('span');
        if (spans[0]) spans[0].className = `text-[8px] font-mono-tech font-extrabold uppercase truncate ${isOn ? 'text-black/85' : 'text-zinc-300/75'}`;
        if (spans[1]) spans[1].className = `text-[8px] font-mono-tech font-bold shrink-0 ${isOn ? 'text-black/70' : 'text-zinc-400/70'}`;

        const badgeEl = document.getElementById(`status-badge-${deviceId}-${seg}`);
        if (badgeEl) {
          badgeEl.className = getStatusBadgeClass(seg, isOn);
        }
      });

      updateTopBanners();
    }

    function patchSignTick(deviceId, signActive, modeKey) {
      const dev = devices.find(d => d.id === deviceId);
      if (!dev) return;
      dev.sign_active = signActive;
      dev.onair85_mode = modeKey;

      const blade = document.getElementById(`bpl-blade-${deviceId}`);
      if (blade) {
        const isModeActive = modeKey && modeKey !== 'off';
        const strokeColor = (isModeActive && signActive)
          ? '#ef4444'
          : (dev.standby_blue !== false ? '#3b82f6' : '#3f3f46');

        blade.className = `bpl-acrylic ${getBplAcrylicClass(dev)} w-56 h-36 rounded-l-[2px] py-2.5 px-5 flex flex-col items-center justify-between gap-2 relative overflow-hidden`;
        const boxes = blade.querySelectorAll('div');
        if (boxes[0]) boxes[0].style.borderColor = strokeColor;
        if (boxes[1]) {
          boxes[1].style.borderColor = strokeColor;
          boxes[1].style.color = strokeColor;
        }
        const circle = blade.querySelector('circle');
        const poly = blade.querySelector('polygon');
        if (circle) circle.setAttribute('fill', strokeColor);
        if (poly) poly.setAttribute('fill', strokeColor);
      }
    }

    function connectWebSocket() {
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      socket = new WebSocket(`${proto}//${location.host}/ws`);

      socket.onopen = () => {
        const badge = document.getElementById('ws-badge');
        badge.textContent = 'WS LINK';
        badge.className = 'text-emerald-400';
      };

      socket.onmessage = (event) => {
        const msg = JSON.parse(event.data);
        if (msg.type === 'init' || msg.type === 'devices_sync') {
          devices = msg.devices || [];
          renderAllDevices();
        } else if (msg.type === 'device_update') {
          const idx = devices.findIndex(d => d.id === msg.device.id);
          if (idx >= 0) devices[idx] = msg.device;
          else devices.push(msg.device);
          renderAllDevices();
        } else if (msg.type === 'segment_tick') {
          patchSegmentTick(msg.device_id, msg.segment_states);
        } else if (msg.type === 'sign_tick') {
          patchSignTick(msg.device_id, msg.sign_active, msg.onair85_mode);
        }
      };

      socket.onclose = () => {
        const badge = document.getElementById('ws-badge');
        badge.textContent = 'RECONNECTING';
        badge.className = 'text-red-400';
        setTimeout(connectWebSocket, 2000);
      };
    }

    async function applySegmentConfig() {
      const devId = document.getElementById('custom-device-select').value;
      const modeKey = document.getElementById('custom-mode-select').value;

      if (!devId) {
        showToast('SELECT A TARGET DEVICE FIRST');
        return;
      }
      const dev = devices.find(d => d.id === devId);
      if (!dev) return;

      if (dev.device_type === 'titus_bpl') {
        await fetch(`/api/devices/${devId}/alert`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ onair85_mode: modeKey })
        });
        showToast(`UPDATED ${dev.name} -> ${modeKey.toUpperCase()}`);
        return;
      }

      const seg = document.getElementById('custom-seg-select').value;
      const customLabel = document.getElementById('custom-seg-label').value.trim().toUpperCase();

      if (customLabel) {
        await fetch(`/api/devices/${devId}/labels`, {
          method: 'PATCH',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ segment_labels: { [seg]: customLabel } })
        });
      }

      const nextPatterns = { ...(dev.patterns || {}) };
      nextPatterns[seg] = PATTERN_PRESET_MAP[modeKey] || { mode: 'off' };

      const activeSegs = SEGMENT_ORDER.filter(s => nextPatterns[s] && nextPatterns[s].mode !== 'off');
      const updatedLabels = { ...(dev.segment_labels || DEFAULT_SEGMENT_LABELS) };
      if (customLabel) updatedLabels[seg] = customLabel;

      const alertLabel = activeSegs.length === 0
        ? 'off'
        : activeSegs.map(s => updatedLabels[s]).join(' + ');

      await fetch(`/api/devices/${devId}/alert`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          alert_name: alertLabel,
          segments: nextPatterns
        })
      });
      showToast(`UPDATED ${dev.name} [${seg.toUpperCase()} -> ${updatedLabels[seg]}]`);
    }

    async function handleAddDevice(e) {
      e.preventDefault();
      const dtype = document.getElementById('dev-type').value;
      const payload = {
        name: document.getElementById('dev-name').value,
        device_type: dtype,
        host: document.getElementById('dev-host').value,
        port: parseInt(document.getElementById('dev-port').value, 10),
        gpio_port: parseInt(document.getElementById('dev-gpio-port').value, 10),
        active_low: document.getElementById('dev-active-low').value === 'true',
        standby_blue: document.getElementById('dev-standby-blue').value === 'true',
        segment_pin_map: {
          red: parseInt(document.getElementById('pin-red').value, 10),
          yellow: parseInt(document.getElementById('pin-yellow').value, 10),
          green: parseInt(document.getElementById('pin-green').value, 10),
          blue: parseInt(document.getElementById('pin-blue').value, 10),
          white: parseInt(document.getElementById('pin-white').value, 10),
        },
        onair85_pin_map: {
          in1: parseInt(document.getElementById('oa85-in1').value, 10),
          in2: parseInt(document.getElementById('oa85-in2').value, 10),
          in3: parseInt(document.getElementById('oa85-in3').value, 10),
          in4: parseInt(document.getElementById('oa85-in4').value, 10),
        }
      };

      const res = await fetch('/api/devices', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });

      if (res.ok) {
        document.getElementById('add-device-form').reset();
        document.getElementById('dev-type').value = dtype;
        document.getElementById('dev-port').value = 93;
        document.getElementById('dev-gpio-port').value = 1;
        document.getElementById('pin-red').value = 1;
        document.getElementById('pin-yellow').value = 2;
        document.getElementById('pin-green').value = 3;
        document.getElementById('pin-blue').value = 4;
        document.getElementById('pin-white').value = 5;
        document.getElementById('oa85-in1').value = 1;
        document.getElementById('oa85-in2').value = 2;
        document.getElementById('oa85-in3').value = 3;
        document.getElementById('oa85-in4').value = 4;
        showToast(`ADDED ${payload.name.toUpperCase()}`);
        switchView('main');
      }
    }

    async function handleDeleteDevice(deviceId, name) {
      const res = await fetch(`/api/devices/${deviceId}`, { method: 'DELETE' });
      if (res.ok) {
        showToast(`REMOVED ${name}`);
      }
    }

    connectWebSocket();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def serve_dashboard():
    return HTMLResponse(content=STUDIO_HTML)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=int(os.getenv("PORT", "8180")))