"""
LIGHTHOUSE — Multi-Device Broadcast Signal Controller for Axia LWRP & Telos VX
Supports:
- Yellowtec Litt 5-Segment Signal Towers (via NotABotYet Interface for Yellowtec Litt Signaling Device)
- Titus Technological Laboratories BPL Series On-Air Signs via NotABotYet ON-AIR 85
- Node-RED Style Visual Logic Flows (Inputs, Dynamic Boolean Gates, Outputs)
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
from typing import Dict, List, Optional, Union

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
FLOWS_FILE = DATA_DIR / "flows.json"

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

DEFAULT_ONAIR85_PIN_MAP = {
    "in1": 1,
    "in2": 2,
    "in3": 3,
    "in4": 4,
}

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


class DeviceConfig(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    name: str = Field(..., min_length=1, max_length=40)
    device_type: str = Field(default="litt", description="'litt' or 'titus_bpl' (On Air Light)")
    host: str = Field(...)
    port: int = Field(default=93, ge=1, le=65535)
    gpio_port: Union[int, str] = Field(default="1", description="Hardware GPIO port or console logic port assignment")
    active_low: bool = Field(default=True)
    segment_pin_map: Dict[str, int] = Field(default_factory=lambda: dict(DEFAULT_SEGMENT_MAP))
    segment_labels: Dict[str, str] = Field(default_factory=lambda: dict(DEFAULT_SEGMENT_LABELS))
    onair85_pin_map: Dict[str, int] = Field(default_factory=lambda: dict(DEFAULT_ONAIR85_PIN_MAP))
    standby_blue: bool = Field(default=True)


class DeviceCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=40)
    device_type: str = Field(default="litt")
    host: str = Field(..., min_length=1)
    port: int = Field(default=93, ge=1, le=65535)
    gpio_port: Union[int, str] = Field(default="1")
    active_low: bool = Field(default=True)
    segment_pin_map: Optional[Dict[str, int]] = None
    segment_labels: Optional[Dict[str, str]] = None
    onair85_pin_map: Optional[Dict[str, int]] = None
    standby_blue: bool = Field(default=True)


class DeviceUpdateRequest(BaseModel):
    name: Optional[str] = None
    device_type: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = Field(default=None, ge=1, le=65535)
    gpio_port: Optional[Union[int, str]] = None
    active_low: Optional[bool] = None
    segment_pin_map: Optional[Dict[str, int]] = None
    segment_labels: Optional[Dict[str, str]] = None
    onair85_pin_map: Optional[Dict[str, int]] = None
    standby_blue: Optional[bool] = None


class FlowNodeModel(BaseModel):
    id: str
    kind: str
    title: str
    x: float = 0
    y: float = 0
    config: dict = Field(default_factory=dict)


class FlowWireModel(BaseModel):
    id: str
    from_node: str = Field(..., alias="from")
    to_node: str = Field(..., alias="to")

    class Config:
        populate_by_name = True


class SavedFlowModel(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    name: str
    enabled: bool = True
    nodes: List[FlowNodeModel] = Field(default_factory=list)
    wires: List[FlowWireModel] = Field(default_factory=list)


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
def parse_logic_port_number(port_val: Union[int, str]) -> int:
    """Extracts numeric LWRP port index from '1', 'LP-1', 'GPIO-2', etc."""
    if isinstance(port_val, int):
        return max(1, port_val)
    m = re.search(r"(\d+)", str(port_val))
    return max(1, int(m.group(1))) if m else 1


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

    def is_pin_triggered(self, gpi_port: Union[int, str], pin: int, trigger_active_low: bool) -> bool:
        p_num = parse_logic_port_number(gpi_port)
        port_map = self.gpi_states.get(p_num, {})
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
                logger.info(f"[LWRP-GPI] Subscribed to GPI/Logic events on {self.host}:{self.port}")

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
# Axia LWRP Device Driver (Yellowtec Litt & On-Air Light / ON-AIR 85)
# ---------------------------------------------------------------------------
class AxiaLittDriver:
    def __init__(self, config: DeviceConfig):
        self.config = config
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self._conn_lock = asyncio.Lock()
        self._reconnect_task: Optional[asyncio.Task] = None

        self.pin_states: Dict[int, bool] = {pin: False for pin in range(1, 6)}
        self.segment_states: Dict[str, bool] = {seg: False for seg in self.config.segment_pin_map}
        self.active_tasks: Dict[str, asyncio.Task] = {}
        self.current_alert: str = "off"

        self.onair85_mode: str = "off"
        self.sign_active: bool = False
        self.current_patterns: Dict[str, SegmentPattern] = {
            seg: SegmentPattern(mode="off") for seg in self.config.segment_pin_map
        }
        self.last_error: Optional[str] = None
        self._running = True

    @property
    def connected(self) -> bool:
        return self.writer is not None and not self.writer.is_closing()

    def get_snapshot(self) -> dict:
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
        }

    async def start(self):
        await self.connect()
        if self.config.device_type == "titus_bpl":
            await self.apply_onair85_mode("off", alert_label="off")
        else:
            await self.apply_patterns({}, alert_label="off")
        self._reconnect_task = asyncio.create_task(self._keepalive_loop())

    async def _keepalive_loop(self):
        while self._running:
            await asyncio.sleep(5.0)
            if not self.connected and self._running:
                await self.connect()
                if self.connected:
                    await self._flush_gpo_state()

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

    def _format_lwrp_gpo_command(self) -> str:
        port_num = parse_logic_port_number(self.config.gpio_port)
        chars = []
        for pin in range(1, 6):
            is_on = self.pin_states.get(pin, False)
            if self.config.active_low:
                chars.append("l" if is_on else "H")
            else:
                chars.append("h" if is_on else "L")
        return f"GPO {port_num} {''.join(chars)}\r\n"

    async def _flush_gpo_state(self):
        cmd = self._format_lwrp_gpo_command()
        if not self.connected:
            return
        async with self._conn_lock:
            try:
                self.writer.write(cmd.encode("ascii"))
                await self.writer.drain()
            except Exception as e:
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
                "pin_states": dict(self.pin_states),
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
                "pin_states": dict(self.pin_states),
                "connected": self.connected,
            })

    async def stop_all_tasks(self):
        if not self.active_tasks:
            return
        tasks = list(self.active_tasks.values())
        self.active_tasks.clear()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _pattern_worker(self, segment: str, pin: int, pattern: SegmentPattern):
        try:
            if pattern.mode == "off":
                await self._set_segment_state(segment, pin, False)
            elif pattern.mode == "solid":
                await self._set_segment_state(segment, pin, True)
            elif pattern.mode == "flash":
                on_sec = max(0.02, pattern.on_ms / 1000.0)
                off_sec = max(0.02, pattern.off_ms / 1000.0)
                while True:
                    await self._set_segment_state(segment, pin, True)
                    await asyncio.sleep(on_sec)
                    await self._set_segment_state(segment, pin, False)
                    await asyncio.sleep(off_sec)
            elif pattern.mode == "pulse_sequence":
                seq = pattern.sequence_ms or [150, 100, 150, 600]
                while True:
                    for idx, dur_ms in enumerate(seq):
                        await self._set_segment_state(segment, pin, idx % 2 == 0)
                        await asyncio.sleep(max(0.02, dur_ms / 1000.0))
        except asyncio.CancelledError:
            pass

    async def _sign_sim_worker(self, sim_cfg: dict):
        try:
            mode = sim_cfg.get("mode", "off")
            if mode == "off":
                await self._set_sign_visual_state(False)
            elif mode in ("solid", "dim", "pulse"):
                await self._set_sign_visual_state(True)
            elif mode == "flash":
                on_sec = max(0.02, sim_cfg.get("on_ms", 500) / 1000.0)
                off_sec = max(0.02, sim_cfg.get("off_ms", 500) / 1000.0)
                while True:
                    await self._set_sign_visual_state(True)
                    await asyncio.sleep(on_sec)
                    await self._set_sign_visual_state(False)
                    await asyncio.sleep(off_sec)
            elif mode == "pulse_sequence":
                seq = sim_cfg.get("sequence_ms") or [150, 150]
                while True:
                    for idx, dur_ms in enumerate(seq):
                        await self._set_sign_visual_state(idx % 2 == 0)
                        await asyncio.sleep(max(0.02, dur_ms / 1000.0))
        except asyncio.CancelledError:
            pass

    async def apply_onair85_mode(self, mode_key: str, alert_label: Optional[str] = None):
        mode_def = ONAIR85_MODES.get(mode_key, ONAIR85_MODES["off"])
        resolved_key = mode_key if mode_key in ONAIR85_MODES else "off"
        await self.stop_all_tasks()

        self.onair85_mode = resolved_key
        if alert_label is not None:
            self.current_alert = alert_label

        for pin in self.pin_states:
            self.pin_states[pin] = False

        in_keys = ["in1", "in2", "in3", "in4"]
        for idx, is_active in enumerate(mode_def["pins"]):
            gpo_pin = self.config.onair85_pin_map.get(in_keys[idx], idx + 1)
            if 1 <= gpo_pin <= 5:
                self.pin_states[gpo_pin] = bool(is_active)

        await self._flush_gpo_state()

        sim_cfg = mode_def["sim"]
        self.sign_active = sim_cfg.get("mode", "off") != "off"
        if sim_cfg.get("mode") in ("flash", "pulse_sequence"):
            self.active_tasks["sign_sim"] = asyncio.create_task(self._sign_sim_worker(sim_cfg))

        await ws_manager.broadcast({"type": "device_update", "device": self.get_snapshot()})

    async def apply_patterns(self, segments: Dict[str, SegmentPattern], alert_label: Optional[str] = None):
        if self.config.device_type == "titus_bpl":
            await self.apply_onair85_mode("off", alert_label=alert_label or "off")
            return

        await self.stop_all_tasks()
        if alert_label is not None:
            self.current_alert = alert_label

        for pin in self.pin_states:
            self.pin_states[pin] = False
        for seg in self.segment_states:
            self.segment_states[seg] = False
            self.current_patterns[seg] = SegmentPattern(mode="off")

        for seg_name, pat in segments.items():
            seg_key = seg_name.lower()
            if seg_key not in self.config.segment_pin_map:
                continue
            pin = self.config.segment_pin_map[seg_key]
            self.current_patterns[seg_key] = pat
            if pat.mode == "solid":
                self.pin_states[pin] = True
                self.segment_states[seg_key] = True
            elif pat.mode in ("flash", "pulse_sequence"):
                self.active_tasks[seg_key] = asyncio.create_task(
                    self._pattern_worker(seg_key, pin, pat)
                )

        await self._flush_gpo_state()
        await ws_manager.broadcast({"type": "device_update", "device": self.get_snapshot()})


# ---------------------------------------------------------------------------
# Multi-Device & Visual Logic Flow Manager
# ---------------------------------------------------------------------------
class DeviceManager:
    def __init__(self):
        self.drivers: Dict[str, AxiaLittDriver] = {}
        self.flows: Dict[str, SavedFlowModel] = {}
        self.gpi_subscribers: Dict[str, LwrpGpiSubscriber] = {}
        self.vx_subscribers: Dict[str, TelosVxLwcpSubscriber] = {}
        self.silence_workers: Dict[str, LivewireSilenceWorker] = {}
        self.silence_since: Dict[str, Optional[float]] = {}
        self.silence_tripped: Dict[str, bool] = {}
        self.delay_last_raw: Dict[str, bool] = {}
        self.delay_transition_ts: Dict[str, float] = {}
        self.delay_output_state: Dict[str, bool] = {}
        self._flow_eval_task: Optional[asyncio.Task] = None
        self._last_device_signature: Dict[str, str] = {}

    def _ensure_data_dir(self):
        DATA_DIR.mkdir(parents=True, exist_ok=True)

    def save_config(self):
        self._ensure_data_dir()
        data = [drv.config.model_dump() for drv in self.drivers.values()]
        CONFIG_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")

    def save_flows(self):
        self._ensure_data_dir()
        data = [f.model_dump(by_alias=True) for f in self.flows.values()]
        FLOWS_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")

    def load_config(self) -> List[DeviceConfig]:
        if CONFIG_FILE.exists():
            try:
                raw = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
                return [DeviceConfig(**item) for item in raw]
            except Exception as e:
                logger.error(f"Failed to read {CONFIG_FILE}: {e}")
        return []

    def load_flows(self) -> List[SavedFlowModel]:
        if FLOWS_FILE.exists():
            try:
                raw = json.loads(FLOWS_FILE.read_text(encoding="utf-8"))
                return [SavedFlowModel(**item) for item in raw]
            except Exception as e:
                logger.error(f"Failed to read {FLOWS_FILE}: {e}")
        return []

    async def sync_listeners(self):
        needed_gpi: set = set()
        needed_vx: Dict[str, tuple] = {}
        needed_silence: Dict[str, tuple] = {}

        for flow in self.flows.values():
            if not flow.enabled:
                continue
            for node in flow.nodes:
                if node.kind != "input":
                    continue
                cfg = node.config or {}
                src = cfg.get("source_type", "gpi")
                if src == "gpi":
                    host = str(cfg.get("host", "")).strip()
                    if host:
                        needed_gpi.add((host, 93))
                elif src == "telos_vx":
                    host = str(cfg.get("vx_host", "")).strip()
                    show = str(cfg.get("vx_show", "")).strip()
                    if host:
                        key = f"{host}:20510:{show}"
                        needed_vx[key] = (host, 20510, show)
                elif src == "silence":
                    raw_src = str(cfg.get("sil_src", "1001")).strip()
                    if "." in raw_src:
                        m_ip = raw_src
                    else:
                        ch = int(raw_src) if raw_src.isdigit() else 1001
                        m_ip = lw_channel_to_multicast(ch)
                    key = f"{m_ip}:5004"
                    needed_silence[key] = (m_ip, 5004, raw_src)

        for key in list(self.gpi_subscribers.keys()):
            h, p_str = key.split(":")
            if (h, int(p_str)) not in needed_gpi:
                sub = self.gpi_subscribers.pop(key)
                await sub.stop()
        for host, port in needed_gpi:
            key = f"{host}:{port}"
            if key not in self.gpi_subscribers:
                sub = LwrpGpiSubscriber(host, port)
                self.gpi_subscribers[key] = sub
                sub.start()

        for key in list(self.vx_subscribers.keys()):
            if key not in needed_vx:
                sub = self.vx_subscribers.pop(key)
                await sub.stop()
        for key, (host, port, show) in needed_vx.items():
            if key not in self.vx_subscribers:
                sub = TelosVxLwcpSubscriber(host, port, show)
                self.vx_subscribers[key] = sub
                sub.start()

        for key in list(self.silence_workers.keys()):
            if key not in needed_silence:
                w = self.silence_workers.pop(key)
                await w.stop()
        for key, (m_ip, u_port, label) in needed_silence.items():
            if key not in self.silence_workers:
                w = LivewireSilenceWorker(m_ip, u_port, label)
                self.silence_workers[key] = w
                w.start()

    def _eval_input_node(self, node: FlowNodeModel) -> bool:
        cfg = node.config or {}
        src = cfg.get("source_type", "gpi")
        if src == "gpi":
            host = str(cfg.get("host", "")).strip()
            sub = self.gpi_subscribers.get(f"{host}:93")
            if not sub:
                return False
            return sub.is_pin_triggered(
                cfg.get("gpi_port", "1"),
                int(cfg.get("gpi_pin", 1)),
                bool(cfg.get("active_low", True)),
            )
        elif src == "telos_vx":
            host = str(cfg.get("vx_host", "")).strip()
            show = str(cfg.get("vx_show", "")).strip()
            sub = self.vx_subscribers.get(f"{host}:20510:{show}")
            if not sub:
                return False
            return sub.is_line_in_state(
                int(cfg.get("vx_line", 0)),
                str(cfg.get("vx_state", "RINGING")),
            )
        elif src == "silence":
            raw_src = str(cfg.get("sil_src", "1001")).strip()
            m_ip = raw_src if "." in raw_src else lw_channel_to_multicast(int(raw_src) if raw_src.isdigit() else 1001)
            worker = self.silence_workers.get(f"{m_ip}:5004")
            if not worker:
                return False
            thresh = float(cfg.get("sil_db", -50.0))
            delay_sec = float(cfg.get("sil_delay", 10.0))
            now = time.monotonic()
            no_audio = (worker.last_packet_ts == 0.0) or ((now - worker.last_packet_ts) > 1.5)
            is_silent = no_audio or (worker.current_db <= thresh)
            if is_silent:
                if self.silence_since.get(node.id) is None:
                    self.silence_since[node.id] = now
                if (now - self.silence_since[node.id]) >= delay_sec:
                    self.silence_tripped[node.id] = True
            else:
                self.silence_since[node.id] = None
                self.silence_tripped[node.id] = False
            return self.silence_tripped.get(node.id, False)
        return False

    def _eval_boolean_statement(self, expr: str, inputs: List[bool]) -> bool:
        try:
            parsed = (expr or "IN1").upper()
            for idx in range(max(len(inputs), 8), 0, -1):
                val = "True" if (idx <= len(inputs) and inputs[idx - 1]) else "False"
                parsed = re.sub(rf"\bIN{idx}\b", val, parsed)
            parsed = re.sub(r"\bAND\b", " and ", parsed)
            parsed = re.sub(r"\bOR\b", " or ", parsed)
            parsed = re.sub(r"\bNOT\b", " not ", parsed)
            parsed = re.sub(r"\bXOR\b", " != ", parsed)
            if not re.fullmatch(r"[TrueFalsandornt!=()\s]+", parsed):
                return bool(inputs[0]) if inputs else False
            return bool(eval(parsed, {"__builtins__": None}, {}))
        except Exception:
            return bool(inputs[0]) if inputs else False

    async def _evaluate_all_flows(self):
        desired_litt: Dict[str, Dict[str, SegmentPattern]] = {d_id: {} for d_id in self.drivers}
        desired_bpl: Dict[str, str] = {}

        for flow in self.flows.values():
            if not flow.enabled:
                continue
            node_map = {n.id: n for n in flow.nodes}
            states: Dict[str, bool] = {}

            for n in flow.nodes:
                if n.kind == "input":
                    states[n.id] = self._eval_input_node(n)
                else:
                    states[n.id] = False

            for _ in range(len(flow.nodes) + 2):
                for n in flow.nodes:
                    if n.kind == "input":
                        continue
                    inc_vals = [
                        states.get(w.from_node, False)
                        for w in flow.wires
                        if w.to_node == n.id and w.from_node in node_map
                    ]
                    if n.kind == "output":
                        states[n.id] = any(inc_vals)
                    elif n.kind == "translator":
                        if not inc_vals:
                            states[n.id] = False
                            continue
                        cfg = n.config or {}
                        t_mode = cfg.get("tr_mode", "statement")
                        if t_mode in ("direct", "rising_edge"):
                            states[n.id] = inc_vals[0]
                        elif t_mode in ("invert", "falling_edge"):
                            states[n.id] = not inc_vals[0]
                        else:
                            states[n.id] = self._eval_boolean_statement(cfg.get("tr_expr", "IN1"), inc_vals)
                    elif n.kind == "delay":
                        raw_in = any(inc_vals)
                        cfg = n.config or {}
                        d_mode = cfg.get("delay_mode", "delay_on")
                        on_sec = float(cfg.get("delay_on_sec", 0.0))
                        off_sec = float(cfg.get("delay_off_sec", 0.0))
                        now = time.monotonic()
                        prev_raw = self.delay_last_raw.get(n.id)
                        if prev_raw is None:
                            self.delay_last_raw[n.id] = raw_in
                            self.delay_output_state[n.id] = raw_in
                        elif prev_raw != raw_in:
                            self.delay_last_raw[n.id] = raw_in
                            self.delay_transition_ts[n.id] = now

                        elapsed = now - self.delay_transition_ts.get(n.id, now)
                        if raw_in:
                            req = on_sec if d_mode in ("delay_on", "delay_both") else 0.0
                            if elapsed >= req:
                                self.delay_output_state[n.id] = True
                        else:
                            req = off_sec if d_mode in ("delay_off", "delay_both") else 0.0
                            if elapsed >= req:
                                self.delay_output_state[n.id] = False
                        states[n.id] = self.delay_output_state.get(n.id, False)
                    elif n.kind == "gate":
                        if not inc_vals:
                            states[n.id] = False
                            continue
                        g_type = (n.config or {}).get("gate_type", "gate_and")
                        if g_type == "gate_and":
                            states[n.id] = all(inc_vals)
                        elif g_type == "gate_or":
                            states[n.id] = any(inc_vals)
                        elif g_type == "gate_nand":
                            states[n.id] = not all(inc_vals)
                        elif g_type == "gate_nor":
                            states[n.id] = not any(inc_vals)
                        elif g_type == "gate_xor":
                            states[n.id] = (sum(1 for v in inc_vals if v) % 2) == 1
                        elif g_type == "gate_xnor":
                            states[n.id] = all(v == inc_vals[0] for v in inc_vals)
                        elif g_type == "gate_not":
                            states[n.id] = not inc_vals[0]
                        else:
                            states[n.id] = inc_vals[0]

            for n in flow.nodes:
                if n.kind == "output" and states.get(n.id, False):
                    cfg = n.config or {}
                    dev_id = cfg.get("device_id")
                    drv = self.drivers.get(dev_id)
                    if not drv:
                        continue
                    if drv.config.device_type == "titus_bpl":
                        desired_bpl[dev_id] = cfg.get("bpl_mode", "steady_on")
                    else:
                        seg = cfg.get("segment", "red")
                        pat_key = cfg.get("pattern", "solid")
                        preset = PATTERN_PRESETS.get(pat_key, {"mode": "solid"})
                        desired_litt[dev_id][seg] = SegmentPattern(**preset)

        for dev_id, drv in self.drivers.items():
            if drv.config.device_type == "titus_bpl":
                target_mode = desired_bpl.get(dev_id, "off")
                sig = f"bpl:{target_mode}"
                if self._last_device_signature.get(dev_id) != sig:
                    self._last_device_signature[dev_id] = sig
                    await drv.apply_onair85_mode(target_mode, alert_label=target_mode)
            else:
                seg_map = desired_litt.get(dev_id, {})
                sig = json.dumps({k: v.model_dump() for k, v in sorted(seg_map.items())})
                if self._last_device_signature.get(dev_id) != sig:
                    self._last_device_signature[dev_id] = sig
                    await drv.apply_patterns(seg_map, alert_label="flow" if seg_map else "off")

    async def _flow_loop(self):
        while True:
            try:
                await self._evaluate_all_flows()
            except Exception as e:
                logger.error(f"Flow evaluation error: {e}")
            await asyncio.sleep(0.15)

    async def startup(self):
        for cfg in self.load_config():
            drv = AxiaLittDriver(cfg)
            self.drivers[cfg.id] = drv
            await drv.start()
        for flow in self.load_flows():
            self.flows[flow.id] = flow
        await self.sync_listeners()
        self._flow_eval_task = asyncio.create_task(self._flow_loop())

    async def shutdown(self):
        if self._flow_eval_task:
            self._flow_eval_task.cancel()
        for sub in self.gpi_subscribers.values():
            await sub.stop()
        for sub in self.vx_subscribers.values():
            await sub.stop()
        for w in self.silence_workers.values():
            await w.stop()
        for drv in self.drivers.values():
            await drv.disconnect()

    async def add_device(self, req: DeviceCreateRequest) -> AxiaLittDriver:
        cfg = DeviceConfig(
            name=req.name.strip(),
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
        self.save_config()
        await drv.start()
        await ws_manager.broadcast({"type": "full_state", "devices": self.list_snapshots()})
        return drv

    async def update_device(self, device_id: str, req: DeviceUpdateRequest) -> AxiaLittDriver:
        drv = self.drivers.get(device_id)
        if not drv:
            raise HTTPException(status_code=404, detail="Device not found")
        if req.name is not None:
            drv.config.name = req.name.strip()
        if req.device_type is not None:
            drv.config.device_type = req.device_type
        if req.host is not None:
            drv.config.host = req.host.strip()
        if req.port is not None:
            drv.config.port = req.port
        if req.gpio_port is not None:
            drv.config.gpio_port = req.gpio_port
        if req.active_low is not None:
            drv.config.active_low = req.active_low
        if req.segment_pin_map is not None:
            drv.config.segment_pin_map = req.segment_pin_map
        if req.segment_labels is not None:
            drv.config.segment_labels = req.segment_labels
        if req.onair85_pin_map is not None:
            drv.config.onair85_pin_map = req.onair85_pin_map
        if req.standby_blue is not None:
            drv.config.standby_blue = req.standby_blue

        self.save_config()
        await drv.disconnect()
        drv._running = True
        await drv.start()
        self._last_device_signature.pop(device_id, None)
        await ws_manager.broadcast({"type": "full_state", "devices": self.list_snapshots()})
        return drv

    async def remove_device(self, device_id: str):
        drv = self.drivers.pop(device_id, None)
        if not drv:
            raise HTTPException(status_code=404, detail="Device not found")
        await drv.disconnect()
        self.save_config()
        await ws_manager.broadcast({"type": "full_state", "devices": self.list_snapshots()})

    def list_snapshots(self) -> List[dict]:
        return [drv.get_snapshot() for drv in self.drivers.values()]

    def list_flows(self) -> List[dict]:
        return [f.model_dump(by_alias=True) for f in self.flows.values()]


manager = DeviceManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await manager.startup()
    yield
    await manager.shutdown()


app = FastAPI(title="Lighthouse Broadcast Signal Controller", version="3.0.0", lifespan=lifespan)


# ---------------------------------------------------------------------------
# REST & WebSocket API
# ---------------------------------------------------------------------------
@app.get("/api/devices")
async def get_devices():
    return {"devices": manager.list_snapshots()}


@app.post("/api/devices")
async def create_device(req: DeviceCreateRequest):
    drv = await manager.add_device(req)
    return {"status": "created", "device": drv.get_snapshot()}


@app.put("/api/devices/{device_id}")
async def edit_device(device_id: str, req: DeviceUpdateRequest):
    drv = await manager.update_device(device_id, req)
    return {"status": "updated", "device": drv.get_snapshot()}


@app.delete("/api/devices/{device_id}")
async def delete_device(device_id: str):
    await manager.remove_device(device_id)
    return {"status": "deleted"}


@app.get("/api/flows")
async def get_flows():
    return {"flows": manager.list_flows()}


@app.post("/api/flows")
async def save_flow(flow: SavedFlowModel):
    manager.flows[flow.id] = flow
    manager.save_flows()
    manager._last_device_signature.clear()
    await manager.sync_listeners()
    await ws_manager.broadcast({"type": "flows_updated", "flows": manager.list_flows()})
    return {"status": "saved", "flow": flow.model_dump(by_alias=True)}


@app.delete("/api/flows/{flow_id}")
async def delete_flow(flow_id: str):
    if flow_id in manager.flows:
        del manager.flows[flow_id]
        manager.save_flows()
        manager._last_device_signature.clear()
        await manager.sync_listeners()
        await ws_manager.broadcast({"type": "flows_updated", "flows": manager.list_flows()})
    return {"status": "deleted"}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await ws_manager.connect(websocket)
    await websocket.send_text(json.dumps({
        "type": "full_state",
        "devices": manager.list_snapshots(),
        "flows": manager.list_flows(),
    }))
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)


# ---------------------------------------------------------------------------
# Single-Page Web UI (Streamlined Signal Monitor, Node-RED Logic Flows, Devices)
# ---------------------------------------------------------------------------
HTML_UI = """<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>LIGHTHOUSE — Axia LWRP, Telos VX &amp; On-Air Controller</title>
  <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='7' fill='%2309090b' stroke='%2327272a'/%3E%3Crect x='11.5' y='3.5' width='9' height='2' rx='1' fill='%23a1a1aa'/%3E%3Crect x='11.5' y='6' width='9' height='3.4' rx='0.6' fill='%23ef4444'/%3E%3Crect x='11.5' y='10' width='9' height='3.4' rx='0.6' fill='%23eab308'/%3E%3Crect x='11.5' y='14' width='9' height='3.4' rx='0.6' fill='%2322c55e'/%3E%3Crect x='11.5' y='18' width='9' height='3.4' rx='0.6' fill='%233b82f6'/%3E%3Crect x='11.5' y='22' width='9' height='6.5' rx='1' fill='%2371717a'/%3E%3Cline x1='6' y1='7.7' x2='9' y2='7.7' stroke='%23ef4444' stroke-width='1.5' stroke-linecap='round'/%3E%3Cline x1='23' y1='7.7' x2='26' y2='7.7' stroke='%23ef4444' stroke-width='1.5' stroke-linecap='round'/%3E%3Cline x1='6' y1='15.7' x2='9' y2='15.7' stroke='%2322c55e' stroke-width='1.5' stroke-linecap='round'/%3E%3Cline x1='23' y1='15.7' x2='26' y2='15.7' stroke='%2322c55e' stroke-width='1.5' stroke-linecap='round'/%3E%3C/svg%3E" />
  <script src="https://cdn.tailwindcss.com"></script>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;700;800&display=swap" rel="stylesheet" />
  <style>
    body {
      font-family: 'Inter', sans-serif;
      background-color: #09090b;
      color: #f4f4f5;
    }
    .font-mono-tech {
      font-family: 'JetBrains Mono', monospace;
    }
    /* Yellowtec Litt 5-Segment Realistic Brushed Aluminum & Translucent Diffuser Styling */
    .litt-cylinder-body {
      position: relative;
      overflow: hidden;
      background: linear-gradient(90deg, rgba(0,0,0,0.34) 0%, rgba(255,255,255,0.14) 26%, rgba(255,255,255,0.03) 55%, rgba(0,0,0,0.42) 100%);
    }
    .litt-metal-cap {
      background: linear-gradient(90deg, #9fa6b0 0%, #c6ccd4 26%, #d5dbe2 48%, #a6adb7 78%, #858d97 100%);
      box-shadow: inset 0 1px 0 rgba(255,255,255,0.4), inset 0 -1px 2px rgba(0,0,0,0.28);
    }
    .litt-metal-ring {
      background: linear-gradient(90deg, #8e96a0 0%, #bcc3cc 28%, #ced4dc 50%, #969ea8 80%, #78808a 100%);
      border-top: 1px solid rgba(255,255,255,0.28);
      border-bottom: 1px solid rgba(0,0,0,0.38);
    }
    .litt-base-housing {
      background: linear-gradient(90deg, #98a0aa 0%, #c1c8d0 24%, #d1d7de 46%, #9da5af 76%, #7d858f 100%);
      box-shadow: inset 0 2px 3px rgba(255,255,255,0.35), inset 0 -4px 8px rgba(0,0,0,0.32);
    }
    .litt-groove-slot {
      background: linear-gradient(90deg, #27272a 0%, #52525b 45%, #18181b 100%);
      box-shadow: inset 0 2px 4px rgba(0,0,0,0.85);
    }
    .seg-off-red {
      background-color: #361316;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.44) 0%, rgba(248,113,113,0.12) 28%, rgba(239,68,68,0.04) 55%, rgba(0,0,0,0.52) 100%);
      color: #fca5a5;
    }
    .seg-off-yellow {
      background-color: #35290e;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.44) 0%, rgba(250,204,21,0.12) 28%, rgba(234,179,8,0.04) 55%, rgba(0,0,0,0.52) 100%);
      color: #fde047;
    }
    .seg-off-green {
      background-color: #0e301d;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.44) 0%, rgba(74,222,128,0.12) 28%, rgba(34,197,94,0.04) 55%, rgba(0,0,0,0.52) 100%);
      color: #86efac;
    }
    .seg-off-blue {
      background-color: #10243e;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.44) 0%, rgba(96,165,250,0.12) 28%, rgba(59,130,246,0.04) 55%, rgba(0,0,0,0.52) 100%);
      color: #93c5fd;
    }
    .seg-off-white {
      background-color: #2c2f36;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.42) 0%, rgba(255,255,255,0.14) 28%, rgba(255,255,255,0.04) 55%, rgba(0,0,0,0.50) 100%);
      color: #d4d4d8;
    }
    .seg-on-red {
      background-color: #ef4444;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.22) 0%, rgba(255,255,255,0.34) 26%, rgba(255,255,255,0.05) 55%, rgba(0,0,0,0.28) 100%);
      box-shadow: 0 0 22px rgba(239,68,68,0.75), inset 0 0 8px rgba(255,255,255,0.45);
      color: #ffffff;
    }
    .seg-on-yellow {
      background-color: #eab308;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.18) 0%, rgba(255,255,255,0.42) 26%, rgba(255,255,255,0.08) 55%, rgba(0,0,0,0.24) 100%);
      box-shadow: 0 0 22px rgba(234,179,8,0.75), inset 0 0 8px rgba(255,255,255,0.55);
      color: #18181b;
    }
    .seg-on-green {
      background-color: #22c55e;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.2) 0%, rgba(255,255,255,0.34) 26%, rgba(255,255,255,0.05) 55%, rgba(0,0,0,0.26) 100%);
      box-shadow: 0 0 22px rgba(34,197,94,0.75), inset 0 0 8px rgba(255,255,255,0.45);
      color: #ffffff;
    }
    .seg-on-blue {
      background-color: #3b82f6;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.2) 0%, rgba(255,255,255,0.34) 26%, rgba(255,255,255,0.05) 55%, rgba(0,0,0,0.26) 100%);
      box-shadow: 0 0 22px rgba(59,130,246,0.75), inset 0 0 8px rgba(255,255,255,0.45);
      color: #ffffff;
    }
    .seg-on-white {
      background-color: #f8fafc;
      background-image: linear-gradient(90deg, rgba(0,0,0,0.14) 0%, rgba(255,255,255,0.55) 26%, rgba(255,255,255,0.12) 55%, rgba(0,0,0,0.18) 100%);
      box-shadow: 0 0 24px rgba(248,250,252,0.85), inset 0 0 10px #ffffff;
      color: #09090b;
    }

    /* Edge-Lit Acrylic On-Air Light Styling */
    .bpl-acrylic-blade {
      position: relative;
      border-radius: 3px;
      backdrop-filter: blur(2px);
      transition: all 0.14s ease;
    }
    .bpl-standby-blue {
      background: linear-gradient(135deg, rgba(29, 78, 216, 0.30) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.32) 100%);
      border: 1.5px solid #3b82f6;
      box-shadow:
        0 0 22px rgba(37, 99, 235, 0.65),
        inset 0 0 10px rgba(96, 165, 250, 0.45);
    }
    .bpl-onair-red {
      background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%);
      border: 1.5px solid #ef4444;
      box-shadow:
        0 0 22px rgba(239, 68, 68, 0.75),
        inset 0 0 10px rgba(248, 113, 113, 0.50);
    }
    .bpl-dark-off {
      background: linear-gradient(135deg, rgba(39, 39, 42, 0.35) 0%, rgba(9, 9, 11, 0.85) 100%);
      border: 1.5px solid #3f3f46;
      box-shadow: inset 0 0 8px rgba(0, 0, 0, 0.7);
    }

    /* Node-RED Style Dot-Gridded Flow Canvas */
    .flow-grid-bg {
      background-color: #09090b;
      background-image: radial-gradient(rgba(161, 161, 170, 0.14) 1.25px, transparent 1.25px);
      background-size: 20px 20px;
    }
    .flow-node {
      position: absolute;
      width: 200px;
      border-radius: 6px;
      background: #141417;
      border: 1px solid #3f3f46;
      box-shadow: 0 8px 20px rgba(0, 0, 0, 0.65);
      cursor: grab;
      z-index: 10;
    }
    .flow-node:active {
      cursor: grabbing;
    }
    .flow-node.node-active {
      border-color: #10b981;
      box-shadow: 0 0 16px rgba(16, 185, 129, 0.45);
    }
    .flow-port {
      width: 14px;
      height: 14px;
      border-radius: 9999px;
      background: #27272a;
      border: 2px solid #a1a1aa;
      cursor: crosshair;
      transition: transform 0.1s ease, background-color 0.1s ease, border-color 0.1s ease;
    }
    .flow-port:hover {
      transform: scale(1.3);
      background: #10b981;
      border-color: #ffffff;
    }
  </style>
</head>
<body class="min-h-screen flex flex-col">

  <!-- TOP NAVIGATION BAR -->
  <header class="border-b border-zinc-800 bg-zinc-950/90 backdrop-blur sticky top-0 z-30">
    <div class="max-w-7xl mx-auto px-4 sm:px-6 h-16 flex items-center justify-between gap-4">
      <div class="flex items-center gap-3">
        <div class="w-9 h-9 rounded-lg bg-zinc-900 border border-zinc-700/80 flex items-center justify-center shadow-inner">
          <svg class="w-6 h-6" viewBox="0 0 32 32" fill="none" xmlns="http://www.w3.org/2000/svg">
            <!-- Subtle Beacon Rays -->
            <line x1="5" y1="7.5" x2="8.5" y2="7.5" stroke="#ef4444" stroke-width="1.6" stroke-linecap="round"/>
            <line x1="23.5" y1="7.5" x2="27" y2="7.5" stroke="#ef4444" stroke-width="1.6" stroke-linecap="round"/>
            <line x1="5" y1="15.5" x2="8.5" y2="15.5" stroke="#22c55e" stroke-width="1.6" stroke-linecap="round"/>
            <line x1="23.5" y1="15.5" x2="27" y2="15.5" stroke="#22c55e" stroke-width="1.6" stroke-linecap="round"/>
            <!-- Top Aluminum Cap -->
            <rect x="11" y="3" width="10" height="2" rx="1" fill="#a1a1aa"/>
            <!-- 4 Illuminated Litt Segments (Red, Yellow, Green, Blue) -->
            <rect x="11" y="5.7" width="10" height="3.3" rx="0.6" fill="#ef4444"/>
            <rect x="11" y="9.7" width="10" height="3.3" rx="0.6" fill="#eab308"/>
            <rect x="11" y="13.7" width="10" height="3.3" rx="0.6" fill="#22c55e"/>
            <rect x="11" y="17.7" width="10" height="3.3" rx="0.6" fill="#3b82f6"/>
            <!-- Brushed Aluminum Base & Groove -->
            <rect x="11" y="21.8" width="10" height="7" rx="1" fill="#71717a"/>
            <rect x="15" y="25.5" width="2" height="3.3" rx="0.4" fill="#27272a"/>
          </svg>
        </div>
        <div>
          <div class="flex items-center gap-2">
            <h1 class="font-mono-tech font-extrabold text-lg tracking-wider text-zinc-100">LIGHTHOUSE</h1>
            <span class="text-[10px] font-mono-tech uppercase px-2 py-0.5 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30">
              AXIA LWRP &bull; TELOS VX
            </span>
          </div>
          <p class="text-[11px] text-zinc-400 hidden sm:block">Yellowtec Litt &amp; Studio On-Air Light Controller</p>
        </div>
      </div>

      <!-- Navigation Tabs -->
      <nav class="flex items-center gap-1.5 bg-zinc-900 p-1 rounded-lg border border-zinc-800">
        <button id="tab-monitor" onclick="switchTab('monitor')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700 transition">
          SIGNAL MONITOR
        </button>
        <button id="tab-flows" onclick="switchTab('flows')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100 transition">
          LOGIC FLOWS
        </button>
        <button id="tab-devices" onclick="switchTab('devices')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100 transition">
          DEVICES
        </button>
      </nav>
    </div>
  </header>

  <!-- STATUS BANNER / TOAST -->
  <div id="toast-bar" class="hidden max-w-7xl w-full mx-auto px-4 sm:px-6 pt-3">
    <div id="toast-msg" class="px-3 py-2 rounded-lg border text-xs font-mono-tech"></div>
  </div>

  <!-- MAIN CONTENT -->
  <main class="flex-1 max-w-7xl w-full mx-auto px-4 sm:px-6 py-6">

    <!-- =========================================================
         VIEW 1: SIGNAL MONITOR
         ========================================================= -->
    <section id="view-monitor" class="space-y-6">
      <div class="bg-zinc-900/70 border border-zinc-800 rounded-xl p-4">
        <div>
          <h2 class="text-xs font-mono-tech font-bold uppercase tracking-wider text-zinc-400">FACILITY SIGNAL DEVICES</h2>
          <p class="text-xs text-zinc-500 mt-0.5">Live Yellowtec Litt &amp; Studio On-Air Light status driven by your active Logic Flows.</p>
        </div>
      </div>

      <!-- Devices Grid -->
      <div id="devices-grid" class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6"></div>
    </section>

    <!-- =========================================================
         VIEW 2: LOGIC FLOWS (LIST VIEW + NODE-RED STYLE BUILDER)
         ========================================================= -->
    <section id="view-flows" class="hidden space-y-6">

      <!-- SUB-VIEW A: SAVED LOGIC FLOWS LIST -->
      <div id="flows-list-view" class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5">
        <div class="flex items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">LOGIC FLOWS</h2>
            <p class="text-xs text-zinc-400 mt-0.5">Visual automation flows connecting Axia GPI, Telos VX, and Livewire Silence inputs to Litt towers and On-Air Lights.</p>
          </div>
          <button onclick="openFlowEditor(null)" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs tracking-wider uppercase transition shrink-0">
            + NEW LOGIC FLOW
          </button>
        </div>

        <div id="saved-flows-list" class="mt-4 space-y-2.5"></div>
      </div>

      <!-- SUB-VIEW B: NODE-RED STYLE FLOW BUILDER -->
      <div id="flows-builder-view" class="hidden space-y-4">
        <!-- Top Flow Editor Bar -->
        <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-4 flex flex-col lg:flex-row lg:items-center justify-between gap-3">
          <div class="flex flex-wrap items-center gap-3">
            <button onclick="closeFlowEditor()" class="px-3 py-1.5 rounded-lg bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-zinc-200 font-mono-tech font-bold text-xs">
              &larr; BACK TO FLOWS
            </button>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">FLOW NAME</label>
              <input id="flow-editor-name" type="text" value="Studio A On-Air Logic"
                class="bg-black border border-zinc-700 rounded px-2.5 py-1 text-xs font-mono-tech font-bold text-zinc-100 focus:outline-none focus:border-emerald-500" />
            </div>
            <label class="flex items-center gap-2 text-xs font-mono-tech text-zinc-300 cursor-pointer pt-3">
              <input id="flow-editor-enabled" type="checkbox" checked class="accent-emerald-500 w-4 h-4" />
              ENABLED
            </label>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">GRID SNAP</label>
              <select id="flow-grid-snap" onchange="updateGridSnap(this.value)"
                class="bg-black border border-zinc-700 rounded px-2 py-1 text-xs font-mono-tech font-bold text-zinc-100 focus:outline-none focus:border-emerald-500">
                <option value="10">10 PX</option>
                <option value="20" selected>20 PX</option>
                <option value="30">30 PX</option>
                <option value="40">40 PX</option>
                <option value="50">50 PX</option>
              </select>
            </div>
          </div>

          <div class="flex flex-wrap items-center gap-2">
            <span id="flow-wire-hint" class="hidden text-[10px] font-mono-tech text-sky-300 bg-sky-950/70 border border-sky-700 px-2.5 py-1.5 rounded">
              CLICK TARGET INPUT PORT TO CONNECT (OR CLICK CANVAS TO CANCEL)
            </span>
            <button onclick="saveCurrentFlow()" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs tracking-wider uppercase transition">
              SAVE &amp; DEPLOY FLOW
            </button>
          </div>
        </div>

        <!-- Main Palette (Left) + Dot-Gridded Canvas (Right) -->
        <div class="flex flex-col sm:flex-row items-stretch gap-3">
          <!-- Left Compact Node Palette -->
          <div class="w-full sm:w-56 shrink-0 bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5 flex flex-col justify-between gap-4">
            <div class="space-y-3">
              <div>
                <h3 class="font-mono-tech font-bold text-xs text-zinc-200 uppercase tracking-wider">NODES</h3>
                <p class="text-[10px] text-zinc-400 mt-0.5">Drag onto canvas or click to add.</p>
              </div>

              <div class="space-y-2 font-mono-tech text-xs">
                <div draggable="true" ondragstart="onPaletteDragStart(event, 'input')" onclick="addNodeAtCenter('input')"
                  class="p-2.5 rounded-lg bg-emerald-950/40 border border-emerald-700/70 hover:border-emerald-400 cursor-grab transition flex items-center justify-between gap-2">
                  <div class="min-w-0">
                    <div class="font-extrabold text-emerald-300 text-[11px]">INPUT</div>
                    <div class="text-[9px] text-zinc-400 truncate">GPI, Telos VX, Silence</div>
                  </div>
                  <span class="w-2.5 h-2.5 rounded-full bg-emerald-400 shrink-0"></span>
                </div>

                <div draggable="true" ondragstart="onPaletteDragStart(event, 'gate')" onclick="addNodeAtCenter('gate')"
                  class="p-2.5 rounded-lg bg-amber-950/40 border border-amber-700/70 hover:border-amber-400 cursor-grab transition flex items-center justify-between gap-2">
                  <div class="min-w-0">
                    <div class="font-extrabold text-amber-300 text-[11px]">LOGIC GATE</div>
                    <div class="text-[9px] text-zinc-400 truncate">AND, OR, NOT, XOR...</div>
                  </div>
                  <span class="w-2.5 h-2.5 rounded-full bg-amber-400 shrink-0"></span>
                </div>

                <div draggable="true" ondragstart="onPaletteDragStart(event, 'translator')" onclick="addNodeAtCenter('translator')"
                  class="p-2.5 rounded-lg bg-purple-950/40 border border-purple-700/70 hover:border-purple-400 cursor-grab transition flex items-center justify-between gap-2">
                  <div class="min-w-0">
                    <div class="font-extrabold text-purple-300 text-[11px]">TRANSLATOR</div>
                    <div class="text-[9px] text-zinc-400 truncate">Logic Statement / Mode</div>
                  </div>
                  <span class="w-2.5 h-2.5 rounded-full bg-purple-400 shrink-0"></span>
                </div>

                <div draggable="true" ondragstart="onPaletteDragStart(event, 'delay')" onclick="addNodeAtCenter('delay')"
                  class="p-2.5 rounded-lg bg-cyan-950/40 border border-cyan-700/70 hover:border-cyan-400 cursor-grab transition flex items-center justify-between gap-2">
                  <div class="min-w-0">
                    <div class="font-extrabold text-cyan-300 text-[11px]">DELAY</div>
                    <div class="text-[9px] text-zinc-400 truncate">Delay On / Off Timer</div>
                  </div>
                  <span class="w-2.5 h-2.5 rounded-full bg-cyan-400 shrink-0"></span>
                </div>

                <div draggable="true" ondragstart="onPaletteDragStart(event, 'output')" onclick="addNodeAtCenter('output')"
                  class="p-2.5 rounded-lg bg-sky-950/40 border border-sky-700/70 hover:border-sky-400 cursor-grab transition flex items-center justify-between gap-2">
                  <div class="min-w-0">
                    <div class="font-extrabold text-sky-300 text-[11px]">OUTPUT</div>
                    <div class="text-[9px] text-zinc-400 truncate">Litt, On-Air Light</div>
                  </div>
                  <span class="w-2.5 h-2.5 rounded-full bg-sky-400 shrink-0"></span>
                </div>
              </div>
            </div>

            <div class="pt-3 border-t border-zinc-800 space-y-1 text-[9px] text-zinc-400 font-mono-tech">
              <div>&bull; <strong class="text-zinc-200">Wire:</strong> Drag/click <span class="text-emerald-400">Out</span> &rarr; <span class="text-sky-400">In</span></div>
              <div>&bull; <strong class="text-zinc-200">Edit:</strong> Click <span class="text-zinc-200">&#9881;</span> or double-click</div>
              <div>&bull; <strong class="text-zinc-200">Unwire:</strong> Click any line</div>
            </div>
          </div>

          <!-- Dot-Gridded Snap Canvas -->
          <div class="flex-1 min-w-0">
            <div id="flow-canvas"
              ondragover="event.preventDefault()"
              ondrop="onCanvasDrop(event)"
              onclick="cancelPendingWire(event)"
              class="relative w-full h-[540px] rounded-xl border border-zinc-800 flow-grid-bg overflow-auto select-none">
              <svg id="flow-wires-svg" class="absolute inset-0 w-full h-full z-0"></svg>
              <div id="flow-nodes-layer" class="relative w-full h-full z-10"></div>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- =========================================================
         VIEW 3: DEVICES (LIST + LIVE GPO PIN TELEMETRY + MODAL)
         ========================================================= -->
    <section id="view-devices" class="hidden space-y-6">
      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5">
        <div class="flex items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">DEVICES</h2>
            <p class="text-xs text-zinc-400 mt-0.5">Configured Yellowtec Litt towers (via NotABotYet Litt Interface) and Studio On-Air Lights with live GPIO pin status.</p>
          </div>
          <button onclick="openDeviceModal(null)" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs tracking-wider uppercase transition shrink-0">
            + NEW DEVICE
          </button>
        </div>

        <div id="registered-devices-list" class="mt-4 space-y-2.5"></div>
      </div>
    </section>

  </main>

  <!-- =========================================================
       MODAL 1: ADD / EDIT DEVICE DIALOG
       ========================================================= -->
  <div id="device-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-lg w-full p-5 shadow-2xl space-y-4 max-h-[90vh] overflow-y-auto">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 id="device-modal-title" class="font-mono-tech font-extrabold text-sm text-zinc-100 uppercase tracking-wider">
          ADD NEW DEVICE
        </h3>
        <button onclick="closeDeviceModal()" class="text-zinc-400 hover:text-white font-mono-tech text-sm px-2">&times;</button>
      </div>

      <form id="device-form" onsubmit="handleSaveDevice(event)" class="space-y-3 text-xs">
        <input type="hidden" id="edit-device-id" value="" />

        <div>
          <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1">HARDWARE DEVICE TYPE</label>
          <select id="dev-type" onchange="toggleDeviceTypeFields()"
            class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-emerald-300 font-mono-tech font-bold uppercase focus:outline-none focus:border-emerald-500">
            <option value="litt">YELLOWTEC LITT 5-SEGMENT TOWER</option>
            <option value="titus_bpl">ON AIR LIGHT</option>
          </select>
        </div>

        <div>
          <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1">DEVICE / STUDIO NAME</label>
          <input id="dev-name" type="text" required placeholder="e.g., Studio A On-Air Sign"
            class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500" />
        </div>

        <div class="grid grid-cols-3 gap-2">
          <div class="col-span-2">
            <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1">AXIA NODE / CONSOLE IP</label>
            <input id="dev-host" type="text" required placeholder="192.168.1.50"
              class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500" />
          </div>
          <div>
            <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1">LWRP PORT</label>
            <input id="dev-port" type="number" value="93" min="1" max="65535" required
              class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500" />
          </div>
        </div>

        <div class="grid grid-cols-2 gap-2">
          <div>
            <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1">GPIO / CONSOLE LOGIC PORT</label>
            <input id="dev-gpio" type="text" value="1" required placeholder="e.g., 1, 2, LP-4, GPIO-1"
              class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-emerald-500" />
            <span class="block text-[10px] text-zinc-500 mt-0.5">Hardware port (1-16) or Axia console logic port assignment</span>
          </div>
          <div>
            <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1">LOGIC POLARITY</label>
            <select id="dev-polarity" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech uppercase focus:outline-none focus:border-emerald-500">
              <option value="true">ACTIVE LOW (AXIA STANDARD)</option>
              <option value="false">ACTIVE HIGH</option>
            </select>
          </div>
        </div>

        <!-- Yellowtec Litt Pin Mapping -->
        <div id="litt-pin-fields" class="pt-2 border-t border-zinc-800">
          <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1.5">LITT SEGMENT &rarr; PIN MAPPING</label>
          <div class="grid grid-cols-5 gap-1.5 text-center font-mono-tech">
            <div>
              <span class="block text-[10px] text-red-400 font-bold mb-1">RED</span>
              <input id="pin-red" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
            </div>
            <div>
              <span class="block text-[10px] text-yellow-400 font-bold mb-1">YEL</span>
              <input id="pin-yellow" type="number" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
            </div>
            <div>
              <span class="block text-[10px] text-emerald-400 font-bold mb-1">GRN</span>
              <input id="pin-green" type="number" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
            </div>
            <div>
              <span class="block text-[10px] text-blue-400 font-bold mb-1">BLU</span>
              <input id="pin-blue" type="number" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
            </div>
            <div>
              <span class="block text-[10px] text-zinc-200 font-bold mb-1">WHT</span>
              <input id="pin-white" type="number" value="5" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
            </div>
          </div>
        </div>

        <!-- On Air Light Pin Mapping -->
        <div id="bpl-pin-fields" class="hidden pt-2 border-t border-zinc-800 space-y-2.5">
          <div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-2.5 py-2 rounded">
            <span class="font-mono-tech text-[11px] font-bold text-sky-300">STANDBY BLUE ILLUMINATION</span>
            <select id="bpl-standby-blue" class="bg-black border border-zinc-700 px-2 py-1 text-zinc-100 font-mono-tech text-[11px]">
              <option value="true">ENABLED (ROYAL BLUE WHEN IDLE)</option>
              <option value="false">DISABLED (DARK WHEN IDLE)</option>
            </select>
          </div>
          <div>
            <label class="block font-mono-tech font-bold text-zinc-400 uppercase mb-1">ON-AIR 85 RJ45 PIN &rarr; AXIA GPO PIN</label>
            <div class="grid grid-cols-4 gap-1.5 text-center font-mono-tech">
              <div>
                <span class="block text-[10px] text-zinc-300 font-bold mb-1">IN 1 (P2)</span>
                <input id="bpl-in1" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
              </div>
              <div>
                <span class="block text-[10px] text-zinc-300 font-bold mb-1">IN 2 (P3)</span>
                <input id="bpl-in2" type="number" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
              </div>
              <div>
                <span class="block text-[10px] text-zinc-300 font-bold mb-1">IN 3 (P4)</span>
                <input id="bpl-in3" type="number" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
              </div>
              <div>
                <span class="block text-[10px] text-zinc-300 font-bold mb-1">IN 4 (P5)</span>
                <input id="bpl-in4" type="number" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 py-1 text-center text-zinc-100" />
              </div>
            </div>
          </div>
        </div>

        <div class="flex items-center justify-end gap-2 pt-3 border-t border-zinc-800">
          <button type="button" onclick="closeDeviceModal()" class="px-3 py-2 rounded-lg bg-zinc-800 hover:bg-zinc-700 text-zinc-300 font-mono-tech font-bold text-xs">
            CANCEL
          </button>
          <button type="submit" id="dev-submit-btn" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase tracking-wider">
            SAVE DEVICE
          </button>
        </div>
      </form>
    </div>
  </div>

  <!-- =========================================================
       MODAL 2: CONFIGURE FLOW NODE POPUP (INPUT / GATE / OUTPUT)
       ========================================================= -->
  <div id="node-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-md w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 id="node-modal-title" class="font-extrabold text-sm text-zinc-100 uppercase tracking-wider">
          CONFIGURE NODE
        </h3>
        <button onclick="closeNodeModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>

      <div class="space-y-3">
        <div>
          <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">NODE LABEL</label>
          <input id="nm-title" type="text" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 focus:outline-none focus:border-emerald-500" />
        </div>

        <!-- INPUT (STARTPOINT) CONFIG FIELDS -->
        <div id="nm-input-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">INPUT SOURCE TYPE</label>
            <select id="nm-in-source" onchange="toggleNodeInputSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-emerald-300 font-bold uppercase">
              <option value="gpi">AXIA GPI / CONSOLE LOGIC PORT</option>
              <option value="telos_vx">TELOS VX CALL / LINE STATE</option>
              <option value="silence">LIVEWIRE AUDIO SILENCE SENSOR</option>
            </select>
          </div>

          <div id="nm-in-gpi" class="space-y-2">
            <div class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">AXIA NODE / CONSOLE IP</label>
                <input id="nm-gpi-host" type="text" placeholder="192.168.1.40" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
              </div>
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">GPI / LOGIC PORT</label>
                <input id="nm-gpi-port" type="text" value="1" placeholder="1 or LP-1" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
              </div>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PIN (1-5)</label>
                <select id="nm-gpi-pin" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100">
                  <option value="1">PIN 1</option>
                  <option value="2">PIN 2</option>
                  <option value="3">PIN 3</option>
                  <option value="4">PIN 4</option>
                  <option value="5">PIN 5</option>
                </select>
              </div>
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TRIGGER STATE</label>
                <select id="nm-gpi-low" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100">
                  <option value="true">ACTIVE LOW (ON)</option>
                  <option value="false">ACTIVE HIGH (OFF)</option>
                </select>
              </div>
            </div>
          </div>

          <div id="nm-in-vx" class="hidden space-y-2">
            <div class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TELOS VX ENGINE IP</label>
                <input id="nm-vx-host" type="text" placeholder="192.168.1.70" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
              </div>
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">VX SHOW NAME</label>
                <input id="nm-vx-show" type="text" placeholder="Studio A" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
              </div>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LINE # (0 = ANY)</label>
                <input id="nm-vx-line" type="number" value="1" min="0" max="64" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
              </div>
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">CALL STATE</label>
                <select id="nm-vx-state" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100">
                  <option value="RINGING">RINGING (INCOMING)</option>
                  <option value="ON_AIR">ON AIR</option>
                  <option value="ON_HOLD">ON HOLD</option>
                  <option value="SCREENED">SCREENED</option>
                </select>
              </div>
            </div>
          </div>

          <div id="nm-in-silence" class="hidden space-y-2">
            <div class="grid grid-cols-2 gap-2">
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LW CHANNEL / MULTICAST</label>
                <input id="nm-sil-src" type="text" value="1001" placeholder="1001 or 239.192.3.233" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
              </div>
              <div>
                <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">THRESHOLD (dBFS)</label>
                <input id="nm-sil-db" type="number" value="-50" min="-90" max="-10" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
              </div>
            </div>
            <div>
              <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">SILENCE DELAY BEFORE TRIGGER (SEC)</label>
              <input id="nm-sil-delay" type="number" value="10" min="1" max="600" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
            </div>
          </div>
        </div>

        <!-- LOGIC GATE CONFIG FIELDS -->
        <div id="nm-gate-fields" class="hidden space-y-2">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LOGIC GATE TYPE</label>
            <select id="nm-gate-type" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-amber-300 font-bold uppercase"></select>
          </div>
          <p id="nm-gate-hint" class="text-[10px] text-zinc-400 bg-zinc-950 border border-zinc-800 p-2 rounded"></p>
        </div>

        <!-- TRANSLATOR CONFIG FIELDS -->
        <div id="nm-translator-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TRANSLATION MODE</label>
            <select id="nm-tr-mode" onchange="toggleTranslatorStatementField()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-purple-300 font-bold uppercase">
              <option value="statement">CUSTOM LOGIC STATEMENT (PATHFINDER STYLE)</option>
              <option value="direct">DIRECT 1:1 (HIGH &rarr; HIGH)</option>
              <option value="invert">INVERT POLARITY (HIGH &rarr; LOW)</option>
              <option value="rising_edge">RISING EDGE TRIGGER (OFF &rarr; ON)</option>
              <option value="falling_edge">FALLING EDGE TRIGGER (ON &rarr; OFF)</option>
            </select>
          </div>
          <div id="nm-tr-statement-wrap" class="space-y-1.5">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase">LOGIC STATEMENT</label>
            <input id="nm-tr-expr" type="text" placeholder="e.g., IN1 AND NOT IN2"
              class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-purple-200 font-bold focus:outline-none focus:border-purple-500" />
            <div class="text-[10px] text-zinc-400 bg-zinc-950 border border-zinc-800 p-2 rounded space-y-1">
              <div>Reference wired inputs in connection order as <span class="text-purple-300 font-bold">IN1</span>, <span class="text-purple-300 font-bold">IN2</span>, <span class="text-purple-300 font-bold">IN3</span>...</div>
              <div>Operators: <span class="text-zinc-200">AND</span>, <span class="text-zinc-200">OR</span>, <span class="text-zinc-200">NOT</span>, <span class="text-zinc-200">XOR</span>, <span class="text-zinc-200">( )</span></div>
            </div>
          </div>
        </div>

        <!-- DELAY CONFIG FIELDS -->
        <div id="nm-delay-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DELAY BEHAVIOR</label>
            <select id="nm-delay-mode" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-cyan-300 font-bold uppercase">
              <option value="delay_on">DELAY ON (WAIT BEFORE ACTIVATING)</option>
              <option value="delay_off">DELAY OFF / HOLD (EXTEND AFTER RELEASE)</option>
              <option value="delay_both">DELAY ON &amp; DELAY OFF</option>
            </select>
          </div>
          <div class="grid grid-cols-2 gap-2">
            <div>
              <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DELAY ON (SECONDS)</label>
              <input id="nm-delay-on-sec" type="number" step="0.1" min="0" max="3600" value="2.0"
                class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
            </div>
            <div>
              <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DELAY OFF (SECONDS)</label>
              <input id="nm-delay-off-sec" type="number" step="0.1" min="0" max="3600" value="2.0"
                class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
            </div>
          </div>
        </div>

        <!-- OUTPUT (ENDPOINT) CONFIG FIELDS -->
        <div id="nm-output-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TARGET DEVICE</label>
            <select id="nm-out-device" onchange="toggleNodeOutputSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-sky-300 font-bold uppercase"></select>
          </div>

          <div id="nm-out-litt-wrap" class="grid grid-cols-2 gap-2">
            <div>
              <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LITT SEGMENT</label>
              <select id="nm-out-segment" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase">
                <option value="red">RED SEGMENT</option>
                <option value="yellow">YELLOW SEGMENT</option>
                <option value="green">GREEN SEGMENT</option>
                <option value="blue">BLUE SEGMENT</option>
                <option value="white">WHITE SEGMENT</option>
              </select>
            </div>
            <div>
              <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PATTERN</label>
              <select id="nm-out-pattern" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase">
                <option value="solid">SOLID ON</option>
                <option value="flash_slow">SLOW FLASH</option>
                <option value="flash">FAST FLASH</option>
                <option value="pulse_sequence">DOUBLE STROBE</option>
              </select>
            </div>
          </div>

          <div id="nm-out-bpl-wrap" class="hidden">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ON AIR LIGHT FLASH PATTERN</label>
            <select id="nm-out-bpl-mode" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 uppercase"></select>
          </div>
        </div>
      </div>

      <div class="flex items-center justify-between pt-3 border-t border-zinc-800">
        <button type="button" onclick="deleteEditingNode()" class="px-3 py-1.5 rounded bg-red-950/70 hover:bg-red-900 border border-red-800 text-red-300 font-bold">
          DELETE NODE
        </button>
        <div class="flex items-center gap-2">
          <button type="button" onclick="closeNodeModal()" class="px-3 py-1.5 rounded bg-zinc-800 hover:bg-zinc-700 text-zinc-300 font-bold">
            CANCEL
          </button>
          <button type="button" onclick="saveNodeModal()" class="px-4 py-1.5 rounded bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-extrabold">
            APPLY
          </button>
        </div>
      </div>
    </div>
  </div>

  <!-- =========================================================
       JAVASCRIPT CONTROLLER (REST + WEBSOCKET SYNCED)
       ========================================================= -->
  <script>
    const ONAIR85_MODES = {
      off:             { label: 'Off (Standby)' },
      steady_on:       { label: 'Steady On' },
      flashing:        { label: 'Flashing' },
      triple_flash:    { label: 'Triple Flash' },
      fast_flash:      { label: 'Fast Flash' },
      triple_strobe:   { label: 'Triple Strobe' },
      half_brightness: { label: 'Half Brightness' },
      quarter_bright:  { label: '25% Brightness' },
      pulse:           { label: 'Pulse' },
      heartbeat:       { label: 'Heartbeat' },
      double_pulse:    { label: 'Double Pulse' },
      around_world:    { label: 'Around the World' },
      slow_flash:      { label: 'Slow Flash' },
      blink:           { label: 'Blink' },
      crazy_flash:     { label: 'Crazy Flash' },
      sos:             { label: 'SOS' }
    };

    const ALL_GATE_DEFINITIONS = {
      gate_and:    { label: 'AND GATE',          desc: 'Output HIGH when ALL connected inputs are active' },
      gate_or:     { label: 'OR GATE',           desc: 'Output HIGH when ANY connected input is active' },
      gate_nand:   { label: 'NAND GATE',         desc: 'Inverted AND — LOW only when all inputs are active' },
      gate_nor:    { label: 'NOR GATE',          desc: 'Inverted OR — HIGH only when all inputs are inactive' },
      gate_xor:    { label: 'XOR GATE',          desc: 'Exclusive OR — HIGH when an odd number of inputs are active' },
      gate_xnor:   { label: 'XNOR / XAND GATE',  desc: 'Equivalence — HIGH when all inputs match' },
      gate_not:    { label: 'NOT / INVERTER',    desc: 'Inverts a single input signal (HIGH -> LOW, LOW -> HIGH)' },
      passthrough: { label: 'PASSTHROUGH',       desc: 'Direct 1:1 signal translator from input to output' }
    };

    function getGateUniversalSvg(gateType, isActive) {
      const stroke = isActive ? '#34d399' : '#fbbf24';
      const fill = isActive ? 'rgba(16, 185, 129, 0.16)' : 'rgba(245, 158, 11, 0.08)';
      switch (gateType) {
        case 'gate_and':
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="13" x2="20" y2="13" stroke="${stroke}" stroke-width="2"/><line x1="2" y1="31" x2="20" y2="31" stroke="${stroke}" stroke-width="2"/><path d="M20 6 H38 A16 16 0 0 1 38 38 H20 Z" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="54" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
        case 'gate_nand':
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="13" x2="20" y2="13" stroke="${stroke}" stroke-width="2"/><line x1="2" y1="31" x2="20" y2="31" stroke="${stroke}" stroke-width="2"/><path d="M20 6 H36 A16 16 0 0 1 36 38 H20 Z" fill="${fill}" stroke="${stroke}" stroke-width="2"/><circle cx="56" cy="22" r="4" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="60" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
        case 'gate_or':
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="13" x2="23" y2="13" stroke="${stroke}" stroke-width="2"/><line x1="2" y1="31" x2="23" y2="31" stroke="${stroke}" stroke-width="2"/><path d="M18 6 Q28 22 18 38 Q42 38 56 22 Q42 6 18 6 Z" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="56" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
        case 'gate_nor':
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="13" x2="22" y2="13" stroke="${stroke}" stroke-width="2"/><line x1="2" y1="31" x2="22" y2="31" stroke="${stroke}" stroke-width="2"/><path d="M17 6 Q27 22 17 38 Q40 38 53 22 Q40 6 17 6 Z" fill="${fill}" stroke="${stroke}" stroke-width="2"/><circle cx="57" cy="22" r="4" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="61" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
        case 'gate_xor':
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="13" x2="20" y2="13" stroke="${stroke}" stroke-width="2"/><line x1="2" y1="31" x2="20" y2="31" stroke="${stroke}" stroke-width="2"/><path d="M14 6 Q24 22 14 38" fill="none" stroke="${stroke}" stroke-width="2"/><path d="M20 6 Q30 22 20 38 Q44 38 58 22 Q44 6 20 6 Z" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="58" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
        case 'gate_xnor':
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="13" x2="19" y2="13" stroke="${stroke}" stroke-width="2"/><line x1="2" y1="31" x2="19" y2="31" stroke="${stroke}" stroke-width="2"/><path d="M13 6 Q23 22 13 38" fill="none" stroke="${stroke}" stroke-width="2"/><path d="M19 6 Q29 22 19 38 Q41 38 54 22 Q41 6 19 6 Z" fill="${fill}" stroke="${stroke}" stroke-width="2"/><circle cx="58" cy="22" r="4" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="62" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
        case 'gate_not':
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="22" x2="22" y2="22" stroke="${stroke}" stroke-width="2"/><polygon points="22,7 22,37 50,22" fill="${fill}" stroke="${stroke}" stroke-width="2"/><circle cx="54" cy="22" r="4" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="58" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
        default:
          return `<svg viewBox="0 0 80 44" class="w-16 h-9"><line x1="2" y1="22" x2="22" y2="22" stroke="${stroke}" stroke-width="2"/><rect x="22" y="10" width="36" height="24" rx="3" fill="${fill}" stroke="${stroke}" stroke-width="2"/><line x1="32" y1="22" x2="48" y2="22" stroke="${stroke}" stroke-width="2"/><polyline points="43,17 48,22 43,27" fill="none" stroke="${stroke}" stroke-width="2"/><line x1="58" y1="22" x2="78" y2="22" stroke="${stroke}" stroke-width="2"/></svg>`;
      }
    }

    let devices = [];
    let flows = [];
    let editingFlowId = null;
    let draftNodes = [];
    let draftWires = [];
    let editingNodeId = null;
    let pendingWireSourceId = null;
    let wireDragMousePos = null;
    let draggedPaletteKind = null;
    let gridSnapSize = 20;

    function snap(val) {
      return Math.max(0, Math.round(val / gridSnapSize) * gridSnapSize);
    }

    function updateGridSnap(val) {
      gridSnapSize = parseInt(val, 10) || 20;
      const canvas = document.getElementById('flow-canvas');
      if (canvas) {
        canvas.style.backgroundSize = `${gridSnapSize}px ${gridSnapSize}px`;
      }
    }

    function showToast(msg, isError = false) {
      const bar = document.getElementById('toast-bar');
      const box = document.getElementById('toast-msg');
      box.textContent = msg;
      box.className = isError
        ? 'px-3 py-2 rounded-lg border border-red-800 bg-red-950/80 text-red-200 text-xs font-mono-tech'
        : 'px-3 py-2 rounded-lg border border-emerald-800 bg-emerald-950/80 text-emerald-200 text-xs font-mono-tech';
      bar.classList.remove('hidden');
      clearTimeout(window._toastTimer);
      window._toastTimer = setTimeout(() => bar.classList.add('hidden'), 3500);
    }

    function switchTab(tab) {
      ['monitor', 'flows', 'devices'].forEach(t => {
        document.getElementById(`view-${t}`).classList.toggle('hidden', t !== tab);
        const btn = document.getElementById(`tab-${t}`);
        if (t === tab) {
          btn.className = 'px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700 transition';
        } else {
          btn.className = 'px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100 transition';
        }
      });
      if (tab === 'monitor') renderDevicesMonitor();
      if (tab === 'flows') renderSavedFlowsList();
      if (tab === 'devices') renderRegisteredDevicesList();
    }

    // -----------------------------------------------------------------------
    // API & WebSocket Sync
    // -----------------------------------------------------------------------
    async function loadInitialData() {
      try {
        const [devRes, flowRes] = await Promise.all([
          fetch('/api/devices'),
          fetch('/api/flows')
        ]);
        const devData = await devRes.json();
        const flowData = await flowRes.json();
        devices = devData.devices || [];
        flows = flowData.flows || [];
        renderDevicesMonitor();
        renderSavedFlowsList();
        renderRegisteredDevicesList();
      } catch (err) {
        console.error('Initial load failed:', err);
      }
    }

    function connectWebSocket() {
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      const ws = new WebSocket(`${proto}//${location.host}/ws`);
      ws.onmessage = (event) => {
        const msg = JSON.parse(event.data);
        if (msg.type === 'full_state') {
          if (msg.devices) devices = msg.devices;
          if (msg.flows) flows = msg.flows;
          renderDevicesMonitor();
          renderSavedFlowsList();
          renderRegisteredDevicesList();
        } else if (msg.type === 'device_update' && msg.device) {
          const idx = devices.findIndex(d => d.id === msg.device.id);
          if (idx !== -1) devices[idx] = msg.device;
          else devices.push(msg.device);
          renderDevicesMonitor();
          renderRegisteredDevicesList();
        } else if (msg.type === 'segment_tick') {
          const dev = devices.find(d => d.id === msg.device_id);
          if (dev) {
            dev.segment_states = msg.segment_states;
            if (msg.pin_states) dev.pin_states = msg.pin_states;
            dev.connected = msg.connected;
            renderDevicesMonitor();
            renderRegisteredDevicesList();
          }
        } else if (msg.type === 'sign_tick') {
          const dev = devices.find(d => d.id === msg.device_id);
          if (dev) {
            dev.sign_active = msg.sign_active;
            dev.onair85_mode = msg.onair85_mode;
            if (msg.pin_states) dev.pin_states = msg.pin_states;
            dev.connected = msg.connected;
            renderDevicesMonitor();
            renderRegisteredDevicesList();
          }
        } else if (msg.type === 'flows_updated' && msg.flows) {
          flows = msg.flows;
          renderSavedFlowsList();
        }
      };
      ws.onclose = () => setTimeout(connectWebSocket, 2500);
    }

    // -----------------------------------------------------------------------
    // Render View 1: Signal Monitor
    // -----------------------------------------------------------------------
    function renderDevicesMonitor() {
      const grid = document.getElementById('devices-grid');
      if (devices.length === 0) {
        grid.innerHTML = `<div class="col-span-full text-center py-12 text-zinc-500 font-mono-tech text-xs border border-dashed border-zinc-800 rounded-xl">No devices configured. Click DEVICES to add a Yellowtec Litt or On-Air Light.</div>`;
        return;
      }

      grid.innerHTML = devices.map(dev => {
        const isBpl = dev.device_type === 'titus_bpl';
        const statusDot = dev.connected ? 'bg-emerald-500' : 'bg-red-500';

        if (isBpl) {
          const active = dev.sign_active;
          const modeLabel = (ONAIR85_MODES[dev.onair85_mode] || ONAIR85_MODES.off).label.toUpperCase();
          const bladeClass = active
            ? 'bpl-onair-red'
            : (dev.standby_blue ? 'bpl-standby-blue' : 'bpl-dark-off');
          const strokeColor = active ? '#fca5a5' : (dev.standby_blue ? '#93c5fd' : '#52525b');
          const fillGlow = active ? '#ef4444' : (dev.standby_blue ? '#3b82f6' : '#3f3f46');

          return `
            <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 flex flex-col justify-between gap-4">
              <div class="flex items-start justify-between">
                <div>
                  <div class="flex items-center gap-2">
                    <span class="w-2.5 h-2.5 rounded-full ${statusDot}"></span>
                    <h3 class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</h3>
                  </div>
                  <p class="text-[11px] font-mono-tech text-zinc-400 mt-0.5">${dev.host}:${dev.port} &bull; PORT ${dev.gpio_port}</p>
                </div>
                <span class="text-[10px] font-mono-tech font-bold px-2 py-0.5 rounded bg-zinc-800 border border-zinc-700 text-sky-300">
                  ON AIR LIGHT
                </span>
              </div>

              <!-- Edge-Lit Acrylic On-Air Light Preview -->
              <div class="py-4 flex items-center justify-center">
                <div class="flex items-center">
                  <div class="w-56 h-40 bpl-acrylic-blade ${bladeClass} flex flex-col items-center justify-center gap-1.5 px-4 py-2">
                    <div class="w-28 h-24 rounded-[2px] flex items-center justify-center p-1.5" style="border: 1.5px solid ${strokeColor}; background: rgba(9, 13, 22, 0.58);">
                      <svg viewBox="0 0 100 84" class="w-full h-full">
                        <circle cx="31" cy="54" r="22" fill="${fillGlow}" />
                        <polygon points="46,8 69,8 94,76 71,76" fill="${fillGlow}" />
                      </svg>
                    </div>
                    <div class="w-28 h-8 rounded-[2px] flex items-center justify-center font-black tracking-[0.06em] text-[21px] leading-none"
                         style="border: 1.5px solid ${strokeColor}; background: rgba(9, 13, 22, 0.65); color: ${strokeColor}; text-shadow: 0 0 8px ${fillGlow}; transform: scaleY(1.12);">
                      ON AIR
                    </div>
                  </div>
                  <div class="w-3.5 h-44 bg-gradient-to-b from-zinc-700 via-zinc-800 to-zinc-900 border border-zinc-600 rounded-r flex flex-col justify-between py-1.5 items-center shadow-lg">
                    <span class="w-1.5 h-1.5 rounded-full bg-zinc-950"></span>
                    <span class="w-1.5 h-1.5 rounded-full bg-zinc-950"></span>
                  </div>
                </div>
              </div>

              <div class="pt-3 border-t border-zinc-800 flex items-center justify-between font-mono-tech text-xs">
                <span class="text-zinc-400">STATE:</span>
                <span class="font-bold ${active ? 'text-red-400' : 'text-sky-400'}">${modeLabel}</span>
              </div>
            </div>
          `;
        }

        const order = ['red', 'yellow', 'green', 'blue', 'white'];
        const segmentsHtml = order.map((seg, idx) => {
          const isOn = !!(dev.segment_states && dev.segment_states[seg]);
          const cls = isOn ? `seg-on-${seg}` : `seg-off-${seg}`;
          const label = (dev.segment_labels && dev.segment_labels[seg]) || seg.toUpperCase();
          const pin = dev.segment_pin_map[seg];
          return `
            ${idx > 0 ? '<div class="w-24 h-1.5 litt-metal-ring"></div>' : ''}
            <div class="w-24 h-9 litt-cylinder-body ${cls} flex items-center justify-between px-2.5 text-[10px] font-mono-tech font-extrabold tracking-wider transition-all">
              <span>${label}</span>
              <span class="opacity-75">P${pin}</span>
            </div>
          `;
        }).join('');

        return `
          <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 flex flex-col justify-between gap-4">
            <div class="flex items-start justify-between">
              <div>
                <div class="flex items-center gap-2">
                  <span class="w-2.5 h-2.5 rounded-full ${statusDot}"></span>
                  <h3 class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</h3>
                </div>
                <p class="text-[11px] font-mono-tech text-zinc-400 mt-0.5">${dev.host}:${dev.port} &bull; PORT ${dev.gpio_port}</p>
              </div>
              <span class="text-[10px] font-mono-tech font-bold px-2 py-0.5 rounded bg-zinc-800 border border-zinc-700 text-zinc-300">
                YELLOWTEC LITT
              </span>
            </div>

            <div class="py-2 flex flex-col items-center">
              <div class="w-24 h-2.5 rounded-t-md litt-metal-cap"></div>
              ${segmentsHtml}
              <div class="w-24 h-1.5 litt-metal-ring"></div>
              <div class="w-24 h-14 litt-base-housing flex flex-col items-center justify-end">
                <div class="w-2.5 h-4 litt-groove-slot rounded-t-sm"></div>
              </div>
            </div>

            <div class="pt-3 border-t border-zinc-800 flex items-center justify-between font-mono-tech text-xs">
              <span class="text-zinc-400">POLARITY:</span>
              <span class="text-zinc-200 font-bold">${dev.active_low ? 'ACTIVE LOW' : 'ACTIVE HIGH'}</span>
            </div>
          </div>
        `;
      }).join('');
    }

    // -----------------------------------------------------------------------
    // Render View 3: Devices List & Add/Edit Device Modal
    // -----------------------------------------------------------------------
    function renderRegisteredDevicesList() {
      const container = document.getElementById('registered-devices-list');
      if (devices.length === 0) {
        container.innerHTML = `<div class="text-center py-8 text-zinc-500 font-mono-tech text-xs border border-dashed border-zinc-800 rounded-lg">No devices added yet. Click "+ NEW DEVICE" in the top right to add one.</div>`;
        return;
      }

      container.innerHTML = devices.map(dev => {
        const isBpl = dev.device_type === 'titus_bpl';
        const pinStates = dev.pin_states || {};

        // Build live 5-pin GPIO activity indicator strip
        const pinBadges = [1, 2, 3, 4, 5].map(p => {
          const isPinActive = !!(pinStates[p] || pinStates[String(p)]);
          let roleTag = '';
          if (isBpl && dev.onair85_pin_map) {
            const foundIn = Object.entries(dev.onair85_pin_map).find(([, pinNum]) => Number(pinNum) === p);
            if (foundIn) roleTag = ` (${foundIn[0].toUpperCase()})`;
          } else if (!isBpl && dev.segment_pin_map) {
            const foundSeg = Object.entries(dev.segment_pin_map).find(([, pinNum]) => Number(pinNum) === p);
            if (foundSeg) roleTag = ` (${foundSeg[0].slice(0, 3).toUpperCase()})`;
          }
          const badgeClass = isPinActive
            ? 'bg-emerald-500/20 border-emerald-400 text-emerald-300 shadow-[0_0_8px_rgba(16,185,129,0.45)]'
            : 'bg-zinc-900 border-zinc-800 text-zinc-500';
          const ledClass = isPinActive ? 'bg-emerald-400 animate-pulse' : 'bg-zinc-700';

          return `
            <span class="inline-flex items-center gap-1.5 px-2 py-0.5 rounded border text-[10px] font-mono-tech font-bold ${badgeClass}" title="GPO Pin ${p}${roleTag}: ${isPinActive ? 'ACTIVE' : 'IDLE'}">
              <span class="w-1.5 h-1.5 rounded-full ${ledClass}"></span>
              P${p}${roleTag}
            </span>
          `;
        }).join('');

        return `
          <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3 bg-zinc-950 border border-zinc-800 hover:border-zinc-700 rounded-lg px-4 py-3">
            <div class="space-y-2">
              <div class="flex flex-wrap items-center gap-2">
                <span class="w-2 h-2 rounded-full ${dev.connected ? 'bg-emerald-500' : 'bg-red-500'}"></span>
                <span class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</span>
                <span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-sky-300">
                  ${isBpl ? 'ON AIR LIGHT' : 'YELLOWTEC LITT (NOTABOTYET INTERFACE)'}
                </span>
              </div>
              <div class="text-[11px] font-mono-tech text-zinc-400">
                ${dev.host}:${dev.port} &bull; LOGIC/GPIO PORT: <span class="text-zinc-200 font-bold">${dev.gpio_port}</span> &bull; ${dev.active_low ? 'ACTIVE LOW' : 'ACTIVE HIGH'}
              </div>
              <div class="flex flex-wrap items-center gap-1.5 pt-0.5">
                <span class="text-[10px] font-mono-tech font-bold text-zinc-500 mr-1">LIVE GPO PINS:</span>
                ${pinBadges}
              </div>
            </div>
            <div class="flex items-center gap-2 shrink-0">
              <button onclick="openDeviceModal('${dev.id}')" class="px-3 py-1.5 rounded bg-sky-950/70 hover:bg-sky-900 border border-sky-800 text-sky-300 font-mono-tech font-bold text-xs">
                EDIT
              </button>
              <button onclick="deleteDevice('${dev.id}')" class="px-3 py-1.5 rounded bg-red-950/70 hover:bg-red-900 border border-red-800 text-red-300 font-mono-tech font-bold text-xs">
                DELETE
              </button>
            </div>
          </div>
        `;
      }).join('');
    }

    function toggleDeviceTypeFields() {
      const isBpl = document.getElementById('dev-type').value === 'titus_bpl';
      document.getElementById('litt-pin-fields').classList.toggle('hidden', isBpl);
      document.getElementById('bpl-pin-fields').classList.toggle('hidden', !isBpl);
    }

    function openDeviceModal(deviceId) {
      const modal = document.getElementById('device-modal');
      const title = document.getElementById('device-modal-title');
      if (deviceId) {
        const dev = devices.find(d => d.id === deviceId);
        if (!dev) return;
        title.textContent = `EDIT DEVICE: ${dev.name}`;
        document.getElementById('edit-device-id').value = dev.id;
        document.getElementById('dev-type').value = dev.device_type || 'litt';
        document.getElementById('dev-name').value = dev.name;
        document.getElementById('dev-host').value = dev.host;
        document.getElementById('dev-port').value = dev.port;
        document.getElementById('dev-gpio').value = dev.gpio_port;
        document.getElementById('dev-polarity').value = dev.active_low ? 'true' : 'false';

        if (dev.segment_pin_map) {
          document.getElementById('pin-red').value = dev.segment_pin_map.red || 1;
          document.getElementById('pin-yellow').value = dev.segment_pin_map.yellow || 2;
          document.getElementById('pin-green').value = dev.segment_pin_map.green || 3;
          document.getElementById('pin-blue').value = dev.segment_pin_map.blue || 4;
          document.getElementById('pin-white').value = dev.segment_pin_map.white || 5;
        }
        if (dev.onair85_pin_map) {
          document.getElementById('bpl-in1').value = dev.onair85_pin_map.in1 || 1;
          document.getElementById('bpl-in2').value = dev.onair85_pin_map.in2 || 2;
          document.getElementById('bpl-in3').value = dev.onair85_pin_map.in3 || 3;
          document.getElementById('bpl-in4').value = dev.onair85_pin_map.in4 || 4;
        }
        document.getElementById('bpl-standby-blue').value = dev.standby_blue !== false ? 'true' : 'false';
      } else {
        title.textContent = 'ADD NEW DEVICE';
        document.getElementById('edit-device-id').value = '';
        document.getElementById('device-form').reset();
        document.getElementById('dev-type').value = 'litt';
        document.getElementById('dev-port').value = 93;
        document.getElementById('dev-gpio').value = '1';
      }
      toggleDeviceTypeFields();
      modal.classList.remove('hidden');
    }

    function closeDeviceModal() {
      document.getElementById('device-modal').classList.add('hidden');
    }

    async function handleSaveDevice(e) {
      e.preventDefault();
      const editId = document.getElementById('edit-device-id').value;
      const devType = document.getElementById('dev-type').value;
      const payload = {
        name: document.getElementById('dev-name').value.trim().toUpperCase(),
        device_type: devType,
        host: document.getElementById('dev-host').value.trim(),
        port: parseInt(document.getElementById('dev-port').value, 10) || 93,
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
        standby_blue: document.getElementById('bpl-standby-blue').value === 'true'
      };

      const url = editId ? `/api/devices/${editId}` : '/api/devices';
      const method = editId ? 'PUT' : 'POST';
      const res = await fetch(url, {
        method,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      if (res.ok) {
        await loadInitialData();
        closeDeviceModal();
        showToast(editId ? `Updated device "${payload.name}".` : `Added device "${payload.name}".`);
      } else {
        showToast('Failed to save device.', true);
      }
    }

    async function deleteDevice(deviceId) {
      await fetch(`/api/devices/${deviceId}`, { method: 'DELETE' });
      await loadInitialData();
      showToast('Device removed.');
    }

    // -----------------------------------------------------------------------
    // View 2: Logic Flows List & Node-RED Style Flow Editor
    // -----------------------------------------------------------------------
    function renderSavedFlowsList() {
      const container = document.getElementById('saved-flows-list');
      if (flows.length === 0) {
        container.innerHTML = `<div class="text-center py-8 text-zinc-500 font-mono-tech text-xs border border-dashed border-zinc-800 rounded-lg">No logic flows created yet. Click "+ NEW LOGIC FLOW" in the top right to build one.</div>`;
        return;
      }

      container.innerHTML = flows.map(flow => {
        const inCount = (flow.nodes || []).filter(n => n.kind === 'input').length;
        const gateCount = (flow.nodes || []).filter(n => n.kind === 'gate').length;
        const outCount = (flow.nodes || []).filter(n => n.kind === 'output').length;
        const wireCount = (flow.wires || []).length;

        return `
          <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3 bg-zinc-950 border border-zinc-800 hover:border-zinc-700 rounded-lg px-4 py-3">
            <div class="space-y-1">
              <div class="flex items-center gap-2">
                <span class="w-2 h-2 rounded-full ${flow.enabled ? 'bg-emerald-500' : 'bg-zinc-600'}"></span>
                <span class="font-mono-tech font-extrabold text-sm text-zinc-100">${flow.name}</span>
                <span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-zinc-300">
                  ${flow.enabled ? 'ACTIVE' : 'DISABLED'}
                </span>
              </div>
              <div class="text-[11px] font-mono-tech text-zinc-400">
                ${inCount} INPUT${inCount === 1 ? '' : 'S'} &bull; ${gateCount} GATE${gateCount === 1 ? '' : 'S'} &bull; ${outCount} OUTPUT${outCount === 1 ? '' : 'S'} &bull; ${wireCount} WIRE${wireCount === 1 ? '' : 'S'}
              </div>
            </div>
            <div class="flex items-center gap-2 shrink-0">
              <button onclick="toggleFlowEnabled('${flow.id}')" class="px-3 py-1.5 rounded bg-zinc-900 hover:bg-zinc-800 border border-zinc-700 text-zinc-300 font-mono-tech font-bold text-xs">
                ${flow.enabled ? 'PAUSE' : 'ENABLE'}
              </button>
              <button onclick="openFlowEditor('${flow.id}')" class="px-3 py-1.5 rounded bg-sky-950/70 hover:bg-sky-900 border border-sky-800 text-sky-300 font-mono-tech font-bold text-xs">
                EDIT
              </button>
              <button onclick="deleteSavedFlow('${flow.id}')" class="px-3 py-1.5 rounded bg-red-950/70 hover:bg-red-900 border border-red-800 text-red-300 font-mono-tech font-bold text-xs">
                DELETE
              </button>
            </div>
          </div>
        `;
      }).join('');
    }

    async function toggleFlowEnabled(flowId) {
      const f = flows.find(fl => fl.id === flowId);
      if (!f) return;
      f.enabled = !f.enabled;
      await fetch('/api/flows', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(f)
      });
      await loadInitialData();
    }

    async function deleteSavedFlow(flowId) {
      await fetch(`/api/flows/${flowId}`, { method: 'DELETE' });
      await loadInitialData();
      showToast('Logic flow deleted.');
    }

    function openFlowEditor(flowId) {
      editingFlowId = flowId;
      pendingWireSourceId = null;
      wireDragMousePos = null;
      document.getElementById('flow-wire-hint').classList.add('hidden');

      if (flowId) {
        const existing = flows.find(f => f.id === flowId);
        if (!existing) return;
        document.getElementById('flow-editor-name').value = existing.name;
        document.getElementById('flow-editor-enabled').checked = existing.enabled;
        draftNodes = JSON.parse(JSON.stringify(existing.nodes || []));
        draftWires = JSON.parse(JSON.stringify(existing.wires || []));
      } else {
        document.getElementById('flow-editor-name').value = 'New Logic Flow';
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
      renderSavedFlowsList();
    }

    async function saveCurrentFlow() {
      const name = document.getElementById('flow-editor-name').value.trim() || 'Untitled Flow';
      const enabled = document.getElementById('flow-editor-enabled').checked;
      const payload = {
        id: editingFlowId || ('flow-' + Math.random().toString(36).substring(2, 7)),
        name,
        enabled,
        nodes: draftNodes.map(({ id, kind, title, x, y, config }) => ({ id, kind, title, x, y, config })),
        wires: draftWires.map(({ id, from, to }) => ({ id, from, to }))
      };

      const res = await fetch('/api/flows', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      if (res.ok) {
        await loadInitialData();
        closeFlowEditor();
        showToast(`Saved & deployed logic flow "${name}".`);
      } else {
        showToast('Failed to save logic flow.', true);
      }
    }

    // -----------------------------------------------------------------------
    // Palette Drag & Drop onto Snap-to-Grid Canvas
    // -----------------------------------------------------------------------
    function onPaletteDragStart(e, kind) {
      draggedPaletteKind = kind;
      e.dataTransfer.setData('text/plain', kind);
    }

    function onCanvasDrop(e) {
      e.preventDefault();
      const kind = draggedPaletteKind || e.dataTransfer.getData('text/plain');
      if (!kind) return;
      const canvas = document.getElementById('flow-canvas');
      const rect = canvas.getBoundingClientRect();
      const x = snap(e.clientX - rect.left + canvas.scrollLeft - 100);
      const y = snap(e.clientY - rect.top + canvas.scrollTop - 30);
      createNodeAndPromptConfig(kind, x, y);
      draggedPaletteKind = null;
    }

    function addNodeAtCenter(kind) {
      const offset = (draftNodes.length % 5) * 40;
      createNodeAndPromptConfig(kind, snap(100 + offset), snap(80 + offset));
    }

    function createNodeAndPromptConfig(kind, x, y) {
      const id = 'node-' + Math.random().toString(36).substring(2, 7);
      const defaultDev = devices[0] ? devices[0].id : '';
      const titles = {
        input: 'GPI Input',
        gate: 'AND Gate',
        translator: 'Logic Translator',
        delay: 'Signal Delay',
        output: 'Light Output'
      };
      const configs = {
        input: { source_type: 'gpi', host: '', gpi_port: '1', gpi_pin: 1, active_low: true },
        gate: { gate_type: 'gate_and' },
        translator: { tr_mode: 'statement', tr_expr: 'IN1 AND NOT IN2' },
        delay: { delay_mode: 'delay_on', delay_on_sec: 2.0, delay_off_sec: 2.0 },
        output: { device_id: defaultDev, segment: 'red', pattern: 'solid', bpl_mode: 'steady_on' }
      };
      const node = {
        id,
        kind,
        title: titles[kind] || 'Node',
        x,
        y,
        config: configs[kind] || {}
      };
      draftNodes.push(node);
      renderFlowCanvas();
      openNodeConfigModal(id);
    }

    // -----------------------------------------------------------------------
    // Node Configuration Popup Modal
    // -----------------------------------------------------------------------
    function toggleTranslatorStatementField() {
      const mode = document.getElementById('nm-tr-mode').value;
      document.getElementById('nm-tr-statement-wrap').classList.toggle('hidden', mode !== 'statement');
    }

    function openNodeConfigModal(nodeId) {
      const node = draftNodes.find(n => n.id === nodeId);
      if (!node) return;
      editingNodeId = nodeId;

      document.getElementById('nm-title').value = node.title;
      document.getElementById('nm-input-fields').classList.toggle('hidden', node.kind !== 'input');
      document.getElementById('nm-gate-fields').classList.toggle('hidden', node.kind !== 'gate');
      document.getElementById('nm-translator-fields').classList.toggle('hidden', node.kind !== 'translator');
      document.getElementById('nm-delay-fields').classList.toggle('hidden', node.kind !== 'delay');
      document.getElementById('nm-output-fields').classList.toggle('hidden', node.kind !== 'output');

      if (node.kind === 'input') {
        document.getElementById('node-modal-title').textContent = 'CONFIGURE INPUT (STARTPOINT)';
        document.getElementById('nm-in-source').value = node.config.source_type || 'gpi';
        document.getElementById('nm-gpi-host').value = node.config.host || '';
        document.getElementById('nm-gpi-port').value = node.config.gpi_port || '1';
        document.getElementById('nm-gpi-pin').value = node.config.gpi_pin || 1;
        document.getElementById('nm-gpi-low').value = node.config.active_low !== false ? 'true' : 'false';
        document.getElementById('nm-vx-host').value = node.config.vx_host || '';
        document.getElementById('nm-vx-show').value = node.config.vx_show || '';
        document.getElementById('nm-vx-line').value = node.config.vx_line ?? 1;
        document.getElementById('nm-vx-state').value = node.config.vx_state || 'RINGING';
        document.getElementById('nm-sil-src').value = node.config.sil_src || '1001';
        document.getElementById('nm-sil-db').value = node.config.sil_db ?? -50;
        document.getElementById('nm-sil-delay').value = node.config.sil_delay ?? 10;
        toggleNodeInputSubfields();
      } else if (node.kind === 'gate') {
        document.getElementById('node-modal-title').textContent = 'CONFIGURE LOGIC GATE';
        const inputCount = draftNodes.filter(n => n.kind === 'input').length;
        const outputCount = draftNodes.filter(n => n.kind === 'output').length;
        const gateSel = document.getElementById('nm-gate-type');
        const hintEl = document.getElementById('nm-gate-hint');

        const allEntries = Object.entries(ALL_GATE_DEFINITIONS);
        hintEl.textContent = `CANVAS TOPOLOGY: ${inputCount} INPUT${inputCount === 1 ? '' : 'S'} / ${outputCount} OUTPUT${outputCount === 1 ? '' : 'S'} — ALL LOGIC GATES AVAILABLE`;

        gateSel.innerHTML = allEntries
          .map(([k, v]) => `<option value="${k}">${v.label} — ${v.desc}</option>`)
          .join('');

        gateSel.value = allEntries.some(([k]) => k === node.config.gate_type)
          ? node.config.gate_type
          : 'gate_and';
      } else if (node.kind === 'translator') {
        document.getElementById('node-modal-title').textContent = 'CONFIGURE LOGIC TRANSLATOR';
        document.getElementById('nm-tr-mode').value = node.config.tr_mode || 'statement';
        document.getElementById('nm-tr-expr').value = node.config.tr_expr || 'IN1 AND NOT IN2';
        toggleTranslatorStatementField();
      } else if (node.kind === 'delay') {
        document.getElementById('node-modal-title').textContent = 'CONFIGURE SIGNAL DELAY';
        document.getElementById('nm-delay-mode').value = node.config.delay_mode || 'delay_on';
        document.getElementById('nm-delay-on-sec').value = node.config.delay_on_sec ?? 2.0;
        document.getElementById('nm-delay-off-sec').value = node.config.delay_off_sec ?? 2.0;
      } else if (node.kind === 'output') {
        document.getElementById('node-modal-title').textContent = 'CONFIGURE OUTPUT (ENDPOINT)';
        const devSel = document.getElementById('nm-out-device');
        devSel.innerHTML = devices.map(d => `<option value="${d.id}">${d.name} (${d.device_type === 'titus_bpl' ? 'ON AIR LIGHT' : 'LITT'})</option>`).join('');
        if (devices.some(d => d.id === node.config.device_id)) {
          devSel.value = node.config.device_id;
        }
        document.getElementById('nm-out-segment').value = node.config.segment || 'red';
        document.getElementById('nm-out-pattern').value = node.config.pattern || 'solid';

        const bplSel = document.getElementById('nm-out-bpl-mode');
        bplSel.innerHTML = Object.entries(ONAIR85_MODES)
          .filter(([k]) => k !== 'off')
          .map(([k, v]) => `<option value="${k}">${v.label.toUpperCase()}</option>`)
          .join('');
        bplSel.value = node.config.bpl_mode || 'steady_on';
        toggleNodeOutputSubfields();
      }

      document.getElementById('node-modal').classList.remove('hidden');
    }

    function toggleNodeInputSubfields() {
      const src = document.getElementById('nm-in-source').value;
      document.getElementById('nm-in-gpi').classList.toggle('hidden', src !== 'gpi');
      document.getElementById('nm-in-vx').classList.toggle('hidden', src !== 'telos_vx');
      document.getElementById('nm-in-silence').classList.toggle('hidden', src !== 'silence');
    }

    function toggleNodeOutputSubfields() {
      const devId = document.getElementById('nm-out-device').value;
      const dev = devices.find(d => d.id === devId);
      const isBpl = dev && dev.device_type === 'titus_bpl';
      document.getElementById('nm-out-litt-wrap').classList.toggle('hidden', isBpl);
      document.getElementById('nm-out-bpl-wrap').classList.toggle('hidden', !isBpl);
    }

    function closeNodeModal() {
      document.getElementById('node-modal').classList.add('hidden');
      editingNodeId = null;
    }

    function saveNodeModal() {
      const node = draftNodes.find(n => n.id === editingNodeId);
      if (!node) return;
      node.title = document.getElementById('nm-title').value.trim() || node.title;

      if (node.kind === 'input') {
        node.config = {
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
          sil_delay: parseInt(document.getElementById('nm-sil-delay').value, 10) || 10
        };
      } else if (node.kind === 'gate') {
        const gType = document.getElementById('nm-gate-type').value;
        node.config = { gate_type: gType };
        if (node.title === 'AND Gate') {
          node.title = ALL_GATE_DEFINITIONS[gType].label;
        }
      } else if (node.kind === 'translator') {
        node.config = {
          tr_mode: document.getElementById('nm-tr-mode').value,
          tr_expr: document.getElementById('nm-tr-expr').value.trim() || 'IN1'
        };
      } else if (node.kind === 'delay') {
        node.config = {
          delay_mode: document.getElementById('nm-delay-mode').value,
          delay_on_sec: parseFloat(document.getElementById('nm-delay-on-sec').value) || 0,
          delay_off_sec: parseFloat(document.getElementById('nm-delay-off-sec').value) || 0
        };
      } else if (node.kind === 'output') {
        node.config = {
          device_id: document.getElementById('nm-out-device').value,
          segment: document.getElementById('nm-out-segment').value,
          pattern: document.getElementById('nm-out-pattern').value,
          bpl_mode: document.getElementById('nm-out-bpl-mode').value
        };
      }

      closeNodeModal();
      renderFlowCanvas();
    }

    function deleteEditingNode() {
      if (!editingNodeId) return;
      draftNodes = draftNodes.filter(n => n.id !== editingNodeId);
      draftWires = draftWires.filter(w => w.from !== editingNodeId && w.to !== editingNodeId);
      closeNodeModal();
      renderFlowCanvas();
    }

    // -----------------------------------------------------------------------
    // Render Flow Canvas, Universal Logic Gate Shapes, Dragging & Wiring
    // -----------------------------------------------------------------------
    function startWireFromPort(nodeId, e) {
      e.stopPropagation();
      e.preventDefault();
      pendingWireSourceId = nodeId;
      document.getElementById('flow-wire-hint').classList.remove('hidden');

      const canvas = document.getElementById('flow-canvas');
      const onMouseMove = (ev) => {
        if (!pendingWireSourceId) return;
        const rect = canvas.getBoundingClientRect();
        wireDragMousePos = {
          x: ev.clientX - rect.left + canvas.scrollLeft,
          y: ev.clientY - rect.top + canvas.scrollTop
        };
        renderFlowWiresOnly();
      };
      const onMouseUp = (ev) => {
        window.removeEventListener('mousemove', onMouseMove);
        window.removeEventListener('mouseup', onMouseUp);
        const targetPort = ev.target && ev.target.closest ? ev.target.closest('[data-input-port-node]') : null;
        if (targetPort) {
          const targetId = targetPort.getAttribute('data-input-port-node');
          finishWireConnection(targetId);
        }
        wireDragMousePos = null;
        renderFlowWiresOnly();
      };
      window.addEventListener('mousemove', onMouseMove);
      window.addEventListener('mouseup', onMouseUp);
    }

    function finishWireConnection(targetNodeId) {
      if (pendingWireSourceId && targetNodeId && pendingWireSourceId !== targetNodeId) {
        if (!draftWires.some(w => w.from === pendingWireSourceId && w.to === targetNodeId)) {
          draftWires.push({
            id: 'w-' + Math.random().toString(36).substring(2, 7),
            from: pendingWireSourceId,
            to: targetNodeId
          });
        }
      }
      pendingWireSourceId = null;
      wireDragMousePos = null;
      document.getElementById('flow-wire-hint').classList.add('hidden');
      renderFlowCanvas();
    }

    function completeWireToPort(targetNodeId, e) {
      e.stopPropagation();
      e.preventDefault();
      finishWireConnection(targetNodeId);
    }

    function cancelPendingWire(e) {
      if (e.target.id === 'flow-canvas' || e.target.id === 'flow-wires-svg' || e.target.id === 'flow-nodes-layer') {
        if (pendingWireSourceId) {
          pendingWireSourceId = null;
          wireDragMousePos = null;
          document.getElementById('flow-wire-hint').classList.add('hidden');
          renderFlowWiresOnly();
        }
      }
    }

    function removeDraftWire(wireId) {
      draftWires = draftWires.filter(w => w.id !== wireId);
      renderFlowCanvas();
    }

    function getPortCenterCoords(nodeId, portType) {
      const canvas = document.getElementById('flow-canvas');
      const attr = portType === 'out' ? `data-output-port-node="${nodeId}"` : `data-input-port-node="${nodeId}"`;
      const portEl = canvas ? canvas.querySelector(`[${attr}]`) : null;
      if (canvas && portEl) {
        const cRect = canvas.getBoundingClientRect();
        const pRect = portEl.getBoundingClientRect();
        return {
          x: (pRect.left - cRect.left) + canvas.scrollLeft + (pRect.width / 2),
          y: (pRect.top - cRect.top) + canvas.scrollTop + (pRect.height / 2)
        };
      }
      const node = draftNodes.find(n => n.id === nodeId);
      if (!node) return { x: 0, y: 0 };
      return {
        x: portType === 'out' ? node.x + 200 : node.x,
        y: node.y + (node.kind === 'gate' ? 48 : 38)
      };
    }

    function renderFlowWiresOnly() {
      const svg = document.getElementById('flow-wires-svg');
      if (!svg) return;
      let wiresHtml = draftWires.map(w => {
        const src = draftNodes.find(n => n.id === w.from);
        const dst = draftNodes.find(n => n.id === w.to);
        if (!src || !dst) return '';
        const p1 = getPortCenterCoords(w.from, 'out');
        const p2 = getPortCenterCoords(w.to, 'in');
        const dx = Math.max(40, Math.abs(p2.x - p1.x) * 0.5);
        return `
          <path d="M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${p2.x - dx} ${p2.y}, ${p2.x} ${p2.y}"
                fill="none" stroke="#52525b" stroke-width="2"
                class="cursor-pointer hover:stroke-red-500 transition-colors"
                onclick="removeDraftWire('${w.id}')">
            <title>Click to disconnect wire</title>
          </path>
        `;
      }).join('');

      if (pendingWireSourceId && wireDragMousePos) {
        const p1 = getPortCenterCoords(pendingWireSourceId, 'out');
        const x2 = wireDragMousePos.x;
        const y2 = wireDragMousePos.y;
        const dx = Math.max(40, Math.abs(x2 - p1.x) * 0.5);
        wiresHtml += `
          <path d="M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${x2 - dx} ${y2}, ${x2} ${y2}"
                fill="none" stroke="#38bdf8" stroke-width="2.5" stroke-dasharray="5,4"
                pointer-events="none" />
        `;
      }
      svg.innerHTML = wiresHtml;
    }

    function renderFlowCanvas() {
      const layer = document.getElementById('flow-nodes-layer');
      const svg = document.getElementById('flow-wires-svg');
      if (!layer || !svg) return;

      layer.innerHTML = draftNodes.map(node => {
        const isInput = node.kind === 'input';
        const isOutput = node.kind === 'output';
        const isGate = node.kind === 'gate';
        const isTranslator = node.kind === 'translator';
        const isDelay = node.kind === 'delay';
        const headerColor = isInput
          ? 'bg-emerald-950/90 border-emerald-800 text-emerald-300'
          : (isOutput
            ? 'bg-sky-950/90 border-sky-800 text-sky-300'
            : (isTranslator
              ? 'bg-purple-950/90 border-purple-800 text-purple-300'
              : (isDelay
                ? 'bg-cyan-950/90 border-cyan-800 text-cyan-300'
                : 'bg-amber-950/90 border-amber-800 text-amber-300')));

        let bodyContent = '';
        if (isInput) {
          const src = node.config.source_type || 'gpi';
          const desc = src === 'gpi'
            ? `${node.config.host || 'NODE'} ${node.config.gpi_port}:P${node.config.gpi_pin}`
            : (src === 'telos_vx' ? `VX ${node.config.vx_show} L${node.config.vx_line}` : `SILENCE ${node.config.sil_src} (${node.config.sil_delay}s)`);
          bodyContent = `<span class="truncate text-center flex-1 text-zinc-400">${desc}</span>`;
        } else if (isGate) {
          const gType = node.config.gate_type || 'gate_and';
          const gDef = ALL_GATE_DEFINITIONS[gType] || ALL_GATE_DEFINITIONS.gate_and;
          bodyContent = `
            <div class="flex-1 flex flex-col items-center justify-center py-0.5">
              ${getGateUniversalSvg(gType, false)}
              <span class="text-[9px] text-amber-300/90 font-bold mt-0.5">${gDef.label}</span>
            </div>
          `;
        } else if (isTranslator) {
          const tMode = node.config.tr_mode || 'statement';
          const summary = tMode === 'statement'
            ? (node.config.tr_expr || 'IN1')
            : tMode.replace('_', ' ').toUpperCase();
          bodyContent = `<span class="truncate text-center flex-1 text-purple-300 font-bold">${summary}</span>`;
        } else if (isDelay) {
          const dMode = node.config.delay_mode || 'delay_on';
          const onS = node.config.delay_on_sec ?? 2;
          const offS = node.config.delay_off_sec ?? 2;
          const summary = dMode === 'delay_on'
            ? `ON +${onS}s`
            : (dMode === 'delay_off' ? `OFF +${offS}s` : `ON +${onS}s / OFF +${offS}s`);
          bodyContent = `<span class="truncate text-center flex-1 text-cyan-300 font-bold">${summary}</span>`;
        } else {
          const dev = devices.find(d => d.id === node.config.device_id);
          const isBpl = dev && dev.device_type === 'titus_bpl';
          const desc = isBpl
            ? `ON AIR LIGHT: ${(node.config.bpl_mode || 'steady_on').toUpperCase()}`
            : `${(node.config.segment || 'red').toUpperCase()} &bull; ${(node.config.pattern || 'solid').toUpperCase()}`;
          bodyContent = `<span class="truncate text-center flex-1 text-zinc-400">${desc}</span>`;
        }

        const inPortRing = pendingWireSourceId && pendingWireSourceId !== node.id
          ? 'ring-2 ring-sky-400 border-sky-400 bg-sky-950'
          : '';

        return `
          <div id="${node.id}"
               onmousedown="beginDragFlowNode(event, '${node.id}')"
               ondblclick="openNodeConfigModal('${node.id}')"
               style="left: ${node.x}px; top: ${node.y}px;"
               class="flow-node font-mono-tech select-none">
            <div class="${headerColor} px-2.5 py-1 border-b text-[10px] font-extrabold flex justify-between items-center rounded-t-[5px]">
              <span class="truncate">${node.title}</span>
              <button onclick="event.stopPropagation(); openNodeConfigModal('${node.id}')" class="px-1 text-zinc-300 hover:text-white" title="Configure">&#9881;</button>
            </div>
            <div class="px-2.5 py-2 flex items-center justify-between gap-2 text-[10px] text-zinc-300">
              ${!isInput ? `<div data-input-port-node="${node.id}" onmousedown="completeWireToPort('${node.id}', event)" onclick="completeWireToPort('${node.id}', event)" title="Input Port (Drop or Click to Connect)" class="flow-port ${inPortRing} -ml-4 shrink-0"></div>` : '<span class="w-1"></span>'}
              ${bodyContent}
              ${!isOutput ? `<div data-output-port-node="${node.id}" onmousedown="startWireFromPort('${node.id}', event)" onclick="startWireFromPort('${node.id}', event)" title="Output Port (Drag or Click to Connect)" class="flow-port -mr-4 shrink-0"></div>` : '<span class="w-1"></span>'}
            </div>
          </div>
        `;
      }).join('');

      renderFlowWiresOnly();
    }

    function beginDragFlowNode(e, nodeId) {
      if (e.target.closest('.flow-port') || e.target.tagName === 'BUTTON') return;
      const node = draftNodes.find(n => n.id === nodeId);
      if (!node) return;
      const startX = e.clientX - node.x;
      const startY = e.clientY - node.y;

      const onMove = (ev) => {
        node.x = snap(ev.clientX - startX);
        node.y = snap(ev.clientY - startY);
        renderFlowCanvas();
      };
      const onUp = () => {
        window.removeEventListener('mousemove', onMove);
        window.removeEventListener('mouseup', onUp);
      };
      window.addEventListener('mousemove', onMove);
      window.addEventListener('mouseup', onUp);
    }

    // Boot
    loadInitialData();
    connectWebSocket();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def serve_ui():
    return HTMLResponse(content=HTML_UI)