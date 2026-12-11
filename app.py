"""
LIGHTHOUSE — Multi-Device Yellowtec Litt Signal Light Controller for Axia LWRP
Communicates via Livewire Routing Protocol (LWRP) over TCP Port 93.
Features:
- Multi-device management persisted to JSON (/data/devices.json)
- Real-time WebSocket state streaming for live segment blink visualization
- Broadcast studio dark UI matching studio wall-display aesthetics
- Dedicated Setup screen to add, configure, and remove Axia GPIO / Mixed Signal nodes
"""

import asyncio
import json
import logging
import math
import os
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
class LogicRule(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    name: str = Field(..., min_length=1, max_length=40)
    enabled: bool = Field(default=True)
    rule_type: str = Field(..., description="'gpi', 'silence', or 'telos_vx'")
    target_segment: str = Field(..., description="red, yellow, green, blue, or white")
    pattern_key: str = Field(default="solid", description="solid, flash_slow, flash, or pulse_sequence")
    # GPI Rule fields (IQx, Quasar SR, GPIO Node, Mixed Signal Node)
    source_host: Optional[str] = Field(default=None, description="IP of IQx/Quasar/GPIO node (defaults to tower host)")
    source_port: int = Field(default=93, ge=1, le=65535)
    gpi_port: int = Field(default=1, ge=1, le=16)
    gpi_pin: int = Field(default=1, ge=1, le=5)
    trigger_active_low: bool = Field(default=True, description="True = trigger when pin goes LOW ('l')")
    # Livewire Silence Sensor fields
    lw_source_mode: str = Field(default="channel", description="'channel' or 'multicast'")
    lw_channel: int = Field(default=1001, ge=1, le=32767)
    multicast_ip: Optional[str] = Field(default=None, description="Direct multicast IP (e.g. 239.192.3.233)")
    multicast_port: int = Field(default=5004, ge=1, le=65535)
    silence_threshold_db: float = Field(default=-50.0, ge=-90.0, le=0.0)
    trigger_delay_sec: float = Field(default=10.0, ge=0.5, le=600.0)
    restore_delay_sec: float = Field(default=2.0, ge=0.0, le=300.0)
    # Telos VX LWCP fields (TCP Port 20510)
    vx_host: Optional[str] = Field(default=None, description="Telos VX Engine IP address")
    vx_port: int = Field(default=20510, ge=1, le=65535)
    vx_show: str = Field(default="", description="Telos VX Show Name")
    vx_line: int = Field(default=1, ge=0, le=64, description="Line number (0 = ANY line in show)")
    vx_trigger_state: str = Field(default="RINGING", description="RINGING, ON_AIR, ON_HOLD, or SCREENED")


class LogicRuleCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=40)
    rule_type: str
    target_segment: str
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
        description="Alternating [ON, OFF, ON, OFF...] durations in ms (for 'pulse_sequence')",
    )


class AlertRequest(BaseModel):
    alert_name: Optional[str] = Field(None, description="Name of a predefined alert preset")
    segments: Optional[Dict[str, SegmentPattern]] = Field(
        None, description="Custom per-segment patterns"
    )


class DeviceConfig(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    name: str = Field(..., min_length=1, max_length=40, description="Studio or Litt label (e.g. STUDIO A LITT)")
    host: str = Field(..., description="Axia Node IP address")
    port: int = Field(default=93, ge=1, le=65535)
    gpio_port: int = Field(default=1, ge=1, le=16, description="GPIO Port 1-8 on Axia Node")
    active_low: bool = Field(default=True, description="True if Axia GPO sinks to ground when active")
    segment_pin_map: Dict[str, int] = Field(
        default_factory=lambda: dict(DEFAULT_SEGMENT_MAP),
        description="Logical Litt color -> Axia GPO Pin (1-5)",
    )
    segment_labels: Dict[str, str] = Field(
        default_factory=lambda: dict(DEFAULT_SEGMENT_LABELS),
        description="Custom display label per Litt segment",
    )
    rules: List[LogicRule] = Field(default_factory=list)


class DeviceCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=40)
    host: str = Field(..., min_length=1)
    port: int = Field(default=93, ge=1, le=65535)
    gpio_port: int = Field(default=1, ge=1, le=16)
    active_low: bool = Field(default=True)
    segment_pin_map: Optional[Dict[str, int]] = None
    segment_labels: Optional[Dict[str, str]] = None


class SegmentLabelsUpdateRequest(BaseModel):
    segment_labels: Dict[str, str]


# ---------------------------------------------------------------------------
# Built-in Broadcast Alert Presets
# ---------------------------------------------------------------------------
ALERT_PRESETS: Dict[str, Dict[str, SegmentPattern]] = {
    "off": {},
    "on_air": {
        "red": SegmentPattern(mode="solid"),
    },
    "mic_hot_standby": {
        "red": SegmentPattern(mode="flash", on_ms=600, off_ms=600),
        "yellow": SegmentPattern(mode="solid"),
    },
    "phone_ringing": {
        "green": SegmentPattern(mode="flash", on_ms=250, off_ms=250),
    },
    "doorbell": {
        "white": SegmentPattern(mode="pulse_sequence", sequence_ms=[150, 100, 150, 100, 500, 1000]),
    },
    "eas_emergency": {
        "red": SegmentPattern(mode="flash", on_ms=150, off_ms=150),
        "yellow": SegmentPattern(mode="flash", on_ms=150, off_ms=150),
        "white": SegmentPattern(mode="flash", on_ms=100, off_ms=400),
    },
    "silence_alarm": {
        "red": SegmentPattern(mode="pulse_sequence", sequence_ms=[100, 100, 100, 100, 100, 600]),
        "blue": SegmentPattern(mode="solid"),
    },
}


# ---------------------------------------------------------------------------
# WebSocket Broadcaster for Real-Time Segment Visualization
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
# Livewire Multicast Audio Silence Monitor & External LWRP GPI Listener
# ---------------------------------------------------------------------------
def lw_channel_to_multicast(channel: int) -> str:
    """Convert a Livewire channel number (1-32767) to its 239.192.x.x multicast IP."""
    hi = (channel >> 8) & 0xFF
    lo = channel & 0xFF
    return f"239.192.{hi}.{lo}"


class LivewireSilenceWorker:
    """Listens to a Livewire/AES67 Standard Stereo RTP stream and computes RMS dBFS."""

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
                    # Skip 12-byte RTP header; Livewire Standard Stereo uses 24-bit big-endian PCM
                    pcm = data[12:]
                    sample_count = len(pcm) // 3
                    if sample_count == 0:
                        continue
                    sum_sq = 0.0
                    # Sample every 4th 24-bit sample for ultra-low CPU overhead
                    step = 12
                    counted = 0
                    for i in range(0, len(pcm) - 2, step):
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
    """Maintains an LWRP TCP connection to an IQx, Quasar SR, or GPIO node and tracks GPI pin states."""

    def __init__(self, host: str, port: int = 93):
        self.host = host
        self.port = port
        # gpi_states[gpi_port][pin_1_to_5] -> bool (True = LOW / active-to-ground)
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
                # Subscribe to GPI state changes on IQx / Quasar SR / Axia GPIO Node
                writer.write(b"ADD GPI\r\n")
                await writer.drain()
                logger.info(f"[LWRP-GPI] Subscribed to GPI events on {self.host}:{self.port}")

                while self._running:
                    line_bytes = await reader.readline()
                    if not line_bytes:
                        break
                    line = line_bytes.decode("ascii", errors="ignore").strip()
                    # Format: GPI <port> <5-char-mask e.g. lHHHH>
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
    """Connects to a Telos VX Engine via LWCP (TCP 20510) and tracks per-show line states."""

    def __init__(self, host: str, port: int = 20510, show_name: str = ""):
        self.host = host
        self.port = port
        self.show_name = show_name.strip()
        # line_states[line_num_int] -> uppercase state string e.g. 'RINGING', 'ON_AIR', 'IDLE'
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
        import re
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
                    # LWCP line state format: EVENT line#1 state=RINGING or INFO line#2 state="ON_AIR"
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
# Single Axia LWRP Device Driver & Async Pattern Engine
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
        self.manual_patterns: Dict[str, SegmentPattern] = {
            seg: SegmentPattern(mode="off") for seg in self.config.segment_pin_map
        }
        self.current_patterns: Dict[str, SegmentPattern] = {
            seg: SegmentPattern(mode="off") for seg in self.config.segment_pin_map
        }
        # Runtime telemetry per rule ID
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
            "host": self.config.host,
            "port": self.config.port,
            "gpio_port": self.config.gpio_port,
            "active_low": self.config.active_low,
            "segment_pin_map": self.config.segment_pin_map,
            "segment_labels": self.config.segment_labels,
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
        await self.apply_patterns(ALERT_PRESETS["off"], alert_label="off", is_manual=True)
        self._reconnect_task = asyncio.create_task(self._keepalive_loop())
        self._rule_eval_task = asyncio.create_task(self._rule_evaluation_loop())

    async def _keepalive_loop(self):
        """Periodically attempt reconnection if an Axia node drops offline."""
        while self._running:
            await asyncio.sleep(5.0)
            if not self.connected and self._running:
                await self.connect()
                if self.connected:
                    await self._flush_gpo_state()

    async def _rule_evaluation_loop(self):
        """Continuously evaluates GPI logic rules and Livewire silence sensor rules."""
        while self._running:
            await asyncio.sleep(0.2)
            if not self.config.rules:
                continue

            now = time.monotonic()
            effective_patterns: Dict[str, SegmentPattern] = {
                seg: SegmentPattern(**pat.model_dump())
                for seg, pat in self.manual_patterns.items()
            }
            active_rule_names: List[str] = []
            state_changed = False

            for rule in self.config.rules:
                rt = self.rule_runtime.setdefault(rule.id, {
                    "active": False,
                    "silence_start": None,
                    "audio_return_start": None,
                    "current_db": None,
                    "silent_for_sec": 0.0,
                })

                if not rule.enabled:
                    if rt["active"]:
                        rt["active"] = False
                        state_changed = True
                    continue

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
                    # Consider stream silent if level is below threshold OR no RTP packets received for >1.5s
                    no_stream = (now - worker.last_packet_ts) > 1.5
                    is_silent_now = no_stream or (worker.current_db < rule.silence_threshold_db)

                    if is_silent_now:
                        rt["audio_return_start"] = None
                        if rt["silence_start"] is None:
                            rt["silence_start"] = now
                        elapsed_silence = now - rt["silence_start"]
                        rt["silent_for_sec"] = elapsed_silence
                        if elapsed_silence >= rule.trigger_delay_sec:
                            triggered = True
                        else:
                            triggered = rt["active"]
                    else:
                        rt["silence_start"] = None
                        rt["silent_for_sec"] = 0.0
                        if rt["active"]:
                            if rt["audio_return_start"] is None:
                                rt["audio_return_start"] = now
                            if (now - rt["audio_return_start"]) >= rule.restore_delay_sec:
                                triggered = False
                            else:
                                triggered = True
                        else:
                            triggered = False
                elif rule.rule_type == "telos_vx" and rule.vx_host:
                    vx_sub = registry.get_or_create_vx_subscriber(
                        rule.vx_host.strip(), rule.vx_port, rule.vx_show
                    )
                    triggered = vx_sub.is_line_in_state(rule.vx_line, rule.vx_trigger_state)

                if triggered != rt["active"]:
                    rt["active"] = triggered
                    state_changed = True

                if triggered and rule.target_segment in effective_patterns:
                    pat_cfg = PATTERN_PRESETS.get(rule.pattern_key, {"mode": "solid"})
                    effective_patterns[rule.target_segment] = SegmentPattern(**pat_cfg)
                    active_rule_names.append(rule.name)

            # Check if effective pattern set differs from currently running patterns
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
        """Establish persistent TCP connection to Axia LWRP port 93."""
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
        """Turn off all lights and close LWRP connection cleanly."""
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
        """Transmit current pin state string to the Axia node."""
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
        """Update logical segment and physical pin state, then broadcast live telemetry."""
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

    async def stop_all_tasks(self):
        for task in self.active_tasks.values():
            task.cancel()
        if self.active_tasks:
            await asyncio.gather(*self.active_tasks.values(), return_exceptions=True)
        self.active_tasks.clear()

    async def _run_segment_pattern(self, segment: str, pin: int, pattern: SegmentPattern):
        try:
            if pattern.mode == "off":
                await self._set_segment_state(segment, pin, False)
            elif pattern.mode == "solid":
                await self._set_segment_state(segment, pin, True)
            elif pattern.mode == "flash":
                while True:
                    await self._set_segment_state(segment, pin, True)
                    await asyncio.sleep(pattern.on_ms / 1000.0)
                    await self._set_segment_state(segment, pin, False)
                    await asyncio.sleep(pattern.off_ms / 1000.0)
            elif pattern.mode == "pulse_sequence":
                seq = pattern.sequence_ms or [250, 250]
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
            task = asyncio.create_task(self._run_segment_pattern(segment, pin, pattern))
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

        env_host = os.getenv("AXIA_HOST", "").strip()
        if env_host:
            initial = DeviceConfig(
                id="studio-a",
                name=os.getenv("AXIA_NAME", "STUDIO A LITT"),
                host=env_host,
                port=int(os.getenv("AXIA_PORT", "93")),
                gpio_port=int(os.getenv("AXIA_GPIO_PORT", "1")),
                active_low=os.getenv("ACTIVE_LOW", "true").lower() in ("true", "1", "yes"),
                segment_pin_map=json.loads(
                    os.getenv("SEGMENT_PIN_MAP", json.dumps(DEFAULT_SEGMENT_MAP))
                ),
            )
            self._save_configs([initial])
            return [initial]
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
            host=req.host.strip(),
            port=req.port,
            gpio_port=req.gpio_port,
            active_low=req.active_low,
            segment_pin_map=req.segment_pin_map or dict(DEFAULT_SEGMENT_MAP),
            segment_labels=req.segment_labels or dict(DEFAULT_SEGMENT_LABELS),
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
    title="LIGHTHOUSE — Yellowtec Litt Controller",
    description="Broadcast studio signal light controller for Axia GPIO & Mixed Signal nodes.",
    version="2.0.0",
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
                "presets": list(ALERT_PRESETS.keys()),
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
        "presets": {k: {s: p.model_dump() for s, p in v.items()} for k, v in ALERT_PRESETS.items()},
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
    await drv.apply_patterns(drv.manual_patterns, alert_label="off", is_manual=True)
    await ws_manager.broadcast({"type": "device_update", "device": drv.get_snapshot()})
    return {"status": "deleted", "rule_id": rule_id}


@app.post("/api/devices/{device_id}/alert/{alert_name}")
async def trigger_device_preset(device_id: str, alert_name: str):
    drv = registry.drivers.get(device_id)
    if not drv:
        raise HTTPException(status_code=404, detail="Device not found")
    preset = ALERT_PRESETS.get(alert_name.lower())
    if not preset:
        raise HTTPException(status_code=404, detail=f"Unknown preset '{alert_name}'")
    await drv.apply_patterns(preset, alert_label=alert_name.lower())
    return {"status": "applied", "device_id": device_id, "alert": alert_name.lower()}


@app.post("/api/devices/{device_id}/alert")
async def trigger_device_custom(device_id: str, payload: AlertRequest):
    drv = registry.drivers.get(device_id)
    if not drv:
        raise HTTPException(status_code=404, detail="Device not found")
    if payload.segments:
        label = payload.alert_name or "custom"
        await drv.apply_patterns(payload.segments, alert_label=label)
        return {"status": "applied", "device_id": device_id, "alert": label}
    if payload.alert_name:
        return await trigger_device_preset(device_id, payload.alert_name)
    raise HTTPException(status_code=400, detail="Provide 'alert_name' or 'segments'")


@app.post("/api/broadcast/{alert_name}")
async def broadcast_preset_all(alert_name: str):
    """Apply a preset alert to ALL configured Litt devices simultaneously."""
    preset = ALERT_PRESETS.get(alert_name.lower())
    if not preset:
        raise HTTPException(status_code=404, detail=f"Unknown preset '{alert_name}'")
    for drv in registry.drivers.values():
        await drv.apply_patterns(preset, alert_label=alert_name.lower())
    return {"status": "broadcast_applied", "alert": alert_name.lower(), "count": len(registry.drivers)}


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
      --text-muted: #52525b;
    }
      <!-- VIEW 2: DEDICATED DEVICE SETUP & AUTOMATION LOGIC RULES SCREEN -->
      <div id="view-setup" class="hidden flex-1 grid grid-cols-1 xl:grid-cols-12 gap-1.5">
        <div class="xl:col-span-5 flex flex-col gap-1.5">
          <!-- Add Node Form -->
          <div class="studio-panel flex flex-col">
            <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
              <span>ADD AXIA GPIO / MIXED SIGNAL NODE</span>
              <span class="text-emerald-400 font-mono-tech">+ NEW</span>
            </div>
            <form id="add-device-form" onsubmit="handleAddDevice(event)" class="p-3.5 space-y-3 text-xs">
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TOWER / STUDIO LABEL</label>
                <input type="text" id="dev-name" required placeholder="e.g. STUDIO A LITT"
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

              <div class="border-t border-zinc-800 pt-2.5">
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

              <button type="submit" class="w-full py-2.5 bg-emerald-600 hover:bg-emerald-500 text-black font-extrabold tracking-widest uppercase transition">
                SAVE &amp; CONNECT DEVICE
              </button>
            </form>
          </div>

          <!-- Logic & Silence Automation Rule Builder -->
          <div class="studio-panel flex flex-col">
            <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
              <span>LOGIC &amp; SILENCE RULE BUILDER (IQX / QUASAR / LIVEWIRE)</span>
              <span class="text-sky-400 font-mono-tech">+ RULE</span>
            </div>
            <form id="add-rule-form" onsubmit="handleAddRule(event)" class="p-3.5 space-y-3 text-xs">
              <div class="grid grid-cols-2 gap-2">
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TARGET TOWER</label>
                  <select id="rule-device-select" required class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs focus:outline-none focus:border-sky-500">
                    <option value="">SELECT TOWER...</option>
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
                <input type="text" id="rule-name" required placeholder="e.g. STUDIO MIC ON / PGM SILENCE"
                  class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech uppercase focus:outline-none focus:border-sky-500" />
              </div>

              <!-- GPI Logic Fields -->
              <div id="rule-fields-gpi" class="space-y-2 border-t border-zinc-800 pt-2.5">
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">CONSOLE / GPIO NODE IP (LEAVE BLANK FOR TOWER IP)</label>
                  <input type="text" id="rule-source-host" placeholder="e.g. 172.26.172.40 (IQx / Quasar Engine IP)"
                    class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-sky-500" />
                </div>
                <div class="grid grid-cols-3 gap-2">
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">GPI PORT</label>
                    <input type="number" id="rule-gpi-port" value="1" min="1" max="16"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">PIN (1-5)</label>
                    <input type="number" id="rule-gpi-pin" value="1" min="1" max="5"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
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
                    <input type="number" id="rule-lw-channel" value="1001" min="1" max="32767"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                  <div id="silence-input-multicast" class="hidden">
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">MULTICAST IP</label>
                    <input type="text" id="rule-multicast-ip" placeholder="239.192.3.233"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">THRESHOLD (DBFS)</label>
                    <input type="number" id="rule-silence-db" value="-50" min="-90" max="0" step="1"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                </div>
                <div class="grid grid-cols-3 gap-2">
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">UDP PORT</label>
                    <input type="number" id="rule-multicast-port" value="5004" min="1" max="65535"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">DELAY ON (SEC)</label>
                    <input type="number" id="rule-trigger-delay" value="10" min="0.5" max="600" step="0.5"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">RESTORE OFF (SEC)</label>
                    <input type="number" id="rule-restore-delay" value="2" min="0" max="300" step="0.5"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                </div>
              </div>

              <!-- Telos VX Call / Line State Fields -->
              <div id="rule-fields-vx" class="hidden space-y-2 border-t border-zinc-800 pt-2.5">
                <div class="grid grid-cols-3 gap-2">
                  <div class="col-span-2">
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TELOS VX ENGINE IP</label>
                    <input type="text" id="rule-vx-host" placeholder="e.g. 172.26.172.50"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech focus:outline-none focus:border-sky-500" />
                  </div>
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LWCP PORT</label>
                    <input type="number" id="rule-vx-port" value="20510" min="1" max="65535"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                </div>
                <div class="grid grid-cols-3 gap-2">
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">SHOW NAME</label>
                    <input type="text" id="rule-vx-show" placeholder="e.g. Studio A"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
                  </div>
                  <div>
                    <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LINE # (0=ANY)</label>
                    <input type="number" id="rule-vx-line" value="1" min="0" max="64"
                      class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-mono-tech" />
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

              <!-- Target Segment & Pattern -->
              <div class="grid grid-cols-2 gap-2 border-t border-zinc-800 pt-2.5">
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">DRIVE LITT SEGMENT</label>
                  <select id="rule-target-seg" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs uppercase">
                    <option value="red">RED SEGMENT</option>
                    <option value="yellow">YELLOW SEGMENT</option>
                    <option value="green">GREEN SEGMENT</option>
                    <option value="blue">BLUE SEGMENT</option>
                    <option value="white">WHITE SEGMENT</option>
                  </select>
                </div>
                <div>
                  <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">LIGHT PATTERN</label>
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

          <!-- Manual Segment Label & Test Override -->
          <div class="studio-panel flex flex-col">
            <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
              <span>SEGMENT LABELS &amp; MANUAL TEST OVERRIDE</span>
              <span class="text-amber-400 font-mono-tech">TEST</span>
            </div>
            <div class="p-3.5 space-y-3 text-xs">
              <div>
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">TARGET TOWER</label>
                <select id="custom-device-select" onchange="loadSegmentConfigIntoForm()" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs focus:outline-none focus:border-amber-500">
                  <option value="">SELECT TOWER...</option>
                </select>
              </div>

              <div class="grid grid-cols-2 gap-2">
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
                <label class="block text-[10px] font-bold tracking-widest text-zinc-400 uppercase mb-1">MANUAL PATTERN</label>
                <select id="custom-mode-select" class="w-full bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2.5 py-2 text-xs uppercase focus:outline-none focus:border-amber-500">
                  <option value="off">OFF (IDLE)</option>
                  <option value="solid">SOLID ON</option>
                  <option value="flash_slow">SLOW FLASH (600MS)</option>
                  <option value="flash">FAST FLASH (250MS)</option>
                  <option value="pulse_sequence">DOUBLE STROBE</option>
                </select>
              </div>

              <button onclick="applySegmentConfig()" class="w-full py-2.5 bg-amber-500 hover:bg-amber-400 text-black font-extrabold tracking-widest uppercase transition">
                UPDATE LABEL &amp; MANUAL STATE
              </button>
            </div>
          </div>
        </div>

        <div class="xl:col-span-7 studio-panel flex flex-col">
          <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
            <span>CONFIGURED LITT DEVICES &amp; ACTIVE LOGIC RULES</span>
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
        <span>LWRP ENGINE READY</span>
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
        titleEl.textContent = 'LIVE SIGNAL TOWERS // REAL-TIME TELEMETRY';
        footerLabel.textContent = 'SIGNAL MONITOR';
      } else {
        mainEl.classList.add('hidden');
        setupEl.classList.remove('hidden');
        btnSetup.className = 'px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-200 text-black border border-white transition';
        btnMain.className = 'px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-900 text-zinc-300 hover:bg-zinc-800 border border-zinc-700 transition';
        titleEl.textContent = 'SYSTEM CONFIGURATION // AXIA LWRP NODES';
        footerLabel.textContent = 'DEVICE SETUP';
      }
    }

    function updateTopBanners() {
      const onlineCount = devices.filter(d => d.connected).length;
      document.getElementById('banner-device-count').textContent = `${devices.length} TOWER${devices.length === 1 ? '' : 'S'}`;
      document.getElementById('stat-online-count').textContent = `${onlineCount} / ${devices.length}`;
    }

    function loadSegmentConfigIntoForm() {
      const devId = document.getElementById('custom-device-select').value;
      const seg = document.getElementById('custom-seg-select').value;
      const dev = devices.find(d => d.id === devId);
      if (!dev) return;

      const labels = dev.segment_labels || DEFAULT_SEGMENT_LABELS;
      document.getElementById('custom-seg-label').value = labels[seg] || seg.toUpperCase();

      const pat = (dev.patterns && dev.patterns[seg]) || { mode: 'off' };
      let modeKey = pat.mode || 'off';
      if (pat.mode === 'flash' && pat.on_ms >= 500) modeKey = 'flash_slow';
      document.getElementById('custom-mode-select').value = modeKey;
    }

    function renderAllDevices() {
      updateTopBanners();

      const sel = document.getElementById('custom-device-select');
      const ruleSel = document.getElementById('rule-device-select');
      const prevVal = sel.value;
      const prevRuleVal = ruleSel.value;
      const optsHtml = '<option value="">SELECT TOWER...</option>' +
        devices.map(d => `<option value="${d.id}">${d.name}</option>`).join('');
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
      }

      const grid = document.getElementById('devices-grid');
      if (devices.length === 0) {
        grid.innerHTML = `
          <div class="col-span-full studio-panel flex flex-col items-center justify-center p-10 text-center">
            <div class="text-zinc-500 font-mono-tech text-sm mb-3">NO YELLOWTEC LITT DEVICES CONFIGURED</div>
            <button onclick="switchView('setup')" class="px-4 py-2 bg-emerald-600 hover:bg-emerald-500 text-black font-extrabold text-xs tracking-widest uppercase">
              + ADD AXIA NODE IN SETUP
            </button>
          </div>
        `;
      } else {
        grid.innerHTML = devices.map(dev => {
          const isOnline = dev.connected;
          const labels = dev.segment_labels || DEFAULT_SEGMENT_LABELS;
          const headerClass = isOnline
            ? 'bg-[#18181b] border-b border-[#262626] text-zinc-200'
            : 'bg-[#dc2626] border-b border-red-500 text-white';
          const cardBorder = isOnline ? 'border-[#262626]' : 'border-red-600';

          const segmentsHtml = SEGMENT_ORDER.map(seg => {
            const isOn = Boolean(dev.segment_states && dev.segment_states[seg]);
            const pinNum = dev.segment_pin_map ? dev.segment_pin_map[seg] : '?';
            const segLabel = labels[seg] || seg.toUpperCase();
            const stateClass = isOn ? `seg-${seg}-on` : `seg-${seg}-off`;
            return `
              <div id="seg-${dev.id}-${seg}"
                   class="litt-segment ${stateClass} w-28 h-8 border rounded-[2px] flex items-center justify-between px-2 gap-1">
                <span class="text-[9px] font-mono-tech font-extrabold uppercase truncate ${isOn ? 'text-black/85' : 'text-white/30'}">${segLabel}</span>
                <span class="text-[9px] font-mono-tech font-bold shrink-0 ${isOn ? 'text-black/70' : 'text-white/20'}">P${pinNum}</span>
              </div>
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

          return `
            <div id="card-${dev.id}" class="bg-[#0d0d0d] border ${cardBorder} flex flex-col justify-between relative">
              <div class="${headerClass} px-2.5 py-1 flex items-center justify-between text-[11px] font-mono-tech font-extrabold tracking-wider">
                <span class="truncate">${dev.name}</span>
                <span>GPIO ${dev.gpio_port}</span>
              </div>

              <div class="relative flex-1 flex flex-col items-center justify-center py-4 px-3 bg-gradient-to-b from-[#0a0a0a] to-[#111113]">
                <div class="w-28 h-2.5 bg-zinc-800 border border-zinc-700 rounded-t-sm mb-0.5"></div>
                <div class="flex flex-col gap-1">
                  ${segmentsHtml}
                </div>
                <div class="w-14 h-4 bg-zinc-800 border-x border-zinc-700 mt-0.5"></div>
                <div class="w-24 h-2 bg-zinc-700 rounded-b-sm"></div>

                ${!isOnline ? `
                  <div class="absolute inset-0 bg-black/55 flex items-center justify-center pointer-events-none">
                    <div class="px-3 py-1.5 bg-[#dc2626] border border-red-400 text-white font-mono-tech font-extrabold text-xs tracking-widest uppercase shadow-lg">
                      NODE OFFLINE
                    </div>
                  </div>
                ` : ''}
              </div>

              <!-- Read-Only Segment Status Readout -->
              <div class="border-t border-[#262626] p-2 bg-black">
                <div class="flex items-center justify-between text-[10px] font-mono-tech text-zinc-500 mb-2">
                  <span>${dev.host}:${dev.port}</span>
                  <span class="text-zinc-300 uppercase">STATE: ${dev.current_alert}</span>
                </div>
                <div class="grid grid-cols-3 gap-1">
                  ${statusBadgesHtml}
                </div>
              </div>
            </div>
          `;
        }).join('');
      }

      document.getElementById('setup-count-badge').textContent = `${devices.length} REGISTERED`;
      const setupList = document.getElementById('setup-device-list');
      if (devices.length === 0) {
        setupList.innerHTML = `<div class="text-xs font-mono-tech text-zinc-500 p-4 text-center">No devices registered yet. Add an Axia GPIO or Mixed Signal Node on the left.</div>`;
      } else {
        setupList.innerHTML = devices.map(dev => {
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
                  return `
                    <div class="flex items-center justify-between gap-2 bg-zinc-950 border ${r.active ? 'border-emerald-500/70' : 'border-zinc-800'} px-2.5 py-1.5 font-mono-tech text-[11px]">
                      <div class="truncate">
                        <span class="inline-block w-1.5 h-1.5 rounded-full mr-1.5 ${r.active ? 'bg-emerald-400 animate-ping' : 'bg-zinc-600'}"></span>
                        <strong class="text-zinc-200">${r.name}</strong>
                        <span class="text-zinc-400 ml-1.5">${desc}</span>
                        <span class="text-amber-400 ml-1.5">&rarr; ${r.target_segment.toUpperCase()} (${r.pattern_key.toUpperCase()})</span>
                      </div>
                      <button onclick="handleDeleteRule('${dev.id}', '${r.id}')" class="text-red-400 hover:text-red-300 text-[10px] font-bold uppercase shrink-0">DEL</button>
                    </div>
                  `;
                }).join('')}
              </div>`
            : '';

          return `
            <div class="bg-black border border-zinc-800 p-3">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <div class="flex items-center gap-2">
                    <span class="w-2 h-2 rounded-full ${dev.connected ? 'bg-emerald-500' : 'bg-red-500'}"></span>
                    <span class="font-mono-tech font-extrabold text-sm text-zinc-100">${dev.name}</span>
                    <span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-zinc-400">
                      ${dev.connected ? 'ONLINE' : 'OFFLINE'}
                    </span>
                  </div>
                  <div class="font-mono-tech text-xs text-zinc-400 mt-1">
                    IP: <span class="text-zinc-200">${dev.host}:${dev.port}</span> &bull;
                    GPIO PORT: <span class="text-zinc-200">${dev.gpio_port}</span> &bull;
                    POLARITY: <span class="text-zinc-200">${dev.active_low ? 'ACTIVE-LOW' : 'ACTIVE-HIGH'}</span>
                  </div>
                  <div class="font-mono-tech text-[11px] text-zinc-500 mt-0.5">
                    PINS: R=${dev.segment_pin_map.red}, Y=${dev.segment_pin_map.yellow}, G=${dev.segment_pin_map.green}, B=${dev.segment_pin_map.blue}, W=${dev.segment_pin_map.white}
                  </div>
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
        showToast('SELECT A TARGET TOWER FIRST');
        return;
      }
      const payload = {
        name: document.getElementById('rule-name').value,
        rule_type: document.getElementById('rule-type-select').value,
        target_segment: document.getElementById('rule-target-seg').value,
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
        if (spans[0]) spans[0].className = `text-[9px] font-mono-tech font-extrabold uppercase truncate ${isOn ? 'text-black/85' : 'text-white/30'}`;
        if (spans[1]) spans[1].className = `text-[9px] font-mono-tech font-bold shrink-0 ${isOn ? 'text-black/70' : 'text-white/20'}`;

        const badgeEl = document.getElementById(`status-badge-${deviceId}-${seg}`);
        if (badgeEl) {
          badgeEl.className = getStatusBadgeClass(seg, isOn);
        }
      });

      updateTopBanners();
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
      const seg = document.getElementById('custom-seg-select').value;
      const modeKey = document.getElementById('custom-mode-select').value;
      const customLabel = document.getElementById('custom-seg-label').value.trim().toUpperCase();

      if (!devId) {
        showToast('SELECT A TARGET TOWER FIRST');
        return;
      }
      const dev = devices.find(d => d.id === devId);
      if (!dev) return;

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
      const payload = {
        name: document.getElementById('dev-name').value,
        host: document.getElementById('dev-host').value,
        port: parseInt(document.getElementById('dev-port').value, 10),
        gpio_port: parseInt(document.getElementById('dev-gpio-port').value, 10),
        active_low: document.getElementById('dev-active-low').value === 'true',
        segment_pin_map: {
          red: parseInt(document.getElementById('pin-red').value, 10),
          yellow: parseInt(document.getElementById('pin-yellow').value, 10),
          green: parseInt(document.getElementById('pin-green').value, 10),
          blue: parseInt(document.getElementById('pin-blue').value, 10),
          white: parseInt(document.getElementById('pin-white').value, 10),
        }
      };

      const res = await fetch('/api/devices', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });

      if (res.ok) {
        document.getElementById('add-device-form').reset();
        document.getElementById('dev-port').value = 93;
        document.getElementById('dev-gpio-port').value = 1;
        document.getElementById('pin-red').value = 1;
        document.getElementById('pin-yellow').value = 2;
        document.getElementById('pin-green').value = 3;
        document.getElementById('pin-blue').value = 4;
        document.getElementById('pin-white').value = 5;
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