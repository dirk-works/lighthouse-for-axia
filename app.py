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
import os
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


# ---------------------------------------------------------------------------
# Pydantic Models
# ---------------------------------------------------------------------------
class SegmentPattern(BaseModel):
    mode: str = Field(
        default="off",
        description="Pattern mode: 'off', 'solid', 'flash', or 'pulse_sequence'",
    )
    on_ms: int = Field(default=500, ge=50, description="Duration ON in ms (for 'flash')")
    off_ms: int = Field(default=500, ge=50, description="Duration OFF in ms (for 'flash')")
    sequence_ms: Optional[List[int]] = Field(
        default=None,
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


class DeviceCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=40)
    host: str = Field(..., min_length=1)
    port: int = Field(default=93, ge=1, le=65535)
    gpio_port: int = Field(default=1, ge=1, le=16)
    active_low: bool = Field(default=True)
    segment_pin_map: Optional[Dict[str, int]] = None


# ---------------------------------------------------------------------------
# Predefined Studio Alert Presets
# ---------------------------------------------------------------------------
ALERT_PRESETS: Dict[str, Dict[str, SegmentPattern]] = {
    "off": {seg: SegmentPattern(mode="off") for seg in DEFAULT_SEGMENT_MAP},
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
# Single Axia LWRP Device Driver & Async Pattern Engine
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
            "host": self.config.host,
            "port": self.config.port,
            "gpio_port": self.config.gpio_port,
            "active_low": self.config.active_low,
            "segment_pin_map": self.config.segment_pin_map,
            "connected": self.connected,
            "last_error": self.last_error,
            "current_alert": self.current_alert,
            "segment_states": dict(self.segment_states),
            "pin_states": dict(self.pin_states),
            "patterns": {k: v.model_dump() for k, v in self.current_patterns.items()},
        }

    async def start(self):
        await self.connect()
        await self.apply_patterns(ALERT_PRESETS["off"], alert_label="off")
        self._reconnect_task = asyncio.create_task(self._keepalive_loop())

    async def _keepalive_loop(self):
        """Periodically attempt reconnection if an Axia node drops offline."""
        while self._running:
            await asyncio.sleep(5.0)
            if not self.connected and self._running:
                await self.connect()
                if self.connected:
                    await self._flush_gpo_state()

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
                while True:
                    for idx, duration_ms in enumerate(seq):
                        is_on = (idx % 2 == 0)
                        await self._set_segment_state(segment, pin, is_on)
                        await asyncio.sleep(duration_ms / 1000.0)
            else:
                await self._set_segment_state(segment, pin, False)
        except asyncio.CancelledError:
            await self._set_segment_state(segment, pin, False)
            raise

    async def apply_patterns(self, patterns: Dict[str, SegmentPattern], alert_label: str = "custom"):
        await self.stop_all_tasks()

        full_patterns: Dict[str, SegmentPattern] = {
            seg: patterns.get(seg, SegmentPattern(mode="off"))
            for seg in self.config.segment_pin_map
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

    def _load_configs(self) -> List[DeviceConfig]:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        if CONFIG_FILE.exists():
            try:
                raw = json.loads(CONFIG_FILE.read_text())
                return [DeviceConfig(**item) for item in raw]
            except Exception as e:
                logger.error(f"Failed to read {CONFIG_FILE}: {e}")

        env_host = os.getenv("AXIA_HOST")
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

    async def add_device(self, req: DeviceCreateRequest) -> AxiaLittDriver:
        cfg = DeviceConfig(
            name=req.name.strip().upper(),
            host=req.host.strip(),
            port=req.port,
            gpio_port=req.gpio_port,
            active_low=req.active_low,
            segment_pin_map=req.segment_pin_map or dict(DEFAULT_SEGMENT_MAP),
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
      background-color: #161618;
      border-bottom: 1px solid var(--border-hairline);
      font-size: 11px;
      font-weight: 700;
      letter-spacing: 0.08em;
      text-transform: uppercase;
    }
    /* Yellowtec Litt 3D-style Illuminated Segment Styling */
    .litt-segment {
      transition: background-color 45ms linear, box-shadow 45ms linear, border-color 45ms linear;
      position: relative;
      overflow: hidden;
    }
    .litt-segment::after {
      content: '';
      position: absolute;
      inset: 0;
      background: linear-gradient(90deg, rgba(255,255,255,0.14) 0%, rgba(255,255,255,0.02) 45%, rgba(0,0,0,0.35) 100%);
      pointer-events: none;
    }
    /* Off states */
    .seg-red-off    { background-color: #260909; border-color: #3f1111; }
    .seg-yellow-off { background-color: #261b05; border-color: #3d2c0a; }
    .seg-green-off  { background-color: #072410; border-color: #0e3b1b; }
    .seg-blue-off   { background-color: #08182b; border-color: #102a4a; }
    .seg-white-off  { background-color: #1c1c1f; border-color: #2e2e33; }

    /* Active Illuminated States with Studio Bloom */
    .seg-red-on {
      background-color: #ff1e1e;
      border-color: #ff6b6b;
      box-shadow: 0 0 22px rgba(255, 30, 30, 0.85), inset 0 0 10px rgba(255, 220, 220, 0.7);
    }
    .seg-yellow-on {
      background-color: #ffbe0b;
      border-color: #ffe169;
      box-shadow: 0 0 22px rgba(255, 190, 11, 0.85), inset 0 0 10px rgba(255, 248, 200, 0.7);
    }
    .seg-green-on {
      background-color: #00e640;
      border-color: #7aff9e;
      box-shadow: 0 0 22px rgba(0, 230, 64, 0.85), inset 0 0 10px rgba(210, 255, 220, 0.7);
    }
    .seg-blue-on {
      background-color: #0096ff;
      border-color: #7ac8ff;
      box-shadow: 0 0 22px rgba(0, 150, 255, 0.85), inset 0 0 10px rgba(210, 240, 255, 0.7);
    }
    .seg-white-on {
      background-color: #ffffff;
      border-color: #ffffff;
      box-shadow: 0 0 24px rgba(255, 255, 255, 0.9), inset 0 0 12px rgba(255, 255, 255, 0.95);
    }

    /* Digital Clock Glow */
    .clock-red-glow {
      color: #ff1a1a;
      text-shadow: 0 0 18px rgba(255, 26, 26, 0.55);
    }
    .clock-green-glow {
      color: #00e640;
      text-shadow: 0 0 16px rgba(0, 230, 64, 0.45);
    }
  </style>
</head>
<body class="min-h-screen flex flex-col justify-between bg-black text-zinc-200">

  <!-- MAIN WORKSPACE GRID -->
  <div id="app-shell" class="flex-1 grid grid-cols-1 lg:grid-cols-12 gap-1.5 p-1.5">

    <!-- LEFT COLUMN: BROADCAST STUDIO CLOCK & MASTER TALLY -->
    <div class="lg:col-span-4 bg-black border border-[#262626] flex flex-col items-center justify-between p-4 relative">
      <div class="w-full flex items-center justify-between text-[11px] font-mono-tech text-zinc-500 tracking-widest">
        <span>MASTER STUDIO CLOCK</span>
        <span id="ws-badge" class="px-1.5 py-0.5 bg-zinc-900 border border-zinc-800 text-emerald-400">WS LINK</span>
      </div>

      <!-- Analog Dot Ring + Digital Red Readout -->
      <div class="relative w-64 h-64 sm:w-72 sm:h-72 my-4 flex items-center justify-center">
        <svg id="clock-ring" viewBox="0 0 260 260" class="w-full h-full absolute inset-0"></svg>
        <div class="z-10 text-center">
          <div id="clock-hm" class="font-mono-tech text-5xl sm:text-6xl font-extrabold tracking-tight clock-red-glow">12:00</div>
          <div id="clock-sec" class="font-mono-tech text-3xl sm:text-4xl font-extrabold mt-1 clock-red-glow">00</div>
          <div id="clock-date" class="font-mono-tech text-xs sm:text-sm font-bold tracking-widest text-zinc-400 mt-3 uppercase">THU 10 DEC 2026</div>
        </div>
      </div>

      <!-- Master Global Broadcast Alert Triggers -->
      <div class="w-full border-t border-[#262626] pt-3">
        <div class="text-[10px] font-bold tracking-widest text-zinc-500 uppercase mb-2">MASTER ALL-TOWER OVERRIDE</div>
        <div class="grid grid-cols-3 gap-1.5">
          <button onclick="broadcastPreset('on_air')" class="py-2 px-2 bg-[#1a0808] hover:bg-red-950 border border-red-900/70 text-red-400 font-bold text-xs tracking-wider uppercase transition">
            ALL ON AIR
          </button>
          <button onclick="broadcastPreset('eas_emergency')" class="py-2 px-2 bg-[#1f1605] hover:bg-amber-950 border border-amber-800/70 text-amber-400 font-bold text-xs tracking-wider uppercase transition">
            ALL ALERT
          </button>
          <button onclick="broadcastPreset('off')" class="py-2 px-2 bg-zinc-900 hover:bg-zinc-800 border border-zinc-700 text-zinc-300 font-bold text-xs tracking-wider uppercase transition">
            ALL CLEAR
          </button>
        </div>
      </div>
    </div>

    <!-- RIGHT 8 COLUMNS: TOP TALLY BANNERS + MAIN DEVICE PREVIEW / SETUP VIEW -->
    <div class="lg:col-span-8 flex flex-col gap-1.5">

      <!-- TOP ROW: ON AIR / ALERT ACTIVE / TO TOP OF HOUR COUNTDOWN -->
      <div class="grid grid-cols-1 sm:grid-cols-12 gap-1.5">
        <div id="banner-on-air" class="sm:col-span-5 studio-panel flex items-center justify-center py-5 px-4 transition-colors">
          <span id="banner-on-air-text" class="text-3xl sm:text-4xl font-extrabold tracking-widest text-[#27272a]">ON AIR</span>
        </div>

        <div id="banner-alert" class="sm:col-span-4 studio-panel flex flex-col items-center justify-center py-5 px-4 relative transition-colors">
          <span id="banner-alert-text" class="text-2xl sm:text-3xl font-extrabold tracking-widest text-[#27272a]">STANDBY</span>
          <span id="banner-device-count" class="absolute bottom-1.5 right-2 px-1.5 py-0.5 text-[10px] font-mono-tech font-bold bg-amber-500/20 border border-amber-500/50 text-amber-400">
            0 TOWERS
          </span>
        </div>

        <div class="sm:col-span-3 studio-panel flex flex-col justify-between p-2.5">
          <div class="text-[10px] font-bold tracking-widest text-zinc-400 uppercase">TO TOP OF HOUR</div>
          <div id="toh-countdown" class="font-mono-tech text-3xl sm:text-4xl font-extrabold text-right clock-green-glow tracking-tight my-1">-59:59</div>
          <div id="toh-target" class="font-mono-tech text-[11px] font-bold text-right text-zinc-400">TO 13:00:00</div>
        </div>
      </div>

      <!-- VIEW SWITCHER BAR -->
      <div class="studio-panel px-3 py-1.5 flex flex-wrap items-center justify-between gap-2">
        <div class="flex items-center gap-2">
          <span class="w-2 h-2 rounded-full bg-emerald-500 animate-pulse"></span>
          <span id="view-title" class="text-xs font-extrabold tracking-widest uppercase text-zinc-300">LIVE SIGNAL TOWERS // REAL-TIME TELEMETRY</span>
        </div>
        <div class="flex items-center gap-1.5">
          <button id="btn-nav-main" onclick="switchView('main')" class="px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-200 text-black border border-white transition">
            SIGNAL MONITOR
          </button>
          <button id="btn-nav-setup" onclick="switchView('setup')" class="px-3 py-1 text-xs font-bold tracking-wider uppercase bg-zinc-900 text-zinc-300 hover:bg-zinc-800 border border-zinc-700 transition">
            DEVICE SETUP
          </button>
        </div>
      </div>

      <!-- VIEW 1: MAIN REAL-TIME YELLOWTEC LITT DEVICE MONITOR -->
      <div id="view-main" class="flex-1 flex flex-col gap-1.5">
        <div id="devices-grid" class="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-1.5 flex-1"></div>

        <!-- Bottom Status Strip -->
        <div class="grid grid-cols-1 sm:grid-cols-12 gap-1.5">
          <div class="sm:col-span-8 studio-panel flex flex-col justify-between">
            <div class="studio-header-bar px-2.5 py-1 text-zinc-400 flex justify-between">
              <span>CUSTOM SEGMENT PATTERN GENERATOR</span>
              <span class="text-zinc-500">LWRP TCP/93</span>
            </div>
            <div class="p-2.5 flex flex-wrap items-center gap-2 text-xs">
              <select id="custom-device-select" class="bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2 py-1.5 text-xs focus:outline-none focus:border-zinc-400">
                <option value="">SELECT TOWER...</option>
              </select>
              <select id="custom-seg-select" class="bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2 py-1.5 text-xs uppercase">
                <option value="red">RED SEG</option>
                <option value="yellow">YELLOW SEG</option>
                <option value="green">GREEN SEG</option>
                <option value="blue">BLUE SEG</option>
                <option value="white">WHITE SEG</option>
              </select>
              <select id="custom-mode-select" class="bg-black border border-zinc-700 text-zinc-200 font-mono-tech px-2 py-1.5 text-xs uppercase">
                <option value="solid">SOLID ON</option>
                <option value="flash">FLASH (250MS)</option>
                <option value="pulse_sequence">DOUBLE STROBE</option>
                <option value="off">OFF</option>
              </select>
              <button onclick="applySingleSegmentOverride()" class="px-3 py-1.5 bg-zinc-800 hover:bg-zinc-700 border border-zinc-600 text-white font-bold uppercase tracking-wider text-xs transition">
                SEND PATTERN
              </button>
            </div>
          </div>

          <div class="sm:col-span-4 studio-panel flex flex-col justify-between">
            <div class="studio-header-bar px-2.5 py-1 flex justify-between items-center">
              <span class="text-zinc-400">ENGINE</span>
              <span class="text-emerald-400 font-mono-tech">SYNC</span>
            </div>
            <div class="p-2.5 font-mono-tech text-xs space-y-1">
              <div class="flex justify-between">
                <span class="text-zinc-500">PROTOCOL</span>
                <span class="text-zinc-200">AXIA LWRP</span>
              </div>
              <div class="flex justify-between">
                <span class="text-zinc-500">ACTIVE NODES</span>
                <span id="stat-online-count" class="text-emerald-400">0 / 0</span>
              </div>
              <div class="flex justify-between">
                <span class="text-zinc-500">TELEMETRY</span>
                <span class="text-zinc-200">&lt; 5 ms</span>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- VIEW 2: DEDICATED DEVICE SETUP SCREEN -->
      <div id="view-setup" class="hidden flex-1 grid grid-cols-1 xl:grid-cols-12 gap-1.5">
        <div class="xl:col-span-5 studio-panel flex flex-col">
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
                <input type="text" id="dev-host" required placeholder="192.168.1.100"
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

        <div class="xl:col-span-7 studio-panel flex flex-col">
          <div class="studio-header-bar px-3 py-2 text-zinc-300 flex justify-between items-center">
            <span>CONFIGURED LITT DEVICES</span>
            <span id="setup-count-badge" class="font-mono-tech text-zinc-400">0 REGISTERED</span>
          </div>
          <div id="setup-device-list" class="p-3 space-y-2 overflow-y-auto"></div>
        </div>
      </div>

    </div>
  </div>

  <!-- BOTTOM STUDIO STATUS BAR -->
  <footer class="bg-black border-t border-[#262626] px-3 py-1 flex flex-wrap items-center justify-between text-[11px] font-mono-tech text-zinc-400">
    <div class="flex items-center gap-3">
      <span class="font-extrabold text-zinc-100 tracking-widest">LIGHTHOUSE</span>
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
    const PRESET_BUTTONS = [
      { id: 'on_air', label: 'ON AIR', style: 'border-red-900 text-red-400 hover:bg-red-950/60' },
      { id: 'mic_hot_standby', label: 'HOT MIC', style: 'border-amber-900 text-amber-400 hover:bg-amber-950/60' },
      { id: 'phone_ringing', label: 'PHONE', style: 'border-emerald-900 text-emerald-400 hover:bg-emerald-950/60' },
      { id: 'doorbell', label: 'DOOR', style: 'border-zinc-700 text-zinc-200 hover:bg-zinc-800' },
      { id: 'eas_emergency', label: 'EAS / ALERT', style: 'border-red-700 text-red-300 hover:bg-red-900/50' },
      { id: 'off', label: 'OFF', style: 'border-zinc-800 text-zinc-400 hover:bg-zinc-900' },
    ];

    function showToast(msg) {
      const el = document.getElementById('footer-toast');
      el.textContent = msg;
      el.classList.remove('hidden');
      clearTimeout(el._timer);
      el._timer = setTimeout(() => el.classList.add('hidden'), 3200);
    }

    function buildClockRing() {
      const svg = document.getElementById('clock-ring');
      let dots = '';
      for (let i = 0; i < 60; i++) {
        const angle = (i * 6 - 90) * (Math.PI / 180);
        const r = 116;
        const cx = 130 + r * Math.cos(angle);
        const cy = 130 + r * Math.sin(angle);
        const isHour = i % 5 === 0;
        const radius = isHour ? 3.5 : 1.6;
        dots += `<circle id="sec-dot-${i}" cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${radius}" fill="${isHour ? '#7f1d1d' : '#27272a'}" />`;
      }
      svg.innerHTML = dots;
    }

    function updateStudioClock() {
      const now = new Date();
      const hh = String(now.getHours()).padStart(2, '0');
      const mm = String(now.getMinutes()).padStart(2, '0');
      const ss = String(now.getSeconds()).padStart(2, '0');

      document.getElementById('clock-hm').textContent = `${hh}:${mm}`;
      document.getElementById('clock-sec').textContent = ss;

      const days = ['SUN', 'MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT'];
      const months = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];
      document.getElementById('clock-date').textContent =
        `${days[now.getDay()]} ${String(now.getDate()).padStart(2, '0')} ${months[now.getMonth()]} ${now.getFullYear()}`;

      const curSec = now.getSeconds();
      for (let i = 0; i < 60; i++) {
        const dot = document.getElementById(`sec-dot-${i}`);
        if (!dot) continue;
        const isHour = i % 5 === 0;
        if (i <= curSec) {
          dot.setAttribute('fill', '#ff1a1a');
        } else {
          dot.setAttribute('fill', isHour ? '#7f1d1d' : '#27272a');
        }
      }

      const remSec = 3599 - (now.getMinutes() * 60 + now.getSeconds());
      const cMin = String(Math.floor(remSec / 60)).padStart(2, '0');
      const cSec = String(remSec % 60).padStart(2, '0');
      const nextHour = String((now.getHours() + 1) % 24).padStart(2, '0');
      document.getElementById('toh-countdown').textContent = `-${cMin}:${cSec}`;
      document.getElementById('toh-target').textContent = `TO ${nextHour}:00:00`;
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
      const anyRedOn = devices.some(d => d.segment_states && d.segment_states.red);
      const activeAlerts = devices.filter(d => d.current_alert && d.current_alert !== 'off');
      const onlineCount = devices.filter(d => d.connected).length;

      const onAirBanner = document.getElementById('banner-on-air');
      const onAirText = document.getElementById('banner-on-air-text');
      if (anyRedOn) {
        onAirBanner.style.backgroundColor = '#2b0606';
        onAirBanner.style.borderColor = '#dc2626';
        onAirText.className = 'text-3xl sm:text-4xl font-extrabold tracking-widest text-red-500 drop-shadow-[0_0_12px_rgba(239,68,68,0.8)]';
      } else {
        onAirBanner.style.backgroundColor = '#0d0d0d';
        onAirBanner.style.borderColor = '#262626';
        onAirText.className = 'text-3xl sm:text-4xl font-extrabold tracking-widest text-[#27272a]';
      }

      const alertBanner = document.getElementById('banner-alert');
      const alertText = document.getElementById('banner-alert-text');
      if (activeAlerts.length > 0) {
        alertBanner.style.backgroundColor = '#1c1504';
        alertBanner.style.borderColor = '#d97706';
        alertText.textContent = activeAlerts[0].current_alert.replace('_', ' ').toUpperCase();
        alertText.className = 'text-2xl sm:text-3xl font-extrabold tracking-widest text-amber-400';
      } else {
        alertBanner.style.backgroundColor = '#0d0d0d';
        alertBanner.style.borderColor = '#262626';
        alertText.textContent = 'STANDBY';
        alertText.className = 'text-2xl sm:text-3xl font-extrabold tracking-widest text-[#27272a]';
      }

      document.getElementById('banner-device-count').textContent = `${devices.length} TOWER${devices.length === 1 ? '' : 'S'}`;
      document.getElementById('stat-online-count').textContent = `${onlineCount} / ${devices.length}`;
    }

    function renderAllDevices() {
      updateTopBanners();

      const sel = document.getElementById('custom-device-select');
      const prevVal = sel.value;
      sel.innerHTML = '<option value="">SELECT TOWER...</option>' +
        devices.map(d => `<option value="${d.id}">${d.name}</option>`).join('');
      if (devices.some(d => d.id === prevVal)) sel.value = prevVal;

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
          const headerClass = isOnline
            ? 'bg-[#18181b] border-b border-[#262626] text-zinc-200'
            : 'bg-[#dc2626] border-b border-red-500 text-white';
          const cardBorder = isOnline ? 'border-[#262626]' : 'border-red-600';

          const segmentsHtml = SEGMENT_ORDER.map(seg => {
            const isOn = Boolean(dev.segment_states && dev.segment_states[seg]);
            const pinNum = dev.segment_pin_map ? dev.segment_pin_map[seg] : '?';
            const stateClass = isOn ? `seg-${seg}-on` : `seg-${seg}-off`;
            return `
              <div id="seg-${dev.id}-${seg}"
                   class="litt-segment ${stateClass} w-24 h-8 border rounded-[2px] flex items-center justify-between px-2">
                <span class="text-[9px] font-mono-tech font-extrabold uppercase ${isOn ? 'text-black/80' : 'text-white/25'}">${seg}</span>
                <span class="text-[9px] font-mono-tech font-bold ${isOn ? 'text-black/70' : 'text-white/20'}">P${pinNum}</span>
              </div>
            `;
          }).join('');

          const presetBtnsHtml = PRESET_BUTTONS.map(p => {
            const active = dev.current_alert === p.id;
            return `
              <button onclick="triggerDevicePreset('${dev.id}', '${p.id}')"
                class="py-1.5 px-1.5 text-[10px] font-mono-tech font-bold uppercase border transition ${
                  active ? 'bg-zinc-200 text-black border-white' : `bg-black/80 ${p.style}`
                }">
                ${p.label}
              </button>
            `;
          }).join('');

          return `
            <div id="card-${dev.id}" class="bg-[#0d0d0d] border ${cardBorder} flex flex-col justify-between relative">
              <div class="${headerClass} px-2.5 py-1 flex items-center justify-between text-[11px] font-mono-tech font-extrabold tracking-wider">
                <span class="truncate">${dev.name}</span>
                <span>GPIO ${dev.gpio_port}</span>
              </div>

              <div class="relative flex-1 flex flex-col items-center justify-center py-4 px-3 bg-gradient-to-b from-[#0a0a0a] to-[#111113]">
                <div class="w-24 h-2.5 bg-zinc-800 border border-zinc-700 rounded-t-sm mb-0.5"></div>
                <div class="flex flex-col gap-1">
                  ${segmentsHtml}
                </div>
                <div class="w-12 h-4 bg-zinc-800 border-x border-zinc-700 mt-0.5"></div>
                <div class="w-20 h-2 bg-zinc-700 rounded-b-sm"></div>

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
                  <span class="text-zinc-300 uppercase">MODE: ${dev.current_alert}</span>
                </div>
                <div class="grid grid-cols-3 gap-1">
                  ${presetBtnsHtml}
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
        setupList.innerHTML = devices.map(dev => `
          <div class="bg-black border border-zinc-800 p-3 flex flex-wrap items-center justify-between gap-2">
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
        `).join('');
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
        if (spans[0]) spans[0].className = `text-[9px] font-mono-tech font-extrabold uppercase ${isOn ? 'text-black/80' : 'text-white/25'}`;
        if (spans[1]) spans[1].className = `text-[9px] font-mono-tech font-bold ${isOn ? 'text-black/70' : 'text-white/20'}`;
      });

      updateTopBanners();
    }

    function connectWebSocket() {
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      socket = new WebSocket(`${proto}//${location.host}/ws`);

      socket.onopen = () => {
        const badge = document.getElementById('ws-badge');
        badge.textContent = 'WS LINK';
        badge.className = 'px-1.5 py-0.5 bg-zinc-900 border border-zinc-800 text-emerald-400';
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
        badge.className = 'px-1.5 py-0.5 bg-red-950 border border-red-800 text-red-400';
        setTimeout(connectWebSocket, 2000);
      };
    }

    async function triggerDevicePreset(deviceId, alertName) {
      await fetch(`/api/devices/${deviceId}/alert/${alertName}`, { method: 'POST' });
    }

    async function broadcastPreset(alertName) {
      await fetch(`/api/broadcast/${alertName}`, { method: 'POST' });
      showToast(`BROADCASTED: ${alertName.toUpperCase()}`);
    }

    async function applySingleSegmentOverride() {
      const devId = document.getElementById('custom-device-select').value;
      const seg = document.getElementById('custom-seg-select').value;
      const mode = document.getElementById('custom-mode-select').value;
      if (!devId) {
        showToast('SELECT A TARGET TOWER FIRST');
        return;
      }
      const pattern = { mode };
      if (mode === 'flash') { pattern.on_ms = 250; pattern.off_ms = 250; }
      if (mode === 'pulse_sequence') { pattern.sequence_ms = [120, 100, 120, 650]; }

      await fetch(`/api/devices/${devId}/alert`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          alert_name: `${seg}_${mode}`,
          segments: { [seg]: pattern }
        })
      });
      showToast(`APPLIED ${seg.toUpperCase()} -> ${mode.toUpperCase()}`);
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

    buildClockRing();
    updateStudioClock();
    setInterval(updateStudioClock, 250);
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