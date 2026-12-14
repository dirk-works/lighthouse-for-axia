<<<<<<< SEARCH
    def _format_lwrp_gpo_command(self) -> str:
        port_num = parse_logic_port_number(self.config.gpio_port)
        pairs = []
        for pin in range(1, 6):
            is_on = self.pin_states.get(pin, False)
            if self.config.active_low:
                state_char = "L" if is_on else "H"
            else:
                state_char = "H" if is_on else "L"
            pairs.append(f"{pin}={state_char}")
        return f"SET GPO {port_num} {' '.join(pairs)}\r\n"

    async def _send_gpo_state(self, force: bool = False):
        if not self.writer or not self.connected:
            return
        cmd = self._format_lwrp_gpo_command()
        if not force and cmd == self._last_sent_cmd:
            return
        try:
            self.writer.write(cmd.encode("ascii"))
            await self.writer.drain()
            self._last_sent_cmd = cmd
        except Exception as exc:
            logger.warning("[%s] LWRP write error: %s", self.config.name, exc)
            self.connected = False

    async def _connection_loop(self):
        while self._running:
            try:
                self.reader, self.writer = await asyncio.wait_for(
                    asyncio.open_connection(self.config.host, self.config.port),
                    timeout=4.0,
                )
                self.connected = True
                self._last_sent_cmd = None
                logger.info(
                    "[%s] Connected to LWRP %s:%s (Port %s)",
                    self.config.name,
                    self.config.host,
                    self.config.port,
                    self.config.gpio_port,
                )
                record_event("LWRP", f"[{self.config.name}] Connected to {self.config.host}:{self.config.port} (Port {self.config.gpio_port})")
                await self._send_gpo_state(force=True)
                await broadcast_state()
=======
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

    async def _send_gpo_state(self, force: bool = False):
        if not self.writer or not self.connected:
            return
        cmd = self._format_lwrp_gpo_command()
        if not force and cmd == self._last_sent_cmd:
            return
        try:
            self.writer.write(cmd.encode("ascii"))
            await self.writer.drain()
            self._last_sent_cmd = cmd
        except Exception as exc:
            logger.warning("[%s] LWRP write error: %s", self.config.name, exc)
            self.connected = False

    async def _connection_loop(self):
        while self._running:
            try:
                self.reader, self.writer = await asyncio.wait_for(
                    asyncio.open_connection(self.config.host, self.config.port),
                    timeout=4.0,
                )
                self.connected = True
                self._last_sent_cmd = None
                # Send LWRP LOGIN first to unlock write permissions on the TCP session
                self.writer.write(b"LOGIN\r\n")
                await self.writer.drain()
                logger.info(
                    "[%s] Connected to LWRP %s:%s (Port %s)",
                    self.config.name,
                    self.config.host,
                    self.config.port,
                    self.config.gpio_port,
                )
                record_event("LWRP", f"[{self.config.name}] Connected to {self.config.host}:{self.config.port} (Port {self.config.gpio_port})")
                await self._send_gpo_state(force=True)
                await broadcast_state()
>>>>>>> REPLACE
<<<<<<< SEARCH
                writer.write(b"ADD GPI\r\n")
                await writer.drain()
=======
                writer.write(b"LOGIN\r\nADD GPI\r\n")
                await writer.drain()
>>>>>>> REPLACE