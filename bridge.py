import argparse
import asyncio
import json
import logging
import signal
import sys
import time
from dataclasses import dataclass
from typing import Optional, Set

import serial  # pyserial
from websockets.legacy.server import WebSocketServerProtocol, serve


@dataclass
class BridgeConfig:
    serial_port: str
    baudrate: int
    bytesize: int = 8
    parity: str = "N"
    stopbits: float = 1
    serial_timeout_s: float = 0.2
    encoding: str = "utf-8"
    ws_host: str = "0.0.0.0"
    ws_port: int = 8765
    ws_path: str = "/"
    allow_origins: Optional[str] = None  # comma-separated
    send_json: bool = True
    include_raw_bytes_b64: bool = False
    allow_write_to_serial: bool = False
    log_level: str = "INFO"


@dataclass
class ConnectionConfig:
    name: str = "Connection"
    enabled: bool = True
    serial_port: str = "COM3"
    baudrate: int = 9600
    bytesize: int = 8
    parity: str = "N"
    stopbits: float = 1
    serial_timeout_s: float = 0.2
    encoding: str = "utf-8"
    ws_host: str = "0.0.0.0"
    ws_port: int = 8765
    ws_path: str = "/"
    allow_origins: Optional[str] = None
    send_json: bool = True
    include_raw_bytes_b64: bool = False
    allow_write_to_serial: bool = False
    log_level: str = "INFO"

    def to_bridge_config(self) -> BridgeConfig:
        return BridgeConfig(
            serial_port=self.serial_port,
            baudrate=self.baudrate,
            bytesize=self.bytesize,
            parity=self.parity,
            stopbits=self.stopbits,
            serial_timeout_s=self.serial_timeout_s,
            encoding=self.encoding,
            ws_host=self.ws_host,
            ws_port=self.ws_port,
            ws_path=self.ws_path,
            allow_origins=self.allow_origins,
            send_json=self.send_json,
            include_raw_bytes_b64=self.include_raw_bytes_b64,
            allow_write_to_serial=self.allow_write_to_serial,
            log_level=self.log_level,
        )


class SerialWebSocketBridge:
    def __init__(self, cfg: BridgeConfig):
        self.cfg = cfg
        self._clients: Set[WebSocketServerProtocol] = set()
        self._stop = asyncio.Event()
        self._serial: Optional[serial.Serial] = None

    def open_serial(self) -> None:
        # Note: parity/stopbits mapping uses pyserial constants
        parity_map = {
            "N": serial.PARITY_NONE,
            "E": serial.PARITY_EVEN,
            "O": serial.PARITY_ODD,
            "M": serial.PARITY_MARK,
            "S": serial.PARITY_SPACE,
        }

        stopbits_map = {
            1: serial.STOPBITS_ONE,
            1.5: serial.STOPBITS_ONE_POINT_FIVE,
            2: serial.STOPBITS_TWO,
        }

        if self.cfg.parity.upper() not in parity_map:
            raise ValueError(f"Unsupported parity: {self.cfg.parity} (use N/E/O/M/S)")
        if self.cfg.stopbits not in stopbits_map:
            raise ValueError(f"Unsupported stopbits: {self.cfg.stopbits} (use 1, 1.5, 2)")

        self._serial = serial.Serial(
            port=self.cfg.serial_port,
            baudrate=self.cfg.baudrate,
            bytesize=self.cfg.bytesize,
            parity=parity_map[self.cfg.parity.upper()],
            stopbits=stopbits_map[self.cfg.stopbits],
            timeout=self.cfg.serial_timeout_s,
        )
        logging.info("Serial opened: port=%s baudrate=%s", self.cfg.serial_port, self.cfg.baudrate)

    async def close(self) -> None:
        self._stop.set()
        # Best-effort: close clients
        clients = list(self._clients)
        self._clients.clear()
        for ws in clients:
            try:
                await ws.close()
            except Exception:
                pass
        if self._serial is not None:
            try:
                self._serial.close()
            except Exception:
                pass
            self._serial = None

    async def _broadcast(self, payload: str) -> None:
        if not self._clients:
            return
        dead: list[WebSocketServerProtocol] = []
        for ws in self._clients:
            try:
                await ws.send(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._clients.discard(ws)

    def _format_message(self, line_bytes: bytes) -> str:
        # Keep original bytes; decode best-effort for human-friendly data.
        line_str = line_bytes.decode(self.cfg.encoding, errors="replace").rstrip("\r\n")
        if not self.cfg.send_json:
            return line_str

        msg = {
            "type": "serial_line",
            "ts": time.time(),
            "data": line_str,
        }
        if self.cfg.include_raw_bytes_b64:
            import base64

            msg["raw_b64"] = base64.b64encode(line_bytes).decode("ascii")
        return json.dumps(msg, ensure_ascii=False)

    async def serial_reader_loop(self) -> None:
        if self._serial is None:
            raise RuntimeError("Serial is not opened")

        logging.info("Serial reader loop started")
        ser = self._serial

        while not self._stop.is_set():
            # readline() is blocking, so run it in a thread.
            try:
                line_bytes = await asyncio.to_thread(ser.readline)
            except Exception as e:
                logging.exception("Serial read failed: %s", e)
                await asyncio.sleep(0.5)
                continue

            if not line_bytes:
                continue  # timeout, no data

            payload = self._format_message(line_bytes)
            await self._broadcast(payload)

        logging.info("Serial reader loop stopped")

    async def _handle_client_message(self, ws: WebSocketServerProtocol, message: str) -> None:
        if not self.cfg.allow_write_to_serial:
            return
        if self._serial is None:
            return

        # Accept either raw string or JSON {type:"write", data:"..."}
        data_to_write: Optional[bytes] = None
        try:
            obj = json.loads(message)
            if isinstance(obj, dict) and obj.get("type") == "write":
                data = obj.get("data", "")
                if isinstance(data, str):
                    data_to_write = data.encode(self.cfg.encoding, errors="replace")
        except Exception:
            if isinstance(message, str):
                data_to_write = message.encode(self.cfg.encoding, errors="replace")

        if not data_to_write:
            return

        try:
            await asyncio.to_thread(self._serial.write, data_to_write)
        except Exception as e:
            logging.exception("Serial write failed: %s", e)
            try:
                await ws.send(json.dumps({"type": "error", "message": "serial_write_failed"}))
            except Exception:
                pass

    def _origin_allowed(self, origin: Optional[str]) -> bool:
        if not self.cfg.allow_origins:
            return True
        allowed = {o.strip() for o in self.cfg.allow_origins.split(",") if o.strip()}
        return origin in allowed

    async def ws_handler(self, ws: WebSocketServerProtocol) -> None:
        origin = ws.request_headers.get("Origin")
        if not self._origin_allowed(origin):
            logging.warning("Rejected websocket (origin not allowed): %s", origin)
            await ws.close(code=1008, reason="Origin not allowed")
            return

        self._clients.add(ws)
        logging.info("Client connected (%s). clients=%d", ws.remote_address, len(self._clients))
        try:
            async for message in ws:
                if isinstance(message, str):
                    await self._handle_client_message(ws, message)
        except Exception:
            pass
        finally:
            self._clients.discard(ws)
            logging.info("Client disconnected (%s). clients=%d", ws.remote_address, len(self._clients))

    async def run(self) -> None:
        self.open_serial()

        async def handler(ws: WebSocketServerProtocol, path: str):
            if path != self.cfg.ws_path:
                await ws.close(code=1008, reason="Invalid path")
                return
            await self.ws_handler(ws)

        logging.info("WebSocket server starting: ws://%s:%d%s", self.cfg.ws_host, self.cfg.ws_port, self.cfg.ws_path)
        async with serve(
            handler,
            host=self.cfg.ws_host,
            port=self.cfg.ws_port,
            ping_interval=20,
            ping_timeout=20,
            max_size=2**20,
        ):
            await self.serial_reader_loop()


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Serial -> WebSocket broadcast bridge")
    p.add_argument("--serial-port", required=True, help="Serial port (e.g. COM3 or /dev/ttyUSB0)")
    p.add_argument("--baudrate", type=int, default=9600)
    p.add_argument("--bytesize", type=int, default=8)
    p.add_argument("--parity", default="N", help="N/E/O/M/S")
    p.add_argument("--stopbits", type=float, default=1, help="1, 1.5, or 2")
    p.add_argument("--serial-timeout", type=float, default=0.2, help="Serial read timeout in seconds")
    p.add_argument("--encoding", default="utf-8")
    p.add_argument("--ws-host", default="0.0.0.0")
    p.add_argument("--ws-port", type=int, default=8765)
    p.add_argument("--ws-path", default="/")
    p.add_argument("--allow-origins", default=None, help="Comma-separated allowed Origin values (optional)")
    p.add_argument("--raw", action="store_true", help="Send raw text (not JSON)")
    p.add_argument("--include-raw-bytes-b64", action="store_true", help="Include raw bytes as base64 in JSON messages")
    p.add_argument("--allow-write-to-serial", action="store_true", help="Allow clients to write to serial")
    p.add_argument("--log-level", default="INFO", help="DEBUG/INFO/WARNING/ERROR")
    return p


async def _amain(argv: list[str]) -> int:
    args = _build_arg_parser().parse_args(argv)
    cfg = BridgeConfig(
        serial_port=args.serial_port,
        baudrate=args.baudrate,
        bytesize=args.bytesize,
        parity=args.parity,
        stopbits=args.stopbits,
        serial_timeout_s=args.serial_timeout,
        encoding=args.encoding,
        ws_host=args.ws_host,
        ws_port=args.ws_port,
        ws_path=args.ws_path,
        allow_origins=args.allow_origins,
        send_json=(not args.raw),
        include_raw_bytes_b64=args.include_raw_bytes_b64,
        allow_write_to_serial=args.allow_write_to_serial,
        log_level=args.log_level,
    )

    logging.basicConfig(
        level=getattr(logging, cfg.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    bridge = SerialWebSocketBridge(cfg)
    loop = asyncio.get_running_loop()

    stop_signals = []
    if sys.platform.startswith("win"):
        # On Windows, SIGTERM may not exist; SIGINT works for Ctrl+C.
        stop_signals = [signal.SIGINT]
    else:
        stop_signals = [signal.SIGINT, signal.SIGTERM]

    for sig in stop_signals:
        try:
            loop.add_signal_handler(sig, lambda: asyncio.create_task(bridge.close()))
        except NotImplementedError:
            # Some event loops / platforms do not support signal handlers.
            pass

    try:
        await bridge.run()
    finally:
        await bridge.close()
    return 0


def main() -> None:
    raise SystemExit(asyncio.run(_amain(sys.argv[1:])))


if __name__ == "__main__":
    main()

