import asyncio
import json
import logging
import queue
import threading
from dataclasses import asdict
from pathlib import Path
from typing import Any, Optional

import tkinter as tk
from tkinter import messagebox, ttk
from tkinter.scrolledtext import ScrolledText

from serial.tools import list_ports

from bridge import BridgeConfig, ConnectionConfig, SerialWebSocketBridge


class TkLogHandler(logging.Handler):
    def __init__(self, q: "queue.Queue[str]") -> None:
        super().__init__()
        self._q = q

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
        except Exception:
            msg = record.getMessage()
        try:
            self._q.put_nowait(msg)
        except Exception:
            pass


class BridgeRunner:
    def __init__(self, log_queue: "queue.Queue[str]") -> None:
        self._log_queue = log_queue
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._bridge: Optional[SerialWebSocketBridge] = None
        self._running = threading.Event()
        self._lock = threading.Lock()

    def is_running(self) -> bool:
        return self._running.is_set()

    def start(self, cfg: BridgeConfig) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                raise RuntimeError("Bridge is already running")

            self._thread = threading.Thread(target=self._thread_main, args=(cfg,), daemon=True)
            self._thread.start()

    def stop(self) -> None:
        with self._lock:
            loop = self._loop
            bridge = self._bridge
            if not loop or not bridge:
                return

            def _request_close() -> None:
                asyncio.create_task(bridge.close())

            try:
                loop.call_soon_threadsafe(_request_close)
            except Exception:
                pass

    def _thread_main(self, cfg: BridgeConfig) -> None:
        loop = asyncio.new_event_loop()
        self._loop = loop
        asyncio.set_event_loop(loop)

        bridge = SerialWebSocketBridge(cfg)
        self._bridge = bridge
        self._running.set()

        try:
            loop.run_until_complete(bridge.run())
        except Exception as e:
            logging.exception("Bridge stopped with error: %s", e)
        finally:
            try:
                loop.run_until_complete(bridge.close())
            except Exception:
                pass
            try:
                loop.stop()
                loop.close()
            except Exception:
                pass
            self._running.clear()
            self._bridge = None
            self._loop = None


class ConnectionFrame:
    def __init__(
        self,
        parent: ttk.Frame,
        parent_app: "App",
        conn_config: ConnectionConfig,
        index: int,
    ) -> None:
        self.parent_app = parent_app
        self.config = conn_config
        self.index = index
        self.runner = BridgeRunner(parent_app._log_queue)
        self._running = False

        self.frame = ttk.LabelFrame(parent, text=f"Connection {index + 1}: {conn_config.name}", padding=8)
        self.frame.pack(fill="x", pady=(0, 8))

        self._build_ui()

    def _build_ui(self) -> None:
        inner = ttk.Frame(self.frame)
        inner.pack(fill="x")

        left = ttk.Frame(inner)
        left.pack(side="left", fill="both", expand=True)

        right = ttk.Frame(inner)
        right.pack(side="right", padx=(10, 0))

        ttk.Label(left, text="Name:").grid(row=0, column=0, sticky="w")
        self.var_name = tk.StringVar(value=self.config.name)
        ttk.Entry(left, textvariable=self.var_name, width=15).grid(row=0, column=1, sticky="w", padx=(5, 15))

        ttk.Label(left, text="Port:").grid(row=0, column=2, sticky="w")
        self.var_port = tk.StringVar(value=self.config.serial_port)
        self.cmb_port = ttk.Combobox(left, textvariable=self.var_port, values=[], width=10)
        self.cmb_port.grid(row=0, column=3, sticky="w", padx=(5, 15))

        ttk.Label(left, text="Baudrate:").grid(row=0, column=4, sticky="w")
        self.var_baudrate = tk.StringVar(value=str(self.config.baudrate))
        ttk.Entry(left, textvariable=self.var_baudrate, width=8).grid(row=0, column=5, sticky="w", padx=(5, 15))

        ttk.Label(left, text="WS Port:").grid(row=0, column=6, sticky="w")
        self.var_ws_port = tk.StringVar(value=str(self.config.ws_port))
        ttk.Entry(left, textvariable=self.var_ws_port, width=6).grid(row=0, column=7, sticky="w", padx=(5, 0))

        self.btn_start = ttk.Button(right, text="Start", command=self._start, width=8)
        self.btn_start.pack(side="left", padx=(0, 5))
        self.btn_stop = ttk.Button(right, text="Stop", command=self._stop, width=8, state="disabled")
        self.btn_stop.pack(side="left", padx=(0, 5))
        self.btn_remove = ttk.Button(right, text="Remove", command=self._remove, width=8)
        self.btn_remove.pack(side="left")

        self._refresh_ports()

    def _refresh_ports(self) -> None:
        ports = []
        try:
            ports = [p.device for p in list_ports.comports()]
        except Exception:
            ports = []
        if not ports:
            ports = ["COM1", "COM2", "COM3", "COM4"]
        self.cmb_port["values"] = ports

    def _cfg_from_ui(self) -> ConnectionConfig:
        return ConnectionConfig(
            name=self.var_name.get().strip() or f"Connection {self.index + 1}",
            enabled=True,
            serial_port=self.var_port.get().strip(),
            baudrate=int(self.var_baudrate.get().strip()),
            bytesize=self.config.bytesize,
            parity=self.config.parity,
            stopbits=self.config.stopbits,
            serial_timeout_s=self.config.serial_timeout_s,
            encoding=self.config.encoding,
            ws_host=self.config.ws_host,
            ws_port=int(self.var_ws_port.get().strip()),
            ws_path=self.config.ws_path,
            allow_origins=self.config.allow_origins,
            send_json=self.config.send_json,
            include_raw_bytes_b64=self.config.include_raw_bytes_b64,
            allow_write_to_serial=self.config.allow_write_to_serial,
            log_level=self.config.log_level,
        )

    def _start(self) -> None:
        try:
            cfg = self._cfg_from_ui()
            self.config = cfg
            self.runner.start(cfg.to_bridge_config())
            self._running = True
            self.btn_start.configure(state="disabled")
            self.btn_stop.configure(state="normal")
            self.frame.configure(text=f"Connection {self.index + 1}: {cfg.name} (Running)")
            logging.info(f"Connection {cfg.name} starting...")
        except Exception as e:
            messagebox.showerror("Start failed", str(e))

    def _stop(self) -> None:
        try:
            self.runner.stop()
            self._running = False
            self.btn_start.configure(state="normal")
            self.btn_stop.configure(state="disabled")
            self.frame.configure(text=f"Connection {self.index + 1}: {self.config.name}")
            logging.info(f"Connection {self.config.name} stopping...")
        except Exception as e:
            messagebox.showerror("Stop failed", str(e))

    def _remove(self) -> None:
        if self._running:
            self._stop()
        self.frame.destroy()
        self.parent_app._remove_connection(self)

    def update_running_state(self) -> None:
        if self.runner.is_running() != self._running:
            self._running = self.runner.is_running()
            self.btn_start.configure(state=("disabled" if self._running else "normal"))
            self.btn_stop.configure(state=("normal" if self._running else "disabled"))


class App:
    CONFIG_PATH = Path(__file__).with_name("bridge_config.json")

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("Serial → WebSocket Bridge (GUI) - Multi Connection")
        self.root.geometry("1000x700")

        self._log_queue: "queue.Queue[str]" = queue.Queue(maxsize=2000)
        self._connections: list[ConnectionFrame] = []

        self._build_ui()
        self._setup_logging("INFO")
        self._load_config(best_effort=True)

        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self._poll_logs()

    def _setup_logging(self, level: str) -> None:
        root_logger = logging.getLogger()
        root_logger.setLevel(getattr(logging, level.upper(), logging.INFO))

        handler = TkLogHandler(self._log_queue)
        handler.setLevel(logging.DEBUG)
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))

        for h in list(root_logger.handlers):
            root_logger.removeHandler(h)
        root_logger.addHandler(handler)

    def _build_ui(self) -> None:
        self.frm = ttk.Frame(self.root, padding=10)
        self.frm.pack(fill="both", expand=True)

        toolbar = ttk.Frame(self.frm)
        toolbar.pack(fill="x", pady=(0, 10))

        ttk.Button(toolbar, text="Add Connection", command=self._add_connection).pack(side="left")
        ttk.Button(toolbar, text="Refresh All Ports", command=self._refresh_all_ports).pack(side="left", padx=(10, 0))

        ttk.Label(toolbar, text="Log Level:").pack(side="left", padx=(20, 5))
        self.var_log_level = tk.StringVar(value="INFO")
        cmb_log = ttk.Combobox(toolbar, textvariable=self.var_log_level, values=["DEBUG", "INFO", "WARNING", "ERROR"], width=10, state="readonly")
        cmb_log.pack(side="left")
        cmb_log.bind("<<ComboboxSelected>>", lambda _e: self._setup_logging(self.var_log_level.get()))

        ttk.Button(toolbar, text="Save Config", command=self._save_config).pack(side="right")
        ttk.Button(toolbar, text="Load Config", command=self._load_config).pack(side="right", padx=(10, 0))

        canvas_frame = ttk.Frame(self.frm)
        canvas_frame.pack(fill="both", expand=True)

        self.canvas = tk.Canvas(canvas_frame)
        scrollbar = ttk.Scrollbar(canvas_frame, orient="vertical", command=self.canvas.yview)
        self.canvas.configure(yscrollcommand=scrollbar.set)

        scrollbar.pack(side="right", fill="y")
        self.canvas.pack(side="left", fill="both", expand=True)

        self.connections_container = ttk.Frame(self.canvas)
        self.canvas.create_window((0, 0), window=self.connections_container, anchor="nw")

        self.connections_container.bind("<Configure>", lambda e: self.canvas.configure(scrollregion=self.canvas.bbox("all")))

        log_box = ttk.LabelFrame(self.frm, text="Logs", padding=10)
        log_box.pack(fill="both", expand=True, pady=(10, 0))

        log_box.columnconfigure(0, weight=1)
        log_box.rowconfigure(0, weight=1)

        self.txt_logs = ScrolledText(log_box, height=10, wrap="word")
        self.txt_logs.grid(row=0, column=0, sticky="nsew")
        self.txt_logs.configure(state="disabled")

    def _add_connection(self, config: Optional[ConnectionConfig] = None) -> None:
        if config is None:
            conn_count = len(self._connections)
            ws_port = 8765 + conn_count * 10
            config = ConnectionConfig(
                name=f"Connection {conn_count + 1}",
                serial_port="COM3",
                baudrate=9600,
                ws_port=ws_port,
            )

        conn_frame = ConnectionFrame(
            self.connections_container,
            self,
            config,
            len(self._connections),
        )
        self._connections.append(conn_frame)
        self.canvas.configure(scrollregion=self.canvas.bbox("all"))

    def _remove_connection(self, conn_frame: ConnectionFrame) -> None:
        if conn_frame in self._connections:
            self._connections.remove(conn_frame)
        for i, conn in enumerate(self._connections):
            conn.index = i
            conn.frame.configure(text=f"Connection {i + 1}: {conn.config.name}")

    def _refresh_all_ports(self) -> None:
        for conn in self._connections:
            conn._refresh_ports()

    def _append_log(self, line: str) -> None:
        self.txt_logs.configure(state="normal")
        self.txt_logs.insert("end", line + "\n")
        self.txt_logs.see("end")
        self.txt_logs.configure(state="disabled")

    def _poll_logs(self) -> None:
        try:
            while True:
                line = self._log_queue.get_nowait()
                self._append_log(line)
        except queue.Empty:
            pass

        for conn in self._connections:
            conn.update_running_state()

        self.root.after(100, self._poll_logs)

    def _get_configs_from_ui(self) -> list[ConnectionConfig]:
        return [conn._cfg_from_ui() for conn in self._connections]

    def _save_config(self) -> None:
        configs = self._get_configs_from_ui()
        data = {"connections": [asdict(cfg) for cfg in configs], "log_level": self.var_log_level.get()}
        try:
            self.CONFIG_PATH.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
            logging.info("Saved config: %s", str(self.CONFIG_PATH))
            messagebox.showinfo("Saved", f"Configuration saved to:\n{self.CONFIG_PATH}")
        except Exception as e:
            messagebox.showerror("Save failed", str(e))

    def _apply_config_to_ui(self, data: dict[str, Any]) -> None:
        for conn in self._connections:
            conn.frame.destroy()
        self._connections.clear()

        connections = data.get("connections", [])
        if not connections:
            connections = [{}]

        for conn_data in connections:
            cfg = ConnectionConfig(
                name=conn_data.get("name", "Connection"),
                enabled=conn_data.get("enabled", True),
                serial_port=conn_data.get("serial_port", "COM3"),
                baudrate=conn_data.get("baudrate", 9600),
                bytesize=conn_data.get("bytesize", 8),
                parity=conn_data.get("parity", "N"),
                stopbits=conn_data.get("stopbits", 1),
                serial_timeout_s=conn_data.get("serial_timeout_s", 0.2),
                encoding=conn_data.get("encoding", "utf-8"),
                ws_host=conn_data.get("ws_host", "0.0.0.0"),
                ws_port=conn_data.get("ws_port", 8765),
                ws_path=conn_data.get("ws_path", "/"),
                allow_origins=conn_data.get("allow_origins"),
                send_json=conn_data.get("send_json", True),
                include_raw_bytes_b64=conn_data.get("include_raw_bytes_b64", False),
                allow_write_to_serial=conn_data.get("allow_write_to_serial", False),
                log_level=conn_data.get("log_level", "INFO"),
            )
            self._add_connection(cfg)

        log_level = data.get("log_level", "INFO")
        self.var_log_level.set(log_level)
        self._setup_logging(log_level)

    def _load_config(self, best_effort: bool = False) -> None:
        try:
            if not self.CONFIG_PATH.exists():
                if not best_effort:
                    messagebox.showinfo("Config", f"No config file found at:\n{self.CONFIG_PATH}")
                self._add_connection()
                return

            raw = self.CONFIG_PATH.read_text(encoding="utf-8")
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValueError("Config JSON must be an object")

            self._apply_config_to_ui(data)
            logging.info("Loaded config: %s", str(self.CONFIG_PATH))
        except Exception as e:
            if best_effort:
                self._add_connection()
                return
            messagebox.showerror("Load failed", str(e))

    def _on_close(self) -> None:
        for conn in self._connections:
            if conn._running:
                conn._stop()
        self.root.after(200, self.root.destroy)


def main() -> None:
    root = tk.Tk()
    try:
        ttk.Style().theme_use("clam")
    except Exception:
        pass
    App(root)
    root.mainloop()


if __name__ == "__main__":
    main()
