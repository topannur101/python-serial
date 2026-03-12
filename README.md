# Serial → WebSocket Bridge (for Laravel / browser clients)

This project reads data from a **Serial port** and **broadcasts** each line to all connected **WebSocket** clients.

## Install

```powershell
cd "D:\yourpath\python-serial"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Run

Example (Windows COM port):

```powershell
python .\bridge.py --serial-port COM3 --baudrate 9600 --ws-host 0.0.0.0 --ws-port 8765
```

## Run (GUI)

Tkinter GUI for configuring + starting/stopping the bridge:

```powershell
python .\gui.py
```

The GUI saves/loads settings from `bridge_config.json` in the same folder.

Test client (in another terminal):

```powershell
python .\ws_client_test.py --url ws://127.0.0.1:8765/
```

Browser one-page client:

- Open `example_client.html` (or serve the folder with `python -m http.server 8080`)
- Connect to `ws://127.0.0.1:8765/`

By default the server sends **JSON** like:

```json
{"type":"serial_line","ts":1700000000.123,"data":"your line here"}
```

Send raw text instead:

```powershell
python .\bridge.py --serial-port COM3 --baudrate 9600 --raw
```

## Connect from Laravel (frontend)

In a Blade view (or any JS file), you can connect with native WebSocket:

```html
<script>
  const ws = new WebSocket("ws://127.0.0.1:8765/");

  ws.onmessage = (ev) => {
    // default mode = JSON
    const msg = JSON.parse(ev.data);
    console.log("serial:", msg.data);

    // optional: forward to Laravel via HTTP
    // fetch("/serial-ingest", {
    //   method: "POST",
    //   headers: { "Content-Type": "application/json", "X-CSRF-TOKEN": "..." },
    //   body: JSON.stringify(msg),
    // });
  };

  ws.onopen = () => console.log("ws connected");
  ws.onclose = () => console.log("ws disconnected");
</script>
```

## Optional: allow writing to serial from WebSocket client

Run with:

```powershell
python .\bridge.py --serial-port COM3 --baudrate 9600 --allow-write-to-serial
```

Client message format:

```json
{"type":"write","data":"LED_ON\n"}
```

## Build Windows EXE (PyInstaller)

Install PyInstaller:

```powershell
pip install pyinstaller
```

Build a single-file GUI EXE:

```powershell
pyinstaller --onefile --windowed --name SerialWsBridgeGUI .\gui.py
```

Output will be in `.\dist\SerialWsBridgeGUI.exe`.

If you see missing import errors at runtime, rebuild with:

```powershell
pyinstaller --onefile --windowed --name SerialWsBridgeGUI --collect-all websockets .\gui.py
```

