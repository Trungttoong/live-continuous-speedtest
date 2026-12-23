import csv
import http.client
import json
import os
import queue
import re
import socket
import ssl
import subprocess
import threading
import time
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = 8765
LOG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "speedtest_log.csv")
DOWNLOAD_BYTES = 25_000_000  # 25 MB
UPLOAD_BYTES = 10_000_000    # 10 MB

state_lock = threading.Lock()
state = {
    "running": True,
    "continuous": True,
    "interval": 0,
    "mode": "both",       # both | download | upload (for continuous loop)
    "active_mode": "both",
    "phase": "idle",      # idle | ping | download | upload | cooldown
    "countdown": 0,
    "live_mbps": 0.0,
    "download_mbps": None,
    "upload_mbps": None,
    "ping_idle": None,
    "ping_dl": None,
    "ping_ul": None,
    "isp": "Detecting...",
    "ip": "---",
    "server": "Cloudflare Edge",
    "location": "---",
    "history": [],
    "run_count": 0,
}

clients: list[queue.Queue] = []
clients_lock = threading.Lock()
trigger_event = threading.Event()
abort_event = threading.Event()
pending_once_mode: str | None = None


def broadcast(payload: dict):
    data = f"data: {json.dumps(payload)}\n\n"
    with clients_lock:
        dead = []
        for q in clients:
            try:
                q.put_nowait(data)
            except queue.Full:
                dead.append(q)
        for q in dead:
            clients.remove(q)


def snapshot_state() -> dict:
    with state_lock:
        return dict(state)


def update_state(**kwargs):
    with state_lock:
        state.update(kwargs)
        snap = dict(state)
    broadcast(snap)


def load_existing_history():
    if not os.path.exists(LOG_PATH):
        return
    rows = []
    try:
        with open(LOG_PATH, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for r in reader:
                try:
                    rows.append({
                        "time": r.get("timestamp", "")[-8:],
                        "ping": float(r["ping_ms"]) if r.get("ping_ms") not in (None, "", "N/A") else None,
                        "dl": float(r["download_mbps"]) if r.get("download_mbps") not in (None, "", "N/A") else None,
                        "ul": float(r["upload_mbps"]) if r.get("upload_mbps") not in (None, "", "N/A") else None,
                        "status": r.get("status", "OK"),
                    })
                except ValueError:
                    pass
    except Exception:
        pass
    with state_lock:
        state["history"] = rows[-30:]


def append_csv(now_str, ping_val, dl_val, ul_val, status):
    file_exists = os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) > 0
    with open(LOG_PATH, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(["timestamp", "ping_ms", "download_mbps", "upload_mbps", "status"])
        writer.writerow([
            now_str,
            f"{ping_val:.1f}" if ping_val is not None else "N/A",
            f"{dl_val:.2f}" if dl_val is not None else "N/A",
            f"{ul_val:.2f}" if ul_val is not None else "N/A",
            status,
        ])


def fetch_meta():
    try:
        req = urllib.request.Request(
            "https://speed.cloudflare.com/meta",
            headers={"User-Agent": "Mozilla/5.0", "Referer": "https://speed.cloudflare.com/"},
        )
        with urllib.request.urlopen(req, timeout=6) as resp:
            meta = json.loads(resp.read().decode("utf-8"))
            isp = meta.get("asOrganization") or ""
            ip = meta.get("clientIp") or ""
            city = meta.get("city") or ""
            country = meta.get("country") or ""
            colo = meta.get("colo")
            if isinstance(colo, dict):
                colo_iata = colo.get("iata") or "Edge"
                colo_city = colo.get("city") or ""
                server_label = f"Cloudflare {colo_iata}"
                srv_loc = colo_city or ", ".join(x for x in [city, country] if x) or "Auto"
            else:
                server_label = f"Cloudflare ({colo or 'Edge'})"
                srv_loc = ", ".join(x for x in [city, country] if x) or "Auto"
            if isp or ip:
                update_state(isp=isp or "Unknown ISP", ip=ip or "---", server=server_label, location=srv_loc)
                return
    except Exception:
        pass
    try:
        req = urllib.request.Request("http://ip-api.com/json/?fields=isp,org,query,city,country", headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=6) as resp:
            meta = json.loads(resp.read().decode("utf-8"))
            isp = meta.get("org") or meta.get("isp") or "Unknown ISP"
            ip = meta.get("query") or "---"
            loc = ", ".join(x for x in [meta.get("city"), meta.get("country")] if x) or "Auto"
            update_state(isp=isp, ip=ip, server="Cloudflare Edge", location=loc)
            return
    except Exception:
        pass
    update_state(isp="Unknown ISP", server="Cloudflare Edge", location="Auto")


def single_tcp_ping(host="1.1.1.1", port=443, timeout=2.0) -> float | None:
    t0 = time.perf_counter()
    try:
        s = socket.create_connection((host, port), timeout=timeout)
        dt = (time.perf_counter() - t0) * 1000.0
        s.close()
        return round(dt, 1)
    except Exception:
        return None


def measure_idle_ping() -> float | None:
    samples = []
    for _ in range(4):
        p = single_tcp_ping("1.1.1.1", 443)
        if p is not None:
            samples.append(p)
        time.sleep(0.08)
    if samples:
        samples.sort()
        # Drop worst outlier if >= 3 samples
        if len(samples) >= 3:
            samples = samples[:-1]
        return round(sum(samples) / len(samples), 1)
    return None


def measure_download_stream() -> tuple[float | None, float | None]:
    loaded_pings = []
    stop_ping = threading.Event()

    def ping_worker():
        while not stop_ping.is_set():
            p = single_tcp_ping("1.1.1.1", 443, timeout=1.5)
            if p is not None:
                loaded_pings.append(p)
                update_state(ping_dl=round(sum(loaded_pings) / len(loaded_pings), 0))
            stop_ping.wait(0.45)

    pt = threading.Thread(target=ping_worker, daemon=True)
    pt.start()

    url = f"https://speed.cloudflare.com/__down?bytes={DOWNLOAD_BYTES}"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    total_bytes = 0
    t_start = time.perf_counter()
    last_emit = t_start
    win_bytes = 0
    win_start = t_start
    final_mbps = None

    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            while not abort_event.is_set():
                chunk = resp.read(65536)
                if not chunk:
                    break
                n = len(chunk)
                total_bytes += n
                win_bytes += n
                now = time.perf_counter()
                if now - last_emit >= 0.14:
                    dt_win = max(now - win_start, 0.001)
                    inst_mbps = (win_bytes * 8) / (dt_win * 1_000_000)
                    avg_mbps = (total_bytes * 8) / (max(now - t_start, 0.001) * 1_000_000)
                    live = round(inst_mbps * 0.65 + avg_mbps * 0.35, 2)
                    update_state(live_mbps=live, download_mbps=round(avg_mbps, 2))
                    last_emit = now
                    if now - win_start >= 0.5:
                        win_bytes = 0
                        win_start = now
                if now - t_start >= 12.0:
                    break
        elapsed = max(time.perf_counter() - t_start, 0.001)
        final_mbps = round((total_bytes * 8) / (elapsed * 1_000_000), 2)
    except Exception:
        if total_bytes > 0:
            elapsed = max(time.perf_counter() - t_start, 0.001)
            final_mbps = round((total_bytes * 8) / (elapsed * 1_000_000), 2)
    finally:
        stop_ping.set()
        pt.join(timeout=1.0)

    avg_ping = round(sum(loaded_pings) / len(loaded_pings), 0) if loaded_pings else None
    return final_mbps, avg_ping


def measure_upload_stream() -> tuple[float | None, float | None]:
    loaded_pings = []
    stop_ping = threading.Event()

    def ping_worker():
        while not stop_ping.is_set():
            p = single_tcp_ping("1.1.1.1", 443, timeout=1.5)
            if p is not None:
                loaded_pings.append(p)
                update_state(ping_ul=round(sum(loaded_pings) / len(loaded_pings), 0))
            stop_ping.wait(0.45)

    pt = threading.Thread(target=ping_worker, daemon=True)
    pt.start()

    chunk_data = b"\0" * 65536
    total_sent = 0
    t_start = time.perf_counter()
    last_emit = t_start
    win_bytes = 0
    win_start = t_start
    final_mbps = None

    try:
        ctx = ssl.create_default_context()
        conn = http.client.HTTPSConnection("speed.cloudflare.com", 443, timeout=20, context=ctx)
        conn.putrequest("POST", "/__up")
        conn.putheader("Host", "speed.cloudflare.com")
        conn.putheader("User-Agent", "Mozilla/5.0")
        conn.putheader("Content-Type", "application/octet-stream")
        conn.putheader("Content-Length", str(UPLOAD_BYTES))
        conn.endheaders()

        t_start = time.perf_counter()
        last_emit = t_start
        win_start = t_start

        while total_sent < UPLOAD_BYTES and not abort_event.is_set():
            rem = UPLOAD_BYTES - total_sent
            buf = chunk_data if rem >= len(chunk_data) else chunk_data[:rem]
            conn.send(buf)
            n = len(buf)
            total_sent += n
            win_bytes += n
            now = time.perf_counter()
            if now - last_emit >= 0.14:
                dt_win = max(now - win_start, 0.001)
                inst_mbps = (win_bytes * 8) / (dt_win * 1_000_000)
                avg_mbps = (total_sent * 8) / (max(now - t_start, 0.001) * 1_000_000)
                live = round(inst_mbps * 0.65 + avg_mbps * 0.35, 2)
                update_state(live_mbps=live, upload_mbps=round(avg_mbps, 2))
                last_emit = now
                if now - win_start >= 0.5:
                    win_bytes = 0
                    win_start = now
            if now - t_start >= 12.0:
                break

        try:
            resp = conn.getresponse()
            resp.read()
        except Exception:
            pass
        conn.close()
        elapsed = max(time.perf_counter() - t_start, 0.001)
        final_mbps = round((total_sent * 8) / (elapsed * 1_000_000), 2)
    except Exception:
        if total_sent > 0:
            elapsed = max(time.perf_counter() - t_start, 0.001)
            final_mbps = round((total_sent * 8) / (elapsed * 1_000_000), 2)
    finally:
        stop_ping.set()
        pt.join(timeout=1.0)

    avg_ping = round(sum(loaded_pings) / len(loaded_pings), 0) if loaded_pings else None
    return final_mbps, avg_ping


def speedtest_loop():
    global pending_once_mode
    fetch_meta()
    while True:
        with state_lock:
            is_cont = state["continuous"]
            interval = state["interval"]
            loop_mode = state["mode"]
            run_mode = pending_once_mode or loop_mode
            pending_once_mode = None

        if not is_cont and not trigger_event.is_set():
            update_state(phase="idle", live_mbps=0.0, countdown=0)
            trigger_event.wait(timeout=0.5)
            continue

        trigger_event.clear()
        abort_event.clear()

        # Re-read pending mode in case trigger_event just fired
        with state_lock:
            if pending_once_mode:
                run_mode = pending_once_mode
                pending_once_mode = None

        # 1. Ping phase
        update_state(
            phase="ping",
            active_mode=run_mode,
            countdown=0,
        )
        ping_idle = measure_idle_ping()
        if abort_event.is_set():
            continue
        update_state(ping_idle=round(ping_idle, 0) if ping_idle is not None else None)

        dl_mbps, ping_dl = None, None
        ul_mbps, ping_ul = None, None

        # 2. Download phase
        if run_mode in ("both", "download"):
            update_state(phase="download")
            dl_mbps, ping_dl = measure_download_stream()
            if abort_event.is_set():
                continue
            update_state(download_mbps=dl_mbps, ping_dl=ping_dl, live_mbps=dl_mbps or 0.0)

        # 3. Upload phase
        if run_mode in ("both", "upload"):
            update_state(phase="upload")
            ul_mbps, ping_ul = measure_upload_stream()
            if abort_event.is_set():
                continue
            update_state(upload_mbps=ul_mbps, ping_ul=ping_ul, live_mbps=ul_mbps or 0.0)

        # Save record
        now_dt = datetime.now()
        now_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
        if run_mode == "download":
            status = "DL" if dl_mbps is not None else "ERR"
        elif run_mode == "upload":
            status = "UL" if ul_mbps is not None else "ERR"
        else:
            status = "OK" if (dl_mbps is not None and ul_mbps is not None) else "ERR"
        append_csv(now_str, ping_idle, dl_mbps, ul_mbps, status)

        last_display = dl_mbps if (run_mode != "upload" and dl_mbps is not None) else (ul_mbps or 0.0)

        with state_lock:
            hist = list(state["history"])
            hist.append({
                "time": now_dt.strftime("%H:%M:%S"),
                "ping": ping_idle,
                "dl": dl_mbps,
                "ul": ul_mbps,
                "status": status,
            })
            state["history"] = hist[-30:]
            state["run_count"] += 1
            is_cont = state["continuous"]
            interval = state["interval"]

        if not is_cont:
            update_state(phase="idle", live_mbps=last_display, countdown=0)
            continue

        # Cooldown countdown (skip completely when interval == 0)
        if interval > 0:
            for sec in range(interval, 0, -1):
                with state_lock:
                    if not state["continuous"] or state["interval"] == 0:
                        break
                if trigger_event.is_set() or abort_event.is_set():
                    break
                update_state(phase="cooldown", countdown=sec, live_mbps=last_display)
                time.sleep(1)


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Live Continuous Speedtest</title>
<style>
  :root {
    --bg: #0b0d14;
    --card: #121521;
    --track: #25293d;
    --cyan: #2de2e6;
    --cyan-deep: #1594e5;
    --purple: #b86bff;
    --purple-deep: #6b4ce6;
    --yellow: #f4d03f;
    --text: #eef1f7;
    --muted: #8b92a8;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
    min-height: 100vh;
    display: flex;
    flex-direction: column;
    align-items: center;
    padding: 20px 16px 32px;
  }
  .top-accent {
    position: fixed;
    top: 0; left: 0; right: 0; height: 2px;
    background: linear-gradient(90deg, #1594e5, #2de2e6, #b86bff);
  }
  .panel {
    width: 100%;
    max-width: 720px;
    background: var(--card);
    border-radius: 16px;
    padding: 28px 28px 24px;
    box-shadow: 0 20px 60px rgba(0,0,0,0.55);
    border: 1px solid rgba(255,255,255,0.05);
  }
  /* Top Download / Upload headers */
  .metrics-top {
    display: flex;
    justify-content: center;
    gap: 72px;
    margin-bottom: 18px;
  }
  .metric-box { text-align: center; min-width: 140px; }
  .metric-label {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-size: 13px;
    letter-spacing: 0.08em;
    font-weight: 600;
    color: #cfd5e6;
  }
  .metric-label span.unit { color: var(--muted); font-weight: 400; letter-spacing: 0; }
  .icon-circle {
    width: 18px; height: 18px;
    border-radius: 50%;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: 11px;
    font-weight: 700;
  }
  .ic-dl { border: 1.5px solid var(--cyan); color: var(--cyan); }
  .ic-ul { border: 1.5px solid var(--purple); color: var(--purple); }
  .ic-ping { border: 1.5px solid var(--yellow); color: var(--yellow); }
  .metric-val {
    font-size: 32px;
    font-weight: 300;
    margin-top: 6px;
    font-variant-numeric: tabular-nums;
    color: var(--text);
    letter-spacing: -0.02em;
  }
  .metric-val.dim { color: var(--muted); }

  /* Ping row */
  .ping-row {
    display: flex;
    justify-content: center;
    align-items: center;
    gap: 24px;
    font-size: 14px;
    color: #cfd5e6;
    margin-bottom: 18px;
  }
  .ping-item {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-variant-numeric: tabular-nums;
  }
  .ping-title { color: var(--muted); font-size: 13px; }

  /* Quality rating icons */
  .quality-row {
    display: flex;
    justify-content: center;
    gap: 32px;
    margin-bottom: 10px;
  }
  .q-item {
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 6px;
    color: var(--muted);
  }
  .q-item svg { width: 32px; height: 26px; stroke: #9aa2b8; fill: none; stroke-width: 1.6; }
  .dots { display: flex; gap: 4px; }
  .dot {
    width: 5px; height: 5px;
    border-radius: 50%;
    background: #30364c;
    transition: background 0.3s;
  }
  .dot.on { background: #b8c2db; }

  /* Gauge container */
  .gauge-wrap {
    position: relative;
    width: 340px;
    height: 280px;
    margin: 0 auto 8px;
  }
  .gauge-svg { width: 100%; height: 100%; overflow: visible; }
  .gauge-readout {
    position: absolute;
    left: 0; right: 0;
    bottom: 22px;
    text-align: center;
    pointer-events: none;
  }
  .gauge-num {
    font-size: 46px;
    font-weight: 300;
    letter-spacing: -0.02em;
    font-variant-numeric: tabular-nums;
    line-height: 1.05;
  }
  .gauge-sub {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    margin-top: 6px;
    font-size: 13px;
    color: var(--muted);
  }
  .phase-pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 12px;
    color: var(--cyan);
    background: rgba(45, 226, 230, 0.08);
    border: 1px solid rgba(45, 226, 230, 0.25);
    padding: 3px 10px;
    border-radius: 999px;
    margin-top: 6px;
  }
  .phase-pill.upload {
    color: var(--purple);
    background: rgba(184, 107, 255, 0.1);
    border-color: rgba(184, 107, 255, 0.3);
  }
  .phase-pill.cooldown {
    color: var(--muted);
    background: rgba(255,255,255,0.04);
    border-color: rgba(255,255,255,0.1);
  }
  .pulse-dot {
    width: 7px; height: 7px; border-radius: 50%;
    background: currentColor;
    animation: pulse 1.1s infinite ease-in-out;
  }
  @keyframes pulse { 0%,100% { opacity: 1; transform: scale(1); } 50% { opacity: 0.35; transform: scale(0.7); } }

  /* ISP / Server footer */
  .meta-footer {
    display: flex;
    justify-content: center;
    align-items: center;
    gap: 36px;
    margin-top: 14px;
    padding-top: 16px;
    border-top: 1px solid rgba(255,255,255,0.06);
  }
  .meta-side {
    display: flex;
    align-items: center;
    gap: 12px;
  }
  .meta-side.left { text-align: right; }
  .meta-side.right { text-align: left; }
  .meta-name { font-size: 16px; font-weight: 500; color: var(--text); }
  .meta-sub { font-size: 13px; color: var(--muted); margin-top: 2px; }
  .meta-badge {
    width: 36px; height: 36px; border-radius: 50%;
    border: 1.5px solid rgba(255,255,255,0.2);
    display: flex; align-items: center; justify-content: center;
    color: var(--muted);
  }

  /* Controls bar */
  .controls {
    width: 100%;
    max-width: 720px;
    margin-top: 14px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
    background: var(--card);
    border: 1px solid rgba(255,255,255,0.05);
    border-radius: 12px;
    padding: 12px 18px;
  }
  .ctrl-group { display: flex; align-items: center; gap: 10px; }
  button, select {
    background: #1b2033;
    color: var(--text);
    border: 1px solid rgba(255,255,255,0.12);
    border-radius: 8px;
    padding: 7px 14px;
    font-size: 13px;
    cursor: pointer;
    transition: all 0.15s;
  }
  button:hover, select:hover { border-color: var(--cyan); }
  button.primary {
    background: linear-gradient(135deg, #1594e5, #2de2e6);
    color: #081018;
    font-weight: 600;
    border: none;
  }
  button.dl-btn {
    background: rgba(45, 226, 230, 0.12);
    border-color: rgba(45, 226, 230, 0.45);
    color: var(--cyan);
    font-weight: 600;
  }
  button.ul-btn {
    background: rgba(184, 107, 255, 0.14);
    border-color: rgba(184, 107, 255, 0.45);
    color: var(--purple);
    font-weight: 600;
  }
  button.danger {
    background: rgba(255, 86, 112, 0.15);
    border-color: rgba(255, 86, 112, 0.45);
    color: #ff7a8f;
  }

  /* History card */
  .history-card {
    width: 100%;
    max-width: 720px;
    margin-top: 14px;
    background: var(--card);
    border: 1px solid rgba(255,255,255,0.05);
    border-radius: 12px;
    padding: 14px 18px;
  }
  .history-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    font-size: 13px;
    color: var(--muted);
    margin-bottom: 10px;
  }
  .hist-table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
    font-variant-numeric: tabular-nums;
  }
  .hist-table th {
    text-align: left;
    color: var(--muted);
    font-weight: 500;
    padding: 6px 8px;
    border-bottom: 1px solid rgba(255,255,255,0.07);
  }
  .hist-table td {
    padding: 6px 8px;
    border-bottom: 1px solid rgba(255,255,255,0.03);
  }
  .c-dl { color: var(--cyan); }
  .c-ul { color: var(--purple); }
  .c-ping { color: var(--yellow); }
</style>
</head>
<body>
<div class="top-accent"></div>

<div class="panel">
  <!-- Top Download & Upload -->
  <div class="metrics-top">
    <div class="metric-box">
      <div class="metric-label">
        <span class="icon-circle ic-dl">↓</span>
        DOWNLOAD <span class="unit unit-lbl">MB/s</span>
      </div>
      <div id="dlVal" class="metric-val dim">— —</div>
    </div>
    <div class="metric-box">
      <div class="metric-label">
        <span class="icon-circle ic-ul">↑</span>
        UPLOAD <span class="unit unit-lbl">MB/s</span>
      </div>
      <div id="ulVal" class="metric-val dim">— —</div>
    </div>
  </div>

  <!-- Ping row -->
  <div class="ping-row">
    <span class="ping-title">Ping ms</span>
    <span class="ping-item" title="Idle Ping">
      <span class="icon-circle ic-ping">⚡</span>
      <span id="pingIdle">—</span>
    </span>
    <span class="ping-item" title="Download Loaded Ping">
      <span class="icon-circle ic-dl">↓</span>
      <span id="pingDl">—</span>
    </span>
    <span class="ping-item" title="Upload Loaded Ping">
      <span class="icon-circle ic-ul">↑</span>
      <span id="pingUl">—</span>
    </span>
  </div>

  <!-- Quality icons -->
  <div class="quality-row">
    <div class="q-item" title="Web Browsing">
      <svg viewBox="0 0 32 24"><rect x="2" y="2" width="28" height="20" rx="2"/><line x1="2" y1="8" x2="30" y2="8"/><path d="M16 12l4 8 1.5-3 3-1.5z"/></svg>
      <div class="dots" id="qWeb"></div>
    </div>
    <div class="q-item" title="Gaming">
      <svg viewBox="0 0 32 24"><path d="M6 16l2-8a4 4 0 0 1 4-3h8a4 4 0 0 1 4 3l2 8a3 3 0 0 1-5 2l-2-2h-6l-2 2a3 3 0 0 1-5-2z"/><line x1="11" y1="10" x2="11" y2="14"/><line x1="9" y1="12" x2="13" y2="12"/><circle cx="21" cy="11" r="1"/><circle cx="23" cy="13" r="1"/></svg>
      <div class="dots" id="qGame"></div>
    </div>
    <div class="q-item" title="Video Streaming">
      <svg viewBox="0 0 32 24"><rect x="2" y="3" width="28" height="18" rx="2"/><polygon points="13,8 21,12 13,16"/></svg>
      <div class="dots" id="qVideo"></div>
    </div>
    <div class="q-item" title="Video Calls">
      <svg viewBox="0 0 32 24"><rect x="2" y="3" width="28" height="18" rx="2"/><circle cx="13" cy="10" r="3"/><path d="M8 18c0-3 2.5-4.5 5-4.5s5 1.5 5 4.5"/><rect x="21" y="7" width="6" height="5" rx="1"/></svg>
      <div class="dots" id="qCall"></div>
    </div>
  </div>

  <!-- Circular Speedometer Gauge -->
  <div class="gauge-wrap">
    <svg class="gauge-svg" viewBox="0 0 340 280">
      <defs>
        <linearGradient id="gradDl" x1="0%" y1="100%" x2="100%" y2="0%">
          <stop offset="0%" stop-color="#1594e5" />
          <stop offset="100%" stop-color="#48f5e6" />
        </linearGradient>
        <linearGradient id="gradUl" x1="0%" y1="100%" x2="100%" y2="0%">
          <stop offset="0%" stop-color="#6b4ce6" />
          <stop offset="100%" stop-color="#d285ff" />
        </linearGradient>
        <linearGradient id="needleGrad" x1="0%" y1="0%" x2="100%" y2="0%">
          <stop offset="0%" stop-color="rgba(255,255,255,0)" />
          <stop offset="100%" stop-color="#d7deef" />
        </linearGradient>
        <filter id="glow" x="-20%" y="-20%" width="140%" height="140%">
          <feGaussianBlur stdDeviation="4" result="blur" />
          <feMerge><feMergeNode in="blur"/><feMergeNode in="SourceGraphic"/></feMerge>
        </filter>
      </defs>

      <!-- Track & Active Arc -->
      <path id="trackArc" fill="none" stroke="#25293d" stroke-width="22" stroke-linecap="butt" />
      <path id="activeArc" fill="none" stroke="url(#gradDl)" stroke-width="22" stroke-linecap="butt" filter="url(#glow)" />

      <!-- Tick labels -->
      <g id="tickLabels" font-size="13" fill="#9ea6be" font-weight="500" text-anchor="middle"></g>

      <!-- Rotating Needle -->
      <g id="needleGroup" transform="translate(170, 170) rotate(135)">
        <polygon points="0,-6 112,-3 112,3 0,6" fill="url(#needleGrad)" />
      </g>
    </svg>

    <div class="gauge-readout">
      <div id="gaugeNum" class="gauge-num">0.00</div>
      <div class="gauge-sub">
        <span id="gaugeIcon" class="icon-circle ic-dl" style="width:16px;height:16px;font-size:10px;">↓</span>
        <span class="unit-lbl">MB/s</span>
      </div>
    </div>
  </div>
  <div style="text-align:center;margin-top:-6px;margin-bottom:8px;">
    <span id="phasePill" class="phase-pill"><span class="pulse-dot"></span><span id="phaseText">Đang khởi động...</span></span>
  </div>

  <!-- Footer ISP & Server -->
  <div class="meta-footer">
    <div class="meta-side left">
      <div>
        <div id="ispName" class="meta-name">Detecting...</div>
        <div id="ipAddr" class="meta-sub">---</div>
      </div>
      <div class="meta-badge">
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8">
          <circle cx="12" cy="8" r="4"/><path d="M4 20c0-4 3.5-7 8-7s8 3 8 7"/>
        </svg>
      </div>
    </div>
    <div class="meta-side right">
      <div class="meta-badge">
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8">
          <rect x="3" y="4" width="18" height="6" rx="1"/><rect x="3" y="14" width="18" height="6" rx="1"/>
        </svg>
      </div>
      <div>
        <div id="srvName" class="meta-name">Cloudflare Edge</div>
        <div id="srvLoc" class="meta-sub">---</div>
      </div>
    </div>
  </div>
</div>

<!-- Controls -->
<div class="controls">
  <div class="ctrl-group" style="flex-wrap:wrap;">
    <button id="toggleBtn" class="danger" onclick="toggleContinuous()">⏸ Tạm dừng</button>
    <button class="primary" onclick="runNow('both')">⚡ Đo cả hai</button>
    <button class="dl-btn" onclick="runNow('download')">↓ Đo Download</button>
    <button class="ul-btn" onclick="runNow('upload')">↑ Đo Upload</button>
  </div>
  <div class="ctrl-group" style="flex-wrap:wrap;">
    <span style="font-size:13px;color:var(--muted);">Chế độ lặp:</span>
    <select id="modeSel" onchange="setMode(this.value)">
      <option value="both" selected>Cả hai</option>
      <option value="download">Chỉ Download</option>
      <option value="upload">Chỉ Upload</option>
    </select>
    <span style="font-size:13px;color:var(--muted);">Đơn vị:</span>
    <select id="unitSel" onchange="setUnit(this.value)">
      <option value="MBs" selected>MB/s</option>
      <option value="Mbps">Mbps</option>
    </select>
    <span style="font-size:13px;color:var(--muted);">Nghỉ:</span>
    <select id="intervalSel" onchange="setIntervalSec(this.value)">
      <option value="0" selected>Không nghỉ (0s)</option>
      <option value="5">5s</option>
      <option value="15">15s</option>
      <option value="30">30s</option>
      <option value="60">60s</option>
      <option value="300">5p</option>
    </select>
  </div>
</div>

<!-- Recent History -->
<div class="history-card">
  <div class="history-header">
    <span>Lịch sử đo gần nhất</span>
    <span id="avgSummary">—</span>
  </div>
  <table class="hist-table">
    <thead>
      <tr>
        <th>Thời gian</th>
        <th>Ping (ms)</th>
        <th>Download (<span class="unit-lbl">MB/s</span>)</th>
        <th>Upload (<span class="unit-lbl">MB/s</span>)</th>
        <th>Trạng thái</th>
      </tr>
    </thead>
    <tbody id="histBody"></tbody>
  </table>
</div>

<script>
const CX = 170, CY = 170, R = 132;
const START_DEG = 135;
const SWEEP_DEG = 270;
const TICKS_MBPS = [0, 5, 10, 50, 100, 250, 500, 750, 1000];
const TICKS_MBS  = [0, 1, 2, 5, 10, 25, 50, 100, 125];
let currentUnit = "MBs"; // default MB/s
let lastState = null;

function unitLabel() { return currentUnit === "MBs" ? "MB/s" : "Mbps"; }
function convertVal(mbps) { return mbps == null ? null : (currentUnit === "MBs" ? mbps / 8 : mbps); }
function activeTicks() { return currentUnit === "MBs" ? TICKS_MBS : TICKS_MBPS; }

function polar(cx, cy, r, deg) {
  const rad = (deg * Math.PI) / 180;
  return { x: cx + r * Math.cos(rad), y: cy + r * Math.sin(rad) };
}

function arcPath(cx, cy, r, startDeg, endDeg) {
  const s = polar(cx, cy, r, startDeg);
  const e = polar(cx, cy, r, endDeg);
  const large = (endDeg - startDeg) > 180 ? 1 : 0;
  return `M ${s.x.toFixed(2)} ${s.y.toFixed(2)} A ${r} ${r} 0 ${large} 1 ${e.x.toFixed(2)} ${e.y.toFixed(2)}`;
}

// Non-linear scale mapping
function valToFraction(val) {
  const ticks = activeTicks();
  const maxVal = ticks[ticks.length - 1];
  if (!val || val <= 0) return 0;
  if (val >= maxVal) return 1;
  const segCount = ticks.length - 1;
  for (let i = 0; i < segCount; i++) {
    if (val <= ticks[i + 1]) {
      const frac = (val - ticks[i]) / (ticks[i + 1] - ticks[i]);
      return (i + frac) / segCount;
    }
  }
  return 1;
}

function renderTicks() {
  const tickG = document.getElementById("tickLabels");
  tickG.innerHTML = "";
  const ticks = activeTicks();
  ticks.forEach((val, idx) => {
    const deg = START_DEG + (idx / (ticks.length - 1)) * SWEEP_DEG;
    const p = polar(CX, CY, R - 30, deg);
    const t = document.createElementNS("http://www.w3.org/2000/svg", "text");
    t.setAttribute("x", p.x.toFixed(1));
    t.setAttribute("y", (p.y + 4).toFixed(1));
    t.textContent = val;
    tickG.appendChild(t);
  });
}

// Init static gauge track & ticks
document.getElementById("trackArc").setAttribute("d", arcPath(CX, CY, R, START_DEG, START_DEG + SWEEP_DEG));
renderTicks();

// Smooth animated gauge needle
let displayedVal = 0;
let targetVal = 0;
let currentMode = "download";

function animateGauge() {
  displayedVal += (targetVal - displayedVal) * 0.18;
  if (Math.abs(targetVal - displayedVal) < 0.005) displayedVal = targetVal;

  const frac = valToFraction(displayedVal);
  const angle = START_DEG + frac * SWEEP_DEG;
  const activeEl = document.getElementById("activeArc");
  if (frac > 0.002) {
    activeEl.setAttribute("d", arcPath(CX, CY, R, START_DEG, angle));
  } else {
    activeEl.setAttribute("d", "");
  }
  activeEl.setAttribute("stroke", currentMode === "upload" ? "url(#gradUl)" : "url(#gradDl)");

  document.getElementById("needleGroup").setAttribute("transform", `translate(${CX}, ${CY}) rotate(${angle.toFixed(2)})`);
  document.getElementById("gaugeNum").textContent = displayedVal.toFixed(2);
  requestAnimationFrame(animateGauge);
}
requestAnimationFrame(animateGauge);

function setUnit(u) {
  currentUnit = u;
  document.querySelectorAll(".unit-lbl").forEach(el => el.textContent = unitLabel());
  renderTicks();
  displayedVal = 0;
  if (lastState) applyState(lastState);
}

function renderDots(elId, count) {
  const el = document.getElementById(elId);
  let html = "";
  for (let i = 1; i <= 5; i++) {
    html += `<span class="dot ${i <= count ? 'on' : ''}"></span>`;
  }
  el.innerHTML = html;
}

function updateQuality(dl, ul, ping) {
  const d = dl || 0, u = ul || 0, p = ping || 999;
  const web = d >= 25 ? 5 : d >= 10 ? 4 : d >= 5 ? 3 : d > 0 ? 2 : 0;
  const game = (p <= 30 && d >= 15) ? 5 : (p <= 60 && d >= 10) ? 4 : (p <= 100) ? 3 : d > 0 ? 2 : 0;
  const video = d >= 35 ? 5 : d >= 20 ? 4 : d >= 10 ? 3 : d > 0 ? 2 : 0;
  const call = (u >= 10 && p <= 70) ? 5 : (u >= 5 && p <= 100) ? 4 : u >= 2 ? 3 : u > 0 ? 2 : 0;
  renderDots("qWeb", web);
  renderDots("qGame", game);
  renderDots("qVideo", video);
  renderDots("qCall", call);
}

function applyState(s) {
  lastState = s;
  currentMode = (s.phase === "upload") ? "upload" : "download";
  targetVal = convertVal(s.live_mbps || 0) || 0;

  const dlEl = document.getElementById("dlVal");
  if (s.download_mbps != null) {
    dlEl.textContent = convertVal(s.download_mbps).toFixed(2);
    dlEl.classList.remove("dim");
  } else {
    dlEl.textContent = "— —";
    dlEl.classList.add("dim");
  }

  const ulEl = document.getElementById("ulVal");
  if (s.upload_mbps != null) {
    ulEl.textContent = convertVal(s.upload_mbps).toFixed(2);
    ulEl.classList.remove("dim");
  } else {
    ulEl.textContent = "— —";
    ulEl.classList.add("dim");
  }

  document.getElementById("pingIdle").textContent = s.ping_idle != null ? Math.round(s.ping_idle) : "—";
  document.getElementById("pingDl").textContent = s.ping_dl != null ? Math.round(s.ping_dl) : "—";
  document.getElementById("pingUl").textContent = s.ping_ul != null ? Math.round(s.ping_ul) : "—";

  const gIcon = document.getElementById("gaugeIcon");
  if (currentMode === "upload") {
    gIcon.className = "icon-circle ic-ul";
    gIcon.textContent = "↑";
  } else {
    gIcon.className = "icon-circle ic-dl";
    gIcon.textContent = "↓";
  }

  const pill = document.getElementById("phasePill");
  const pTxt = document.getElementById("phaseText");
  pill.className = "phase-pill";
  if (s.phase === "ping") {
    pTxt.textContent = "Đang đo Ping...";
  } else if (s.phase === "download") {
    pTxt.textContent = "Đang đo Download...";
  } else if (s.phase === "upload") {
    pill.classList.add("upload");
    pTxt.textContent = "Đang đo Upload...";
  } else if (s.phase === "cooldown") {
    pill.classList.add("cooldown");
    pTxt.textContent = `Lần đo tiếp theo sau ${s.countdown}s`;
  } else {
    pill.classList.add("cooldown");
    pTxt.textContent = "Đang tạm dừng";
  }

  document.getElementById("ispName").textContent = s.isp || "Unknown ISP";
  document.getElementById("ipAddr").textContent = s.ip || "---";
  document.getElementById("srvName").textContent = s.server || "Cloudflare Edge";
  document.getElementById("srvLoc").textContent = s.location || "---";

  const tBtn = document.getElementById("toggleBtn");
  if (s.continuous) {
    tBtn.className = "danger";
    tBtn.textContent = "⏸ Tạm dừng";
  } else {
    tBtn.className = "primary";
    tBtn.textContent = "▶ Tự động đo";
  }
  document.getElementById("intervalSel").value = String(s.interval);
  if (s.mode) document.getElementById("modeSel").value = s.mode;

  updateQuality(s.download_mbps, s.upload_mbps, s.ping_idle);

  // History table
  const hist = (s.history || []).slice().reverse().slice(0, 10);
  const tbody = document.getElementById("histBody");
  tbody.innerHTML = hist.map(r => `
    <tr>
      <td>${r.time}</td>
      <td class="c-ping">${r.ping != null ? r.ping.toFixed(1) : "—"}</td>
      <td class="c-dl">${r.dl != null ? convertVal(r.dl).toFixed(2) : "—"}</td>
      <td class="c-ul">${r.ul != null ? convertVal(r.ul).toFixed(2) : "—"}</td>
      <td>${r.status}</td>
    </tr>
  `).join("");

  const validDl = (s.history || []).map(r => r.dl).filter(v => v != null);
  const validUl = (s.history || []).map(r => r.ul).filter(v => v != null);
  if (validDl.length) {
    const avgDl = convertVal(validDl.reduce((a, b) => a + b, 0) / validDl.length).toFixed(2);
    const avgUl = validUl.length ? convertVal(validUl.reduce((a, b) => a + b, 0) / validUl.length).toFixed(2) : "—";
    document.getElementById("avgSummary").textContent = `TB (${validDl.length} lần): ↓ ${avgDl} ${unitLabel()} | ↑ ${avgUl} ${unitLabel()}`;
  }
}

async function toggleContinuous() {
  await fetch("/api/toggle", { method: "POST" });
}
async function runNow(mode = "both") {
  await fetch("/api/run?mode=" + encodeURIComponent(mode), { method: "POST" });
}
async function setMode(mode) {
  await fetch("/api/mode?mode=" + encodeURIComponent(mode), { method: "POST" });
}
async function setIntervalSec(val) {
  await fetch("/api/interval?sec=" + encodeURIComponent(val), { method: "POST" });
}

// Initial state + SSE live stream
fetch("/api/state").then(r => r.json()).then(applyState);
const es = new EventSource("/events");
es.onmessage = (e) => {
  try { applyState(JSON.parse(e.data)); } catch {}
};
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        if self.path == "/" or self.path.startswith("/?"):
            body = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/api/state":
            body = json.dumps(snapshot_state()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()

            q: queue.Queue = queue.Queue(maxsize=50)
            with clients_lock:
                clients.append(q)
            try:
                # Send initial snapshot immediately
                init_data = f"data: {json.dumps(snapshot_state())}\n\n"
                self.wfile.write(init_data.encode("utf-8"))
                self.wfile.flush()
                while True:
                    try:
                        msg = q.get(timeout=15)
                        self.wfile.write(msg.encode("utf-8"))
                        self.wfile.flush()
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                pass
            finally:
                with clients_lock:
                    if q in clients:
                        clients.remove(q)
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        global pending_once_mode
        if self.path == "/api/toggle":
            with state_lock:
                state["continuous"] = not state["continuous"]
                cont = state["continuous"]
                snap = dict(state)
            if cont:
                trigger_event.set()
            broadcast(snap)
            self.send_response(200)
            self.end_headers()
        elif self.path.startswith("/api/run"):
            m = re.search(r"mode=(both|download|upload)", self.path)
            chosen = m.group(1) if m else "both"
            with state_lock:
                pending_once_mode = chosen
            abort_event.set()
            trigger_event.set()
            self.send_response(200)
            self.end_headers()
        elif self.path.startswith("/api/mode"):
            m = re.search(r"mode=(both|download|upload)", self.path)
            if m:
                update_state(mode=m.group(1))
            self.send_response(200)
            self.end_headers()
        elif self.path.startswith("/api/interval"):
            m = re.search(r"sec=(\d+)", self.path)
            if m:
                sec = max(0, min(3600, int(m.group(1))))
                update_state(interval=sec)
                if sec == 0:
                    trigger_event.set()
            self.send_response(200)
            self.end_headers()
        else:
            self.send_response(404)
            self.end_headers()


if __name__ == "__main__":
    load_existing_history()
    t = threading.Thread(target=speedtest_loop, daemon=True)
    t.start()
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"Live Speedtest UI running at http://localhost:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
