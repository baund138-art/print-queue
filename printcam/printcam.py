#!/usr/bin/env python3
"""Ретранслятор камери Elegoo Centauri Carbon для сторінки черги 3D-друку.

Тримає одне з'єднання з камерою принтера (принтер дозволяє лише один відеопотік)
і роздає картинку будь-якій кількості глядачів. Нічим у принтері не керує:
вмикає й вимикає лише відеопотік (SDCP Cmd 386).

Ендпоінти (усі тільки GET, з CORS):
  /snapshot.jpg  останній кадр
  /stream.mjpg   живе відео (MJPEG), обмежена кількість глядачів
  /status        {"online": ..., "printing": ..., "live": ...}

Налаштування через змінні середовища:
  PRINTER_IP   IP принтера (якщо не задано, шукає принтер у мережі сам)
  BIND         адреса, на якій слухати (типово 127.0.0.1)
  PORT         порт (типово 8090)
  MAX_LIVE     максимум одночасних глядачів живого відео (типово 4)
  LIVE_FPS     кадрів за секунду для живого відео (типово 8)
  IDLE_SECONDS через скільки секунд без глядачів звільнити камеру (типово 30)
"""
import asyncio
import json
import logging
import os
import socket
import time
import uuid

from aiohttp import ClientSession, ClientTimeout, WSMsgType, web

PRINTER_IP = os.environ.get("PRINTER_IP", "").strip()
BIND = os.environ.get("BIND", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8090"))
MAX_LIVE = int(os.environ.get("MAX_LIVE", "4"))
LIVE_FPS = float(os.environ.get("LIVE_FPS", "8"))
IDLE_SECONDS = float(os.environ.get("IDLE_SECONDS", "30"))
SDCP_PORT = 3030
DISCOVERY_PORT = 3000

log = logging.getLogger("printcam")


def discover(ip: str = "", timeout: float = 3.0):
    """UDP-пошук принтера: відповідь містить MainboardID і MainboardIP."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    s.settimeout(timeout)
    try:
        s.sendto(b"M99999", (ip or "255.255.255.255", DISCOVERY_PORT))
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                raw, addr = s.recvfrom(65535)
            except socket.timeout:
                break
            try:
                d = json.loads(raw.decode("utf-8", "replace")).get("Data", {})
            except ValueError:
                continue
            mid = d.get("MainboardID") or d.get("Attributes", {}).get("MainboardID")
            mip = d.get("MainboardIP") or d.get("Attributes", {}).get("MainboardIP") or addr[0]
            if mid:
                return mip, mid, d.get("Name") or d.get("MachineName") or "printer"
    finally:
        s.close()
    return None


def find_status(obj):
    """Статус може лежати на різній глибині: шукаємо CurrentStatus будь-де."""
    if isinstance(obj, dict):
        if "CurrentStatus" in obj:
            return obj["CurrentStatus"]
        for v in obj.values():
            r = find_status(v)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = find_status(v)
            if r is not None:
                return r
    return None


class Camera:
    def __init__(self):
        self.ip = PRINTER_IP
        self.mainboard = ""
        self.ws = None
        self.session: ClientSession | None = None
        self.online = False
        self.printing = False
        self.frame: bytes | None = None
        self.frame_at = 0.0
        self.new_frame = asyncio.Condition()
        self.last_demand = 0.0
        self.live_viewers = 0
        self.pending: dict[str, asyncio.Future] = {}
        self.stream_task: asyncio.Task | None = None

    # ---------- SDCP ----------
    async def run(self):
        """Тримає WebSocket до принтера, перепідключається при обриві."""
        self.session = ClientSession(timeout=ClientTimeout(total=None, sock_connect=5))
        while True:
            try:
                await self._connect_once()
            except Exception as e:  # мережа, принтер вимкнений тощо
                log.warning("printer connection: %s", e)
            self.online = False
            self.ws = None
            await self._stop_stream()
            await asyncio.sleep(10)

    async def _connect_once(self):
        found = await asyncio.get_running_loop().run_in_executor(None, discover, self.ip)
        if not found:
            raise RuntimeError("printer not found" + (f" at {self.ip}" if self.ip else " (set PRINTER_IP)"))
        self.ip, self.mainboard, name = found
        log.info("printer %s at %s (%s)", name, self.ip, self.mainboard)
        async with self.session.ws_connect(f"ws://{self.ip}:{SDCP_PORT}/websocket", heartbeat=None) as ws:
            self.ws = ws
            self.online = True
            pinger = asyncio.create_task(self._ping())
            await self.request(0, {}, wait=False)  # попросити статус
            try:
                async for msg in ws:
                    if msg.type != WSMsgType.TEXT:
                        if msg.type in (WSMsgType.ERROR, WSMsgType.CLOSED):
                            break
                        continue
                    if msg.data == "pong":
                        continue
                    self._on_message(msg.data)
            finally:
                pinger.cancel()

    async def _ping(self):
        while True:
            await asyncio.sleep(20)
            if self.ws is not None and not self.ws.closed:
                await self.ws.send_str("ping")

    def _on_message(self, text):
        try:
            m = json.loads(text)
        except ValueError:
            return
        st = find_status(m)
        if st is not None:
            codes = st if isinstance(st, list) else [st]
            self.printing = 1 in codes
        data = m.get("Data") or {}
        rid = data.get("RequestID")
        if rid and rid in self.pending and not self.pending[rid].done():
            self.pending[rid].set_result(data.get("Data") or {})

    async def request(self, cmd, payload, wait=True, timeout=6.0):
        if self.ws is None or self.ws.closed:
            raise RuntimeError("printer offline")
        rid = uuid.uuid4().hex
        msg = {
            "Id": uuid.uuid4().hex,
            "Data": {"Cmd": cmd, "Data": payload, "RequestID": rid,
                     "MainboardID": self.mainboard, "TimeStamp": int(time.time()), "From": 1},
            "Topic": f"sdcp/request/{self.mainboard}",
        }
        fut = asyncio.get_running_loop().create_future()
        if wait:
            self.pending[rid] = fut
        await self.ws.send_str(json.dumps(msg))
        if not wait:
            return None
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self.pending.pop(rid, None)

    # ---------- відеопотік ----------
    def demand(self):
        """Хтось дивиться: запустити потік, якщо він ще не йде."""
        self.last_demand = time.monotonic()
        if self.online and (self.stream_task is None or self.stream_task.done()):
            self.stream_task = asyncio.create_task(self._stream())

    async def _stream(self):
        try:
            res = await self.request(386, {"Enable": 1})
            ack = res.get("Ack", 0)
            if ack not in (0, None):
                reason = {1: "stream limit reached (slicer/app watching?)", 2: "no camera"}.get(ack, f"ack {ack}")
                log.warning("camera refused: %s", reason)
                await asyncio.sleep(5)
                return
            url = res.get("VideoUrl") or f"http://{self.ip}:3031/video"
            if not url.startswith("http"):
                url = "http://" + url
            log.info("camera on: %s", url)
            async with self.session.get(url, timeout=ClientTimeout(total=None, sock_read=10)) as r:
                buf = b""
                async for chunk in r.content.iter_any():
                    buf += chunk
                    while True:
                        a = buf.find(b"\xff\xd8")
                        if a < 0:
                            buf = buf[-1:]
                            break
                        b = buf.find(b"\xff\xd9", a + 2)
                        if b < 0:
                            buf = buf[a:]
                            break
                        await self._publish(buf[a:b + 2])
                        buf = buf[b + 2:]
                    if len(buf) > 4_000_000:
                        buf = b""
                    if time.monotonic() - self.last_demand > IDLE_SECONDS and self.live_viewers == 0:
                        break
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("camera stream: %s", e)
            await asyncio.sleep(3)
        finally:
            try:
                await self.request(386, {"Enable": 0}, wait=False)
                log.info("camera released")
            except Exception:
                pass

    async def _publish(self, jpg):
        async with self.new_frame:
            self.frame = jpg
            self.frame_at = time.monotonic()
            self.new_frame.notify_all()

    async def _stop_stream(self):
        if self.stream_task and not self.stream_task.done():
            self.stream_task.cancel()
            try:
                await self.stream_task
            except BaseException:
                pass

    async def fresh_frame(self, max_age=3.0, timeout=8.0):
        """Повертає кадр, не старший за max_age секунд (чекає, якщо треба)."""
        self.demand()
        if self.frame and time.monotonic() - self.frame_at <= max_age:
            return self.frame
        try:
            async with self.new_frame:
                await asyncio.wait_for(self.new_frame.wait(), timeout)
        except asyncio.TimeoutError:
            return None
        return self.frame


cam: Camera


def cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


async def snapshot(request):
    jpg = await cam.fresh_frame()
    if not jpg:
        return cors(web.Response(status=503, text="camera unavailable"))
    return cors(web.Response(body=jpg, content_type="image/jpeg"))


async def stream(request):
    if cam.live_viewers >= MAX_LIVE:
        return cors(web.Response(status=429, text="too many live viewers"))
    first = await cam.fresh_frame()
    if not first:
        return cors(web.Response(status=503, text="camera unavailable"))
    resp = cors(web.StreamResponse(headers={"Content-Type": "multipart/x-mixed-replace; boundary=frame"}))
    await resp.prepare(request)
    cam.live_viewers += 1
    gap = 1.0 / max(LIVE_FPS, 0.5)
    try:
        jpg = first
        while True:
            await resp.write(b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
                             + str(len(jpg)).encode() + b"\r\n\r\n" + jpg + b"\r\n")
            await asyncio.sleep(gap)
            cam.demand()
            jpg = cam.frame
            if not jpg or time.monotonic() - cam.frame_at > 15:
                break
    except (ConnectionResetError, asyncio.CancelledError):
        pass
    finally:
        cam.live_viewers -= 1
    return resp


async def status(request):
    return cors(web.json_response({"online": cam.online, "printing": cam.printing,
                                   "live": cam.live_viewers, "maxLive": MAX_LIVE}))


async def start_bg(app):
    global cam
    cam = Camera()
    app["printer"] = asyncio.create_task(cam.run())


async def stop_bg(app):
    app["printer"].cancel()
    if cam.session:
        await cam.session.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    app = web.Application()
    app.router.add_get("/snapshot.jpg", snapshot)
    app.router.add_get("/stream.mjpg", stream)
    app.router.add_get("/status", status)
    app.on_startup.append(start_bg)
    app.on_cleanup.append(stop_bg)
    web.run_app(app, host=BIND, port=PORT, access_log=None)


if __name__ == "__main__":
    main()
