import asyncio
from collections import deque
from contextlib import asynccontextmanager
import json
from pathlib import Path
import threading
import time

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
import serial

PORT = "/dev/ttyACM0"
BAUD = 115200
BASE_DIR = Path(__file__).resolve().parent


class SerialState:
    def __init__(self, max_history: int = 100) -> None:
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._subscribers: set[asyncio.Queue[str]] = set()
        self.latest: str | None = None
        self.updated_at: float | None = None
        self.history: deque[str] = deque(maxlen=max_history)
        self.error: str | None = None

    def attach_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        with self._lock:
            self._loop = loop

    def subscribe(self) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=100)
        with self._lock:
            self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[str]) -> None:
        with self._lock:
            self._subscribers.discard(queue)

    def _publish_payload(self, payload: str) -> None:
        with self._lock:
            loop = self._loop
            subscribers = list(self._subscribers)
        if not loop or loop.is_closed():
            return
        for queue in subscribers:
            loop.call_soon_threadsafe(self._push_to_queue, queue, payload)

    @staticmethod
    def _push_to_queue(queue: asyncio.Queue[str], payload: str) -> None:
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:
            pass

    def record(self, line: str) -> None:
        now = time.time()
        with self._lock:
            self.latest = line
            self.updated_at = now
            self.history.append(line)
            self.error = None
        self._publish_payload(
            json.dumps({"line": line, "updated_at": now, "error": None})
        )

    def set_error(self, message: str | None) -> None:
        with self._lock:
            self.error = message
        self._publish_payload(
            json.dumps({"line": None, "updated_at": time.time(), "error": message})
        )

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "latest": self.latest,
                "updated_at": self.updated_at,
                "history": list(self.history),
                "error": self.error,
            }


def serial_worker(stop_event: threading.Event, state: SerialState) -> None:
    while not stop_event.is_set():
        try:
            with serial.Serial(PORT, BAUD, timeout=1) as ser:
                state.set_error(None)
                while not stop_event.is_set():
                    raw = ser.readline()
                    if not raw:
                        continue
                    line = raw.decode("utf-8", errors="replace").strip()
                    if line:
                        state.record(line)
        except serial.SerialException as exc:
            state.set_error(str(exc))
            stop_event.wait(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    state = SerialState()
    state.attach_loop(asyncio.get_running_loop())
    stop_event = threading.Event()
    thread = threading.Thread(
        target=serial_worker,
        args=(stop_event, state),
        name="serial-reader",
        daemon=True,
    )
    app.state.serial_state = state
    thread.start()
    try:
        yield
    finally:
        stop_event.set()
        thread.join(timeout=3)


app = FastAPI(title="Simple FastAPI Web App", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
templates = Jinja2Templates(directory=BASE_DIR / "templates")


@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={"title": "Live Serial Monitor", "message": "Server is running."},
    )


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.get("/api/serial")
async def get_serial_data(request: Request):
    return request.app.state.serial_state.snapshot()


@app.get("/api/serial/stream")
async def stream_serial_data(request: Request):
    state: SerialState = request.app.state.serial_state
    queue = state.subscribe()

    async def event_generator():
        try:
            # Send current state immediately on connect
            snap = state.snapshot()
            initial_payload = json.dumps(
                {
                    "line": snap["latest"],
                    "updated_at": snap["updated_at"],
                    "error": snap["error"],
                }
            )
            yield f"data: {initial_payload}\n\n"

            while True:
                if await request.is_disconnected():
                    break
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    # Keep-alive comment prevents idle proxy/browser timeouts
                    yield ": keep-alive\n\n"
        finally:
            state.unsubscribe(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
