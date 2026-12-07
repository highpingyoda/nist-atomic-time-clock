import asyncio
import time
from contextlib import asynccontextmanager
from pathlib import Path

import ntplib
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

NTP_HOST = "time.nist.gov"
POLL_SECONDS = 256  # NIST recommends minpoll 8 (256 seconds).
TIMEOUT_SECONDS = 4

state = {
    "offset": None,
    "delay": None,
    "uncertainty": None,
    "last_sync_unix": None,
    "last_error": None,
}
client = ntplib.NTPClient()


def sample_ntp():
    """Take one NTP sample and retain the measured offset/delay."""
    response = client.request(NTP_HOST, version=4, timeout=TIMEOUT_SECONDS)
    state["offset"] = float(response.offset)
    state["delay"] = max(0.0, float(response.delay))
    # Half the measured round-trip delay is a lower-bound-style estimate,
    # not a guarantee: path asymmetry and server/network errors can add more.
    state["uncertainty"] = state["delay"] / 2.0
    state["last_sync_unix"] = time.time()
    state["last_error"] = None


async def ntp_worker():
    while True:
        try:
            await asyncio.to_thread(sample_ntp)
        except Exception as exc:
            state["last_error"] = str(exc)
        await asyncio.sleep(POLL_SECONDS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(ntp_worker())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="NIST Atomic Time Clock", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def index():
    return FileResponse("static/index.html")


@app.get("/api/time")
def get_time():
    now = time.time()
    synced = state["offset"] is not None and state["last_sync_unix"] is not None
    age = (now - state["last_sync_unix"]) if synced else None
    # Do not label stale samples as currently synchronized.
    healthy = synced and age <= (POLL_SECONDS * 2)
    corrected = now + state["offset"] if synced else now
    return {
        "utc_epoch": corrected,
        "source": NTP_HOST,
        "status": "synchronized" if healthy else ("stale" if synced else "waiting"),
        "offset_ms": state["offset"] * 1000 if synced else None,
        "round_trip_ms": state["delay"] * 1000 if state["delay"] is not None else None,
        "estimated_uncertainty_ms": state["uncertainty"] * 1000 if state["uncertainty"] is not None else None,
        "sample_age_seconds": age,
        "last_error": state["last_error"],
        "poll_interval_seconds": POLL_SECONDS,
    }


if __name__ == "__main__":
    import uvicorn
    import os
    uvicorn.run("app:app", host="0.0.0.0", port=int(os.environ.get("PORT", "10000")), reload=False)
