"""Demo application: one page that shows both flows of the project.

Run from the repo root:  uvicorn ui.app:app --port 8088
Settings: ECOMMERCE_PG_DSN (Postgres), RECO_API_URL (recommendation API, default :8000),
FLINK_URL (default :8081).
"""
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from . import control, realtime, system

STATIC = Path(__file__).with_name("static")
app = FastAPI(title="Ecommerce data platform demo")
app.include_router(realtime.router)
app.include_router(system.router)
app.include_router(control.router)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-store"})
