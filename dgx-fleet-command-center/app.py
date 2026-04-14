"""DGX Fleet Command Center — FastAPI entry point."""

import pathlib
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

from server.db import close_db, init_db, is_demo_mode
from server.routes import anomalies, chargeback, events, fleet, tickets

STATIC_DIR = pathlib.Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield
    await close_db()


app = FastAPI(title="DGX Fleet Command Center", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(fleet.router)
app.include_router(events.router)
app.include_router(anomalies.router)
app.include_router(tickets.router)
app.include_router(chargeback.router)


@app.get("/api/health")
async def health():
    return {"status": "ok", "mode": "demo" if is_demo_mode() else "lakebase"}


@app.get("/")
async def serve_index():
    return FileResponse(STATIC_DIR / "index.html")
