"""
MKVConsole Dashboard — FastAPI application.
"""
import asyncio
import json
from contextlib import asynccontextmanager
from typing import AsyncGenerator
from urllib.parse import quote, unquote

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from jobs import JobManager, DriveMonitor, get_settings, save_settings


manager = JobManager()
drive_monitor = DriveMonitor(manager)


@asynccontextmanager
async def lifespan(app: FastAPI):
    drive_monitor.start()
    yield


app = FastAPI(title="MKVConsole", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")
templates.env.filters["urlencode"] = quote


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------

class RipRequest(BaseModel):
    disc: int
    disc_title: str = ""
    disc_size_bytes: int = 0
    tmdb_candidates: list = []
    selected_title_ids: list[int] | None = None
    output_folder: str = ""
    title_filenames: dict = {}   # tid (str) → output filename
    title_sizes: dict = {}       # output filename → expected size in bytes


class ConfirmNameRequest(BaseModel):
    title: str
    year: int


class UploadRequest(BaseModel):
    movie_folder: str


class SettingsRequest(BaseModel):
    LOCAL_BASE: str
    UPLOADER_PATH: str
    REMOTE_MOVIES: str
    REMOTE_LOGS: str


# ---------------------------------------------------------------------------
# Shared context helper
# ---------------------------------------------------------------------------

async def _base_ctx(request: Request) -> dict:
    return {
        "jobs": [j.to_dict() for j in manager.all()],
        "local_folders": await manager.scan_local_folders(),
        "storage": await manager.storage_info(),
        "drives": drive_monitor.current(),
    }


# ---------------------------------------------------------------------------
# Page routes
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def root():
    return RedirectResponse(url="/jobs")


@app.get("/jobs", response_class=HTMLResponse)
async def jobs_page(request: Request):
    ctx = await _base_ctx(request)
    return templates.TemplateResponse(request, "index.html", ctx)


@app.get("/jobs/{job_id}", response_class=HTMLResponse)
async def job_detail_page(request: Request, job_id: str):
    job = manager.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    ctx = await _base_ctx(request)
    ctx["job"] = job.to_dict()
    return templates.TemplateResponse(request, "job_detail.html", ctx)


@app.get("/folders/{folder_name:path}", response_class=HTMLResponse)
async def folder_detail_page(request: Request, folder_name: str):
    folder_name = unquote(folder_name)
    for j in manager.all():
        if j.movie_folder == folder_name and j.phase in ("uploading", "complete", "error"):
            return RedirectResponse(url=f"/jobs/{j.id}")
    ctx = await _base_ctx(request)
    folder_info = next((f for f in ctx["local_folders"] if f["folder"] == folder_name), None)
    if not folder_info:
        raise HTTPException(status_code=404, detail=f"Folder not found: {folder_name}")
    ctx["folder"] = folder_info
    return templates.TemplateResponse(request, "folder_detail.html", ctx)


# ---------------------------------------------------------------------------
# API — drives
# ---------------------------------------------------------------------------

@app.get("/api/drives")
async def api_drives():
    return JSONResponse(content=drive_monitor.current())


@app.get("/api/drives/scan")
async def api_drives_scan(request: Request):
    """
    One-shot SSE: run a drive scan and stream each drive as it's found.
    Sends {"type":"drive","drive":{...}} per drive, then {"type":"done"}.
    """
    async def gen() -> AsyncGenerator[str, None]:
        async for drive in drive_monitor.scan_and_stream():
            if await request.is_disconnected():
                break
            yield f"data: {json.dumps({'type': 'drive', 'drive': drive})}\n\n"
        yield f"data: {json.dumps({'type': 'done'})}\n\n"

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/api/drives/{disc_index}/scan")
async def api_drive_scan_single(disc_index: int):
    """Scan a single drive and return its current status dict."""
    drives = await manager.scan_drives()
    drive = next((d for d in drives if d["index"] == disc_index), None)
    if drive is None:
        raise HTTPException(status_code=404, detail=f"Drive {disc_index} not found")
    return JSONResponse(content=drive)


@app.get("/api/drives/{disc_index}/load")
async def api_disc_load(request: Request, disc_index: int):
    """SSE stream for disc loading — emits progress, title, and done events."""
    async def gen() -> AsyncGenerator[str, None]:
        async for event in manager.stream_disc_load(disc_index):
            if await request.is_disconnected():
                break
            yield f"data: {json.dumps(event)}\n\n"

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/api/drives/{disc_index}/titles")
async def api_drive_titles(disc_index: int):
    """Full title scan for a specific disc — may take several minutes."""
    titles = await manager.scan_disc_titles(disc_index)
    return JSONResponse(content=titles)


@app.post("/api/drives/{disc_index}/eject")
async def api_drive_eject(disc_index: int):
    """Eject the disc in the given drive (non-fatal if drive is empty or busy)."""
    import asyncio as _asyncio
    device = f"/dev/sr{disc_index}"
    try:
        proc = await _asyncio.create_subprocess_exec(
            "eject", "-F", device,
            stdout=_asyncio.subprocess.DEVNULL,
            stderr=_asyncio.subprocess.DEVNULL,
        )
        await _asyncio.wait_for(proc.wait(), timeout=10)
    except Exception:
        pass
    manager.invalidate_scan(disc_index)
    return JSONResponse(content={"ejected": device})


@app.post("/api/drives/rescan")
async def api_drives_rescan():
    """Force an immediate full makemkvcon scan."""
    await drive_monitor.force_scan()
    return JSONResponse(content=drive_monitor.current())


@app.get("/api/drives/stream")
async def api_drives_stream(request: Request):
    """SSE stream of drive state — pushed whenever discs change."""
    async def gen() -> AsyncGenerator[str, None]:
        # Send current state immediately on connect
        yield f"data: {json.dumps(drive_monitor.current())}\n\n"
        q = drive_monitor.subscribe()
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    payload = await asyncio.wait_for(q.get(), timeout=30.0)
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            drive_monitor.unsubscribe(q)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ---------------------------------------------------------------------------
# API — storage / folders
# ---------------------------------------------------------------------------

@app.get("/api/storage")
async def api_storage():
    return JSONResponse(content=await manager.storage_info())


@app.get("/api/local-folders")
async def api_local_folders():
    return JSONResponse(content=await manager.scan_local_folders())


# ---------------------------------------------------------------------------
# API — jobs
# ---------------------------------------------------------------------------

@app.get("/api/jobs")
async def api_jobs():
    return JSONResponse(content=[j.to_dict() for j in manager.all()])


@app.get("/api/jobs/stream")
async def api_jobs_stream(request: Request):
    """SSE stream of the full job list — pushed whenever any job changes."""
    async def gen() -> AsyncGenerator[str, None]:
        # Send current state immediately on connect
        yield f"data: {json.dumps([j.to_dict() for j in manager.all()])}\n\n"
        q = manager.subscribe_jobs()
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    payload = await asyncio.wait_for(q.get(), timeout=30.0)
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            manager.unsubscribe_jobs(q)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/api/jobs/{job_id}")
async def api_job(job_id: str):
    job = manager.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return JSONResponse(content=job.to_dict())


@app.post("/api/jobs/rip", status_code=201)
async def api_start_rip(req: RipRequest):
    for j in manager.all():
        if j.disc == req.disc and j.phase in ("ripping", "awaiting_name", "renaming"):
            raise HTTPException(
                status_code=409,
                detail=f"Drive {req.disc} already has an active job ({j.id})"
            )
    job = await manager.create_rip_job(
        disc=req.disc,
        disc_title=req.disc_title,
        disc_size_bytes=req.disc_size_bytes,
        tmdb_candidates=req.tmdb_candidates,
        selected_title_ids=req.selected_title_ids,
        output_folder=req.output_folder,
        title_filenames=req.title_filenames,
        title_sizes=req.title_sizes,
    )
    # Push updated drive state (busy flag) to all SSE subscribers immediately
    drive_monitor._broadcast()
    return JSONResponse(content=job.to_dict(), status_code=201)


@app.post("/api/jobs/upload", status_code=201)
async def api_start_upload(req: UploadRequest):
    for j in manager.all():
        if j.movie_folder == req.movie_folder and j.phase in ("uploading", "renaming"):
            raise HTTPException(
                status_code=409,
                detail=f"Upload already running for '{req.movie_folder}' ({j.id})"
            )
    job = await manager.create_upload_job(req.movie_folder)
    return JSONResponse(content=job.to_dict(), status_code=201)


@app.post("/api/jobs/{job_id}/confirm")
async def api_confirm_name(job_id: str, req: ConfirmNameRequest):
    err = await manager.confirm_name(job_id, req.title, req.year)
    if err:
        raise HTTPException(status_code=400, detail=err)
    return JSONResponse(content=manager.get(job_id).to_dict())


@app.delete("/api/jobs/{job_id}", status_code=204)
async def api_delete_job(job_id: str):
    job = manager.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.phase not in ("complete", "error"):
        raise HTTPException(status_code=409, detail="Cannot remove an active job")
    manager.remove(job_id)


@app.get("/api/jobs/{job_id}/log")
async def api_job_log(job_id: str):
    from pathlib import Path
    job = manager.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    log_path = Path(job.log_file)
    if not log_path.exists():
        raise HTTPException(status_code=404, detail="Log not found")
    return PlainTextResponse(log_path.read_text(errors="replace"))


@app.get("/api/jobs/{job_id}/stream")
async def api_job_stream(request: Request, job_id: str):
    job = manager.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    async def event_generator() -> AsyncGenerator[str, None]:
        history = await manager.read_progress_history(job)
        for line in history:
            yield f"data: {line}\n\n"
        yield f"data: STATE:{json.dumps(job.to_dict())}\n\n"
        queue = job.subscribe()
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    line = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {line}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            job.unsubscribe(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

@app.get("/settings", response_class=HTMLResponse)
async def settings_page(request: Request):
    ctx = await _base_ctx(request)
    ctx["settings"] = get_settings()
    return templates.TemplateResponse(request, "settings.html", ctx)


@app.get("/api/settings")
async def api_get_settings():
    return JSONResponse(content=get_settings())


@app.post("/api/settings")
async def api_save_settings(req: SettingsRequest):
    save_settings(req.model_dump())
    return JSONResponse(content=get_settings())
