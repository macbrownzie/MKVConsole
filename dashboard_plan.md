# MKVConsole Dashboard — Architecture Plan

## Purpose

Replace the terminal TUI (`mkv_console.py`) with a persistent web dashboard that:
- Manages multiple simultaneous rip jobs across both optical drives
- Tracks each movie end-to-end: detect → rip → upload
- Shows per-file progress bars with two-phase colour coding (rip=green, upload=yellow)
- Can be left running in a browser tab; survives SSH disconnects

---

## Technology Stack

| Layer | Choice | Rationale |
|-------|--------|-----------|
| Backend | FastAPI + uvicorn | Python (consistent with pipeline), excellent SSE, async |
| Templating | Jinja2 | Server-side HTML; avoids a JS build step |
| Frontend | Bootstrap 5 + HTMX | Responsive UI + live updates without a JS framework |
| Realtime | Server-Sent Events (SSE) | One-way server→browser push; simpler than WebSocket |
| Container | Docker + docker-compose | Isolated, portable, easy volume mounts |

---

## What Lives in the Container vs the Host

The container is intentionally thin. Heavy tools stay on the host and are
mounted read-only so there is no licence/auth duplication.

| Tool | Where | Mount |
|------|-------|-------|
| makemkvcon binary | Host `/usr/bin/makemkvcon` | `:ro` into container |
| MakeMKV licence | Host `~/.MakeMKV/` | `:ro` into container |
| dropbox_uploader.sh | Host `~/dropbox_uploader.sh` | `:ro` into container |
| Dropbox OAuth token | Host `~/.dropbox_uploader` | `:ro` into container |
| `/data/MakeMKV/` | Host | `rw` — rip output, logs, progress files |
| `/dev/sr0`, `/dev/sr1` | Host devices | `devices:` block |

The Dockerfile only needs: `python:3.12-slim` + `bash curl jq` + `pip install fastapi uvicorn jinja2 aiofiles`.

---

## Directory Structure

```
Dashboard/
  docker-compose.yml
  Dockerfile
  app/
    main.py            # FastAPI app: routes, SSE, job dispatch
    jobs.py            # JobManager: subprocess lifecycle, state, progress file tailing
    templates/
      base.html        # Bootstrap 5 shell: navbar, sidebar, main panel slot
      index.html       # Extends base: drive scan results + job list
      job_detail.html  # Extends base: per-file bars, log panel, action buttons
    static/
      app.js           # SSE client: connects to /jobs/{id}/stream, patches DOM
      app.css          # Minimal custom styles (progress bar colours)
```

---

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/` | Dashboard home (redirect to `/jobs`) |
| GET | `/jobs` | Job list page |
| GET | `/jobs/{id}` | Job detail page |
| GET | `/api/drives` | Scan drives via `makemkvcon -r info disc:0`; return disc list JSON |
| GET | `/api/local-movies` | List subdirs of `/data/MakeMKV` that contain `.mkv` files |
| POST | `/api/jobs/encode` | Create + start an encode job |
| POST | `/api/jobs/upload` | Create + start an upload job |
| GET | `/api/jobs` | All jobs as JSON |
| GET | `/api/jobs/{id}` | Single job status JSON |
| GET | `/api/jobs/{id}/stream` | SSE stream of raw progress events for this job |
| DELETE | `/api/jobs/{id}` | Remove a completed/failed job |

### POST `/api/jobs/encode` body
```json
{
  "disc": 0,
  "title": "Glass",
  "year": 2019,
  "title_no": "all"
}
```

### POST `/api/jobs/upload` body
```json
{
  "movie_folder": "Glass (2019)"
}
```

---

## Job Model

```python
class Job:
    id: str              # uuid4 short
    movie_folder: str    # "Glass (2019)"
    phase: str           # detecting | ripping | rip_complete | uploading | complete | error
    titles: dict         # filename → {rip_pct, upload_pct, upload_done}
    rip_total: int       # 0–100 overall rip from PRGV
    log_file: str        # /data/MakeMKV/rip_logs/Glass (2019).log
    progress_file: str   # /data/MakeMKV/rip_logs/.rip_progress (or per-job variant)
    pid: int | None      # subprocess PID
    started_at: datetime
    error: str | None
```

**Note on multiple simultaneous jobs:** each job needs its own progress file so
their event streams don't collide. Naming: `.rip_progress_<job_id>`.
The `rip_and_upload.sh` script accepts a `--progress-file` override for this.

---

## UI Design

### Sidebar (persistent across all pages)
- App title "MKVConsole"
- `[Scan Drives]` button → calls `/api/drives`, shows modal with disc list + Encode buttons
- Job list: one entry per job, showing:
  - Movie title
  - Phase badge (Ripping / Uploading / Complete / Error)
  - Mini overall progress bar

### Main Panel — Job Detail
```
┌────────────────────────────────────────────────────────────┐
│  Glass (2019)                              [Ripping]       │
├────────────────────────────────────────────────────────────┤
│  Glass_t01.mkv  [████████████████████████████████] 100%   │  ← green (rip done)
│  Glass_t02.mkv  [████████████░░░░░░░░░░░░░░░░░░░░]  41%   │  ← yellow (uploading)
│  Glass_t03.mkv  [████░░░░░░░░░░░░░░░░░░░░░░░░░░░░]  12%   │  ← green (ripping)
│  Glass_t04.mkv  [░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░]   0%   │  ← pending
├────────────────────────────────────────────────────────────┤
│  Overall  [████████████░░░░░░░░░░░░░░░░░░░░░░░░░░]  35%   │
│  Elapsed 0:22:11   ETA 0:40:55                             │
├────────────────────────────────────────────────────────────┤
│  [Start Upload]    [View Full Log]                         │
├────────────────────────────────────────────────────────────┤
│  Log (newest first)                                        │
│  2026-03-31T04:14:39Z - Saving Glass_t01.mkv               │
│  2026-03-31T04:10:12Z - Opening disc:0                     │
│  ...                                                       │
└────────────────────────────────────────────────────────────┘
```

### Progress Bar Colours
- **Green** (`#198754` Bootstrap success): rip phase fill
- **Yellow** (`#ffc107` Bootstrap warning): upload phase fill (overwrites green)
- **Grey** (`#dee2e6`): unfilled portion
- Both phases use the same bar element; colour changes when upload starts

---

## SSE Stream Format

`GET /jobs/{id}/stream` returns `text/event-stream`.

Each event is a raw progress line from the progress file, relayed as-is:
```
data: PRGT:0,"Glass_t01.mkv"\n\n
data: PRGV:1234,5678,65536\n\n
data: UPLD_START:Glass_t01.mkv\n\n
data: UPLD_PROG:Glass_t01.mkv,42\n\n
```

The browser JS (and `jobs.py` in-memory state) both parse the same protocol,
keeping the event format as the single source of truth.

---

## Docker Compose

```yaml
services:
  mkvconsole:
    build: .
    ports:
      - "8080:8080"
    volumes:
      - /data/MakeMKV:/data/MakeMKV
      - /home/abrown/.MakeMKV:/root/.MakeMKV:ro
      - /home/abrown/dropbox_uploader.sh:/usr/local/bin/dropbox_uploader.sh:ro
      - /home/abrown/.dropbox_uploader:/root/.dropbox_uploader:ro
    devices:
      - /dev/sr0:/dev/sr0
      - /dev/sr1:/dev/sr1
    restart: unless-stopped
```

**Note:** `makemkvcon` is expected to be installed on the host and accessible
inside the container. Two options:
1. Mount host binary: `- /usr/bin/makemkvcon:/usr/bin/makemkvcon:ro`
   (works if host and container libc are compatible — both Debian/Ubuntu)
2. Install in Dockerfile via makemkv-oss + makemkv-bin `.deb` packages

Decision deferred — verify host binary mount works first (option 1); fall back
to option 2 if libc mismatch causes issues.

---

## Integration with Existing Scripts

The dashboard **calls** `rip_and_upload.sh` subcommands as subprocesses rather
than reimplementing the rip/upload logic. This means:

- All progress file writes already work (`rip_and_upload.sh` handles them)
- `rip_and_upload.sh` needs a `--progress-file` flag so multiple jobs can have
  separate progress files (currently hardcoded to `.rip_progress`)
- The dashboard reads the progress file and relays events over SSE

`mkv_console.py` is **superseded** by this dashboard and can be archived once
the dashboard is working.

---

## Implementation Order

1. Dockerfile + docker-compose (confirm container starts, mounts work)
2. FastAPI skeleton + `/api/drives` (confirm makemkvcon runs in container)
3. Job model + JobManager (in-memory, no persistence yet)
4. Encode job: spawn `rip_and_upload.sh rip`, tail progress file, SSE relay
5. Bootstrap UI: sidebar + job detail page, SSE client in `app.js`
6. Upload job: spawn `rip_and_upload.sh upload`, tail progress file, SSE relay
7. Scan drives modal + Encode trigger flow
8. Job persistence (JSON file so restart doesn't lose job history)
9. Polish: error states, log viewer, multiple simultaneous jobs

---

## Open Questions / Decisions Deferred

- **Job persistence:** in-memory is fine for v1; add JSON file persistence in v2
- **makemkvcon in container:** try host binary mount first
- **Per-job progress files:** requires `--progress-file` flag in `rip_and_upload.sh`
- **Auth/security:** no auth for v1 (LAN-only); add basic auth in v2 if needed
- **Multiple encodes simultaneously:** the pipeline script uses a shared state file
  (`.rip_state.env`). Multiple simultaneous encodes need per-job state files too.
  Address when implementing multi-job support.
