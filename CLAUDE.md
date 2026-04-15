# MKVConsole — Claude Context

This project is a **web-based dashboard** for managing the MakeMKV Blu-ray rip and
Dropbox upload pipeline. It replaces the terminal TUI (`mkv_console.py`) with a
persistent, multi-job browser interface.

Read `dashboard_plan.md` for the full architecture before making any changes.

---

## Project Layout

```
MKVConsole/
  CLAUDE.md            ← this file
  dashboard_plan.md    ← architecture spec (read first)
  Dashboard/           ← Docker project (source of truth)
    docker-compose.yml
    Dockerfile
    app/
      main.py          ← FastAPI routes + SSE
      jobs.py          ← job manager (subprocess tracking)
      templates/
        base.html      ← Bootstrap layout + sidebar
        index.html     ← main dashboard view
      static/
        app.js         ← SSE connection handling
        app.css        ← custom styles
```

---

## Host Machine Context

| Item | Path |
|------|------|
| Pipeline scripts | `/data/MakeMKV/Scripts/` |
| Rip output | `/data/MakeMKV/<Movie Title (Year)>/` |
| Rip logs + state | `/data/MakeMKV/rip_logs/` |
| Progress file | `/data/MakeMKV/rip_logs/.rip_progress` |
| Pipeline config | `~/.config/media_pipeline.conf` |
| makemkvcon licence | `~/.MakeMKV/settings.conf` |
| Dropbox uploader | `~/dropbox_uploader.sh` |
| Dropbox auth | `~/.dropbox_uploader` |
| Optical drives | `/dev/sr0`, `/dev/sr1` |

---

## Progress Event Protocol

`rip_and_upload.sh` writes these to the progress file; the dashboard reads them via SSE.

```
PRGT:<n>,"<filename>"       new title being ripped
PRGV:<cur>,<tot>,<max>      rip progress values
DONE:<exit_code>            rip subprocess finished
UPLD_PRE:<filename>         file known pre-upload (rip already 100%)
UPLD_START:<filename>       upload started for file
UPLD_PROG:<filename>,<pct>  upload chunk progress 0–100
UPLD_DONE:<filename>        file upload complete
UPLD_ALL_DONE:<exit_code>   all uploads + log trigger complete
```

---

## Related Projects

- **MovieMerge** (`../MovieMerge/`) — movie library naming standard (`movie_naming.md`)
  and the existing pipeline scripts (`rip_and_upload.sh`, `mkv_console.py`).
  The dashboard calls the same underlying tools but does not live in that project.
