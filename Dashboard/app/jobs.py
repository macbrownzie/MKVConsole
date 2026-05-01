"""
Job manager: rip → confirm-name → rename → eject → upload pipeline.

Workflow:
  1. scan_drives()        — makemkvcon info, TMDB lookup, space estimate
  2. create_rip_job(disc) — rips to /data/MakeMKV/sr{disc}/
  3. confirm_name(id, title, year) — renames dir, ejects disc, starts upload
"""

import asyncio
import fcntl
import json
import os
import re
import shutil
import uuid
from datetime import datetime
from pathlib import Path
from typing import Optional
from urllib.parse import quote
from urllib.request import urlopen
from urllib.error import URLError

# Linux CDROM ioctl constants — instant, read-only disc-presence check
_CDROM_DRIVE_STATUS = 0x5326
_CDS_DISC_OK = 4
_WATCHED_DEVICES = ["/dev/sr0", "/dev/sr1"]


def _disc_present(device: str) -> bool:
    """
    Non-blocking ioctl status query.  Safe to call while a drive is idle.
    Never called for drives that have an active rip job in progress.
    """
    try:
        fd = os.open(device, os.O_RDONLY | os.O_NONBLOCK)
        try:
            return fcntl.ioctl(fd, _CDROM_DRIVE_STATUS, 0) == _CDS_DISC_OK
        finally:
            os.close(fd)
    except OSError:
        return False

_CONF_PATH = Path.home() / ".config" / "media_pipeline.conf"
_CONF_DEFAULTS = {
    "LOCAL_BASE":     "/data/MakeMKV",
    "UPLOADER_PATH":  "/usr/local/bin/dropbox_uploader.sh",
    "REMOTE_MOVIES":  "/nas/media/new/movies",
    "REMOTE_LOGS":    "/nas/media/encoder_logs",
}


def _read_bdmv_metadata_sync(disc_index: int) -> dict:
    """
    Mount /dev/sr{disc_index} read-only and extract two things:
      "names":  {mpls_filename: title_name}  — from bdmt_*.xml (studios that include it)
      "clips":  {mpls_filename: [stream_filename, ...]}  — parsed from MPLS binary files

    Returns {"names": {}, "clips": {}} on any error or missing data.
    """
    import struct
    import subprocess
    import xml.etree.ElementTree as ET

    device = f"/dev/sr{disc_index}"
    mnt = f"/tmp/_bdmv_{disc_index}"
    os.makedirs(mnt, exist_ok=True)
    result: dict = {"names": {}, "clips": {}}

    try:
        r = subprocess.run(["mount", "-o", "ro", device, mnt],
                           capture_output=True, timeout=15)
        if r.returncode != 0:
            return result

        try:
            bdmv = Path(mnt) / "BDMV"

            # ── 1. MPLS clip references ──────────────────────────────────
            playlist_dir = bdmv / "PLAYLIST"
            if playlist_dir.exists():
                for mpls_path in sorted(playlist_dir.glob("*.mpls"))[:30]:
                    try:
                        data = mpls_path.read_bytes()
                        if data[:4] != b'MPLS':
                            continue
                        playlist_off = struct.unpack_from('>I', data, 8)[0]
                        n_items = struct.unpack_from('>H', data, playlist_off + 6)[0]
                        clips, pos = [], playlist_off + 10
                        for _ in range(n_items):
                            if pos + 11 > len(data):
                                break
                            item_len = struct.unpack_from('>H', data, pos)[0]
                            clip = (data[pos+2:pos+7].decode('ascii', errors='replace').strip()
                                    + "."
                                    + data[pos+7:pos+11].decode('ascii', errors='replace').strip().lower())
                            clips.append(clip)
                            pos += 2 + item_len
                        if clips:
                            result["clips"][mpls_path.name] = clips
                    except Exception:
                        pass

            # ── 2. Human-readable names from bdmt XML ───────────────────
            meta_dl = bdmv / "META" / "DL"
            if meta_dl.exists():
                candidates = (list(meta_dl.glob("bdmt_eng.xml"))
                              or list(meta_dl.glob("bdmt_*.xml")))
                if candidates:
                    tree = ET.parse(str(candidates[0]))
                    root = tree.getroot()
                    for el in root.iter():
                        if "}" in el.tag:
                            el.tag = el.tag.split("}", 1)[1]
                    for title_el in root.iter("title"):
                        name_el = title_el.find("name")
                        if name_el is None or not (name_el.text or "").strip():
                            continue
                        name = name_el.text.strip()
                        raw_id = (title_el.get("id") or title_el.get("titleId") or "").strip()
                        if not raw_id:
                            num_el = title_el.find("titleNumber")
                            raw_id = (num_el.text or "").strip() if num_el is not None else ""
                        if not raw_id:
                            continue
                        digits = ""
                        for ch in raw_id:
                            if ch.isdigit():
                                digits += ch
                            elif digits:
                                break
                        if digits:
                            result["names"][f"{int(digits):05d}.mpls"] = name

        finally:
            subprocess.run(["umount", mnt], capture_output=True, timeout=10)

    except Exception:
        pass
    finally:
        try:
            os.rmdir(mnt)
        except OSError:
            pass

    return result

# Loaded lazily from ~/.config/media_pipeline.conf; cleared on save.
_pipeline_conf: Optional[dict] = None


def _load_conf() -> dict:
    global _pipeline_conf
    if _pipeline_conf is not None:
        return _pipeline_conf
    conf: dict = {}
    if _CONF_PATH.exists():
        for line in _CONF_PATH.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, val = line.partition("=")
            conf[key.strip()] = val.strip().strip('"')
    _pipeline_conf = conf
    return conf


def _invalidate_conf():
    global _pipeline_conf
    _pipeline_conf = None


def _conf(key: str, default: str = "") -> str:
    return _load_conf().get(key, _CONF_DEFAULTS.get(key, default))


def _local_base() -> Path:
    return Path(_conf("LOCAL_BASE", "/data/MakeMKV"))


def _progress_dir() -> Path:
    return _local_base() / "rip_logs"


def _uploader_path() -> Path:
    return Path(_conf("UPLOADER_PATH", "/usr/local/bin/dropbox_uploader.sh"))


def _remote_movies() -> str:
    return _conf("REMOTE_MOVIES", "/nas/media/new/movies")


def _remote_logs() -> str:
    return _conf("REMOTE_LOGS", "/nas/media/new/logs")


def _tmdb_key() -> str:
    return _conf("TMDB_API_KEY", "")


def get_settings() -> dict:
    """Return current editable settings, merging conf file with defaults."""
    conf = _load_conf()
    return {k: conf.get(k, v) for k, v in _CONF_DEFAULTS.items()}


def save_settings(data: dict):
    """Persist editable settings to media_pipeline.conf, preserving other keys."""
    _CONF_PATH.parent.mkdir(parents=True, exist_ok=True)
    # Read existing lines to preserve comments and unknown keys
    existing: list[str] = []
    if _CONF_PATH.exists():
        existing = _CONF_PATH.read_text().splitlines()

    # Build a map of which keys we've already written
    written: set[str] = set()
    out_lines: list[str] = []
    for line in existing:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.partition("=")[0].strip()
            if key in data:
                out_lines.append(f"{key}={data[key]}")
                written.add(key)
                continue
        out_lines.append(line)

    # Append any new keys not already in the file
    for key, val in data.items():
        if key not in written:
            out_lines.append(f"{key}={val}")

    _CONF_PATH.write_text("\n".join(out_lines) + "\n")
    _invalidate_conf()


# ---------------------------------------------------------------------------
# Title / job state
# ---------------------------------------------------------------------------

class TitleState:
    def __init__(self):
        self.rip_pct: int = 0
        self.upload_pct: int = 0
        self.upload_done: bool = False

    def to_dict(self) -> dict:
        return {
            "rip_pct": self.rip_pct,
            "upload_pct": self.upload_pct,
            "upload_done": self.upload_done,
        }


class Job:
    def __init__(self, disc: int):
        self.id: str = uuid.uuid4().hex[:8]
        self.disc: int = disc
        self.device: str = f"/dev/sr{disc}"
        self.temp_dir: str = str(_local_base() / f"sr{disc}")
        self.movie_folder: str = ""          # "Glass (2019)" — set after confirm
        self.phase: str = "ripping"
        self.titles: dict[str, TitleState] = {}
        self.rip_total: int = 0
        self._current_title: Optional[str] = None
        self._completed_titles: int = 0
        self.disc_title: str = ""            # raw disc label e.g. "GLASS"
        self.disc_size_bytes: int = 0        # estimated from makemkvcon info
        self.tmdb_candidates: list[dict] = []
        self.output_folder: str = ""         # pre-set folder name from UI (optional)
        self.title_filenames: dict[int, str] = {}  # tid → expected output filename
        self.title_sizes: dict[str, int] = {}      # output filename → expected size bytes
        self.log_file: str = str(_progress_dir() / f"sr{disc}_{uuid.uuid4().hex[:4]}.log")
        self.progress_file: str = str(_progress_dir() / f".rip_progress_{self.id}")
        self.pid: Optional[int] = None
        self.started_at: datetime = datetime.utcnow()
        self.error: Optional[str] = None
        self._subscribers: list[asyncio.Queue] = []
        self._task: Optional[asyncio.Task] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "disc": self.disc,
            "device": self.device,
            "temp_dir": self.temp_dir,
            "movie_folder": self.movie_folder,
            "phase": self.phase,
            "titles": {n: t.to_dict() for n, t in self.titles.items()},
            "rip_total": self.rip_total,
            "overall_pct": self._overall_pct(),
            "disc_title": self.disc_title,
            "disc_size_bytes": self.disc_size_bytes,
            "tmdb_candidates": self.tmdb_candidates,
            "output_folder": self.output_folder,
            "title_filenames": self.title_filenames,
            "title_sizes": self.title_sizes,
            "log_file": self.log_file,
            "pid": self.pid,
            "started_at": self.started_at.isoformat(),
            "error": self.error,
        }

    def _overall_pct(self) -> int:
        if not self.titles:
            return self.rip_total
        total = 0
        for t in self.titles.values():
            if t.upload_done:
                total += 100
            elif t.upload_pct > 0:
                total += 50 + t.upload_pct // 2
            else:
                total += t.rip_pct // 2
        pct = total // len(self.titles)
        # Cap at 99 until UPLD_ALL_DONE fires — the log upload runs after all
        # file UPLD_DONEs and would otherwise show 100% while still in progress.
        if self.phase == "uploading" and pct >= 100:
            return 99
        return pct

    def apply_event(self, line: str):
        line = line.strip()
        if not line:
            return

        if line.startswith("FILE_START:"):
            filename = line[11:].strip()
            if self._current_title and self._current_title in self.titles:
                self.titles[self._current_title].rip_pct = 100
                self._completed_titles += 1
            self._current_title = filename
            if filename not in self.titles:
                self.titles[filename] = TitleState()
            self.phase = "ripping"

        elif line.startswith("PRGT:"):
            parts = line[5:].split(",", 1)
            if len(parts) == 2:
                filename = parts[1].strip('"')
                if self._current_title and self._current_title in self.titles:
                    self.titles[self._current_title].rip_pct = 100
                    self._completed_titles += 1
                self._current_title = filename
                if filename not in self.titles:
                    self.titles[filename] = TitleState()
                self.phase = "ripping"

        elif line.startswith("PRGV:"):
            parts = line[5:].split(",")
            if len(parts) == 3 and self._current_title:
                try:
                    cur, _tot, max_ = int(parts[0]), int(parts[1]), int(parts[2])
                    if max_ > 0:
                        pct = min(100, int(cur * 100 / max_))
                        self.titles[self._current_title].rip_pct = pct
                        self._update_rip_total()
                except (ValueError, KeyError):
                    pass

        elif line.startswith("DONE:"):
            code = line[5:].strip()
            if code == "0":
                for t in self.titles.values():
                    t.rip_pct = 100
                self.rip_total = 100
                # Phase transition (ripping→renaming→uploading) is handled
                # automatically by _run_rip; no user confirmation needed.
            else:
                self.phase = "error"
                self.error = f"Rip failed with exit code {code}"

        elif line.startswith("UPLD_PRE:"):
            filename = line[9:].strip()
            if filename not in self.titles:
                self.titles[filename] = TitleState()
            self.titles[filename].rip_pct = 100

        elif line.startswith("UPLD_START:"):
            filename = line[11:].strip()
            if filename not in self.titles:
                self.titles[filename] = TitleState()
            self.phase = "uploading"

        elif line.startswith("UPLD_PROG:"):
            rest = line[10:].strip()
            idx = rest.rfind(",")
            if idx != -1:
                filename, pct_str = rest[:idx], rest[idx + 1:]
                try:
                    if filename not in self.titles:
                        self.titles[filename] = TitleState()
                    self.titles[filename].upload_pct = int(pct_str)
                except ValueError:
                    pass

        elif line.startswith("UPLD_DONE:"):
            filename = line[10:].strip()
            if filename not in self.titles:
                self.titles[filename] = TitleState()
            self.titles[filename].upload_done = True
            self.titles[filename].upload_pct = 100

        elif line.startswith("UPLD_ALL_DONE:"):
            code = line[14:].strip()
            if code == "0":
                self.phase = "complete"
                for t in self.titles.values():
                    t.upload_done = True
                    t.upload_pct = 100
            else:
                self.phase = "error"
                self.error = f"Upload failed with exit code {code}"

    def _update_rip_total(self):
        if not self.titles:
            return
        self.rip_total = sum(t.rip_pct for t in self.titles.values()) // len(self.titles)

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=256)
        self._subscribers.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        try:
            self._subscribers.remove(q)
        except ValueError:
            pass

    def broadcast(self, line: str):
        for q in self._subscribers:
            try:
                q.put_nowait(line)
            except asyncio.QueueFull:
                pass


# ---------------------------------------------------------------------------
# Per-drive scan state
# ---------------------------------------------------------------------------

class _DiscScanState:
    """
    Per-drive scan state: lock, phase, replay log, and pub/sub for multi-client streaming.

    phase:
      "idle"     — no scan running, no cached result
      "scanning" — makemkvcon is running; replay_log accumulates events
      "ready"    — scan complete; cached_result holds the done event payload
    """
    def __init__(self):
        self.lock = asyncio.Lock()
        self.phase: str = "idle"
        self.cached_result: Optional[dict] = None
        self.replay_log: list[dict] = []
        self._subscribers: list[asyncio.Queue] = []

    def broadcast(self, event: dict) -> dict:
        """Record event in replay log, push to all active subscribers, return event."""
        idx = len(self.replay_log)
        self.replay_log.append(event)
        for q in list(self._subscribers):
            try:
                q.put_nowait((idx, event))
            except asyncio.QueueFull:
                pass
        return event

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=512)
        self._subscribers.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        try:
            self._subscribers.remove(q)
        except ValueError:
            pass

    def close_subscribers(self):
        """Signal all waiting subscribers that the scan ended."""
        for q in list(self._subscribers):
            try:
                q.put_nowait(None)
            except asyncio.QueueFull:
                pass

    def reset(self):
        """Clear cached state and wake any waiting subscribers."""
        self.phase = "idle"
        self.cached_result = None
        self.replay_log.clear()
        self.close_subscribers()
        self._subscribers.clear()


# ---------------------------------------------------------------------------
# Job Manager
# ---------------------------------------------------------------------------

class JobManager:
    def __init__(self):
        self.jobs: dict[str, Job] = {}
        # Per-drive scan state (indexed by disc_index, i.e. 0 for /dev/sr0)
        self._scanners: dict[int, _DiscScanState] = {
            i: _DiscScanState() for i in range(len(_WATCHED_DEVICES))
        }
        self._job_subscribers: list[asyncio.Queue] = []

    def get(self, job_id: str) -> Optional[Job]:
        return self.jobs.get(job_id)

    def all(self) -> list[Job]:
        return list(self.jobs.values())

    def remove(self, job_id: str):
        job = self.jobs.pop(job_id, None)
        if job and job._task and not job._task.done():
            job._task.cancel()
        self.broadcast_jobs()

    def invalidate_scan(self, disc_index: int):
        """Clear cached scan result for a drive (call when disc is ejected)."""
        scanner = self._scanners.get(disc_index)
        if scanner:
            scanner.reset()

    # ------------------------------------------------------------------
    # Global job-list pub/sub (drives the live dashboard stream)
    # ------------------------------------------------------------------

    def subscribe_jobs(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=64)
        self._job_subscribers.append(q)
        return q

    def unsubscribe_jobs(self, q: asyncio.Queue):
        try:
            self._job_subscribers.remove(q)
        except ValueError:
            pass

    def broadcast_jobs(self):
        """Push the current serialised job list to every dashboard subscriber."""
        payload = json.dumps([j.to_dict() for j in self.jobs.values()])
        for q in list(self._job_subscribers):
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass

    async def _join_scan(self, disc_index: int):
        """
        Async generator — subscribe to an in-progress or completed scan.

        Replays history from replay_log, then yields live events from the
        subscriber queue until the scan ends (None sentinel).
        """
        scanner = self._scanners[disc_index]
        q = scanner.subscribe()
        try:
            # Snapshot the replay count AFTER subscribing so we don't miss events
            # that arrive between subscribe() and iteration start.
            replay_count = len(scanner.replay_log)
            for event in scanner.replay_log[:replay_count]:
                yield event
            # Drain queue, skipping events already covered by the replay snapshot
            while True:
                try:
                    item = await asyncio.wait_for(q.get(), timeout=30)
                    if item is None:
                        return
                    idx, event = item
                    if idx < replay_count:
                        continue   # already sent via replay
                    yield event
                except asyncio.TimeoutError:
                    pass   # keepalive handled by the SSE layer; just loop
        finally:
            scanner.unsubscribe(q)

    # ------------------------------------------------------------------
    # Drive scanning
    # ------------------------------------------------------------------

    async def scan_drives(self) -> list[dict]:
        """
        Quick drive scan — three layers:
          1. CDROM_DRIVE_STATUS ioctl  — instant kernel call, no I/O, detects disc presence
          2. blkid per-device          — reads disc label (2 s timeout; skipped if no disc)
          3. makemkvcon --noscan       — gets drive model names (no disc scanning)
        """
        import fcntl as _fcntl
        CDROM_DRIVE_STATUS = 0x5326
        CDS_DISC_OK = 4

        # ── Step 1: disc presence via ioctl (no I/O, instant) ─────────────────
        disc_info: dict[str, dict] = {}
        for device in _WATCHED_DEVICES:
            try:
                with open(device, "rb") as f:
                    status = _fcntl.ioctl(f.fileno(), CDROM_DRIVE_STATUS)
                disc_info[device] = {"has_disc": status == CDS_DISC_OK, "disc_title": ""}
            except Exception:
                disc_info[device] = {"has_disc": False, "disc_title": ""}

        # ── Step 2: disc label via blkid, per-device with 2 s timeout ─────────
        for device in _WATCHED_DEVICES:
            if not disc_info[device]["has_disc"]:
                continue
            try:
                proc = await asyncio.create_subprocess_exec(
                    "blkid", device,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=2)
                for part in stdout.decode(errors="replace").split():
                    if part.startswith("LABEL="):
                        disc_info[device]["disc_title"] = part[6:].strip('"')
                        break
            except Exception:
                pass  # label stays blank; disc presence already confirmed by ioctl

        # ── Step 3: drive model names via makemkvcon --noscan ─────────────────
        drive_names: dict[str, str] = {}
        try:
            proc = await asyncio.create_subprocess_exec(
                "makemkvcon", "-r", "--noscan", "info", "disc:0",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=8)
            for line in stdout.decode(errors="replace").splitlines():
                if not line.startswith("DRV:"):
                    continue
                parts = line[4:].split(",", 4)
                if len(parts) < 5:
                    continue
                fields = _parse_quoted_csv(parts[4])
                if len(fields) >= 3 and fields[2] in _WATCHED_DEVICES and fields[0]:
                    drive_names[fields[2]] = fields[0]
        except Exception:
            pass

        free = await self.storage_free_bytes()
        actively_ripping: set[int] = {
            j.disc for j in self.jobs.values() if j.phase == "ripping"
        }

        drives = []
        for device in _WATCHED_DEVICES:
            idx = int(device.replace("/dev/sr", ""))
            info = disc_info.get(device, {})

            if idx in actively_ripping:
                has_disc, disc_title = True, ""
            else:
                has_disc = info.get("has_disc", False)
                disc_title = info.get("disc_title", "")

            tmdb = await _tmdb_search(disc_title) if (has_disc and disc_title) else []
            drives.append({
                "index": idx,
                "drive_name": drive_names.get(device, ""),
                "disc_title": disc_title,
                "device": device,
                "has_disc": has_disc,
                "busy": idx in actively_ripping,
                "size_bytes": 0,
                "size_human": "—",
                "free_bytes": free,
                "enough_space": True,
                "tmdb_candidates": tmdb,
            })

        return sorted(drives, key=lambda d: d["index"])

    async def stream_disc_load(self, disc_index: int):
        """
        Async generator — streams disc scan progress/done events to one SSE client.

        Three cases handled transparently:
          ready    — return cached done event immediately (no re-scan)
          scanning — subscribe to the live broadcast + replay history
          idle     — acquire lock, run makemkvcon, broadcast + cache results
        """
        if disc_index not in self._scanners:
            self._scanners[disc_index] = _DiscScanState()
        scanner = self._scanners[disc_index]

        device = f"/dev/sr{disc_index}"
        if device not in _WATCHED_DEVICES:
            return

        # ── Case 1: cached result available ─────────────────────────────────
        if scanner.phase == "ready":
            yield {"type": "progress", "pct": 100}
            yield {"type": "label", "label": "Disc loaded."}
            yield scanner.cached_result
            return

        # ── Case 2: scan already running — subscribe to live stream ─────────
        if scanner.phase == "scanning":
            async for event in self._join_scan(disc_index):
                yield event
            return

        # ── Case 3: start new scan ───────────────────────────────────────────
        # Guard against simultaneous idle→scanning race from two requests
        if scanner.lock.locked():
            await asyncio.sleep(0.05)
            async for event in self._join_scan(disc_index):
                yield event
            return

        async with scanner.lock:
            # Re-check phase after lock acquisition
            if scanner.phase == "ready":
                yield {"type": "progress", "pct": 100}
                yield {"type": "label", "label": "Disc loaded."}
                yield scanner.cached_result
                return
            if scanner.phase == "scanning":
                async for event in self._join_scan(disc_index):
                    yield event
                return

            # Refuse to probe a drive that is actively ripping
            busy = {j.disc for j in self.jobs.values() if j.phase == "ripping"}
            if disc_index in busy:
                yield {"type": "error", "message": "Drive is busy — encode in progress"}
                return

            scanner.phase = "scanning"
            scanner.replay_log.clear()

            # Read disc metadata (BDMV): playlist names + MPLS clip references.
            # Capped at 30 MPLS files and 15 s total — obfuscated discs can have hundreds
            # of playlists and seeking through all of them causes excessive drive grinding.
            try:
                bdmv = await asyncio.wait_for(
                    asyncio.get_event_loop().run_in_executor(None, _read_bdmv_metadata_sync, disc_index),
                    timeout=15.0,
                )
            except (asyncio.TimeoutError, Exception):
                bdmv = {"names": {}, "clips": {}}
            bdmv_names: dict[str, str] = bdmv["names"]
            bdmv_clips: dict[str, list] = bdmv["clips"]

            proc = await asyncio.create_subprocess_exec(
                "stdbuf", "-oL",
                "makemkvcon", "-r", "info", f"dev:{device}",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )

            titles: dict[int, dict] = {}
            streams: dict[int, dict[int, dict]] = {}
            disc_title = ""
            last_pct = -1

            def _make_title(tid: int, fname: str = "") -> dict:
                return {"id": tid, "filename": fname, "output_filename": "", "bdmv_name": "", "clips": [],
                        "size_bytes": 0, "size_human": "—", "duration": "",
                        "chapters": 0, "streams": [], "recommended": False,
                        "main_feature": False, "segments": []}

            def _build_streams(tid: int) -> list:
                return [
                    {k: v for k, v in s.items() if v}
                    for s in streams.get(tid, {}).values()
                    if s.get("type")
                ]

            yield scanner.broadcast({"type": "label", "label": "Discovering titles\u2026"})

            try:
                async for raw in proc.stdout:
                    line = raw.decode(errors="replace").rstrip()

                    if line.startswith("MSG:3307,"):
                        fields = _parse_quoted_csv(line[4:])
                        if len(fields) >= 7:
                            try:
                                tid = int(fields[6])
                                fname = fields[5]
                                t = _make_title(tid, fname)
                                t["bdmv_name"] = bdmv_names.get(fname, "")
                                t["clips"] = bdmv_clips.get(fname, [])
                                titles[tid] = t
                            except (ValueError, IndexError):
                                pass

                    elif line.startswith("TCOUNT:"):
                        try:
                            count = int(line[7:])
                        except ValueError:
                            count = len(titles)
                        yield scanner.broadcast({"type": "label", "label": f"Analyzing {count} title(s)\u2026"})
                        yield scanner.broadcast({"type": "progress", "pct": 5})

                    elif line.startswith("CINFO:1,"):
                        parts = line.split(",", 2)
                        if len(parts) == 3:
                            disc_title = parts[2].strip().strip('"')

                    elif line.startswith("PRGV:"):
                        parts = line[5:].split(",")
                        if len(parts) == 3:
                            try:
                                cur, _tot, max_ = int(parts[0]), int(parts[1]), int(parts[2])
                                pct = min(99, int(cur * 100 / max_)) if max_ > 0 else 0
                                if abs(pct - last_pct) >= 2:
                                    last_pct = pct
                                    yield scanner.broadcast({"type": "progress", "pct": max(5, pct)})
                            except ValueError:
                                pass

                    elif line.startswith("PRGC:"):
                        parts = line[5:].split(",", 2)
                        if len(parts) >= 3:
                            label = parts[2].strip().strip('"')
                            if label:
                                yield scanner.broadcast({"type": "label", "label": label})

                    elif line.startswith("TINFO:"):
                        parts = line[6:].split(",", 3)
                        if len(parts) < 4:
                            continue
                        try:
                            tid = int(parts[0])
                            attr = int(parts[1])
                        except ValueError:
                            continue
                        val = parts[3].strip().strip('"')

                        if tid not in titles:
                            titles[tid] = _make_title(tid)
                        if attr == 8:
                            try:
                                titles[tid]["chapters"] = int(val)
                            except ValueError:
                                pass
                        elif attr == 11:
                            try:
                                titles[tid]["size_bytes"] = int(val)
                            except ValueError:
                                pass
                        elif attr == 9:
                            titles[tid]["duration"] = val
                        elif attr == 10:
                            titles[tid]["size_bytes"] = _parse_size_string(val)
                            titles[tid]["size_human"] = val
                        elif attr == 27:
                            titles[tid]["output_filename"] = val
                        elif attr == 25 and val:
                            segs = sorted(int(x) for x in val.split(",") if x.strip().isdigit())
                            titles[tid]["segments"] = segs
                        elif attr == 46 and val:
                            if "main feature" in val.lower():
                                titles[tid]["main_feature"] = True

                    elif line.startswith("SINFO:"):
                        parts = line[6:].split(",", 4)
                        if len(parts) < 5:
                            continue
                        try:
                            stid = int(parts[0])
                            ssid = int(parts[1])
                            sattr = int(parts[2])
                        except ValueError:
                            continue
                        sval = parts[4].strip().strip('"')

                        if stid not in streams:
                            streams[stid] = {}
                        if ssid not in streams[stid]:
                            streams[stid][ssid] = {
                                "type": "", "codec": "", "resolution": "",
                                "fps": "", "channels": "", "language": "", "bitrate": "",
                            }
                        s = streams[stid][ssid]
                        changed = False

                        if sattr == 1:
                            raw_t = sval.lower()
                            t = ("video"    if "video" in raw_t
                                 else "audio"    if "audio" in raw_t
                                 else "subtitle" if "sub"   in raw_t else "")
                            if t and s["type"] != t:
                                s["type"] = t; changed = True
                        elif sattr == 4 and sval and not s["language"]:
                            s["language"] = sval; changed = True
                        elif sattr == 6 and sval and s["type"] == "subtitle" and not s["codec"]:
                            s["codec"] = sval; changed = True
                        elif sattr == 7 and sval and not s["codec"]:
                            s["codec"] = sval; changed = True
                        elif sattr == 13 and sval and not s["bitrate"] and s["type"] == "audio":
                            s["bitrate"] = sval; changed = True
                        elif sattr == 19 and sval and not s["resolution"] and s["type"] == "video":
                            s["resolution"] = sval; changed = True
                        elif sattr == 21 and sval and not s["fps"]:
                            s["fps"] = sval.split()[0]; changed = True
                        elif sattr == 40 and sval and not s["channels"]:
                            s["channels"] = sval.split("(")[0].strip(); changed = True

                        if changed and stid in titles:
                            titles[stid]["streams"] = _build_streams(stid)

            except Exception:
                pass
            finally:
                if proc.returncode is None:
                    proc.kill()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=2)
                except asyncio.TimeoutError:
                    pass

            # ── Deduplicate playlist-obfuscation titles ──────────────────────
            if titles:
                dur_size_groups: dict[tuple, list] = {}
                for t in titles.values():
                    key = (t["duration"], t["size_bytes"])
                    dur_size_groups.setdefault(key, []).append(t)

                keep_ids: set[int] = set()
                for group in dur_size_groups.values():
                    best = next((t for t in group if t["main_feature"]), None)
                    if best is None:
                        best = min(group, key=lambda t: t["id"])
                    keep_ids.add(best["id"])

                for tid in [tid for tid in list(titles) if tid not in keep_ids]:
                    del titles[tid]

                def _to_secs(dur: str) -> int:
                    try:
                        parts = [int(p) for p in dur.split(":")]
                        if len(parts) == 3:
                            return parts[0] * 3600 + parts[1] * 60 + parts[2]
                        if len(parts) == 2:
                            return parts[0] * 60 + parts[1]
                    except (ValueError, AttributeError):
                        pass
                    return 0

                main_features = [t for t in titles.values() if t.get("main_feature")]
                if main_features:
                    mf_secs_list = [_to_secs(t["duration"]) for t in main_features
                                    if t.get("duration") and _to_secs(t["duration"]) >= 3600]
                    if mf_secs_list:
                        NEAR_DUP_WINDOW = 300
                        near_dups = [
                            tid for tid, t in titles.items()
                            if not t.get("main_feature")
                            and _to_secs(t.get("duration", "")) >= 3600
                            and any(abs(_to_secs(t.get("duration", "")) - mf) <= NEAR_DUP_WINDOW
                                    for mf in mf_secs_list)
                        ]
                        for tid in near_dups:
                            del titles[tid]

            # Mark the largest title as recommended
            if titles:
                best = max(titles.values(), key=lambda t: t["size_bytes"])
                best["recommended"] = True

            tmdb_query = disc_title
            if titles:
                best_outfn = max(titles.values(), key=lambda t: t["size_bytes"]).get("output_filename", "")
                m = re.match(r'^(.+?)_t\d+\.mkv$', best_outfn, re.IGNORECASE)
                if m:
                    tmdb_query = m.group(1)
            tmdb = await _tmdb_search(tmdb_query) if tmdb_query else []

            done_event = {"type": "done", "disc_title": disc_title, "tmdb_candidates": tmdb,
                          "titles": {tid: dict(t) for tid, t in titles.items()}}

            scanner.cached_result = done_event
            scanner.phase = "ready"
            scanner.close_subscribers()
            yield scanner.broadcast(done_event)

    async def scan_disc_titles(self, disc_index: int) -> list[dict]:
        """
        Full makemkvcon scan for a specific disc — slow (can take several minutes).
        Parses TINFO lines and returns a list of title dicts sorted by size descending.
        """
        device = f"/dev/sr{disc_index}"
        if device not in _WATCHED_DEVICES:
            return []
        try:
            proc = await asyncio.create_subprocess_exec(
                "makemkvcon", "-r", "info", f"dev:{device}",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=600)
        except (asyncio.TimeoutError, FileNotFoundError, OSError):
            return []
        lines = stdout.decode(errors="replace").splitlines()
        return _parse_titles(lines)

    # ------------------------------------------------------------------
    # Rip
    # ------------------------------------------------------------------

    async def create_rip_job(self, disc: int, disc_title: str = "",
                             disc_size_bytes: int = 0,
                             tmdb_candidates: list | None = None,
                             selected_title_ids: list[int] | None = None,
                             output_folder: str = "",
                             title_filenames: dict | None = None,
                             title_sizes: dict | None = None) -> Job:
        job = Job(disc=disc)
        job.disc_title = disc_title
        job.disc_size_bytes = disc_size_bytes
        job.tmdb_candidates = tmdb_candidates or []
        job.output_folder = output_folder
        job.title_filenames = {int(k): v for k, v in (title_filenames or {}).items()}
        job.title_sizes = {str(k): int(v) for k, v in (title_sizes or {}).items()}
        self.jobs[job.id] = job

        _progress_dir().mkdir(parents=True, exist_ok=True)

        # Clear any stale temp dir for this drive
        temp = Path(job.temp_dir)
        if temp.exists():
            shutil.rmtree(str(temp))
        temp.mkdir(parents=True)

        # -r = robot mode so PRGV/PRGT appear on stdout.
        # Use dev:/dev/srN rather than disc:N — makemkvcon's internal disc numbering
        # does not reliably match the /dev/sr device order.
        device_arg = f"dev:/dev/sr{disc}"
        # Per-file progress uses byte-based monitoring (_bytes_monitor), not PRGV,
        # so we don't need stdbuf line-buffering (which adds a syscall per stdout line).
        base = ["makemkvcon", "-r", "mkv"]
        if selected_title_ids:
            # One command per title so we know exactly which file is being written.
            cmds_with_names = [
                (base + [device_arg, str(tid), str(temp)],
                 job.title_filenames.get(tid, f"Title_{tid}.mkv"))
                for tid in selected_title_ids
            ]
        else:
            cmds_with_names = [(base + [device_arg, "all", str(temp)], None)]

        # Pre-populate titles so the job detail page shows all files immediately
        for _, filename in cmds_with_names:
            if filename and filename not in job.titles:
                job.titles[filename] = TitleState()

        job._task = asyncio.create_task(
            self._run_rip(job, cmds_with_names), name=f"rip-{job.id}"
        )
        self.broadcast_jobs()
        return job

    async def _run_rip(self, job: Job, cmds_with_names: list[tuple[list[str], str | None]]):
        temp = Path(job.temp_dir)
        monitor_task = asyncio.create_task(
            self._bytes_monitor(job, temp), name=f"bytes-{job.id}"
        )
        try:
            _progress_dir().mkdir(parents=True, exist_ok=True)
            log_path = Path(job.log_file)
            log_path.parent.mkdir(parents=True, exist_ok=True)

            last_returncode = 0
            for i, (cmd, filename) in enumerate(cmds_with_names):
                # Announce which file is about to be encoded
                if filename:
                    evt = f"FILE_START:{filename}"
                    job.apply_event(evt)
                    job.broadcast(evt)
                    self.broadcast_jobs()
                    _append_progress(job, evt)

                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                job.pid = proc.pid

                await self._tail_progress(job, proc, log_path)
                await proc.wait()
                last_returncode = proc.returncode or 0

            # Single DONE event after all titles complete
            if job.phase == "ripping":
                done_line = f"DONE:{last_returncode}"
                job.apply_event(done_line)
                job.broadcast(done_line)
                self.broadcast_jobs()
                _append_progress(job, done_line)

            # Eject immediately — disc is fully read
            if last_returncode == 0:
                try:
                    eject_proc = await asyncio.create_subprocess_exec(
                        "eject", "-F", job.device,
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.DEVNULL,
                    )
                    await asyncio.wait_for(eject_proc.wait(), timeout=10)
                except Exception:
                    pass  # non-fatal

                # Auto-rename and upload using the name chosen in the load-disc modal
                if job.output_folder:
                    auto_title = Path(job.output_folder).name
                    auto_year = 0  # already embedded in output_folder
                elif job.tmdb_candidates:
                    auto_title = job.tmdb_candidates[0].get("title", job.disc_title or "Unknown")
                    auto_year = job.tmdb_candidates[0].get("year", 0)
                else:
                    auto_title = job.disc_title or "Unknown"
                    auto_year = 0
                await self._start_rename_and_upload(job, auto_title, auto_year)

        except Exception as e:
            job.phase = "error"
            job.error = str(e)
            job.broadcast(f"ERROR:{e}")
            self.broadcast_jobs()
        finally:
            monitor_task.cancel()

    async def _bytes_monitor(self, job: Job, temp: Path):
        """
        Every 2 s:
          • Broadcast BYTES_WRITTEN:N  (overall bytes on disk → overall bar)
          • Broadcast FILE_BYTES:filename,pct  (per-file estimate → individual bars)

        Per-file estimate:
          - Files in temp that are NOT the current title have finished; record their size.
          - remaining_budget = disc_size_bytes - sum(completed sizes)
          - expected_for_current = remaining_budget / remaining_file_count
          - pct = current_file_bytes / expected_for_current  (capped at 99 until DONE)
        """

        while True:
            await asyncio.sleep(2)
            if job.phase != "ripping":
                break
            try:
                file_sizes: dict[str, int] = {}
                for f in temp.glob("*.mkv"):
                    try:
                        file_sizes[f.name] = f.stat().st_size
                    except OSError:
                        pass

                total_written = sum(file_sizes.values())
                job.broadcast(f"BYTES_WRITTEN:{total_written}")

                # Per-file progress using the expected size from the disc scan
                current = job._current_title
                if not current:
                    continue
                expected = job.title_sizes.get(current, 0)
                if expected <= 0:
                    # Fall back to equal-split of disc_size_bytes
                    total_files = max(1, len(job.titles))
                    expected = max(1, job.disc_size_bytes // total_files)
                current_bytes = file_sizes.get(current, 0)
                pct = min(99, int(current_bytes * 100 / expected))
                job.broadcast(f"FILE_BYTES:{current},{pct}")

            except Exception:
                pass

    async def _tail_progress(self, job: Job, proc: asyncio.subprocess.Process,
                             log_path: Path):
        """Read makemkvcon robot-mode stdout, log everything, throttle PRGV broadcasts."""
        last_pct = -1
        try:
            log_f = open(str(log_path), "a")
        except OSError:
            log_f = None
        try:
            async for raw in proc.stdout:
                line = raw.decode(errors="replace").rstrip()
                if not line:
                    continue
                # Log every line for the View Log endpoint
                if log_f:
                    try:
                        log_f.write(line + "\n")
                    except OSError:
                        pass

                if line.startswith("PRGV:"):
                    # Always apply to internal state so rip_pct stays current
                    job.apply_event(line)
                    # Only broadcast (and persist) when the percentage actually changes,
                    # preventing queue saturation and noisy history replay.
                    parts = line[5:].split(",")
                    if len(parts) == 3:
                        try:
                            cur, max_ = int(parts[0]), int(parts[2])
                            pct = min(100, int(cur * 100 / max_)) if max_ > 0 else 0
                            if pct != last_pct:
                                last_pct = pct
                                job.broadcast(line)
                                self.broadcast_jobs()
                                _append_progress(job, line)
                        except ValueError:
                            pass
                elif line.startswith(("PRGT:", "PRGC:")):
                    job.apply_event(line)
                    job.broadcast(line)
                    self.broadcast_jobs()
                    _append_progress(job, line)
                # (MSG/DRV and other lines are logged but not broadcast)
        finally:
            if log_f:
                log_f.close()

    # ------------------------------------------------------------------
    # Confirm name → rename → eject → upload
    # ------------------------------------------------------------------

    async def _start_rename_and_upload(self, job: Job, title: str, year: int) -> Optional[str]:
        """
        Rename temp_dir to the final movie folder name, then start upload.
        Returns error string on failure, None on success.
        Called automatically at end of encode (no user confirmation needed).
        """
        if job.output_folder:
            movie_folder = Path(job.output_folder).name or title
        else:
            movie_folder = f"{title} ({year})" if year else title
        final_dir = _local_base() / movie_folder

        job.phase = "renaming"
        job.movie_folder = movie_folder
        self.broadcast_jobs()

        # Rename log file to match movie folder
        new_log = str(_progress_dir() / f"{movie_folder}.log")
        try:
            if Path(job.log_file).exists():
                os.rename(job.log_file, new_log)
            job.log_file = new_log
        except OSError:
            pass  # non-fatal; log will just stay with temp name

        try:
            if final_dir.exists():
                job.phase = "error"
                job.error = f"Directory already exists: {final_dir}"
                self.broadcast_jobs()
                return job.error
            os.rename(job.temp_dir, str(final_dir))
        except OSError as e:
            job.phase = "error"
            job.error = f"Rename failed: {e}"
            self.broadcast_jobs()
            return str(e)

        # Start upload in background
        job._task = asyncio.create_task(
            self._run_upload(job, str(final_dir)), name=f"upload-{job.id}"
        )
        return None

    async def confirm_name(self, job_id: str, title: str, year: int) -> Optional[str]:
        """API endpoint kept for compatibility; encoding now auto-proceeds."""
        job = self.get(job_id)
        if not job:
            return "Job not found"
        return await self._start_rename_and_upload(job, title, year)

    # ------------------------------------------------------------------
    # Upload
    # ------------------------------------------------------------------

    async def _run_upload(self, job: Job, movie_dir: str):
        job.phase = "uploading"
        try:
            mkv_files = sorted(Path(movie_dir).glob("*.mkv"))
            if not mkv_files:
                job.phase = "error"
                job.error = "No MKV files found after rip"
                return

            remote_dir = f"{_remote_movies()}/{job.movie_folder}/"

            # Populate title_sizes from actual file sizes (covers upload-only jobs
            # that have no disc scan data, and corrects estimates from the scan).
            for f in mkv_files:
                try:
                    job.title_sizes[f.name] = f.stat().st_size
                except OSError:
                    pass

            # Announce all files pre-upload so progress bars show at 100% rip
            for f in mkv_files:
                evt = f"UPLD_PRE:{f.name}"
                job.apply_event(evt)
                job.broadcast(evt)
                self.broadcast_jobs()
                _append_progress(job, evt)

            # Two upload passes
            for pass_no in range(1, 3):
                for f in mkv_files:
                    await self._upload_file(job, str(f), remote_dir)

            # Upload log with timestamped filename: MovieFolder_(yyyymmdd_hhmmss).log
            log_path = Path(job.log_file)
            if log_path.exists():
                ts = datetime.now().strftime("%Y%m%d_%H%M%S")
                stamped_name = f"{job.movie_folder}_({ts}).log"
                stamped_path = log_path.parent / stamped_name
                try:
                    shutil.copy2(str(log_path), str(stamped_path))
                    await self._upload_file_silent(str(stamped_path), f"{_remote_logs()}/")
                finally:
                    stamped_path.unlink(missing_ok=True)

            evt = "UPLD_ALL_DONE:0"
            job.apply_event(evt)
            job.broadcast(evt)
            self.broadcast_jobs()
            _append_progress(job, evt)

        except Exception as e:
            job.phase = "error"
            job.error = str(e)
            job.broadcast(f"ERROR:{e}")
            self.broadcast_jobs()

    async def _upload_file(self, job: Job, src: str, dst_dir: str):
        name = os.path.basename(src)
        evt_start = f"UPLD_START:{name}"
        job.apply_event(evt_start)
        job.broadcast(evt_start)
        self.broadcast_jobs()
        _append_progress(job, evt_start)

        try:
            proc = await asyncio.create_subprocess_exec(
                str(_uploader_path()), "upload", src, dst_dir,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await self._tail_upload(job, name, proc)
            await proc.wait()
        except Exception as e:
            raise RuntimeError(f"Upload of {name} failed: {e}") from e

        evt_done = f"UPLD_DONE:{name}"
        job.apply_event(evt_done)
        job.broadcast(evt_done)
        self.broadcast_jobs()
        _append_progress(job, evt_done)

    async def _tail_upload(self, job: Job, name: str,
                           proc: asyncio.subprocess.Process):
        """
        Parse dropbox_uploader.sh stdout to emit accurate UPLD_PROG events.

        The uploader prints (no newlines between dots):
          ' > Uploading "src" to "dst" by N chunks ......'
        Each '.' = one successfully uploaded chunk.
        Small files use a simple (non-chunked) upload and produce no dots.
        """
        import re
        total_chunks = 0
        chunk_count = 0
        last_pct = -1
        buf = b""

        while True:
            byte = await proc.stdout.read(1)
            if not byte:
                break

            if not total_chunks:
                # Accumulate until we find "by N chunks "
                buf += byte
                m = re.search(rb'by (\d+) chunks ', buf)
                if m:
                    total_chunks = int(m.group(1))
                    buf = b""
            else:
                # After the header, count dots
                if byte == b'.':
                    chunk_count += 1
                    pct = min(99, int(chunk_count * 100 / total_chunks))
                    if pct != last_pct:
                        last_pct = pct
                        evt = f"UPLD_PROG:{name},{pct}"
                        job.apply_event(evt)
                        job.broadcast(evt)
                        self.broadcast_jobs()
                        _append_progress(job, evt)

    async def _upload_file_silent(self, src: str, dst_dir: str):
        """Upload a file without broadcasting events (used for log trigger)."""
        try:
            proc = await asyncio.create_subprocess_exec(
                str(_uploader_path()), "upload", src, dst_dir,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await proc.wait()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Storage
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # Local folder discovery
    # ------------------------------------------------------------------

    async def scan_local_folders(self) -> list[dict]:
        """
        Return subdirs of /data/MakeMKV that contain .mkv files and are not
        active rip temp dirs (sr0/sr1), rip_logs, or already tracked by a job.
        """
        # Dirs owned by active jobs — skip them
        active_dirs: set[str] = set()
        for j in self.jobs.values():
            if j.movie_folder:
                active_dirs.add(j.movie_folder)
            active_dirs.add(f"sr{j.disc}")

        excluded = {"sr0", "sr1", "rip_logs"} | active_dirs

        results = []
        if not _local_base().exists():
            return results

        for subdir in sorted(_local_base().iterdir()):
            if not subdir.is_dir() or subdir.name in excluded:
                continue
            mkv_files = sorted(subdir.glob("*.mkv"))
            if not mkv_files:
                continue
            total_size = sum(f.stat().st_size for f in mkv_files)
            results.append({
                "folder": subdir.name,
                "file_count": len(mkv_files),
                "total_size": total_size,
                "total_size_human": _human_bytes(total_size),
                "files": [
                    {
                        "name": f.name,
                        "size": f.stat().st_size,
                        "size_human": _human_bytes(f.stat().st_size),
                    }
                    for f in mkv_files
                ],
            })
        return results

    async def create_upload_job(self, movie_folder: str) -> Job:
        """Start an upload job for an existing /data/MakeMKV/<movie_folder> dir."""
        # Reuse disc=0 as a placeholder; no disc is involved for standalone uploads
        job = Job(disc=0)
        job.movie_folder = movie_folder
        job.phase = "uploading"
        job.temp_dir = ""  # not a rip job
        self.jobs[job.id] = job

        movie_dir = str(_local_base() / movie_folder)
        job._task = asyncio.create_task(
            self._run_upload(job, movie_dir), name=f"upload-{job.id}"
        )
        self.broadcast_jobs()
        return job

    async def storage_free_bytes(self) -> int:
        """Free bytes available on the /data/MakeMKV filesystem."""
        try:
            usage = shutil.disk_usage(str(_local_base()))
            return usage.free
        except OSError:
            return 0

    async def storage_info(self) -> dict:
        try:
            usage = shutil.disk_usage(str(_local_base()))
        except OSError:
            return {"free": 0, "used": 0, "total": 0}
        return {
            "free": usage.free,
            "used": usage.used,
            "total": usage.total,
            "free_human": _human_bytes(usage.free),
            "used_human": _human_bytes(usage.used),
            "total_human": _human_bytes(usage.total),
            "pct_used": int(usage.used * 100 / usage.total) if usage.total else 0,
        }

    # ------------------------------------------------------------------
    # SSE history
    # ------------------------------------------------------------------

    async def read_progress_history(self, job: Job) -> list[str]:
        import aiofiles
        path = Path(job.progress_file)
        if not path.exists():
            return []
        async with aiofiles.open(str(path), mode="r") as f:
            content = await f.read()
        return [ln for ln in content.splitlines() if ln.strip()]


# ---------------------------------------------------------------------------
# Drive monitor — live disc status via SSE
# ---------------------------------------------------------------------------

class DriveMonitor:
    """
    Background task that keeps a live view of drive/disc state.

    Poll strategy:
      • Every 5 s: ioctl check on IDLE drives only (never touches active rip drives)
      • On any presence change → full makemkvcon scan → broadcast to subscribers
      • Subscribers receive JSON-encoded list[dict] (same shape as scan_drives())
    """

    def __init__(self, manager: "JobManager"):
        self._manager = manager
        self._drives: list[dict] = []
        self._presence: dict[str, bool] = {}   # device → last known present
        self._subscribers: list[asyncio.Queue] = []
        self._task: Optional[asyncio.Task] = None
        self._scan_lock = asyncio.Lock()

    def start(self):
        self._task = asyncio.create_task(self._loop(), name="drive-monitor")

    def current(self) -> list[dict]:
        """Return cached drives with live busy/scan state overlaid from active jobs."""
        busy = self._actively_ripping_discs()
        result = []
        for d in self._drives:
            d = dict(d)
            d["busy"] = d["index"] in busy
            scanner = self._manager._scanners.get(d["index"])
            d["scan_phase"] = scanner.phase if scanner else "idle"
            result.append(d)
        return result

    async def force_scan(self):
        """Trigger an immediate full scan regardless of presence changes."""
        async with self._scan_lock:
            self._drives = await self._manager.scan_drives()
            self._broadcast()

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=16)
        self._subscribers.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        try:
            self._subscribers.remove(q)
        except ValueError:
            pass

    def _broadcast(self):
        payload = json.dumps(self.current())
        for q in self._subscribers:
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass

    def _actively_ripping_discs(self) -> set[int]:
        """Return disc indices that currently have an active rip job."""
        return {
            j.disc for j in self._manager.jobs.values()
            if j.phase in ("ripping",)
        }

    async def scan_and_stream(self):
        """
        Run a single drive scan and yield each drive dict in order.
        Also updates the cached drives state so /api/drives stays fresh.
        """
        drives = await self._manager.scan_drives()
        async with self._scan_lock:
            self._drives = drives
        for drive in drives:
            yield drive

    async def _loop(self):
        await self.force_scan()
        # Poll disc presence every 5 s using only the ioctl (instant kernel query,
        # never spins the drive).  On any change: invalidate the scan cache and
        # update has_disc in the cached drive list, then broadcast to all clients.
        # We do NOT call scan_drives() here — that involves blkid/makemkvcon and
        # would grind the drives.  A full rescan happens only when the user clicks
        # Load Disc or the ↻ rescan button.
        while True:
            await asyncio.sleep(5)
            for device in _WATCHED_DEVICES:
                idx = _WATCHED_DEVICES.index(device)
                present = _disc_present(device)
                was_present = self._presence.get(device)
                if was_present is None:
                    self._presence[device] = present
                    continue
                if present != was_present:
                    self._presence[device] = present
                    self._manager.invalidate_scan(idx)
                    for d in self._drives:
                        if d.get("index") == idx:
                            d["has_disc"] = present
                            if not present:
                                d["disc_title"] = ""
                                d["size_human"] = "—"
                            break
                    self._broadcast()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _append_progress(job: Job, line: str):
    """Append a line to the job's progress file."""
    try:
        with open(job.progress_file, "a") as f:
            f.write(line + "\n")
    except OSError:
        pass


def _human_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.1f} {unit}"
        n //= 1024
    return str(n)


def _parse_size_string(s: str) -> int:
    """Parse makemkvcon size strings like '23.45 GB' → bytes."""
    s = s.strip()
    parts = s.split()
    if len(parts) < 2:
        return 0
    try:
        val = float(parts[0].replace(",", ""))
    except ValueError:
        return 0
    unit = parts[1].upper()
    multipliers = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}
    return int(val * multipliers.get(unit, 0))


def _parse_titles(lines: list[str]) -> list[dict]:
    """
    Parse TINFO lines from a full makemkvcon info scan.

    Attributes used:
      9  = duration (HH:MM:SS)
      10 = size string ("23.45 GB")
      27 = output filename ("disc_t00.mkv")
    """
    titles: dict[int, dict] = {}
    for line in lines:
        if not line.startswith("TINFO:"):
            continue
        parts = line[6:].split(",", 3)
        if len(parts) < 4:
            continue
        try:
            tid = int(parts[0])
            attr = int(parts[1])
        except ValueError:
            continue
        val = parts[3].strip().strip('"')
        if tid not in titles:
            titles[tid] = {
                "id": tid,
                "filename": "",
                "size_bytes": 0,
                "size_human": "—",
                "duration": "",
            }
        if attr == 9:
            titles[tid]["duration"] = val
        elif attr == 10:
            titles[tid]["size_bytes"] = _parse_size_string(val)
            titles[tid]["size_human"] = val
        elif attr == 27:
            titles[tid]["filename"] = val
    return sorted(titles.values(), key=lambda t: -t["size_bytes"])


def _parse_quoted_csv(s: str) -> list[str]:
    fields, current, in_q = [], [], False
    for ch in s:
        if ch == '"':
            in_q = not in_q
        elif ch == "," and not in_q:
            fields.append("".join(current))
            current = []
        else:
            current.append(ch)
    fields.append("".join(current))
    return fields


async def _tmdb_search(query: str) -> list[dict]:
    """
    Search TMDB for a disc title. Returns top 5 candidates as
    [{title, year, tmdb_id, popularity}].
    Uses TMDB_API_KEY from pipeline config. Returns [] if no key.
    """
    key = _tmdb_key()
    if not key:
        return []

    # TMDB disc labels are often ALL_CAPS with underscores — normalise
    normalized = query.replace("_", " ").title()

    url = (
        f"https://api.themoviedb.org/3/search/movie"
        f"?api_key={key}&query={quote(normalized)}&language=en-US"
    )

    def _fetch():
        try:
            with urlopen(url, timeout=10) as r:
                return json.loads(r.read())
        except (URLError, Exception):
            return None

    loop = asyncio.get_event_loop()
    data = await loop.run_in_executor(None, _fetch)
    if not data:
        return []

    results = data.get("results", [])[:5]
    candidates = []
    for r in sorted(results, key=lambda x: -x.get("popularity", 0)):
        release = r.get("release_date", "")
        year = release[:4] if len(release) >= 4 else "?"
        candidates.append({
            "title": r.get("title", ""),
            "year": year,
            "tmdb_id": r.get("id"),
            "popularity": r.get("popularity", 0),
            "poster_path": r.get("poster_path", ""),
        })
    return candidates
