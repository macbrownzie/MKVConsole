/**
 * MKVConsole — dashboard interactions and SSE client.
 */

// ---------------------------------------------------------------------------
// Drive scan — one-shot SSE on page load and on force rescan
// ---------------------------------------------------------------------------

let _latestDrives = [];   // current drive state from server
let _pendingRip = null;   // {disc, disc_title, disc_size_bytes, tmdb_candidates}
let _scanSource = null;   // active EventSource for the current scan

function initDriveScan() {
  startDriveScan();
}

function startDriveScan(onDone) {
  // Reset state and show scanning block
  _latestDrives = [];
  const panel = document.getElementById("drives-panel");
  if (panel) {
    panel.innerHTML =
      '<div id="drive-scanning-block" class="text-muted small py-1">'
      + '<span class="spinner-border spinner-border-sm me-1" role="status"></span>'
      + 'Scanning&hellip;</div>';
  }

  if (_scanSource) { _scanSource.close(); _scanSource = null; }

  _scanSource = new EventSource("/api/drives/scan");

  _scanSource.onmessage = (ev) => {
    try {
      const msg = JSON.parse(ev.data);
      if (msg.type === "drive") {
        _latestDrives.push(msg.drive);
        _addDriveToPanel(msg.drive);
      } else if (msg.type === "done") {
        const block = document.getElementById("drive-scanning-block");
        if (block) block.remove();
        _scanSource.close();
        _scanSource = null;
        if (onDone) onDone();
      }
    } catch (_) {}
  };

  _scanSource.onerror = () => {
    const block = document.getElementById("drive-scanning-block");
    if (block) block.textContent = "Scan failed";
    if (_scanSource) { _scanSource.close(); _scanSource = null; }
    if (onDone) onDone();
  };
}

function _buildDriveDiv(d) {
  const div = document.createElement("div");
  div.className = "drive-row mb-1 p-2 rounded border border-secondary-subtle";
  div.dataset.device = d.device;
  div.innerHTML = `
    <div class="d-flex justify-content-between align-items-start">
      <div class="d-flex align-items-center gap-2">
        <span class="disc-dot ${d.has_disc ? "disc-dot-loaded" : "disc-dot-empty"}"></span>
        <span class="small fw-semibold">disc:${d.index}</span>
        <span class="text-muted" style="font-size:.72rem;">${esc(d.device)}</span>
      </div>
      <div class="d-flex gap-1">
        ${d.has_disc
          ? d.busy
            ? `<button class="btn btn-secondary btn-sm py-0 px-2" style="font-size:.72rem;" disabled>
                 Drive Busy</button>`
            : d.scan_phase === "scanning"
              ? `<button class="btn btn-warning btn-sm py-0 px-2" style="font-size:.72rem;"
                         data-bs-toggle="modal" data-bs-target="#ripModal"
                         onclick="openLoadDiscModal(${d.index})">Scanning&#8230;</button>`
              : d.scan_phase === "ready"
                ? `<button class="btn btn-success btn-sm py-0 px-2" style="font-size:.72rem;"
                           data-bs-toggle="modal" data-bs-target="#ripModal"
                           onclick="openLoadDiscModal(${d.index})">View Results</button>
                   <button class="btn btn-outline-secondary btn-sm py-0 px-2" style="font-size:.72rem;"
                           onclick="ejectDrive(${d.index}, this)" title="Eject disc">&#9167;</button>`
                : `<button class="btn btn-primary btn-sm py-0 px-2" style="font-size:.72rem;"
                           data-bs-toggle="modal" data-bs-target="#ripModal"
                           onclick="openLoadDiscModal(${d.index})">Load Disc</button>
                   <button class="btn btn-outline-secondary btn-sm py-0 px-2" style="font-size:.72rem;"
                           onclick="ejectDrive(${d.index}, this)" title="Eject disc">&#9167;</button>`
          : `<button class="btn btn-outline-secondary btn-sm py-0 px-2" style="font-size:.72rem;"
                     onclick="scanSingleDrive(${d.index}, this)">Scan</button>`}
      </div>
    </div>
    <div class="text-truncate mt-1" style="font-size:.78rem;">
      ${d.has_disc
        ? `<span class="text-info">${esc(d.disc_title || "Disc present")}</span>
           ${d.size_human && d.size_human !== "—"
             ? `<span class="text-muted ms-1">${esc(d.size_human)}</span>` : ""}`
        : `<span class="text-muted fst-italic">Empty</span>`}
    </div>`;
  return div;
}

function _addDriveToPanel(d) {
  const panel = document.getElementById("drives-panel");
  if (!panel) return;
  const scanBlock = document.getElementById("drive-scanning-block");
  const div = _buildDriveDiv(d);
  if (scanBlock) panel.insertBefore(div, scanBlock);
  else panel.appendChild(div);
}

function _updateDriveRow(d) {
  const panel = document.getElementById("drives-panel");
  if (!panel) return;
  const existing = panel.querySelector(`[data-device="${d.device}"]`);
  const div = _buildDriveDiv(d);
  if (existing) existing.replaceWith(div);
  else panel.appendChild(div);
}

function requestDriveRescan() {
  const btn = document.getElementById("btn-rescan-drives");
  if (btn) { btn.disabled = true; btn.textContent = "…"; }
  startDriveScan(() => {
    if (btn) { btn.disabled = false; btn.textContent = "↻"; }
  });
}

async function ejectDrive(index, btn) {
  if (btn) { btn.disabled = true; btn.textContent = "…"; }
  await fetch(`/api/drives/${index}/eject`, { method: "POST" });
  // Update just this drive's row locally — no need to rescan all drives
  const drive = _latestDrives.find(d => d.index === index);
  if (drive) {
    drive.has_disc = false;
    drive.disc_title = "";
    drive.size_human = "—";
    drive.busy = false;
    _updateDriveRow(drive);
  }
}

async function scanSingleDrive(index, btn) {
  if (btn) { btn.disabled = true; btn.textContent = "…"; }
  try {
    const resp = await fetch(`/api/drives/${index}/scan`);
    if (resp.ok) {
      const drive = await resp.json();
      const i = _latestDrives.findIndex(d => d.index === index);
      if (i !== -1) _latestDrives[i] = drive; else _latestDrives.push(drive);
      _updateDriveRow(drive);
    } else {
      if (btn) { btn.disabled = false; btn.textContent = "Scan"; }
    }
  } catch (_) {
    if (btn) { btn.disabled = false; btn.textContent = "Scan"; }
  }
}


// ---------------------------------------------------------------------------
// Load Disc modal — streams disc analysis progress then shows title list
// ---------------------------------------------------------------------------

let _loadDiscSource = null;
let _loadDiscTimer = null;
let _currentFreeBytes = 0;
let _titleData = {};   // tid → full title dict, built up during stream_disc_load

function openLoadDiscModal(discIndex) {
  const d = _latestDrives.find(x => x.index === discIndex);
  const discLabel = d ? (d.disc_title || `disc:${discIndex}`) : `disc:${discIndex}`;

  // Reset modal
  const titleEl = document.getElementById("rip-modal-title");
  const body    = document.getElementById("rip-modal-body");
  const startBtn = document.getElementById("btn-confirm-rip");
  if (!body) return;
  if (titleEl)  titleEl.textContent = `Loading: ${discLabel}`;
  if (startBtn) startBtn.style.display = "none";

  body.innerHTML = `
    <div class="d-flex justify-content-between align-items-center mb-1">
      <small id="load-label" class="text-muted fst-italic">Analyzing disc structure&hellip;</small>
      <small id="load-elapsed" class="text-muted font-monospace">0:00</small>
    </div>
    <div class="progress mb-3" style="height:18px;">
      <div id="load-bar"
           class="progress-bar progress-bar-striped progress-bar-animated bg-info"
           role="progressbar" style="width:0%;transition:width .3s ease;">0%</div>
    </div>
    <small class="text-uppercase text-muted fw-semibold">Titles</small>
    <table class="table table-sm table-borderless mt-1 mb-0" style="font-size:.8rem;">
      <thead>
        <tr class="text-muted" style="font-size:.7rem;">
          <th class="ps-0 fw-normal">Title / Streams</th>
          <th class="fw-normal ps-2">Duration</th>
          <th class="text-end fw-normal pe-0">Size</th>
        </tr>
      </thead>
      <tbody id="load-titles-tbody">
        <tr id="load-placeholder">
          <td class="text-muted ps-0 fst-italic" colspan="3">Scanning&hellip;</td>
        </tr>
      </tbody>
    </table>
    <div id="rip-aggregate" class="mt-2 pt-2 border-top" style="font-size:.82rem;display:none;">
      <div class="d-flex justify-content-between align-items-center">
        <span><strong id="agg-count">0</strong> title(s) &mdash; <strong id="agg-size">0 B</strong></span>
        <span class="text-muted">Free: <span id="agg-free">—</span></span>
      </div>
      <div class="progress mt-1" style="height:5px;">
        <div id="agg-bar" class="progress-bar bg-success" style="width:0%;transition:width .3s;"></div>
      </div>
      <div id="agg-warn" class="text-danger mt-1" style="display:none;font-size:.75rem;">
        &#9888; Not enough free space for selected titles.
      </div>
    </div>`;

  // Refresh free-space info
  fetch("/api/storage").then(r => r.json()).then(s => {
    _currentFreeBytes = s.free_bytes || 0;
    updateStorageBar(s);
    const el = document.getElementById("agg-free");
    if (el) el.textContent = s.free_human || "—";
  }).catch(() => {});

  // Start elapsed timer
  if (_loadDiscTimer) clearInterval(_loadDiscTimer);
  const _loadStart = Date.now();
  _loadDiscTimer = setInterval(() => {
    const el = document.getElementById("load-elapsed");
    if (!el) return;
    const s = Math.floor((Date.now() - _loadStart) / 1000);
    el.textContent = `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
  }, 1000);

  // Show the modal programmatically (belt-and-suspenders alongside data-bs-toggle)
  const modalEl = document.getElementById("ripModal");
  if (modalEl) bootstrap.Modal.getOrCreateInstance(modalEl).show();

  _titleData = {};

  // Cancel any in-flight scan
  if (_loadDiscSource) { _loadDiscSource.close(); _loadDiscSource = null; }

  // Cancel scan when modal closes
  if (modalEl) modalEl.addEventListener("hidden.bs.modal", _cancelLoadDisc, { once: true });

  _loadDiscSource = new EventSource(`/api/drives/${discIndex}/load`);
  _loadDiscSource.onmessage = (ev) => {
    try { _handleLoadEvent(JSON.parse(ev.data), discIndex); } catch (_) {}
  };
  _loadDiscSource.onerror = () => {
    const lbl = document.getElementById("load-label");
    if (lbl) lbl.innerHTML = '<span class="text-danger">Scan error — check disc and retry.</span>';
    _cancelLoadDisc();
  };

}

function _cancelLoadDisc() {
  if (_loadDiscSource) { _loadDiscSource.close(); _loadDiscSource = null; }
  if (_loadDiscTimer) { clearInterval(_loadDiscTimer); _loadDiscTimer = null; }
}

function _handleLoadEvent(msg, discIndex) {
  if (msg.type === "error") {
    const lbl = document.getElementById("load-label");
    if (lbl) lbl.innerHTML = `<span class="text-danger">&#9888; ${esc(msg.message)}</span>`;
    _cancelLoadDisc();
    return;

  } else if (msg.type === "progress") {
    const bar = document.getElementById("load-bar");
    if (bar) { bar.style.width = msg.pct + "%"; bar.textContent = msg.pct + "%"; }

  } else if (msg.type === "label") {
    const lbl = document.getElementById("load-label");
    if (lbl) lbl.textContent = msg.label;

  } else if (msg.type === "title") {
    const t = msg.title;
    const placeholder = document.getElementById("load-placeholder");
    if (placeholder) placeholder.remove();

    const tbody = document.getElementById("load-titles-tbody");
    if (!tbody) return;

    const tr = document.createElement("tr");
    tr.dataset.titleId = t.id;
    tr.dataset.sizeBytes = t.size_bytes || 0;
    // Checked by default for all titles; done event will uncheck non-recommended ones
    tr.innerHTML = `
      <td class="ps-0">
        <div class="d-flex align-items-start gap-2">
          <input type="checkbox" class="form-check-input flex-shrink-0 mt-1 title-check"
                 id="chk-t${t.id}" checked onchange="updateRipSelection()">
          <div style="min-width:0;">
            <div class="d-flex align-items-center gap-1 flex-wrap">
              <span id="label-t${t.id}" class="fw-semibold text-truncate" style="max-width:165px;"
                    title="${esc(t.bdmv_name || t.filename)}">${esc(t.bdmv_name || t.filename || "Title " + t.id)}</span>
              ${t.bdmv_name ? `<span class="text-muted" style="font-size:.68rem;">${esc(t.filename)}</span>` : ""}
              <span id="chap-t${t.id}" class="badge bg-secondary"
                    style="font-size:.58rem;display:none;"></span>
            </div>
            <div id="streams-t${t.id}" class="text-muted" style="font-size:.7rem;line-height:1.35;">
              ${(t.clips && t.clips.length) ? `<div class="opacity-50" style="font-size:.65rem;">&#128190; ${esc(
                  t.clips.length <= 3 ? t.clips.join(" \u00b7 ") : t.clips[0] + " \u00b7 +" + (t.clips.length-1) + " more"
                )}</div>` : ""}
            </div>
          </div>
        </div>
      </td>
      <td id="dur-t${t.id}" class="text-muted text-nowrap align-top ps-2">${esc(t.duration || "")}</td>
      <td id="sz-t${t.id}" class="text-end text-nowrap align-top pe-0">${esc(t.size_human || "—")}</td>`;
    tbody.appendChild(tr);

  } else if (msg.type === "title_update") {
    const t = msg.title;
    _titleData[t.id] = t;
    const tr = document.querySelector(`#load-titles-tbody tr[data-title-id="${t.id}"]`);
    if (!tr) return;

    if (t.size_bytes > 0) {
      tr.dataset.sizeBytes = t.size_bytes;
      updateRipSelection();
    }
    if (t.duration) {
      const el = document.getElementById(`dur-t${t.id}`);
      if (el) el.textContent = t.duration;
    }
    if (t.size_human && t.size_human !== "\u2014") {
      const el = document.getElementById(`sz-t${t.id}`);
      if (el) el.textContent = t.size_human;
    }
    if (t.chapters > 0) {
      const el = document.getElementById(`chap-t${t.id}`);
      if (el) { el.textContent = t.chapters + " ch"; el.style.display = ""; }
    }
    if (t.streams && t.streams.length > 0) {
      const el = document.getElementById(`streams-t${t.id}`);
      if (el) {
        const videos = t.streams.filter(s => s.type === "video");
        const audios = t.streams.filter(s => s.type === "audio");
        const subs   = t.streams.filter(s => s.type === "subtitle");
        let html = "";
        if (videos[0]) {
          const v = videos[0];
          const parts = [_normalizeCodec(v.codec), v.resolution, v.fps ? v.fps + "fps" : ""].filter(Boolean);
          if (parts.length) html += `<div class="text-info-emphasis">${esc(parts.join(" \u00b7 "))}</div>`;
        }
        audios.forEach(a => {
          const parts = [a.codec, a.channels, a.language, a.bitrate].filter(Boolean);
          if (parts.length) html += `<div>${esc(parts.join(" \u00b7 "))}</div>`;
        });
        if (subs.length) {
          const subList = subs.map(s => [s.language, s.codec].filter(Boolean).join(" ") || "?").join(", ");
          html += `<div class="text-muted">Subs: ${esc(subList)}</div>`;
        }
        // Clip stream references from MPLS
        if (t.clips && t.clips.length) {
          const clipStr = t.clips.length <= 3
            ? t.clips.join(" \u00b7 ")
            : t.clips[0] + ` \u00b7 +${t.clips.length - 1} more`;
          html += `<div class="text-muted opacity-50" style="font-size:.65rem;">&#128190; ${esc(clipStr)}</div>`;
        }
        el.innerHTML = html;
      }
    }

    if (t.output_filename) {
      const labelEl = document.getElementById(`label-t${t.id}`);
      if (labelEl) {
        labelEl.textContent = t.output_filename;
        labelEl.title = t.output_filename;
      }
      // Also stash on the row so confirmStartRip can read it directly from the DOM
      const tr = document.querySelector(`#load-titles-tbody tr[data-title-id="${t.id}"]`);
      if (tr) tr.dataset.outputFilename = t.output_filename;
    }

  } else if (msg.type === "done") {
    if (_loadDiscTimer) { clearInterval(_loadDiscTimer); _loadDiscTimer = null; }
    _cancelLoadDisc();

    // Complete the overall bar
    const bar = document.getElementById("load-bar");
    if (bar) {
      bar.style.width = "100%"; bar.textContent = "100%";
      bar.classList.remove("progress-bar-striped", "progress-bar-animated", "bg-info");
      bar.classList.add("bg-success");
    }
    const lbl = document.getElementById("load-label");
    if (lbl) lbl.textContent = "Disc loaded.";

    const titleEl = document.getElementById("rip-modal-title");
    if (titleEl && msg.disc_title) titleEl.textContent = msg.disc_title;

    // Build title rows from final deduplicated title list
    const finalTitles = msg.titles || {};
    const tbody = document.getElementById("load-titles-tbody");
    if (tbody) {
      tbody.innerHTML = "";
      const sorted = Object.values(finalTitles).sort((a, b) => a.id - b.id);
      sorted.forEach(t => {
        _titleData[t.id] = t;

        // Build stream info HTML
        const videos = (t.streams || []).filter(s => s.type === "video");
        const audios = (t.streams || []).filter(s => s.type === "audio");
        const subs   = (t.streams || []).filter(s => s.type === "subtitle");
        let streamsHtml = "";
        if (videos[0]) {
          const v = videos[0];
          const parts = [_normalizeCodec(v.codec), v.resolution, v.fps ? v.fps + "fps" : ""].filter(Boolean);
          if (parts.length) streamsHtml += `<div class="text-info-emphasis">${esc(parts.join(" \u00b7 "))}</div>`;
        }
        audios.forEach(a => {
          const parts = [a.codec, a.channels, a.language, a.bitrate].filter(Boolean);
          if (parts.length) streamsHtml += `<div>${esc(parts.join(" \u00b7 "))}</div>`;
        });
        if (subs.length) {
          const subList = subs.map(s => [s.language, s.codec].filter(Boolean).join(" ") || "?").join(", ");
          streamsHtml += `<div class="text-muted">Subs: ${esc(subList)}</div>`;
        }
        if (t.clips && t.clips.length) {
          const clipStr = t.clips.length <= 3
            ? t.clips.join(" \u00b7 ")
            : t.clips[0] + ` \u00b7 +${t.clips.length - 1} more`;
          streamsHtml += `<div class="text-muted opacity-50" style="font-size:.65rem;">&#128190; ${esc(clipStr)}</div>`;
        }

        const displayName = t.output_filename || t.bdmv_name || t.filename || "Title " + t.id;
        const starHtml = t.recommended ? "<span class='text-success me-1'>&#11088;</span>" : "";
        const tr = document.createElement("tr");
        tr.dataset.titleId = t.id;
        tr.dataset.sizeBytes = t.size_bytes || 0;
        if (t.output_filename) tr.dataset.outputFilename = t.output_filename;
        if (t.recommended) tr.style.borderLeft = "3px solid var(--bs-success)";
        tr.innerHTML = `
          <td class="ps-0">
            <div class="d-flex align-items-start gap-2">
              <input type="checkbox" class="form-check-input flex-shrink-0 mt-1 title-check"
                     id="chk-t${t.id}" checked onchange="updateRipSelection()">
              <div style="min-width:0;">
                <div class="d-flex align-items-center gap-1 flex-wrap">
                  <span id="label-t${t.id}" class="fw-semibold text-truncate" style="max-width:165px;"
                        title="${esc(displayName)}">${starHtml}${esc(displayName)}</span>
                  ${t.bdmv_name && t.filename !== t.bdmv_name ? `<span class="text-muted" style="font-size:.68rem;">${esc(t.filename)}</span>` : ""}
                  ${t.chapters > 0 ? `<span class="badge bg-secondary" style="font-size:.58rem;">${t.chapters} ch</span>` : ""}
                </div>
                <div id="streams-t${t.id}" class="text-muted" style="font-size:.7rem;line-height:1.35;">${streamsHtml}</div>
              </div>
            </div>
          </td>
          <td id="dur-t${t.id}" class="text-muted text-nowrap align-top ps-2">${esc(t.duration || "")}</td>
          <td id="sz-t${t.id}" class="text-end text-nowrap align-top pe-0">${esc(t.size_human || "\u2014")}</td>`;
        tbody.appendChild(tr);
      });
    }

    // Initialise _pendingRip — updateRipSelection() will fill in the sizes/ids
    _pendingRip = {
      disc: discIndex,
      disc_title: msg.disc_title || "",
      disc_size_bytes: 0,
      tmdb_candidates: msg.tmdb_candidates || [],
      selected_title_ids: null,
    };

    // Show aggregate bar
    const agg = document.getElementById("rip-aggregate");
    if (agg) agg.style.display = "";
    updateRipSelection();

    // Append TMDB poster grid
    const body = document.getElementById("rip-modal-body");
    if (body) {
      const cands = msg.tmdb_candidates || [];
      const div = document.createElement("div");
      div.className = "mt-3";
      const POSTER_BASE = "https://image.tmdb.org/t/p/w154";
      div.innerHTML = `
        <small class="text-uppercase text-muted fw-semibold">TMDB Match</small>
        <div id="tmdb-grid" class="tmdb-poster-grid mt-2">
          ${cands.map((c, i) => `
            <div class="tmdb-poster-card ${i === 0 ? "selected" : ""}"
                 data-idx="${i}" data-title="${esc(c.title)}" data-year="${esc(c.year)}"
                 onclick="selectTmdbCard(this)">
              ${c.poster_path
                ? `<img src="${POSTER_BASE}${esc(c.poster_path)}" alt="${esc(c.title)}" loading="lazy">`
                : `<div class="tmdb-poster-placeholder">&#127916;</div>`}
              <div class="tmdb-poster-label">
                <div class="fw-semibold text-truncate" title="${esc(c.title)}">${esc(c.title)}</div>
                <div class="text-muted">${esc(c.year)}</div>
              </div>
            </div>`).join("")}
          <div class="tmdb-poster-card ${!cands.length ? "selected" : ""}"
               data-idx="manual" data-title="" data-year=""
               onclick="selectTmdbCard(this)">
            <div class="tmdb-poster-placeholder">&#9998;</div>
            <div class="tmdb-poster-label">
              <div class="fw-semibold">Enter manually</div>
              <div class="text-muted">after rip</div>
            </div>
          </div>
        </div>
        <div class="mt-3" id="manual-entry-fields" style="display:none;">
          <small class="text-uppercase text-muted fw-semibold">Movie Details</small>
          <div class="d-flex gap-2 mt-1">
            <input type="text" id="manual-title" class="form-control form-control-sm"
                   placeholder="Title" oninput="renderOutputPath()">
            <input type="text" id="manual-year" class="form-control form-control-sm"
                   placeholder="Year" style="width:80px;flex-shrink:0;"
                   oninput="renderOutputPath()">
          </div>
        </div>
        <div class="mt-3">
          <small class="text-uppercase text-muted fw-semibold">Output Folder</small>
          <input type="text" id="output-path-input"
                 class="form-control form-control-sm font-monospace mt-1"
                 style="font-size:.75rem;" readonly
                 value="/data/MakeMKV/\u2026">
        </div>`;
      body.appendChild(div);
      renderOutputPath();
    }

    // Start Rip revealed + enabled by updateRipSelection above
  }
}

function selectTmdbCard(el) {
  document.querySelectorAll("#tmdb-grid .tmdb-poster-card").forEach(c => c.classList.remove("selected"));
  el.classList.add("selected");

  const isManual = el.dataset.idx === "manual";
  const manualFields = document.getElementById("manual-entry-fields");
  const pathInput    = document.getElementById("output-path-input");
  if (manualFields) manualFields.style.display = isManual ? "" : "none";
  if (pathInput)    pathInput.readOnly = !isManual;
  if (isManual) {
    const t = document.getElementById("manual-title");
    if (t) t.focus();
  }
  renderOutputPath();
}

function renderOutputPath() {
  const pathInput = document.getElementById("output-path-input");
  if (!pathInput) return;

  const card = document.querySelector("#tmdb-grid .tmdb-poster-card.selected");
  const isManual = card && card.dataset.idx === "manual";

  // In manual mode the user types directly into the path input — don't overwrite
  if (isManual && pathInput === document.activeElement) return;

  let title = "", year = "";
  if (isManual) {
    title = (document.getElementById("manual-title")?.value || "").trim();
    year  = (document.getElementById("manual-year")?.value  || "").trim();
  } else if (card) {
    title = card.dataset.title || "";
    year  = card.dataset.year  || "";
  } else if (_pendingRip) {
    title = _pendingRip.disc_title || "";
  }

  // Pull codec + resolution from the largest (recommended) title's video stream
  let edition = "", codec = "";
  const titles = Object.values(_titleData);
  if (titles.length) {
    const best = titles.reduce((a, b) => (b.size_bytes > a.size_bytes ? b : a));
    const video = (best.streams || []).find(s => s.type === "video");
    if (video) {
      codec = _normalizeCodec(video.codec);
      const res = video.resolution || "";
      const h = parseInt((res.split("x")[1] || "0"), 10);
      if (h >= 2160)      edition = "UHD";
      else if (h >= 1080) edition = "FHD";
      else if (h >= 720)  edition = "HD";
    }
  }

  let path = "/data/MakeMKV/";
  if (title) {
    path += title;
    if (year)    path += ` (${year})`;
    if (edition) path += ` {edition-${edition}}`;
    if (codec)   path += ` [${codec}]`;
  } else {
    path += "\u2026";
  }

  pathInput.value = path;
}

function updateRipSelection() {
  let totalBytes = 0;
  let count = 0;
  const ids = [];
  document.querySelectorAll("#load-titles-tbody tr[data-title-id]").forEach(tr => {
    const cb = tr.querySelector(".title-check");
    if (cb && cb.checked) {
      totalBytes += parseInt(tr.dataset.sizeBytes || "0", 10);
      ids.push(parseInt(tr.dataset.titleId, 10));
      count++;
    }
  });

  const aggCount = document.getElementById("agg-count");
  const aggSize  = document.getElementById("agg-size");
  const aggBar   = document.getElementById("agg-bar");
  const aggWarn  = document.getElementById("agg-warn");
  if (aggCount) aggCount.textContent = count;
  if (aggSize)  aggSize.textContent  = humanBytes(totalBytes);

  const free = _currentFreeBytes;
  const hasSpace = free === 0 || totalBytes <= free;
  if (aggBar && free > 0) {
    const pct = Math.min(100, Math.round(totalBytes * 100 / free));
    aggBar.style.width = pct + "%";
    aggBar.className = "progress-bar " + (pct > 90 ? "bg-danger" : pct > 70 ? "bg-warning" : "bg-success");
  }
  if (aggWarn) aggWarn.style.display = (!hasSpace && free > 0) ? "" : "none";

  // Only manage the button while _pendingRip is set (post-done)
  const startBtn = document.getElementById("btn-confirm-rip");
  if (startBtn && _pendingRip !== null) {
    startBtn.style.display = "";
    startBtn.disabled = !(count > 0 && hasSpace);
    startBtn.title = count === 0 ? "Select at least one title"
                   : !hasSpace   ? "Not enough free space"
                   : "";
    _pendingRip.disc_size_bytes   = totalBytes;
    _pendingRip.selected_title_ids = ids;
  }
}

async function confirmStartRip() {
  if (!_pendingRip) return;
  const btn = document.getElementById("btn-confirm-rip");
  btn.disabled = true;
  btn.textContent = "Starting\u2026";

  // Read selected TMDB card (or manual entry)
  const selected = document.querySelector("#tmdb-grid .tmdb-poster-card.selected");
  const isManual = !selected || selected.dataset.idx === "manual";
  if (!isManual && selected.dataset.title) {
    const idx = parseInt(selected.dataset.idx, 10);
    const cands = _pendingRip.tmdb_candidates || [];
    if (cands[idx]) _pendingRip.tmdb_candidates = [cands[idx]];
  } else {
    const manualTitle = document.getElementById("manual-title")?.value.trim() || "";
    const manualYear  = document.getElementById("manual-year")?.value.trim()  || "";
    _pendingRip.tmdb_candidates = manualTitle
      ? [{ title: manualTitle, year: manualYear, tmdb_id: null, popularity: 0, poster_path: "" }]
      : [];
  }
  _pendingRip.output_folder = document.getElementById("output-path-input")?.value.trim() || "";

  // Build tid → output_filename and filename → size_bytes maps from DOM
  const titleFilenames = {};
  const titleSizes = {};
  document.querySelectorAll("#load-titles-tbody tr[data-title-id]").forEach(tr => {
    const cb = tr.querySelector(".title-check");
    if (cb && cb.checked && tr.dataset.outputFilename) {
      titleFilenames[tr.dataset.titleId] = tr.dataset.outputFilename;
      const sz = parseInt(tr.dataset.sizeBytes);
      if (sz > 0) titleSizes[tr.dataset.outputFilename] = sz;
    }
  });
  // Fall back to _titleData for any checked title not yet stored on the row
  for (const [tid, t] of Object.entries(_titleData)) {
    if (!(tid in titleFilenames) && t.output_filename) {
      const tr = document.querySelector(`#load-titles-tbody tr[data-title-id="${tid}"]`);
      const cb = tr && tr.querySelector(".title-check");
      if (cb && cb.checked) {
        titleFilenames[tid] = t.output_filename;
        if (t.size_bytes > 0) titleSizes[t.output_filename] = t.size_bytes;
      }
    }
  }
  _pendingRip.title_filenames = titleFilenames;
  _pendingRip.title_sizes = titleSizes;

  try {
    const resp = await fetch("/api/jobs/rip", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(_pendingRip),
    });
    if (!resp.ok) {
      const err = await resp.json();
      alert("Failed to start rip: " + (err.detail || resp.statusText));
      btn.disabled = false;
      btn.textContent = "\u25b6 Start Encode";
      return;
    }
    const job = await resp.json();
    bootstrap.Modal.getInstance(document.getElementById("ripModal"))?.hide();
    window.location.href = `/jobs/${job.id}`;
  } catch (e) {
    alert("Error: " + e.message);
    btn.disabled = false;
    btn.textContent = "\u25b6 Start Encode";
  }
}

// ---------------------------------------------------------------------------
// Confirm-name panel (job detail page)
// ---------------------------------------------------------------------------

function fillNameFromTmdb(radio) {
  const title = document.getElementById("confirm-title");
  const year  = document.getElementById("confirm-year");
  if (!title || !year) return;

  if (radio.value === "manual") {
    title.value = "";
    year.value  = "";
    title.focus();
  } else {
    title.value = radio.dataset.title || "";
    year.value  = radio.dataset.year  || "";
  }
}

async function submitConfirmName(jobId) {
  const titleEl = document.getElementById("confirm-title");
  const yearEl  = document.getElementById("confirm-year");
  const errEl   = document.getElementById("confirm-error");

  const title = titleEl?.value.trim();
  const year  = parseInt(yearEl?.value);

  if (!title || !year || year < 1900 || year > 2099) {
    if (errEl) { errEl.textContent = "Enter a valid title and year."; errEl.style.display = ""; }
    return;
  }

  const btn = document.querySelector("#confirm-name-panel button");
  if (btn) { btn.disabled = true; btn.textContent = "Confirming\u2026"; }
  if (errEl) errEl.style.display = "none";

  try {
    const resp = await fetch(`/api/jobs/${jobId}/confirm`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ title, year }),
    });
    if (!resp.ok) {
      const err = await resp.json();
      if (errEl) { errEl.textContent = err.detail || "Confirm failed."; errEl.style.display = ""; }
      if (btn) { btn.disabled = false; btn.textContent = "\u2713 Confirm \u2014 Rename & Start Upload"; }
      return;
    }
    // Reload the page to show upload progress
    window.location.reload();
  } catch (e) {
    if (errEl) { errEl.textContent = e.message; errEl.style.display = ""; }
    if (btn) { btn.disabled = false; btn.textContent = "\u2713 Confirm \u2014 Rename & Start Upload"; }
  }
}

async function deleteJob(jobId) {
  if (!confirm("Remove this job from the list?")) return;
  try {
    const resp = await fetch(`/api/jobs/${jobId}`, { method: "DELETE" });
    if (!resp.ok && resp.status !== 204) {
      const err = await resp.json();
      alert(err.detail || "Failed to remove job.");
      return;
    }
    window.location.href = "/jobs";
  } catch (e) {
    alert("Error: " + e.message);
  }
}

// ---------------------------------------------------------------------------
// Job detail — SSE client
// ---------------------------------------------------------------------------

let _fileTimes = {};   // filename → {startMs, endMs|null}

function _fmtElapsed(totalSecs) {
  const h = Math.floor(totalSecs / 3600);
  const m = Math.floor((totalSecs % 3600) / 60);
  const s = totalSecs % 60;
  if (h > 0) return `${h}:${String(m).padStart(2,"0")}:${String(s).padStart(2,"0")}`;
  return `${m}:${String(s).padStart(2,"0")}`;
}

function startFileTimers() {
  setInterval(() => {
    const now = Date.now();
    for (const [fname, times] of Object.entries(_fileTimes)) {
      const s = Math.floor(((times.endMs || now) - times.startMs) / 1000);
      const el = document.getElementById("elapsed-" + titleKey(fname));
      if (el) el.textContent = _fmtElapsed(s);
    }
  }, 1000);
}

function initJobDetail() {
  if (!window.JOB_ID) return;
  if (window.JOB_DATA) applyStateSnapshot(window.JOB_DATA);
  startElapsedTimer();
  startFileTimers();

  const phase = window.JOB_DATA?.phase;
  if (!["complete", "error"].includes(phase)) {
    connectSSE(window.JOB_ID);
  }
}

function connectSSE(jobId) {
  let historyDone = false;
  const es = new EventSource(`/api/jobs/${jobId}/stream`);
  es.onmessage = (ev) => {
    appendLog(ev.data);
    applyProgressLine(ev.data, historyDone);
    if (ev.data.startsWith("STATE:")) historyDone = true;
  };
  es.onerror = () => appendLog("\u26a0 SSE reconnecting\u2026");
}

function applyProgressLine(line, historyDone = true) {
  if (line.startsWith("STATE:")) {
    try { applyStateSnapshot(JSON.parse(line.slice(6))); } catch (_) {}
    return;
  }
  if (line.startsWith("FILE_START:")) {
    const filename = line.slice(11).trim();
    if (filename) {
      // Freeze timer + mark previous file done
      if (window._currentTitle && window._currentTitle !== filename) {
        if (_fileTimes[window._currentTitle]) _fileTimes[window._currentTitle].endMs = Date.now();
        const prevKey = titleKey(window._currentTitle);
        document.getElementById(`fcard-${prevKey}`)?.classList.replace("encode-file-active", "encode-file-done");
        const prevBar = document.getElementById(`bar-rip-${prevKey}`);
        if (prevBar) prevBar.classList.remove("progress-bar-striped", "progress-bar-animated");
        setTitleRipPct(window._currentTitle, 100);
      }
      // Start timer + mark new file active
      if (!_fileTimes[filename]) _fileTimes[filename] = { startMs: Date.now(), endMs: null };
      window._currentTitle = filename;
      ensureTitleRow(filename);
      const newKey = titleKey(filename);
      document.getElementById(`fcard-${newKey}`)?.classList.add("encode-file-active");
      const newBar = document.getElementById(`bar-rip-${newKey}`);
      if (newBar) newBar.classList.add("progress-bar-striped", "progress-bar-animated");
    }
    setPhase("ripping");

  } else if (line.startsWith("PRGT:")) {
    setPhase("ripping");
  } else if (line.startsWith("PRGV:")) {
    const parts = line.slice(5).split(",");
    if (parts.length === 3 && window._currentTitle) {
      const cur = parseInt(parts[0]), max = parseInt(parts[2]);
      if (max > 0) {
        setTitleRipPct(window._currentTitle, Math.min(100, Math.round(cur * 100 / max)));
        updateOverallBar();
      }
    }
  } else if (line.startsWith("DONE:")) {
    const code = line.slice(5).trim();
    // Freeze the last active file timer
    if (window._currentTitle) {
      if (_fileTimes[window._currentTitle]) _fileTimes[window._currentTitle].endMs = Date.now();
      const key = titleKey(window._currentTitle);
      document.getElementById(`fcard-${key}`)?.classList.replace("encode-file-active", "encode-file-done");
      const bar = document.getElementById(`bar-rip-${key}`);
      if (bar) bar.classList.remove("progress-bar-striped", "progress-bar-animated");
    }
    if (code === "0") {
      setPhase("awaiting_name");
      document.querySelectorAll("[id^='bar-rip-']").forEach(el => el.style.width = "100%");
      // Only reload during a live session — not during history replay. During replay,
      // STATE arrives after DONE and will apply the correct current phase (e.g. uploading).
      if (historyDone && !document.getElementById("confirm-name-panel")) {
        window.location.reload();
      }
    } else {
      setPhase("error");
    }
    updateOverallBar();
  } else if (line.startsWith("FILE_BYTES:")) {
    // FILE_BYTES:filename,pct  — per-file progress estimated from actual bytes on disk
    const rest = line.slice(11);
    const commaIdx = rest.lastIndexOf(",");
    if (commaIdx !== -1) {
      const filename = rest.slice(0, commaIdx);
      const pct = parseInt(rest.slice(commaIdx + 1));
      if (!isNaN(pct)) setTitleRipPct(filename, pct);
    }
  } else if (line.startsWith("BYTES_WRITTEN:")) {
    const bytes = parseInt(line.slice(14));
    const totalBytes = window.JOB_DATA?.disc_size_bytes || 0;
    if (totalBytes > 0) {
      const pct = Math.min(99, Math.round(bytes * 100 / totalBytes));
      const bar = document.getElementById("overall-bar");
      const lbl = document.getElementById("overall-pct-label");
      const sizeLbl = document.getElementById("overall-size-label");
      if (bar) { bar.style.width = pct + "%"; bar.textContent = pct > 5 ? pct + "%" : ""; }
      if (lbl) lbl.textContent = pct + "%";
      if (sizeLbl) sizeLbl.textContent = `${_fmtGB(bytes)} / ${_fmtGB(totalBytes)} GB`;
    }
  } else if (line.startsWith("UPLD_PRE:")) {
    const filename = line.slice(9).trim();
    ensureTitleRow(filename);
    setTitleRipPct(filename, 100);
  } else if (line.startsWith("UPLD_START:")) {
    setPhase("uploading");
  } else if (line.startsWith("UPLD_PROG:")) {
    const rest = line.slice(10).trim();
    const idx = rest.lastIndexOf(",");
    if (idx !== -1) {
      setTitleUploadPct(rest.slice(0, idx), parseInt(rest.slice(idx + 1)));
      updateOverallBar();
    }
  } else if (line.startsWith("UPLD_DONE:")) {
    const filename = line.slice(10).trim();
    setTitleUploadPct(filename, 100);
    updateOverallBar();
  } else if (line.startsWith("UPLD_ALL_DONE:")) {
    const code = line.slice(14).trim();
    setPhase(code === "0" ? "complete" : "error");
    if (code === "0") {
      document.getElementById("overall-bar")?.style && (document.getElementById("overall-bar").style.width = "100%");
      const lbl = document.getElementById("overall-pct-label");
      if (lbl) lbl.textContent = "100%";
    }
  }
}

function applyStateSnapshot(state) {
  window.JOB_DATA = state;  // keep JOB_DATA current so title_sizes is always fresh
  setPhase(state.phase);
  const bar = document.getElementById("overall-bar");
  const lbl = document.getElementById("overall-pct-label");
  if (bar) bar.style.width = state.overall_pct + "%";
  if (lbl) lbl.textContent = state.overall_pct + "%";
  for (const [filename, t] of Object.entries(state.titles || {})) {
    ensureTitleRow(filename);
    setTitleRipPct(filename, t.rip_pct);
    if (t.upload_pct > 0) setTitleUploadPct(filename, t.upload_pct);
  }
  updateUploadSizeLabel();
}

// ---------------------------------------------------------------------------
// DOM helpers
// ---------------------------------------------------------------------------

function titleKey(filename) {
  return filename.replace(/[\s.\-]/g, "_");
}

function ensureTitleRow(filename) {
  const key = titleKey(filename);
  if (document.getElementById("bar-rip-" + key)) return;
  const placeholder = document.getElementById("no-titles-row");
  if (placeholder) placeholder.style.display = "none";
  const container = document.getElementById("file-cards");
  if (!container) return;

  const sizeBytes = (window.JOB_DATA?.title_sizes || {})[filename] || 0;
  const sizeLabel = sizeBytes > 0 ? `<small class="text-muted font-monospace">${_fmtGB(sizeBytes)} GB</small>` : "";

  const div = document.createElement("div");
  div.id = `fcard-${key}`;
  div.className = "encode-file-card mb-2 p-2 rounded border";
  div.innerHTML = `
    <div class="d-flex justify-content-between align-items-center mb-1">
      <span class="small fw-semibold text-truncate" style="max-width:55%;" title="${esc(filename)}">${esc(filename)}</span>
      <div class="d-flex align-items-center gap-3">
        ${sizeLabel}
        <small class="text-muted font-monospace" id="elapsed-${key}">—</small>
        <small id="pct-${key}" class="text-muted fw-semibold" style="min-width:2.8rem;text-align:right;">0%</small>
      </div>
    </div>
    <div class="progress" style="height:8px;">
      <div id="bar-rip-${key}" class="progress-bar bg-success" style="width:0%;transition:width .3s ease;"></div>
      <div id="bar-upload-${key}" class="progress-bar bg-warning" style="width:0%;transition:width .3s ease;"></div>
    </div>`;
  container.insertBefore(div, placeholder);
}

function setTitleRipPct(filename, pct) {
  const key = titleKey(filename);
  const bar = document.getElementById("bar-rip-" + key);
  const lbl = document.getElementById("pct-" + key);
  if (bar) bar.style.width = pct + "%";
  if (lbl && !lbl.textContent.includes("\u2191")) lbl.textContent = pct + "%";
}

function setTitleUploadPct(filename, pct) {
  const key = titleKey(filename);
  const rip = document.getElementById("bar-rip-" + key);
  const upl = document.getElementById("bar-upload-" + key);
  const lbl = document.getElementById("pct-" + key);
  if (rip) rip.style.width = Math.max(0, 100 - pct) + "%";
  if (upl) upl.style.width = pct + "%";
  if (lbl) lbl.textContent = (pct < 100 ? "\u2191 " : "") + pct + "%";
}

function _fmtGB(bytes) {
  return (bytes / 1073741824).toFixed(1);
}

function _normalizeCodec(raw) {
  if (!raw) return "";
  const s = raw.toUpperCase();
  if (s.includes("HEVC") || s.includes("H.265") || s.includes("H265") || s.includes("MPЕGH")) return "HEVC";
  if (s.includes("AVC")  || s.includes("H.264") || s.includes("H264") || s.includes("MPEG4 AVC") || s.includes("MPEG-4 AVC")) return "H264";
  if (s.includes("VC-1") || s.includes("VC1"))   return "VC1";
  if (s.includes("MPEG-2") || s.includes("MPEG2")) return "MPEG2";
  if (s.includes("MPEG-1") || s.includes("MPEG1")) return "MPEG1";
  if (s.includes("AV1"))  return "AV1";
  if (s.includes("VP9"))  return "VP9";
  if (s.includes("VP8"))  return "VP8";
  return raw; // unknown — show as-is
}

function updateOverallBar() {
  let total = 0, count = 0;
  document.querySelectorAll("[id^='bar-rip-']").forEach(rip => {
    const key = rip.id.slice(8);
    const upl = document.getElementById("bar-upload-" + key);
    const rPct = parseFloat(rip.style.width || "0");
    const uPct = parseFloat(upl?.style.width || "0");
    total += uPct > 0 ? 50 + uPct / 2 : rPct / 2;
    count++;
  });
  if (!count) return;
  const pct = Math.round(total / count);
  const bar = document.getElementById("overall-bar");
  const lbl = document.getElementById("overall-pct-label");
  if (bar) {
    bar.style.width = pct + "%";
    if (pct > 5) bar.textContent = pct + "%";
  }
  if (lbl) lbl.textContent = pct + "%";
  updateUploadSizeLabel();
}

function updateUploadSizeLabel() {
  const sizes = window.JOB_DATA?.title_sizes || {};
  if (!Object.keys(sizes).length) return;
  let bytesUploaded = 0, bytesTotal = 0;
  for (const [filename, fileSize] of Object.entries(sizes)) {
    bytesTotal += fileSize;
    const upl = document.getElementById("bar-upload-" + titleKey(filename));
    const uPct = parseFloat(upl?.style.width || "0");
    bytesUploaded += fileSize * uPct / 100;
  }
  if (!bytesTotal) return;
  const sizeLbl = document.getElementById("overall-size-label");
  if (sizeLbl) sizeLbl.textContent = `${_fmtGB(bytesUploaded)} / ${_fmtGB(bytesTotal)} GB`;
}

function setPhase(phase) {
  const badge = document.getElementById("phase-badge");
  if (!badge) return;
  badge.dataset.phase = phase;
  badge.className = `badge fs-6 phase-badge-${phase}`;
  const _phaseLabel = { ripping: "Encoding" };
  badge.textContent = _phaseLabel[phase] || phase.replace(/_/g, " ").replace(/\b\w/g, c => c.toUpperCase());
  const bar = document.getElementById("overall-bar");
  if (bar) bar.className = `progress-bar phase-bar-${phase}`;
}

function appendLog(line) {
  const list = document.getElementById("log-list");
  if (!list) return;
  const li = document.createElement("li");
  li.style.cssText = "line-height:1.6;border-bottom:1px solid var(--bs-border-color);padding:.1rem .5rem;font-size:.78rem;";
  li.textContent = `${new Date().toISOString().slice(11, 19)} — ${line}`;
  list.insertBefore(li, list.firstChild);
  while (list.children.length > 200) list.removeChild(list.lastChild);
}

function startElapsedTimer() {
  const el = document.getElementById("elapsed");
  if (!el || !window.JOB_STARTED_AT) return;
  const start = new Date(window.JOB_STARTED_AT + "Z");
  setInterval(() => {
    el.textContent = _fmtElapsed(Math.floor((Date.now() - start) / 1000));
  }, 1000);
}

// ---------------------------------------------------------------------------
// Storage bar
// ---------------------------------------------------------------------------

function updateStorageBar(stor) {
  const lbl = document.getElementById("storage-free-label");
  const bar = document.getElementById("storage-bar");
  if (lbl) lbl.textContent = stor.free_human;
  if (bar) {
    bar.style.width = stor.pct_used + "%";
    bar.className = "progress-bar " + (stor.pct_used > 85 ? "bg-danger" : stor.pct_used > 70 ? "bg-warning" : "bg-info");
  }
}

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

function humanBytes(n) {
  const units = ["B","KB","MB","GB","TB"];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
  return `${n.toFixed(1)} ${units[i]}`;
}

function esc(s) {
  return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;")
                  .replace(/"/g,"&quot;").replace(/'/g,"&#39;");
}

// ---------------------------------------------------------------------------
// Live job list — main dashboard
// ---------------------------------------------------------------------------

let _jobsSource = null;

function initDashboard() {
  if (_jobsSource) { _jobsSource.close(); _jobsSource = null; }
  _jobsSource = new EventSource("/api/jobs/stream");
  _jobsSource.onmessage = (ev) => {
    try { _applyJobList(JSON.parse(ev.data)); } catch (_) {}
  };
  _jobsSource.onerror = () => {
    // Reconnect is handled by the browser automatically for EventSource
  };
}

function _applyJobList(jobs) {
  const container = document.getElementById("jobs-grid");
  const emptyMsg  = document.getElementById("jobs-empty");
  if (!container) return;

  const existing = new Set(Array.from(container.querySelectorAll("[data-job-id]"))
                                 .map(el => el.dataset.jobId));
  const incoming = new Set(jobs.map(j => j.id));

  // Remove cards for jobs that no longer exist
  existing.forEach(id => {
    if (!incoming.has(id)) {
      const el = container.querySelector(`[data-job-id="${id}"]`);
      if (el) el.remove();
    }
  });

  // Add or update cards
  jobs.forEach(job => {
    const card = _buildJobCard(job);
    const old  = container.querySelector(`[data-job-id="${job.id}"]`);
    if (old) old.replaceWith(card);
    else     container.appendChild(card);
  });

  if (emptyMsg) emptyMsg.style.display = jobs.length ? "none" : "";
}

function _buildJobCard(job) {
  const wrapper = document.createElement("div");
  wrapper.className = "col-12 col-md-6 col-xl-4";
  wrapper.dataset.jobId = job.id;

  const phase     = job.phase.replace("ripping", "encoding").replace(/_/g, " ");
  const title     = job.movie_folder || `disc:${job.disc} (encoding)`;
  const phaseCls  = `phase-badge-${job.phase}`;
  const barCls    = `phase-bar-${job.phase}`;
  const pct       = job.overall_pct || 0;
  const errorHtml = job.error
    ? `<div class="text-danger small mt-1 text-truncate">${esc(job.error)}</div>` : "";

  wrapper.innerHTML = `
    <a href="/jobs/${esc(job.id)}" class="text-decoration-none">
      <div class="card h-100 border-secondary">
        <div class="card-body">
          <div class="d-flex justify-content-between align-items-start mb-2">
            <h6 class="card-title mb-0 text-truncate" style="max-width:180px;"
                title="${esc(title)}">${esc(title)}</h6>
            <span class="badge ${phaseCls}">${esc(_capitalise(phase))}</span>
          </div>
          <div class="progress mb-1" style="height:8px;">
            <div class="progress-bar ${barCls}" style="width:${pct}%"></div>
          </div>
          <small class="text-muted">${pct}%</small>
          ${errorHtml}
        </div>
      </div>
    </a>`;
  return wrapper;
}

function _capitalise(s) {
  return s.replace(/\b\w/g, c => c.toUpperCase());
}
