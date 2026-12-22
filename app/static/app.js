"use strict";

// ---------------------------------------------------------------------------
// Утилиты
// ---------------------------------------------------------------------------

const $ = (id) => document.getElementById(id);

function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

function fmtSize(n) {
  if (n >= 1024 ** 3) return (n / 1024 ** 3).toFixed(2) + " ГБ";
  if (n >= 1024 ** 2) return (n / 1024 ** 2).toFixed(2) + " МБ";
  if (n >= 1024) return (n / 1024).toFixed(1) + " КБ";
  return n + " Б";
}

function fmtDate(ts) {
  if (!ts) return "—";
  return new Date(ts * 1000).toLocaleString("ru-RU");
}

async function api(path, method, body) {
  const opts = { method: method || "GET", headers: { "Content-Type": "application/json" } };
  if (body !== undefined) opts.body = JSON.stringify(body);
  const r = await fetch(path, opts);
  let data = null;
  try { data = await r.json(); } catch (e) { /* пусто */ }
  if (!r.ok) {
    throw new Error((data && data.error) || ("HTTP " + r.status));
  }
  return data;
}

// ---------------------------------------------------------------------------
// Состояние
// ---------------------------------------------------------------------------

const state = {
  tab: "file",
  // по каждому виду: текущая задача и результат
  jobs: {
    file: { taskId: null, verifyId: null, scanResult: null, verifyResult: null,
            timer: null, active: false, paused: false, stopping: false, phase: "" },
    dir:  { taskId: null, verifyId: null, scanResult: null, verifyResult: null,
            timer: null, active: false, paused: false, stopping: false, phase: "" },
  },
  picker: { target: null, path: null },
};

function anyActive() {
  return state.jobs.file.active || state.jobs.dir.active;
}

// ---------------------------------------------------------------------------
// Источники и исключения
// ---------------------------------------------------------------------------

async function loadState() {
  const st = await api("/api/state");
  renderList("sources", st.sources);
  renderList("excludes", st.excludes);
  $("db-warn").hidden = !!st.db_persistent;
  applySettings(st.settings);
  for (const kind of ["file", "dir"]) {
    renderDraft(kind, st.tasks[kind] ? null : st.drafts[kind]);
  }
  for (const kind of ["file", "dir"]) {
    if (st.saved[kind] && !st.tasks[kind]) await loadSaved(kind, st.saved[kind]);
  }
  for (const kind of ["file", "dir"]) {
    if (st.tasks[kind]) await reconnect(kind, st.tasks[kind]);
  }
  lockUI();
}

function applySettings(settings) {
  const shared = settings.file || settings.dir;
  for (const kind of ["file", "dir"]) {
    const s = settings[kind] || shared;
    if (s && s.min_size_mb !== undefined) $(kind + "-min").value = s.min_size_mb;
  }
  if (shared) {
    $("use-date").checked = !!shared.use_date;
    $("use-hash").checked = !!shared.use_hash;
    if (shared.hash_mb !== undefined) $("hash-mb").value = shared.hash_mb;
  }
}

// Переподключение к задаче, которая жила без вкладки (перезагрузка страницы)
async function reconnect(kind, info) {
  const job = state.jobs[kind];
  let t;
  try { t = await api("/api/task/" + info.id); } catch (e) { return; }
  if (info.state === "done" && t.result) {
    if (t.kind.startsWith("scan_")) {
      job.scanResult = t.result;
      job.scanResultTaskId = t.id;
    } else {
      job.verifyResult = t.result;
      job.verifyId = t.id;
    }
    renderResults(kind);
    return;
  }
  if (t.kind.startsWith("scan_")) job.taskId = t.id; else job.verifyId = t.id;
  job.active = true;
  job.paused = info.state === "paused";
  job.phase = t.phase || "walk";
  updateScanButton(kind);
  updateSlot(kind);
  lockUI();
  if (job.paused) {
    showProgress(kind, true, "Пауза: прогресс сохранён. «Продолжить» — с этого места.");
    $(kind + "-progress").querySelector(".bar").hidden = true;
  } else {
    poll(kind);
  }
}

// Баннер приостановленной задачи (черновик переживает перезапуск контейнера)
function renderDraft(kind, info) {
  const old = document.querySelector("#" + kind + "-results").previousElementSibling;
  if (old && old.classList.contains("draftbox")) old.remove();
  if (!info) return;
  const div = document.createElement("div");
  div.className = "warnbox draftbox";
  const params = info.params || {};
  const what = info.kind.startsWith("scan_") ? "поиск с хэшем" : "расширенная проверка";
  const span = document.createElement("span");
  span.textContent = `⏸ Приостановлена ${what} (хэш первых ${params.hash_mb || 1} МБ)` +
    (info.done ? `, записей с хэшем: ${info.done}` : "") +
    `. Черновик переживает перезапуск контейнера.`;
  const bResume = document.createElement("button");
  bResume.className = "btn small";
  bResume.textContent = "Продолжить";
  bResume.onclick = async () => {
    try {
      const t = await api("/api/draft/" + kind + "/resume", "POST");
      const job = state.jobs[kind];
      if (info.kind.startsWith("scan_")) job.taskId = t.id; else job.verifyId = t.id;
      job.active = true;
      job.paused = false;
      job.phase = "hash";
      renderDraft(kind, null);
      showProgress(kind, true, "продолжаю…");
      $(kind + "-progress").querySelector(".bar").hidden = false;
      setBar(kind, null);
      updateScanButton(kind);
      lockUI();
      poll(kind);
    } catch (e) { alert("Не удалось продолжить: " + e.message); }
  };
  const bDelete = document.createElement("button");
  bDelete.className = "btn small";
  bDelete.textContent = "Удалить черновик";
  bDelete.onclick = async () => {
    try {
      await api("/api/draft/" + kind + "/delete", "POST");
      renderDraft(kind, null);
    } catch (e) { alert(e.message); }
  };
  div.appendChild(span);
  div.appendChild(bResume);
  div.appendChild(bDelete);
  $("tab-" + kind).insertBefore(div, $("tab-" + kind).querySelector(".controls"));
}

// Сохранённый до перезапуска сервера результат
async function loadSaved(kind, saved) {
  let data;
  try { data = await api("/api/last?tab=" + kind); } catch (e) { return; }
  const job = state.jobs[kind];
  job.scanResult = data.scan;
  job.verifyResult = data.verify;
  renderResults(kind);
  const note = document.createElement("div");
  note.className = "hint";
  note.textContent = "Показан результат, сохранённый до перезапуска сервера (" +
    new Date(saved.created * 1000).toLocaleString("ru-RU") + "). Экспорт доступен.";
  $(kind + "-results").prepend(note);
}

function renderList(kind, paths) {
  const ul = $(kind === "sources" ? "sources-list" : "excludes-list");
  const empty = $(kind === "sources" ? "sources-empty" : "excludes-empty");
  ul.innerHTML = "";
  empty.hidden = paths.length > 0;
  for (const p of paths) {
    const li = document.createElement("li");
    const span = document.createElement("span");
    span.className = "path";
    span.textContent = p;
    span.title = p;
    const btn = document.createElement("button");
    btn.className = "xbtn";
    btn.textContent = "✕";
    btn.title = "Удалить";
    btn.onclick = async () => {
      if (anyActive()) { alert("Дождитесь завершения или остановки текущей задачи"); return; }
      try {
        await api("/api/" + (kind === "sources" ? "sources" : "excludes") +
                  "?path=" + encodeURIComponent(p), "DELETE");
        await loadState();
      } catch (e) { alert("Не удалось удалить: " + e.message); }
    };
    li.appendChild(span);
    li.appendChild(btn);
    ul.appendChild(li);
  }
}

// ---------------------------------------------------------------------------
// Пикер папок (серверный обход файловой системы контейнера)
// ---------------------------------------------------------------------------

function openPicker(target) {
  if (anyActive()) { alert("Дождитесь завершения или остановки текущей задачи"); return; }
  state.picker.target = target;
  state.picker.path = null; // начнём с корня
  $("picker-title").textContent = target === "sources"
    ? "Источник: выберите папку для поиска"
    : "Исключение: выберите папку, которую не учитывать";
  $("picker-error").hidden = true;
  $("picker").hidden = false;
  browsePicker("/");
}

function closePicker() {
  $("picker").hidden = true;
  state.picker.target = null;
}

async function browsePicker(path) {
  $("picker-error").hidden = true;
  let data;
  try {
    data = await api("/api/browse?path=" + encodeURIComponent(path || "/"));
  } catch (e) {
    $("picker-error").textContent = e.message;
    $("picker-dirs").innerHTML = "";
    $("picker-input").value = path || "/";
    return;
  }
  state.picker.path = data.path;
  $("picker-input").value = data.path;
  const ul = $("picker-dirs");
  ul.innerHTML = "";
  if (!data.dirs.length) {
    const li = document.createElement("li");
    li.className = "hint";
    li.textContent = "В этой папке нет вложенных каталогов";
    ul.appendChild(li);
  }
  for (const d of data.dirs) {
    const li = document.createElement("li");
    const a = document.createElement("a");
    a.href = "#";
    a.textContent = d.split("/").pop() + "/";
    a.title = d;
    a.onclick = (ev) => { ev.preventDefault(); browsePicker(d); };
    li.appendChild(a);
    ul.appendChild(li);
  }
  $("picker-up").disabled = !data.parent;
  $("picker-up").dataset.parent = data.parent || "";
}

function initPicker() {
  $("btn-add-source").onclick = () => openPicker("sources");
  $("btn-add-exclude").onclick = () => openPicker("excludes");
  $("picker-cancel").onclick = closePicker;
  $("picker-open").onclick = () => browsePicker($("picker-input").value);
  $("picker-input").onkeydown = (ev) => {
    if (ev.key === "Enter") browsePicker($("picker-input").value);
  };
  $("picker-up").onclick = () => {
    const parent = $("picker-up").dataset.parent;
    if (parent) browsePicker(parent);
  };
  $("picker-select").onclick = async () => {
    const path = state.picker.path;
    if (!path) return;
    try {
      await api("/api/" + (state.picker.target === "sources" ? "sources" : "excludes"),
                "POST", { path: path });
      closePicker();
      await loadState();
    } catch (e) {
      $("picker-error").textContent = e.message;
      $("picker-error").hidden = false;
    }
  };
}

// ---------------------------------------------------------------------------
// Вкладки-закладки
// ---------------------------------------------------------------------------

function initTabs() {
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.onclick = () => {
      state.tab = btn.dataset.tab;
      document.querySelectorAll(".tab").forEach((b) => b.classList.toggle("active", b === btn));
      $("tab-file").hidden = state.tab !== "file";
      $("tab-dir").hidden = state.tab !== "dir";
    };
  });
}

// ---------------------------------------------------------------------------
// Прогресс, слот кнопок, блокировки
// ---------------------------------------------------------------------------

function showProgress(kind, on, text) {
  $(kind + "-progress").hidden = !on;
  if (text !== undefined) $(kind + "-ptext").textContent = text;
}

function progressText(t) {
  if (t.total) {
    const done = t.hashed || 0;
    const pct = Math.round(done * 100 / t.total);
    return `хэширование: ${done} из ${t.total} (${pct}%)` +
           (t.message ? " · " + t.message : "");
  }
  const phase = t.phase === "hash" ? "хэширование" : "обход";
  return `${phase}: просмотрено ${t.files_seen} записей, каталогов ${t.dirs_seen}` +
         (t.message ? " · " + t.message : "");
}

// Полоса прогресса: в фазе хэширования — процент «X из Y», иначе — бегунок
function setBar(kind, t) {
  const fill = $(kind + "-progress").querySelector(".bar-fill");
  if (t && t.total) {
    const pct = Math.min(100, Math.round((t.hashed || 0) * 100 / t.total));
    fill.classList.remove("indet");
    fill.style.width = pct + "%";
  } else {
    fill.classList.add("indet");
    fill.style.width = "";
  }
}

// Слот в панели прогресса: одна кнопка, меняющая название и действие
// по состоянию задачи: Остановить (обход) → Пауза (хэширование) → Продолжить.
function updateSlot(kind) {
  const job = state.jobs[kind];
  const btn = $(kind + "-slot");
  if (!job.active) return;
  btn.disabled = false;
  if (job.paused) {
    btn.textContent = "Продолжить";
    btn.onclick = () => resumeTask(kind);
  } else if (job.stopping) {
    btn.textContent = "Останавливаю…";
    btn.disabled = true;
    btn.onclick = null;
  } else if (job.phase === "hash") {
    btn.textContent = "Пауза";
    btn.onclick = () => pauseTask(kind);
  } else {
    btn.textContent = "Остановить";
    btn.onclick = () => cancelTask(kind);
  }
}

// Главная кнопка вкладки: в покое «Найти дубликаты…», на паузе
// «Запустить заново» (деструктив — с подтверждением).
function updateScanButton(kind) {
  const job = state.jobs[kind];
  const btn = $(kind + "-scan");
  btn.textContent = job.paused
    ? "Запустить заново"
    : (kind === "file" ? "Найти дубликаты файлов" : "Найти дубликаты каталогов");
  btn.disabled = job.active && !job.paused;
}

// Галочки, мин. размер и пикер источников блокируются,
// пока есть активная или приостановленная задача.
// Поле N МБ активно всегда: изменение во время задачи её не ломает
// (задача использует N, зафиксированный на старте).
function lockUI() {
  const locked = anyActive();
  $("use-date").disabled = locked;
  $("file-min").disabled = locked;
  $("dir-min").disabled = locked;
  $("btn-add-source").disabled = locked;
  $("btn-add-exclude").disabled = locked;
}

// ---------------------------------------------------------------------------
// Поиск (быстрый/хэш) и расширенная проверка
// ---------------------------------------------------------------------------

async function startScan(kind) {
  const job = state.jobs[kind];
  if (job.timer || (job.active && !job.paused)) return; // уже идёт
  const minRaw = parseFloat($(kind + "-min").value);
  if (isNaN(minRaw) || minRaw < 0) { alert("Укажите минимальный размер числом ≥ 0"); return; }
  const useHash = $("use-hash").checked;
  let hashMb = 1;
  if (useHash) {
    hashMb = parseInt($("hash-mb").value, 10);
    if (!hashMb || hashMb < 1) { alert("Размер контрольной суммы — целое число ≥ 1 МБ"); return; }
  }
  job.scanResult = null;
  job.verifyResult = null;
  job.paused = false;
  job.stopping = false;
  job.phase = "walk";
  job.active = true;
  renderResults(kind);
  renderDraft(kind, null);  // новый поиск сбрасывает черновик вкладки
  updateScanButton(kind);
  lockUI();
  showProgress(kind, true, "запуск…");
  setBar(kind, null);
  updateSlot(kind);
  try {
    const t = await api("/api/scan", "POST", {
      kind: kind,
      min_size_mb: minRaw,
      use_date: $("use-date").checked,
      use_hash: useHash,
      hash_mb: hashMb,
    });
    job.taskId = t.id;
    poll(kind);
  } catch (e) {
    job.active = false;
    showProgress(kind, false);
    updateScanButton(kind);
    lockUI();
    renderError(kind, e.message);
  }
}

async function startVerify(kind) {
  const job = state.jobs[kind];
  if (job.timer || !job.scanResult) return;
  const hashMb = parseInt($("hash-mb").value, 10);
  if (!hashMb || hashMb < 1) { alert("Размер контрольной суммы — целое число ≥ 1 МБ"); return; }
  job.active = true;
  job.stopping = false;
  job.phase = "hash";
  updateScanButton(kind);
  lockUI();
  showProgress(kind, true, "запуск расширенной проверки…");
  setBar(kind, null);
  updateSlot(kind);
  try {
    const t = await api("/api/verify", "POST",
                        { scan_id: job.scanResultTaskId, hash_mb: hashMb });
    job.verifyId = t.id;
    poll(kind);
  } catch (e) {
    job.active = false;
    showProgress(kind, false);
    updateScanButton(kind);
    lockUI();
    renderError(kind, "Расширенная проверка: " + e.message);
  }
}

async function pauseTask(kind) {
  const job = state.jobs[kind];
  const id = job.verifyId || job.taskId;
  if (!id) return;
  job.stopping = true;
  updateSlot(kind);
  showProgress(kind, true, "останавливаю хэширование… текущий файл будет досчитан");
  try {
    await api("/api/task/" + id + "/pause", "POST");
  } catch (e) {
    // задача могла завершиться — poll обработает состояние
    job.stopping = false;
    updateSlot(kind);
  }
}

async function resumeTask(kind) {
  const job = state.jobs[kind];
  const id = job.verifyId || job.taskId;
  if (!id) return;
  job.paused = false;
  job.stopping = false;
  updateScanButton(kind);
  updateSlot(kind);
  showProgress(kind, true, "продолжаю…");
  $(kind + "-progress").querySelector(".bar").hidden = false;
  try {
    await api("/api/task/" + id + "/resume", "POST");
    poll(kind);
  } catch (e) {
    job.active = false;
    showProgress(kind, false);
    updateScanButton(kind);
    lockUI();
    renderError(kind, "Продолжение: " + e.message);
  }
}

function poll(kind) {
  const job = state.jobs[kind];
  if (job.timer) clearInterval(job.timer);
  job.timer = setInterval(async () => {
    let t;
    try {
      t = await api("/api/task/" + (job.verifyId ? job.verifyId : job.taskId));
    } catch (e) {
      clearInterval(job.timer); job.timer = null;
      job.active = false;
      showProgress(kind, false);
      updateScanButton(kind);
      lockUI();
      renderError(kind, e.message);
      return;
    }
    if (t.state === "running") {
      job.phase = t.phase;
      showProgress(kind, true, progressText(t));
      setBar(kind, t);
      updateSlot(kind);
      return;
    }
    if (t.state === "paused") {
      clearInterval(job.timer); job.timer = null;
      job.paused = true;
      job.stopping = false;
      showProgress(kind, true,
        "Пауза: хэширование остановлено, прогресс сохранён. «Продолжить» — с этого места.");
      $(kind + "-progress").querySelector(".bar").hidden = true;
      updateScanButton(kind);
      updateSlot(kind);
      return;
    }
    clearInterval(job.timer); job.timer = null;
    job.active = false;
    job.paused = false;
    job.stopping = false;
    job.phase = "";
    showProgress(kind, false);
    updateScanButton(kind);
    lockUI();
    if (t.state === "cancelled") {
      renderError(kind, "Операция остановлена.");
      return;
    }
    if (t.state === "error") {
      renderError(kind, "Ошибка: " + (t.error || "неизвестная"));
      return;
    }
    // done
    if (t.kind === "scan_file" || t.kind === "scan_dir") {
      job.scanResult = t.result;
      job.scanResultTaskId = t.id;
      job.verifyId = null;
    } else {
      job.verifyResult = t.result;
      job.verifyId = null;
    }
    renderResults(kind);
  }, 700);
}

function cancelTask(kind) {
  const job = state.jobs[kind];
  const id = job.verifyId ? job.verifyId : job.taskId;
  if (id) api("/api/task/" + id, "POST").catch(() => {});
}

// ---------------------------------------------------------------------------
// Отрисовка результатов
// ---------------------------------------------------------------------------

function renderError(kind, msg) {
  const box = $(kind + "-results");
  box.innerHTML = "";
  const div = document.createElement("div");
  div.className = "error";
  div.textContent = msg;
  box.appendChild(div);
}

function renderResults(kind) {
  const job = state.jobs[kind];
  const box = $(kind + "-results");
  box.innerHTML = "";

  const res = job.scanResult;
  if (!res) return;

  // сводка
  const sum = document.createElement("div");
  sum.className = "summary";
  if (res.kind === "file") {
    sum.innerHTML = `Найдено групп: <b>${res.group_count}</b> · файлов: <b>${res.files_total}</b>` +
                    ` · лишний объём: <b>${fmtSize(res.wasted_bytes)}</b>`;
  } else {
    sum.innerHTML = `Найдено групп: <b>${res.group_count}</b> · каталогов: <b>${res.dirs_total}</b>`;
  }
  box.appendChild(sum);

  // кнопка расширенной проверки — только если поиск был без хэша
  if (res.group_count > 0 && !job.verifyResult && !res.hash_mode) {
    const bar = document.createElement("div");
    bar.className = "verifybar";
    const btn = document.createElement("button");
    btn.className = "btn primary";
    let mb = parseInt($("hash-mb").value, 10);
    if (!mb || mb < 1) mb = 1;
    btn.textContent = "Расширенная проверка — хэш первых " + mb + " МБ";
    btn.onclick = () => startVerify(kind);
    const note = document.createElement("span");
    note.className = "hint";
    note.textContent = "проверяет все найденные группы";
    bar.appendChild(btn);
    bar.appendChild(note);
    box.appendChild(bar);
  }

  if (!res.group_count) {
    const ok = document.createElement("div");
    ok.className = "hint";
    ok.textContent = "Дубликаты не найдены.";
    box.appendChild(ok);
  }

  // группы
  const verGroups = job.verifyResult ? job.verifyResult.groups : null;
  res.groups.forEach((g, gi) => {
    box.appendChild(renderGroup(kind, g, verGroups ? verGroups[gi] : null));
  });

  // недоступные пути
  if (res.inaccessible && res.inaccessible.length) {
    const warn = document.createElement("div");
    warn.className = "warnbox";
    warn.textContent = "Недоступно для обхода: " + res.inaccessible.length +
      " — " + res.inaccessible.slice(0, 20).map((x) => x.path + " (" + x.error + ")").join("; ") +
      (res.inaccessible.length > 20 ? " …" : "");
    box.appendChild(warn);
  }

  if (job.verifyResult && job.verifyResult.errors_total) {
    const warn = document.createElement("div");
    warn.className = "warnbox";
    warn.textContent = "Ошибок чтения при расширенной проверке: " + job.verifyResult.errors_total;
    box.appendChild(warn);
  }
}

function renderGroup(kind, g, ver) {
  const div = document.createElement("div");
  div.className = "group";

  const head = document.createElement("div");
  head.className = "ghead";
  const icon = kind === "file" ? "📄" : "📁";
  let meta = `${fmtSize(g.size)} · ${kind === "file" ? g.count + " копий" : g.count + " каталогов"}`;
  if (g.date) meta += " · " + fmtDate(g.date);
  if (g.truncated) meta += " · показано " + g.files.length + " из " + g.count + " (ограничение выдачи)";
  head.innerHTML = `<span>${icon}</span> <b>${esc(g.name)}</b> <span class="muted">${esc(meta)}</span>`;
  div.appendChild(head);

  // хэш-режим без расширенной проверки: вся группа уже подтверждена одним хэшем
  const selfInfo = g.hash ? { hash: g.hash, n: g.count } : null;

  if (kind === "file") {
    // карта путь -> {hash, bucket}
    const info = {};
    if (ver) {
      for (const h of ver.hashes) {
        for (const p of h.files) info[p] = { hash: h.hash, n: h.files.length };
      }
    }
    const table = document.createElement("table");
    table.className = "ftable";
    for (const f of g.files) {
      const tr = document.createElement("tr");
      const i = info[f.path] || selfInfo;
      const badge = i
        ? `<span class="hbadge ${i.n >= 2 ? "h-ok" : "h-one"}" title="${esc(i.hash)}">${esc(i.hash.slice(0, 12))}${i.n >= 2 ? " ✓" : ""}</span>`
        : "";
      tr.innerHTML = `<td class="pathcode">${esc(f.path)}</td><td class="muted nowrap">${fmtDate(f.mtime)}</td><td>${badge}</td>`;
      table.appendChild(tr);
    }
    div.appendChild(table);
    if (ver && ver.errors && ver.errors.length) {
      div.appendChild(errorLines(ver.errors));
    }
  } else {
    const info = {};
    if (ver) {
      for (const h of ver.hashes) {
        for (const p of h.dirs) info[p] = { hash: h.hash, n: h.dirs.length };
      }
    }
    const table = document.createElement("table");
    table.className = "ftable";
    for (const m of g.members) {
      const tr = document.createElement("tr");
      const i = info[m.path] || selfInfo;
      const badge = i
        ? `<span class="hbadge ${i.n >= 2 ? "h-ok" : "h-one"}" title="${esc(i.hash)}">${esc(i.hash.slice(0, 12))}${i.n >= 2 ? " ✓" : ""}</span>`
        : "";
      tr.innerHTML = `<td class="pathcode">${esc(m.path)}</td>` +
                     `<td class="muted nowrap">${fmtSize(m.size)} · ${m.files}ф</td><td>${badge}</td>`;
      table.appendChild(tr);
    }
    div.appendChild(table);
    if (ver && ver.errors && ver.errors.length) {
      div.appendChild(errorLines(ver.errors));
    }
  }
  return div;
}

function errorLines(errors) {
  const div = document.createElement("div");
  div.className = "errlines";
  div.textContent = "Ошибки чтения: " + errors.map((e) => e.path + " (" + e.error + ")").join("; ");
  return div;
}

// ---------------------------------------------------------------------------
// Старт
// ---------------------------------------------------------------------------

function init() {
  initTabs();
  initPicker();
  $("file-scan").onclick = () => {
    const job = state.jobs.file;
    if (job.paused &&
        !confirm("Нынешний черновик контрольных сумм будет удалён. Запустить заново?")) return;
    startScan("file");
  };
  $("dir-scan").onclick = () => {
    const job = state.jobs.dir;
    if (job.paused &&
        !confirm("Нынешний черновик контрольных сумм будет удалён. Запустить заново?")) return;
    startScan("dir");
  };
  $("export-csv").onclick = () => { window.location = "/api/export?format=csv"; };
  $("export-json").onclick = () => { window.location = "/api/export?format=json"; };
  lockUI();
  loadState().catch((e) => alert("Не удалось загрузить состояние: " + e.message));
}

document.addEventListener("DOMContentLoaded", init);
