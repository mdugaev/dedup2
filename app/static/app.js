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
  index: { files: 0, dirs: 0, last_walk: null },
  code_mtime: 0,
  jobs: {
    file: { taskId: null, scanResult: null, timer: null,
            active: false, paused: false, stopping: false, phase: "",
            refreshOnly: false, stale: false },
    dir:  { taskId: null, scanResult: null, timer: null,
            active: false, paused: false, stopping: false, phase: "",
            refreshOnly: false, stale: false },
  },
  picker: { target: null, path: null },
};

function anyActive() {
  return state.jobs.file.active || state.jobs.dir.active;
}

function hashField() {
  // L1: N проверяется только в хэш-режиме — в быстром режиме значение
  // поля ни на что не влияет, невалидное значение не должно мешать
  if (!$("use-hash").checked) return 1;
  const mb = parseInt($("hash-mb").value, 10);
  if (!mb || mb < 1) { alert("Размер контрольной суммы — целое число ≥ 1 МБ"); return null; }
  return mb;
}

// ---------------------------------------------------------------------------
// Состояние сервера: источники, настройки, черновики, индекс
// ---------------------------------------------------------------------------

async function loadState() {
  const st = await api("/api/state");
  renderList("sources", st.sources);
  renderList("excludes", st.excludes);
  $("db-warn").hidden = !!st.db_persistent;
  renderDbCheck(st.db_check);
  applySettings(st.settings);
  state.index = st.index || state.index;
  state.code_mtime = st.code_mtime || 0;
  $("ver-line").textContent = "Запущена версия " + st.version + " от " +
    fmtDate(st.code_mtime) + " (" + (st.code_path || "") + ")";
  renderFresh();
  for (const kind of ["file", "dir"]) {
    renderDraft(kind, st.tasks[kind] ? null : st.drafts[kind]);
  }
  for (const kind of ["file", "dir"]) {
    if (st.tasks[kind]) await reconnect(kind, st.tasks[kind]);
  }
  lockUI();
  updateButtons();
}

// Целостность базы после нечистого завершения (был убит процесс/пропало
// питание): pending — проверка идёт в фоне, corrupt — плашка восстановления,
// ok/нет данных — молчим (успешная проверка не требует реакции)
function renderDbCheck(info) {
  const box = $("db-check-warn");
  if (!info || info.status === "ok") { box.hidden = true; return; }
  box.hidden = false;
  if (info.status === "pending") {
    box.className = "hint";
    box.textContent = "Идёт фоновая проверка целостности базы после неполного завершения…";
  } else {
    box.className = "warnbox";
    box.textContent = "Индекс повреждён" + (info.detail ? ": " + info.detail : "") +
      ". Нажмите «Удалить индекс», затем «Обновить индекс» — индекс пересоберётся обходом.";
  }
}

function applySettings(settings) {
  // M2: глобальные настройки — в settings.shared, порог — по вкладке
  const shared = settings.shared || {};
  for (const kind of ["file", "dir"]) {
    const s = settings[kind] || {};
    if (s.min_size_mb !== undefined) $(kind + "-min").value = s.min_size_mb;
  }
  $("use-date").checked = !!shared.use_date;
  $("use-hash").checked = !!shared.use_hash;
  if (shared.hash_mb !== undefined) $("hash-mb").value = shared.hash_mb;
  // «Игнорировать имена папок» — настройка только вкладки каталогов
  $("dir-ignore-names").checked = !!(settings.dir || {}).ignore_names;
}

// Пометка свежести индекса
function renderFresh() {
  for (const kind of ["file", "dir"]) {
    const box = $(kind + "-fresh");
    const ix = state.index;
    if (ix.walk_incomplete) {
      box.hidden = false;
      box.className = "warnbox";
      box.textContent = "Индекс неполон: предыдущий обход был прерван. " +
        "Следующий «Найти дубликаты» достроит его автоматически " +
        "(или нажмите «Обновить индекс»).";
      continue;
    }
    if (!ix.last_walk) {
      box.hidden = false;
      box.className = "hint";
      box.textContent = "Индекс пуст: первый «Найти дубликаты» построит его автоматически (обход без хэшей).";
      continue;
    }
    box.hidden = false;
    box.className = "hint";
    box.textContent = `Индекс: ${ix.files} файлов, ${ix.dirs} каталогов; обход от ${fmtDate(ix.last_walk)}. ` +
      "Новые файлы не учтены — «Обновить индекс» (хэши не пересчитывает).";
  }
}

function updateButtons() {
  // «Проверить актуальность» недоступна и без результата, и пока есть
  // активная задача: сервер в это время сверку блокирует (409)
  const busy = anyActive();
  for (const kind of ["file", "dir"]) {
    $(kind + "-check").disabled = !state.jobs[kind].scanResult || busy;
  }
}

// Переподключение к задаче, которая жила без вкладки (перезагрузка страницы)
async function reconnect(kind, info) {
  const job = state.jobs[kind];
  let t;
  try { t = await api("/api/task/" + info.id); } catch (e) { return; }
  if (info.state === "done" && t.result) {
    // M6: refresh-задача не даёт результата поиска — её список не
    // показываем как свежий (серверный экспорт в этот момент отдаёт
    // прежний результат с пометкой stale); поиск запускает пользователь
    if (!t.refresh_only) {
      job.scanResult = t.result;
      renderResults(kind);
    }
    return;
  }
  job.taskId = t.id;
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
  // M3: старый баннер ищем по классу внутри панели вкладки — прежний
  // поиск соседним элементом не находил его и баннер копился
  const old = $("tab-" + kind).querySelector(".draftbox");
  if (old) old.remove();
  if (!info) return;
  const div = document.createElement("div");
  div.className = "warnbox draftbox";
  const params = info.params || {};
  const what = "поиск с хэшем";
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
      job.taskId = t.id;
      job.active = true;
      job.paused = false;
      job.stopping = false;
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
  $("picker-trunc").hidden = true;
  // L2: подтверждение разрешено только после успешного открытия пути,
  // показанного в списке — иначе можно выбрать старый путь
  $("picker-select").disabled = true;
  let data;
  try {
    data = await api("/api/browse?path=" + encodeURIComponent(path || "/"));
  } catch (e) {
    // L2: ошибка открытия видна (ранее ставилась в скрытый блок),
    // состояние выбора не обновляется
    $("picker-error").textContent = e.message;
    $("picker-error").hidden = false;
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
  // L2: сервер ограничивает список — усечение видно пользователю
  if (data.truncated) {
    $("picker-trunc").textContent =
      "Показаны только первые " + data.dirs.length +
      " каталогов — уточните путь через поле выше";
    $("picker-trunc").hidden = false;
  }
  $("picker-up").disabled = !data.parent;
  $("picker-up").dataset.parent = data.parent || "";
  syncPickerSelect();
}

// L2: «Выбрать эту папку» активна, когда путь в поле — тот, что успешно
// открыт и показан в списке
function syncPickerSelect() {
  const p = state.picker.path;
  $("picker-select").disabled = !(p && $("picker-input").value.trim() === p);
}

function initPicker() {
  $("btn-add-source").onclick = () => openPicker("sources");
  $("btn-add-exclude").onclick = () => openPicker("excludes");
  $("picker-cancel").onclick = closePicker;
  $("picker-open").onclick = () => browsePicker($("picker-input").value);
  $("picker-input").onkeydown = (ev) => {
    if (ev.key === "Enter") browsePicker($("picker-input").value);
  };
  $("picker-input").oninput = syncPickerSelect;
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
      // панели переключаются по id: новая вкладка не требует правок здесь
      document.querySelectorAll(".tabpanel").forEach((p) => {
        p.hidden = p.id !== "tab-" + state.tab;
      });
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

// Галочки, мин. размер, пикер источников и кнопки «Обновить индекс»/
// «Удалить индекс» блокируются, пока есть активная или приостановленная
// задача (сервер в это время отвечает 409 — клиент не должен до него
// доводить). Поле N МБ активно всегда: изменение во время задачи её не
// ломает (задача использует N, зафиксированный на старте).
function lockUI() {
  const locked = anyActive();
  $("use-date").disabled = locked;
  $("dir-ignore-names").disabled = locked;
  $("file-min").disabled = locked;
  $("dir-min").disabled = locked;
  $("btn-add-source").disabled = locked;
  $("btn-add-exclude").disabled = locked;
  for (const kind of ["file", "dir"]) {
    $(kind + "-refresh").disabled = locked;
    $(kind + "-drop").disabled = locked;
  }
  updateButtons();
}

// ---------------------------------------------------------------------------
// Поиск по индексу, обновление индекса, проверка актуальности
// ---------------------------------------------------------------------------

function scanParams(kind, walk) {
  const minRaw = parseFloat($(kind + "-min").value);
  if (isNaN(minRaw) || minRaw < 0) { alert("Укажите минимальный размер числом ≥ 0"); return null; }
  const mb = hashField();
  if (mb === null) return null;
  return { kind: kind, min_size_mb: minRaw, use_date: $("use-date").checked,
           use_hash: $("use-hash").checked, hash_mb: mb, walk: !!walk,
           ignore_names: kind === "dir" && $("dir-ignore-names").checked };
}

async function startScan(kind) {
  const job = state.jobs[kind];
  if (job.timer || (job.active && !job.paused)) return; // уже идёт
  const params = scanParams(kind, false);
  if (!params) return;
  job.scanResult = null;
  job.refreshOnly = false;  // M6: обычный поиск снимает пометки обновления
  job.stale = false;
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
    const t = await api("/api/scan", "POST", params);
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

async function refreshIndex(kind) {
  const job = state.jobs[kind];
  if (job.timer || (job.active && !job.paused)) return;
  const params = scanParams(kind, true);
  if (!params) return;
  params.use_hash = false;  // обновление индекса хэши не считает
  // M6: служебное обновление — прежний результат НЕ затираем; он
  // останется показанным с пометкой «устарел», настройки и последний
  // результат сервера не меняются
  params.refresh_only = true;
  job.refreshOnly = true;
  job.paused = false;
  job.stopping = false;
  job.phase = "walk";
  job.active = true;
  updateScanButton(kind);
  lockUI();
  showProgress(kind, true, "обновление индекса…");
  setBar(kind, null);
  updateSlot(kind);
  try {
    const t = await api("/api/scan", "POST", params);
    job.taskId = t.id;
    poll(kind);
  } catch (e) {
    job.active = false;
    job.refreshOnly = false;  // не запущено — пометку обновления не держим
    showProgress(kind, false);
    updateScanButton(kind);
    lockUI();
    renderError(kind, e.message);
  }
}

async function checkRelevance(kind) {
  const job = state.jobs[kind];
  if (!job.scanResult) return;
  if (anyActive()) { alert("Дождитесь завершения текущей задачи — индекс изменяется"); return; }
  const mb = hashField();
  if (mb === null) return;
  const groups = (job.scanResult.groups || [])
    .concat(job.scanResult.incomplete_groups || [])  // C1: неполные — тоже сверяем
    .map((g) => ({
      name: g.name,
      size: g.size,
      date: g.date !== undefined ? g.date : null,
      hash: g.hash || null,  // C2: исходный хэш — для переоценки членства
      paths: kind === "file"
        ? (g.all_files || g.files).map((f) => f.path)
        : (g.members || []).map((m) => m.path),
    }));
  try {
    const rep = await api("/api/index/verify", "POST",
                          { tab: kind, groups: groups, hash_mb: mb,
                            use_date: $("use-date").checked });
    renderRelevance(kind, rep);
  } catch (e) { alert("Не удалось проверить: " + e.message); }
}

function renderRelevance(kind, rep) {
  const box = $(kind + "-results");
  const old = box.querySelector(".relev");
  if (old) old.remove();
  const div = document.createElement("div");
  div.className = "warnbox relev";
  const counts = { ok: 0, changed: 0, deleted: 0, new: 0 };
  let n_err = 0;  // L2: ошибки приходят полем error, а не статусом
  const lines = [];
  for (const g of rep.groups) {
    for (const s of g.statuses) {
      counts[s.status] = (counts[s.status] || 0) + 1;
      if (s.error) n_err++;
      if (s.status !== "ok") {
        lines.push(`${s.path}: ${s.status}${s.rehashed ? " (хэш пересчитан)" : ""}` +
                   (s.error ? " — " + s.error : ""));
      }
    }
    // C2: вердикт по группе — переоценка членства после сверки
    lines.push(`«${g.name}»: ${g.still_duplicate === true ? "всё ещё дубликаты" :
                               g.still_duplicate === false ? "больше не дубликаты" :
                               "неизвестно (менее двух подтверждённых)"}`);
  }
  const head = document.createElement("div");
  head.textContent = `Сверка с диском: совпадает ${counts.ok}, изменилось ${counts.changed}, ` +
    `удалено ${counts.deleted}, новых ${counts.new}, ` +
    `нет доступа ${counts.inaccessible || 0}, тип изменён ${counts.changed_type || 0}, ` +
    `ошибок ${n_err}. Индекс обновлён по изменившимся записям.`;
  div.appendChild(head);
  if (lines.length) {
    const ul = document.createElement("ul");
    for (const l of lines.slice(0, 200)) {
      const li = document.createElement("li");
      li.textContent = l;
      ul.appendChild(li);
    }
    div.appendChild(ul);
  }
  box.prepend(div);
}

async function dropIndex(kind) {
  if (anyActive()) { alert("Дождитесь завершения текущей задачи — индекс изменяется"); return; }
  if (!confirm("Удалить индекс проиндексированных файлов и каталогов? " +
               "Информация в базе будет удалена; файлы и папки на диске НЕ изменятся. " +
               "Следующий поиск построит индекс заново.")) return;
  try {
    await api("/api/index/delete", "POST");
    for (const k of ["file", "dir"]) {
      state.jobs[k].scanResult = null;
      state.jobs[k].stale = false;        // M1: результаты недействительны
      state.jobs[k].refreshOnly = false;
      renderResults(k);
    }
    await loadState();
  } catch (e) { alert(e.message); }
}

async function pauseTask(kind) {
  const job = state.jobs[kind];
  const id = job.taskId;
  if (!id) return;
  job.stopping = true;
  updateSlot(kind);
  showProgress(kind, true, "останавливаю хэширование… текущий файл будет досчитан");
  try {
    await api("/api/task/" + id + "/pause", "POST");
  } catch (e) {
    job.stopping = false;
    updateSlot(kind);
  }
}

async function resumeTask(kind) {
  const job = state.jobs[kind];
  const id = job.taskId;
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
      t = await api("/api/task/" + job.taskId);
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
      // на «Останавливаю…» не затираем сообщение об отмене прогрессом
      if (!job.stopping) showProgress(kind, true, progressText(t));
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
    } else if (t.state === "error") {
      renderError(kind, "Ошибка: " + (t.error || "неизвестная"));
    } else {
      // done
      const wasRefresh = job.refreshOnly;
      job.refreshOnly = false;
      if (wasRefresh) {
        // M6: служебное обновление не даёт нового списка групп —
        // прежний результат остаётся, помеченный устаревшим
        job.stale = true;
        renderResults(kind);
      } else {
        job.scanResult = t.result;
        renderResults(kind);
      }
      updateButtons();
    }
    // подсказку свежести обновляем при любом исходе: прерванный обход
    // помечает индекс неполным, и это должно быть видно сразу
    try {
      const st = await api("/api/state");
      state.index = st.index;
      renderFresh();
    } catch (e) { /* не критично */ }
  }, 700);
}

async function cancelTask(kind) {
  const job = state.jobs[kind];
  const id = job.taskId;
  if (!id) return;
  job.stopping = true;
  updateSlot(kind);
  showProgress(kind, true, "останавливаю… текущий каталог будет досмотрен");
  try {
    await api("/api/task/" + id, "POST");
  } catch (e) {
    job.stopping = false;
    updateSlot(kind);
  }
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
  updateButtons();

  const res = job.scanResult;
  if (!res) return;

  // M6: после служебного обновления индекс изменился — прежний список
  // групп уже не отражает текущее состояние; явно предупреждаем
  if (job.stale) {
    const warn = document.createElement("div");
    warn.className = "error";
    warn.textContent = "Результат устарел: индекс обновлён, список групп ниже " +
                       "построен до обновления. Запустите поиск заново для актуального результата.";
    box.appendChild(warn);
  }

  // сводка
  const sum = document.createElement("div");
  sum.className = "summary";
  if (res.kind === "file") {
    sum.innerHTML = `Найдено групп: <b>${res.group_count}</b> · файлов: <b>${res.files_total}</b>` +
                    ` · лишний объём: <b>${fmtSize(res.wasted_bytes)}</b>` +
                    // M3: hardlink-имена одного inode место не занимают —
                    // физически освободится может меньше logical объёма
                    ` · освободится (оценка): <b>${fmtSize(res.freed_bytes || 0)}</b>` +
                    (res.hash_mode ? ` · хэш первых ${res.prefix_mb} МБ` : "");
  } else {
    sum.innerHTML = `Найдено групп: <b>${res.group_count}</b> · каталогов: <b>${res.dirs_total}</b>` +
                    (res.hash_mode ? ` · хэш первых ${res.prefix_mb} МБ` : "");
  }
  box.appendChild(sum);

  // H7: ошибки хэширования видны и тогда, когда групп нет
  const errKeys = Object.keys(res.errors || {});
  if (errKeys.length) {
    const e = document.createElement("div");
    e.className = "errlines";
    e.textContent = "Ошибки хэширования: " + errKeys.length + " — " +
      errKeys.slice(0, 50).map((p) => p + " (" + res.errors[p] + ")").join("; ") +
      (errKeys.length > 50 ? "; …" : "");
    box.appendChild(e);
  }
  // C1: недоступные каталоги обхода — их содержимое не проиндексировано
  if ((res.inaccessible || []).length) {
    const d = document.createElement("div");
    d.className = "warnbox";
    d.textContent = "Непрочитанные каталоги (содержимое не проиндексировано): " +
      res.inaccessible.slice(0, 50).map((x) => x.path).join(", ") +
      (res.inaccessible.length > 50 ? "; …" : "");
    box.appendChild(d);
  }
  // C1: группы из неполно прочитанных поддеревьев — не подтверждённые дубликаты
  const inc = res.incomplete_groups || [];
  if (inc.length) {
    const d = document.createElement("div");
    d.className = "warnbox";
    d.textContent = "Неподтверждённые группы (член в неполно прочитанном " +
      "поддереве — состав дубликатов может быть неполным): " +
      inc.map((g) => g.name).slice(0, 50).join(", ") +
      (inc.length > 50 ? "; …" : "");
    box.appendChild(d);
  }

  for (const g of res.groups) {
    const div = document.createElement("div");
    div.className = "group";
    const head = document.createElement("div");
    head.className = "ghead";
    head.innerHTML = `<b>${esc(g.name)}</b> · ${fmtSize(g.size)} × ${g.count}` +
                     (g.incomplete ? ` · <span class="hint" title="Член группы лежит в неполно прочитанном поддереве">не подтверждена: неполное поддерево</span>` : "") +
                     (g.date ? " · " + fmtDate(g.date) : "") +
                     (g.hash ? ` · <span class="hint" title="${esc(g.hash)}">хэш ${esc(g.hash.slice(0, 12))}…</span>` : "");
    div.appendChild(head);
    const table = document.createElement("table");
    table.className = "ftable";  // L2: класс из style.css
    const tbody = document.createElement("tbody");
    if (kind === "file") {
      // M4: рисуем усечённый список; all_files — только для сверки и экспорта
      for (const f of g.files) {
        const tr = document.createElement("tr");
        tr.innerHTML = `<td class="path" title="${esc(f.path)}">${esc(f.path)}</td>` +
                       `<td>${fmtSize(f.size)}</td><td>${fmtDate(f.mtime)}</td>`;
        tbody.appendChild(tr);
      }
    } else {
      for (const m of g.members) {
        const tr = document.createElement("tr");
        tr.innerHTML = `<td class="path" title="${esc(m.path)}">${esc(m.path)}</td>` +
                       `<td>${fmtSize(m.size)}</td><td>${m.files}ф</td><td>${fmtDate(m.mtime)}</td>`;
        tbody.appendChild(tr);
      }
    }
    table.appendChild(tbody);
    div.appendChild(table);
    if (g.truncated) {
      const t = document.createElement("div");
      t.className = "hint";
      t.textContent = "Показаны не все файлы группы.";
      div.appendChild(t);
    }
    if (g.errors && g.errors.length) {
      const e = document.createElement("div");
      e.className = "errlines";
      e.textContent = "Ошибки чтения: " + g.errors.map((x) => x.path + " (" + x.error + ")").join("; ");
      div.appendChild(e);
    }
    box.appendChild(div);
  }
}

// ---------------------------------------------------------------------------
// Журнал: терминальная панель (P3) — опрос /api/logs?since=N
// ---------------------------------------------------------------------------

const logState = { seq: 0, timer: null, atBottom: true, maxLines: 2000 };

function appendLogLines(lines) {
  const term = $("term");
  if (!lines || !lines.length) return;
  const stick = logState.atBottom;  // автоскролл только если пользователь внизу
  for (const ln of lines) {
    const div = document.createElement("div");
    div.className = "tline" + (/ошибка|Error|Traceback/.test(ln) ? " t-err" : "");
    div.textContent = ln;
    term.appendChild(div);
  }
  while (term.childElementCount > logState.maxLines) term.firstChild.remove();
  if (stick) term.scrollTop = term.scrollHeight;
}

async function pollLogs() {
  try {
    const data = await api("/api/logs?since=" + logState.seq);
    logState.seq = data.seq;
    appendLogLines(data.lines);
  } catch (e) { /* журнал не критичен — повторим на следующем тике */ }
}

function initLog() {
  const term = $("term");
  term.addEventListener("scroll", () => {
    logState.atBottom =
      term.scrollHeight - term.scrollTop - term.clientHeight < 24;
  });
  $("btn-log-toggle").onclick = () => {
    term.hidden = !term.hidden;
    $("btn-log-toggle").textContent = term.hidden ? "Показать" : "Свернуть";
    if (!term.hidden) {
      logState.atBottom = true;
      term.scrollTop = term.scrollHeight;
    }
  };
  pollLogs();
  logState.timer = setInterval(pollLogs, 700);
}

// ---------------------------------------------------------------------------
// Настройки (v2): версия запущенного кода и обновление из UI
// ---------------------------------------------------------------------------

function initSettings() {
  $("btn-update").onclick = async () => {
    if (!confirm("Скачать новую версию, сделать бэкап прежнего кода " +
                 "и перезапустить приложение?")) return;
    const box = $("update-status");
    const before = state.code_mtime || 0;
    box.textContent = "скачиваю и проверяю код…";
    try {
      await api("/api/update", "POST");
      box.textContent = "перезапускаюсь…";
      if (await waitNewCode(before)) {
        window.location.reload();
        return;
      }
      box.textContent = "приложение не перезапустилось — перезапустите " +
        "контейнер в DSM; прежний код в /config/app/prev";
    } catch (e) {
      box.textContent = "ошибка: " + e.message;
    }
  };
}

// Ждём, пока процесс перезапустится на новом коде (mtime server.py
// изменился); во время перезапуска /api/state недоступен — это норма
async function waitNewCode(oldMtime) {
  for (let i = 0; i < 40; i++) {
    try {
      const st = await api("/api/state");
      if (st.code_mtime !== oldMtime) return true;
    } catch (e) { /* процесс перезапускается */ }
    await new Promise((r) => setTimeout(r, 700));
  }
  return false;
}

// ---------------------------------------------------------------------------
// Старт
// ---------------------------------------------------------------------------

function init() {
  initTabs();
  initPicker();
  initLog();
  initSettings();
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
  $("file-refresh").onclick = () => refreshIndex("file");
  $("dir-refresh").onclick = () => refreshIndex("dir");
  $("file-check").onclick = () => checkRelevance("file");
  $("dir-check").onclick = () => checkRelevance("dir");
  $("file-drop").onclick = () => dropIndex("file");
  $("dir-drop").onclick = () => dropIndex("dir");
  $("export-csv").onclick = () => { window.location = "/api/export?format=csv"; };
  $("export-json").onclick = () => { window.location = "/api/export?format=json"; };
  lockUI();
  loadState().catch((e) => alert("Не удалось загрузить состояние: " + e.message));
}

document.addEventListener("DOMContentLoaded", init);