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

async function api(path, method, body, timeoutMs) {
  const opts = { method: method || "GET", headers: { "Content-Type": "application/json" } };
  if (body !== undefined) opts.body = JSON.stringify(body);
  let r;
  try {
    if (timeoutMs) {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), timeoutMs);
      try {
        r = await fetch(path, Object.assign({}, opts, { signal: ctrl.signal }));
      } finally {
        clearTimeout(timer);
      }
    } else {
      r = await fetch(path, opts);
    }
  } catch (e) {
    const err = new Error("нет связи с сервером (" + (e.message || "сеть") + ")");
    err.network = true;
    throw err;
  }
  let data = null;
  let parseFailed = false;
  try {
    data = await r.json();
  } catch (e) {
    // P1-07: HTTP 200 с оборванным/битым JSON — не пустой ответ, а
    // временная сетевая ошибка. Иначе опрос задачи получал null и падал,
    // не запланировав следующую попытку.
    parseFailed = true;
  }
  if (!r.ok) {
    const err = new Error((data && data.error) ||
      (parseFailed ? "HTTP " + r.status + " (ответ без JSON)" : "HTTP " + r.status));
    err.status = r.status;
    throw err;
  }
  if (parseFailed || data === null) {
    const err = new Error("оборван ответ сервера (JSON не получен)");
    err.network = true;
    throw err;
  }
  return data;
}

// P1-08: временная сетевая ошибка/5xx не означает завершение серверной
// задачи — опрос повторяется, taskId и блокировка UI сохраняются.
function isTransientApiError(e) {
  if (!e) return false;
  if (e.network || !e.status) return true;
  return e.status >= 500 || e.status === 408 || e.status === 429;
}

// Надёжный опрос задачи: onTask(t) возвращает true, когда опрос завершён;
// onNet(e) — временная ошибка (продолжаем); onGone(e) — окончательная
// ошибка API (например 404: задача потеряна после перезапуска сервера).
function pollTask(job, opts) {
  if (job.timer) { clearTimeout(job.timer); clearInterval(job.timer); job.timer = null; }
  const interval = opts.interval || 700;
  const tick = async () => {
    job.timer = null;
    if (!job.active) return;
    let t;
    try {
      t = await api("/api/task/" + job.taskId, undefined, undefined, 12000);
    } catch (e) {
      if (isTransientApiError(e)) {
        job.netRetries = (job.netRetries || 0) + 1;
        if (opts.onNet) opts.onNet(e);
        if (job.active) {
          const delay = Math.min(interval * Math.pow(1.5, Math.min(job.netRetries, 5)), 5000);
          job.timer = setTimeout(tick, delay);
        }
        return;
      }
      if (opts.onGone) opts.onGone(e);
      return;
    }
    job.netRetries = 0;
    let done = false;
    done = opts.onTask(t);
    if (!done && job.active) job.timer = setTimeout(tick, interval);
  };
  job.timer = setTimeout(tick, Math.min(interval, 250));
}

// ---------------------------------------------------------------------------
// Состояние
// ---------------------------------------------------------------------------

const state = {
  tab: "file",
  index: { files: 0, dirs: 0, last_walk: null },
  code_mtime: 0,
  bootId: null,
  jobs: {
    file: { taskId: null, scanResult: null, timer: null,
            active: false, paused: false, stopping: false, phase: "",
            refreshOnly: false, stale: false, verifyJob: null },
    dir:  { taskId: null, scanResult: null, timer: null,
            active: false, paused: false, stopping: false, phase: "",
            refreshOnly: false, stale: false, verifyJob: null },
  },
  picker: { target: null, path: null },
  move: {
    uploadId: null, filename: null, active: false, taskId: null, timer: null,
    stopping: false, checkResult: null, lastMoveResult: null,
  },
  bench: { active: false, taskId: null, timer: null, stopping: false },
  benchPicker: { path: null },
  history: { events: [], limit: 500, timer: null },
  dbBusy: false, dbInfo: null, indexJob: null, refreshJob: null,
  activeTask: null,
  isV4: false, groupsReady: false,
};

function anyActive() {
  const vj = (state.jobs.file.verifyJob && state.jobs.file.verifyJob.active) ||
             (state.jobs.dir.verifyJob && state.jobs.dir.verifyJob.active);
  return !!state.activeTask ||
         state.jobs.file.active || state.jobs.dir.active || state.move.active ||
         state.bench.active || vj || state.dbBusy ||
         !!(state.indexJob && state.indexJob.active) ||
         !!(state.refreshJob && state.refreshJob.active);
}

function hashField() {
  // В быстром режиме невалидное значение поля не мешает поиску (L1),
  // но корректное N сохраняется и используется проверкой XLSX.
  const mb = parseInt($("hash-mb").value, 10);
  if (!$("use-hash").checked) return (!mb || mb < 1) ? 1 : mb;
  if (!mb || mb < 1) { alert("Размер выборочной проверки — целое число ≥ 1 МБ"); return null; }
  return mb;
}

function effectiveCheckHashMb() {
  // «Проверить актуальность найденных» использует N из поля настроек
  // независимо от галочки хэша; при пустом/некорректном поле — 1 МБ
  const mb = parseInt($("hash-mb").value, 10);
  const valid = Number.isFinite(mb) && mb >= 1;
  return { mb: valid ? mb : 1, valid: valid };
}

function updateCheckHashHint() {
  const eff = effectiveCheckHashMb();
  const text = eff.valid ? String(eff.mb) : eff.mb + " (по умолчанию)";
  for (const kind of ["file", "dir"]) {
    const el = $(kind + "-check-mb");
    if (el) el.textContent = text;
  }
}

// ---------------------------------------------------------------------------
// Состояние сервера: источники, настройки, черновики, индекс
// ---------------------------------------------------------------------------

// P1-03: версия индекса общая для обеих вкладок — если после построения
// результата индекс изменился, результат помечается устаревшим
function syncStaleFromIndex() {
  const gen = state.index && state.index.generation;
  if (typeof gen !== "number") return;
  for (const kind of ["file", "dir"]) {
    const job = state.jobs[kind];
    if (!job.scanResult || job.stale) continue;
    const rgen = job.scanResult.index_generation;
    if (typeof rgen === "number" && rgen !== gen) {
      job.stale = true;
      renderResults(kind);
    }
  }
}

async function loadState() {
  const st = await api("/api/state", undefined, undefined, 12000);
  renderList("sources", st.sources);
  renderList("excludes", st.excludes);
  $("db-warn").hidden = !!st.db_persistent;
  renderDbCheck(st.db_check);
  applySettings(st.settings);
  state.index = st.index || state.index;
  state.isV4 = !!st.v4;
  state.groupsReady = !!(st.v4 && st.v4.groups && st.v4.groups.ready);
  state.code_mtime = st.code_mtime || 0;
  state.bootId = st.boot_id || null;
  if (state.index.stats_pending) scheduleStatsRefresh();
  $("ver-line").textContent = "Запущена версия " + st.version + " от " +
    fmtDate(st.code_mtime) + " (" + (st.code_path || "") + ")";
  if ($("exports-dir")) $("exports-dir").textContent = st.exports_dir || "";
  renderFresh();
  syncStaleFromIndex();
  loadDbInfo().catch(() => {});
  for (const kind of ["file", "dir"]) {
    renderDraft(kind, st.tasks[kind] ? null : st.drafts[kind]);
  }
  for (const kind of ["file", "dir"]) {
    if (st.tasks[kind]) await reconnect(kind, st.tasks[kind]);
  }
  for (const kind of ["file", "dir"]) {
    if (st.tasks && st.tasks["verify_" + kind]) {
      await reconnectVerify(kind, st.tasks["verify_" + kind]);
    }
  }
  if (st.tasks && st.tasks.indexes && st.tasks.indexes.state === "running") {
    await reconnectBuildIndexes(st.tasks.indexes);
  }
  if (st.v4 && $("index-source-select")) {
    const sel = $("index-source-select");
    const cur = sel.value;
    const active = (st.v4.sources || []).filter((s) => s.active);
    sel.innerHTML = "";
    for (const s of active) {
      const o = document.createElement("option");
      o.value = String(s.id);
      o.textContent = s.path;
      sel.appendChild(o);
    }
    if (cur && active.some((s) => String(s.id) === cur)) sel.value = cur;
  }
  if (st.tasks && st.tasks.refresh && st.tasks.refresh.state === "running") {
    await reconnectIndexRefresh(st.tasks.refresh);
  }
  if (st.tasks && st.tasks.hash && st.tasks.hash.state === "running" &&
      !state.bench.active) {
    state.bench.active = true;
    state.bench.taskId = st.tasks.hash.id;
    state.bench.stopping = false;
    setBenchProgress(true, "чтение файла…", null);
    setBenchSlot("Остановить", false, cancelBench);
    pollBench();
  }
  const active = st.active_task;
  if (active && active.state === "running") {
    const handled = ["scan_file", "scan_dir", "verify_file", "verify_dir",
                     "index_refresh", "bench_hash", "build_indexes"];
    const inTasks = Object.values(st.tasks || {})
      .some((x) => x && x.id === active.id);
    if (!handled.includes(active.kind) || !inTasks) {
      reconnectGenericTask(active);
    }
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
       ". Нажмите «Очистить индекс в базе», затем «Обновить индекс в базе» — индекс пересоберётся обходом.";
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
  updateCheckHashHint();
  // «Игнорировать имена папок» — настройка только вкладки каталогов
  $("dir-ignore-names").checked = !!(settings.dir || {}).ignore_names;
}

let statsTimer = null;

function scheduleStatsRefresh() {
  if (statsTimer) return;
  statsTimer = setTimeout(async () => {
    statsTimer = null;
    try {
      const st = await api("/api/state", "GET", undefined, 12000);
      state.index = st.index || state.index;
      renderFresh();
      if (state.index.stats_pending) scheduleStatsRefresh();
    } catch (e) { /* повторим при следующем действии */ }
  }, 800);
}

function indexRefreshRunning() {
  const at = state.activeTask;
  if (at && at.kind === "index_refresh") return true;
  if (state.refreshJob && state.refreshJob.active) return true;
  for (const kind of ["file", "dir"]) {
    const j = state.jobs[kind];
    if (j.active && j.refreshOnly) return true;
  }
  return false;
}

// Пометка свежести индекса
function renderFresh() {
  const indexBusy = indexRefreshRunning();
  for (const kind of ["file", "dir"]) {
    const box = $(kind + "-fresh");
    const ix = state.index;
    if (indexBusy) {
      box.hidden = false;
      box.className = "hint";
      box.textContent = ix.last_walk
        ? "Идёт обновление индекса в базе… Текущий прогресс показан ниже."
        : "Идёт первичное построение индекса в базе… Текущий прогресс показан ниже.";
      continue;
    }
    if (ix.walk_incomplete) {
      box.hidden = false;
      box.className = "warnbox";
      box.textContent = "Индекс в базе неполон: предыдущий обход был прерван. " +
        "Следующий «Найти дубликаты» достроит его автоматически " +
        "(или нажмите «Обновить индекс в базе»).";
      continue;
    }
    if (!ix.last_walk) {
      box.hidden = false;
      box.className = "hint";
      box.textContent = "Индекс в базе пуст: первый «Найти дубликаты» построит его автоматически (обход без хэшей).";
      continue;
    }
    box.hidden = false;
    box.className = "hint";
    if (ix.stats_known === false) {
      box.textContent = "Индекс в базе: счётчики уточнятся при следующем обходе " +
        "или после «Пересчитать счётчики» в Настройках" +
        `; обход от ${fmtDate(ix.last_walk)}. ` +
        "Новые файлы не учтены — «Обновить индекс в базе». " +
        "Строки отключённых источников сохраняются в базе для повторного подключения.";
      return;
    }
    box.textContent = `Индекс в базе по активным источникам: ${ix.files} файлов, ${ix.dirs} каталогов` +
      (ix.stats_pending ? " (счётчики обновляются…)" : "") +
      `; обход от ${fmtDate(ix.last_walk)}. ` +
      "Новые файлы не учтены — «Обновить индекс в базе» (хэши не пересчитывает). " +
      "Строки отключённых источников сохраняются в базе для повторного подключения.";
  }
}

function updateButtons() {
  // «Проверить актуальность» недоступна и без результата, и пока есть
  // активная задача: сервер в это время сверку блокирует (409)
  const busy = anyActive();
  for (const kind of ["file", "dir"]) {
    $(kind + "-check").disabled = !state.jobs[kind].scanResult || busy;
    $(kind + "-export").disabled = !state.jobs[kind].scanResult || busy;
    updateScanButton(kind);
  }
  $("move-check").disabled = !state.move.uploadId || busy;
  const cr = state.move.checkResult;
  $("move-execute").disabled = !(cr && cr.can_move && !cr.blocking &&
                                 cr.planned_count > 0) || busy;
  if ($("btn-testdata")) $("btn-testdata").disabled = busy;
  if ($("btn-bench")) $("btn-bench").disabled = busy;
  for (const id of ["btn-db-check", "btn-db-wal", "btn-db-recount",
                    "btn-diagnostics"]) {
    if ($(id)) $(id).disabled = busy;
  }
  const idxReady = !!(state.dbInfo && state.dbInfo.indexes &&
                      state.dbInfo.indexes.ready);
  if ($("btn-db-indexes")) {
    $("btn-db-indexes").disabled = busy || idxReady;
  }
  for (const id of ["btn-index-source", "btn-index-subtree", "btn-index-all"]) {
    if ($(id)) $(id).disabled = busy;
  }
}

// Переподключение к задаче, которая жила без вкладки (перезагрузка страницы)
async function reconnect(kind, info, attempt) {
  const job = state.jobs[kind];
  let t;
  try { t = await api("/api/task/" + info.id, undefined, undefined, 12000); }
  catch (e) {
    if (isTransientApiError(e)) {
      // P1-08: после перезагрузки страницы связь может вернуться позже —
      // продолжаем переподключаться к задаче на сервере
      const n = attempt || 0;
      job.active = true;
      resetProgress(kind);
      showProgress(kind, true, "связь с сервером потеряна — переподключаюсь…");
      lockUI();
      setTimeout(() => reconnect(kind, info, n + 1),
                 Math.min(700 * Math.pow(1.5, Math.min(n, 5)), 5000));
      return;
    }
    return;
  }
  if (info.state === "done" && t.result) {
    // M6: refresh-задача не даёт результата поиска — её список не
    // показываем как свежий (серверный экспорт в этот момент отдаёт
    // прежний результат с пометкой stale); поиск запускает пользователь
    if (!t.refresh_only) {
      job.scanResult = t.result;
      renderResults(kind);
      syncStaleFromIndex();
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
    resetProgress(kind);
    showProgress(kind, true, "Пауза: прогресс сохранён. «Продолжить» — с этого места.");
  } else {
    if (t.state === "running") publishActiveTask(t, kind);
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
      resetProgress(kind);
      showProgress(kind, true, "продолжаю…");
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
    : target === "testdata"
      ? "Тестовые данные: выберите папку для генерации набора"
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
    if (state.picker.target === "testdata") {
      try {
        const res = await api("/api/testdata/generate", "POST", { path: path });
        $("testdata-status").textContent = "Создано: " + res.files_dir +
          " (" + res.files_count + " файлов) и " + res.dirs_dir +
          " (" + res.dirs_count + " каталогов). Добавьте эти папки как источники.";
        closePicker();
        await loadState();
      } catch (e) {
        $("picker-error").textContent = e.message;
        $("picker-error").hidden = false;
      }
      return;
    }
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
      syncGlobalBanner();
      if (state.tab === "settings") loadDbInfo().catch(() => {});
      if (state.tab === "history") loadHistory();
    };
  });
}

// ---------------------------------------------------------------------------
// Прогресс, слот кнопок, блокировки
// ---------------------------------------------------------------------------

const PHASE_TITLES = {
  prepare: "Подготовка",
  probe: "Оценка объёма",
  walk: "Обход файлов и каталогов",
  aggregate: "Агрегация подписей",
  finalize: "Завершение обновления индекса",
  query: "Поиск по индексу",
  groups: "Построение групп дубликатов",
  hash: "Хэширование",
  full_hash: "Полный SHA-256",
  verify: "Сверка актуальности",
  disk_check: "Проверка путей и состава на диске",
  plan: "Сборка плана",
  move: "Перемещение в корзину",
  read: "Чтение файла и SHA-256",
  indexes: "Построение индексов поиска",
};
const UNIT_NAMES = {
  objects: "объектов", dirs: "каталогов", files: "файлов", bytes: "байт",
  modes: "режимов", steps: "шагов", groups: "групп", items: "элементов",
};

function fmtNum(n) {
  const v = Number(n || 0);
  if (!isFinite(v)) return "0";
  return Math.round(v).toLocaleString("ru-RU");
}

function fmtDuration(sec) {
  if (sec === null || sec === undefined || !isFinite(sec) || sec < 0) return "";
  let s = Math.round(sec);
  if (s < 60) return s + " с";
  const m = Math.floor(s / 60); s = s % 60;
  if (m < 60) return m + " мин" + (s ? " " + s + " с" : "");
  const h = Math.floor(m / 60); const mm = m % 60;
  return h + " ч" + (mm ? " " + mm + " мин" : "");
}

function fmtRate(rate, unit) {
  if (rate === null || rate === undefined || !(rate > 0)) return "";
  if (unit === "bytes") return fmtSize(rate) + "/с";
  const v = rate < 10 ? Math.round(rate * 10) / 10 : Math.round(rate);
  const name = UNIT_NAMES[unit] || "ед.";
  return String(v).replace(".", ",") + " " + name + "/с";
}

function inferClientProgress(t) {
  // Резерв для старых/неинструментированных задач: только честные поля.
  const p = {
    phase: t.phase || "", unit: "items", done: 0, total: null,
    known: false, estimated: false, estimate_source: null,
    estimate_revised: false, percent: null, files_done: t.files_seen || 0,
    dirs_done: t.dirs_seen || 0, current_path: t.message || "",
    message: t.message || "", elapsed_sec: null, rate: null,
    rate_unit: null, eta_sec: null,
  };
  if (t.full_total_bytes !== undefined && t.full_total_bytes !== null) {
    p.unit = "bytes"; p.total = t.full_total_bytes;
    p.done = t.full_done_bytes || 0;
  } else if (t.total_bytes !== undefined && t.total_bytes !== null) {
    p.unit = "bytes"; p.total = t.total_bytes;
    p.done = t.done_bytes || 0;
  } else if (t.total !== undefined && t.total !== null && t.total !== 0) {
    p.unit = (t.phase === "hash" || t.phase === "verify") ? "files" :
             (t.phase === "indexes" ? "steps" : "items");
    p.total = t.total; p.done = t.hashed || 0;
  } else if (t.phase === "walk" || t.phase === "probe") {
    p.unit = "objects"; p.done = p.files_done + p.dirs_done;
  } else {
    return p;
  }
  p.known = p.total !== null; p.estimate_source = "exact";
  if (p.total > 0) {
    let pct = p.done * 100 / p.total;
    if (t.state !== "done") pct = Math.min(99, pct);
    p.percent = Math.round(pct * 10) / 10;
  } else if (p.total === 0) {
    p.percent = t.state === "done" ? 100 : 0;
  }
  return p;
}

function setProgressText(kind, text) {
  const el = $(kind + "-ptext");
  if (!el) return;
  el.textContent = text || "";
  el.title = text || "";
}

function resetProgress(kind) {
  const box = $(kind + "-progress");
  if (!box) return;
  const title = $(kind + "-ptitle");
  const pct = $(kind + "-ppct");
  const meta = $(kind + "-pmeta");
  if (title) title.textContent = "";
  if (pct) pct.textContent = "";
  if (meta) meta.innerHTML = "";
  const bar = box.querySelector(".bar");
  const fill = box.querySelector(".bar-fill");
  if (bar) bar.hidden = true;
  if (fill) { fill.classList.remove("indet"); fill.style.width = ""; }
  setProgressText(kind, "");
}

function showProgress(kind, on, text) {
  const box = $(kind + "-progress");
  if (!box) return;
  if (!on) { box.hidden = true; return; }
  if (box.hidden) { box.hidden = false; resetProgress(kind); }
  if (text !== undefined) setProgressText(kind, text);
}

function hideProgressBar(kind) {
  const box = $(kind + "-progress");
  if (!box) return;
  const bar = box.querySelector(".bar");
  if (bar) bar.hidden = true;
  const pct = $(kind + "-ppct");
  if (pct) pct.textContent = "";
}

// Единая отрисовка прогресса задачи: фаза, честный процент (или "≈" для
// оценки), реальные счётчики, текущий путь, время/скорость/ETA (если
// надёжны). Бегущей полоски нет: при неизвестном объёме полоса скрыта,
// но счётчики и время продолжают обновляться.
function renderTaskProgress(kind, t, opts) {
  opts = opts || {};
  const box = $(kind + "-progress");
  if (!box) return;
  const p = (t && t.progress) ? t.progress : inferClientProgress(t || {});
  box.hidden = false;
  const titleEl = $(kind + "-ptitle");
  const pctEl = $(kind + "-ppct");
  const metaEl = $(kind + "-pmeta");
  const bar = box.querySelector(".bar");
  const fill = box.querySelector(".bar-fill");
  let title = PHASE_TITLES[p.phase] || p.phase || "Выполняется";
  if (p.phase === "groups" && p.phase_index) {
    title = PHASE_TITLES.groups;
  }
  if (p.phase_index && p.phase_count) {
    title += ` (${p.phase_index} из ${p.phase_count})`;
  }
  if (titleEl) titleEl.textContent = title;
  const hasTotal = p.known && p.total !== null && p.total !== undefined;
  const hasPct = hasTotal && p.percent !== null &&
                 p.percent !== undefined && Number(p.total) > 0;
  if (pctEl) {
    pctEl.textContent = hasPct
      ? (p.estimated ? "≈ " : "") + Math.round(Number(p.percent)) + "%"
      : "";
  }
  if (bar && fill) {
    if (hasPct) {
      bar.hidden = false;
      fill.classList.remove("indet");
      const w = Math.max(0, Math.min(100, Number(p.percent)));
      fill.style.width = w + "%";
    } else {
      bar.hidden = true;
      fill.classList.remove("indet");
      fill.style.width = "";
    }
  }
  const parts = [];
  if (p.unit === "bytes") {
    let s = "прочитано: " + fmtSize(Number(p.done || 0));
    if (hasTotal) s += " из " + fmtSize(Number(p.total));
    parts.push(s);
  } else if (p.unit === "modes") {
    if (hasTotal) {
      parts.push(`режимов: ${Math.floor(Number(p.done || 0))} из ${fmtNum(p.total)}`);
    }
  } else if (p.unit === "dirs") {
    let s = "пройдено каталогов: " + fmtNum(p.done);
    if (hasTotal) s += " из " + (p.estimated ? "≈ " : "") + fmtNum(p.total);
    parts.push(s);
  } else if (p.unit === "files" || p.unit === "groups" ||
             p.unit === "steps" || p.unit === "items") {
    const name = UNIT_NAMES[p.unit] || "элементов";
    if (hasTotal) {
      parts.push(`пройдено: ${fmtNum(p.done)} из ${p.estimated ? "≈ " : ""}${fmtNum(p.total)} ${name}`);
    } else if (Number(p.done || 0) > 0) {
      parts.push(`пройдено: ${fmtNum(p.done)} ${name}`);
    }
  } else if (p.unit === "objects") {
    if (p.phase === "walk" || p.phase === "probe" || p.phase === "finalize") {
      let s = `пройдено: ${fmtNum(p.dirs_done)} каталогов · ${fmtNum(p.files_done)} файлов`;
      if (hasTotal) s += ` из ${p.estimated ? "≈ " : ""}${fmtNum(p.total)} объектов`;
      parts.push(s);
    } else {
      let s = `обработано объектов: ${fmtNum(p.done)}`;
      if (hasTotal) s += ` из ${fmtNum(p.total)}`;
      parts.push(s);
    }
  } else if (Number(p.done || 0) > 0 || hasTotal) {
    let s = "пройдено: " + fmtNum(p.done);
    if (hasTotal) s += " из " + fmtNum(p.total);
    parts.push(s);
  }
  if (!hasTotal && !["prepare", "finalize", "plan", "query", "search"].includes(p.phase)
      && !(p.unit === "objects" && (p.phase === "walk" || p.phase === "probe"))) {
    parts.push("объём заранее неизвестен");
  }
  if (p.estimated) {
    if (p.estimate_source === "prev_index") parts.push("объём по прошлому индексу");
    else if (p.estimate_source === "sample") parts.push("объём — грубая оценка");
  }
  if (p.estimate_revised) parts.push("оценка уточнена");
  if (p.elapsed_sec !== null && p.elapsed_sec !== undefined) {
    let s = "прошло " + fmtDuration(p.elapsed_sec);
    const rs = fmtRate(p.rate, p.unit);
    if (rs) s += " · скорость " + rs;
    if (p.eta_sec !== null && p.eta_sec !== undefined) {
      s += " · осталось ≈ " + fmtDuration(p.eta_sec);
    }
    parts.push(s);
  }
  if (metaEl) {
    metaEl.innerHTML = "";
    for (const part of parts) {
      const sp = document.createElement("span");
      sp.textContent = part;
      metaEl.appendChild(sp);
    }
  }
  if (opts.textOverride) {
    setProgressText(kind, opts.textOverride);
  } else {
    const text = p.current_path || p.message || opts.defaultText || "";
    setProgressText(kind, text);
  }
}

const TASK_TITLES = {
  index_refresh: "обновление индекса",
  scan_file: "поиск дубликатов файлов",
  scan_dir: "поиск дубликатов каталогов",
  verify_file: "сверка актуальности файлов",
  verify_dir: "сверка актуальности каталогов",
  verify_search: "сверка актуальности результата",
  groups_build: "построение групп дубликатов",
  move_check: "проверка файла разметки",
  move_exec: "перемещение в корзину",
  bench_hash: "диагностика SHA-256",
  build_indexes: "построение индексов поиска",
};

function taskKindTitle(kind) {
  return TASK_TITLES[kind] || "выполнение задачи";
}

function busyReason() {
  const at = state.activeTask;
  if (at) return "Идёт " + taskKindTitle(at.kind) + " — дождитесь завершения";
  if ((state.refreshJob && state.refreshJob.active) ||
      (state.jobs.file.active && state.jobs.file.refreshOnly) ||
      (state.jobs.dir.active && state.jobs.dir.refreshOnly)) {
    return "Идёт обновление индекса — дождитесь завершения";
  }
  if (state.jobs.file.active && !state.jobs.file.paused) {
    return "Идёт поиск дубликатов файлов — дождитесь завершения";
  }
  if (state.jobs.dir.active && !state.jobs.dir.paused) {
    return "Идёт поиск дубликатов каталогов — дождитесь завершения";
  }
  if (state.move.active) return "Идёт операция с файлом разметки — дождитесь завершения";
  if (state.bench.active) return "Идёт диагностика SHA-256 — дождитесь завершения";
  if (state.indexJob && state.indexJob.active) {
    return "Идёт построение индексов поиска — дождитесь завершения";
  }
  if (state.dbBusy) return "Выполняется обслуживание базы — дождитесь завершения";
  return "Выполняется задача — дождитесь завершения";
}

function prefixToTab(prefix) {
  if (prefix === "file") return "file";
  if (prefix === "dir") return "dir";
  if (prefix === "move") return "delete";
  if (prefix === "index" || prefix === "bench" || prefix === "dbm") return "settings";
  return null;
}

function taskTargets(kind, ownerKind) {
  if (kind === "index_refresh") return ["file", "dir", "index"];
  if (kind === "scan_file") return ["file"];
  if (kind === "scan_dir") return ["dir"];
  if (kind === "verify_file") return ["file"];
  if (kind === "verify_dir") return ["dir"];
  if (kind === "verify_search") return ownerKind ? [ownerKind] : [];
  if (kind === "groups_build") return ownerKind ? [ownerKind] : [];
  if (kind === "move_check" || kind === "move_exec") return ["move"];
  if (kind === "bench_hash") return ["bench"];
  if (kind === "build_indexes") return ["dbm"];
  return ownerKind ? [ownerKind] : [];
}

// Единый источник правды для активной задачи: обновляет прогресс во всех
// закладках/панелях, где он уместен, а также общий баннер для остальных.
function publishActiveTask(t, ownerKind, opts) {
  if (!t || !t.id) return;
  opts = opts || {};
  const prev = state.activeTask;
  const same = !!(prev && prev.id === t.id);
  const stopping = !!(opts.stopping || (same && prev.stopping));
  const owner = ownerKind || (same ? prev.ownerKind : null);
  const targets = taskTargets(t.kind, owner);
  state.activeTask = {
    id: t.id, kind: t.kind, ownerKind: owner,
    stopping: stopping, targets: targets, task: t,
  };
  const override = stopping ? "останавливаю…" : null;
  for (const prefix of targets) {
    renderTaskProgress(prefix, t, { textOverride: override });
  }
  updateProgressSlots();
  syncGlobalBanner();
  lockUI();
  renderFresh();
  syncStaleFromIndex();
}

function syncGlobalBanner() {
  const gp = $("global-progress");
  if (!gp) return;
  const at = state.activeTask;
  if (!at) { gp.hidden = true; return; }
  const currentHas = (at.targets || []).some((p) => prefixToTab(p) === state.tab);
  if (currentHas) { gp.hidden = true; return; }
  gp.hidden = false;
  if (at.task) {
    renderTaskProgress("global", at.task, {
      textOverride: at.stopping ? "останавливаю…" : null,
    });
  }
}

function updateProgressSlots() {
  const at = state.activeTask;
  for (const kind of ["file", "dir"]) {
    const job = state.jobs[kind];
    const btn = $(kind + "-slot");
    if (!btn) continue;
    const shown = !!(at && (at.targets || []).includes(kind));
    const ownV = !!(job.verifyJob && job.verifyJob.active);
    if (shown && at.stopping) {
      btn.disabled = true;
      btn.textContent = "Останавливаю…";
      btn.onclick = null;
    } else if (shown && !job.active && !ownV) {
      btn.disabled = false;
      btn.textContent = "Остановить";
      btn.onclick = () => cancelActiveTask();
    } else if (job.active || ownV) {
      updateSlot(kind);
    }
  }
  const gs = $("global-slot");
  if (gs && at) {
    gs.disabled = !!at.stopping;
    gs.textContent = at.stopping ? "Останавливаю…" : "Остановить";
    gs.onclick = at.stopping ? null : () => cancelActiveTask();
  }
  const ms = $("move-slot");
  if (ms && at && (at.targets || []).includes("move")) {
    if (at.stopping) {
      ms.disabled = true; ms.textContent = "Останавливаю…"; ms.onclick = null;
    } else if (!state.move.active) {
      ms.disabled = false; ms.textContent = "Остановить";
      ms.onclick = () => cancelActiveTask();
    }
  }
  const bs = $("bench-slot");
  if (bs && at && (at.targets || []).includes("bench")) {
    if (at.stopping) {
      bs.disabled = true; bs.textContent = "Останавливаю…"; bs.onclick = null;
    } else if (!state.bench.active) {
      bs.disabled = false; bs.textContent = "Остановить";
      bs.onclick = () => cancelActiveTask();
    }
  }
  if (at && at.kind === "build_indexes") {
    setIndexStopVisible(true, at.stopping);
  }
  if (at && at.kind === "index_refresh") {
    setIndexRefreshStop(true, at.stopping);
  }
}

function clearActiveStopping(id) {
  const at = state.activeTask;
  if (!at || (id && at.id !== id)) return;
  at.stopping = false;
  for (const prefix of at.targets || []) {
    if (at.task) renderTaskProgress(prefix, at.task);
  }
  updateProgressSlots();
  syncGlobalBanner();
}

function clearActiveTask(id) {
  const at = state.activeTask;
  if (!at) return;
  if (id && at.id !== id) return;
  for (const prefix of at.targets || []) {
    showProgress(prefix, false);
    resetProgress(prefix);
  }
  showProgress("global", false);
  resetProgress("global");
  state.activeTask = null;
  if (at.kind === "index_refresh") setIndexRefreshStop(false, false);
  syncGlobalBanner();
  lockUI();
  renderFresh();
  syncStaleFromIndex();
}

async function cancelActiveTask() {
  const at = state.activeTask;
  if (!at || at.stopping) return;
  at.stopping = true;
  for (const prefix of at.targets || []) {
    if (at.task) {
      renderTaskProgress(prefix, at.task, {
        textOverride: "останавливаю…",
      });
    }
  }
  updateProgressSlots();
  syncGlobalBanner();
  try {
    await api("/api/task/" + at.id + "/cancel", "POST", {});
  } catch (e) {
    if (state.activeTask === at) {
      at.stopping = false;
      for (const prefix of at.targets || []) {
        if (at.task) renderTaskProgress(prefix, at.task);
      }
      updateProgressSlots();
      syncGlobalBanner();
    }
  }
}

// Восстановление после перезагрузки страницы для задач, у которых нет
// отдельного обработчика вкладки (например, move_check/verify_search).
async function reconnectGenericTask(active, attempt) {
  let t;
  try { t = await api("/api/task/" + active.id, undefined, undefined, 12000); }
  catch (e) {
    if (isTransientApiError(e)) {
      const n = attempt || 0;
      setTimeout(() => reconnectGenericTask(active, n + 1),
                 Math.min(700 * Math.pow(1.5, Math.min(n, 5)), 5000));
    }
    return;
  }
  if (t.state === "running") {
    publishActiveTask(t, null);
    const job = { active: true, taskId: t.id, timer: null,
                  stopping: false, netRetries: 0 };
    pollDetachedTask(job);
  } else {
    refreshStateAfterDetached();
  }
}

function refreshStateAfterDetached() {
  api("/api/state", "GET", undefined, 12000).then((st) => {
    state.index = st.index || state.index;
    renderFresh();
    syncStaleFromIndex();
  }).catch(() => {});
}

function pollDetachedTask(job) {
  pollTask(job, {
    interval: 700,
    onGone: (e) => {
      job.active = false;
      clearActiveTask(job.taskId);
      refreshStateAfterDetached();
    },
    onTask: (t) => {
      if (t.state === "running") {
        publishActiveTask(t, null);
        return false;
      }
      job.active = false;
      clearActiveTask(t.id);
      refreshStateAfterDetached();
      return true;
    },
  });
}

// Слот в панели прогресса: одна кнопка, меняющая название и действие
// по состоянию задачи: Остановить (обход) → Пауза (хэширование) → Продолжить.
function updateSlot(kind) {
  const job = state.jobs[kind];
  const btn = $(kind + "-slot");
  const vj = job.verifyJob;
  if (vj && vj.active) {
    btn.disabled = !!vj.stopping;
    btn.textContent = vj.stopping ? "Останавливаю…" : "Остановить";
    btn.onclick = vj.stopping ? null : () => cancelTask(kind);
    return;
  }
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
  const busy = anyActive();
  btn.disabled = job.paused ? false : (job.active || busy);
  btn.title = btn.disabled ? busyReason() : "";
}

// Галочки, мин. размер, пикер источников и кнопки «Обновить индекс в базе»/
// «Очистить индекс в базе» блокируются, пока есть активная или приостановленная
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
  $("move-upload").disabled = locked;
  if ($("btn-bench")) $("btn-bench").disabled = locked;
  for (const id of ["btn-db-indexes", "btn-db-check", "btn-db-wal", "btn-db-recount",
                    "btn-diagnostics", "btn-index-source", "btn-index-subtree",
                    "btn-index-all"]) {
    if ($(id)) $(id).disabled = locked;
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

async function waitSimpleTask(tid, statusCb) {
  let delay = 250;
  for (;;) {
    let t;
    try { t = await api("/api/task/" + tid, undefined, undefined, 12000); }
    catch (e) {
      if (isTransientApiError(e)) {
        if (statusCb) statusCb(null, "связь потеряна — повторяю…");
        await new Promise((r) => setTimeout(r, delay));
        delay = Math.min(delay * 1.5, 3000);
        continue;
      }
      throw e;
    }
    if (t.state !== "running") return t;
    if (statusCb) statusCb(t, null);
    await new Promise((r) => setTimeout(r, 350));
  }
}

function v4GroupsResult(kind, groups, meta) {
  const wasted = groups.reduce((a, g) => a + (g.size || 0) * Math.max(0, (g.count || 0) - 1), 0);
  const filesTotal = groups.reduce((a, g) => a + (g.count || 0), 0);
  return Object.assign({
    kind: kind, groups: groups, group_count: groups.length,
    files_total: filesTotal, dirs_total: filesTotal,
    wasted_bytes: wasted, freed_bytes: 0,
    errors: {}, inaccessible: [], incomplete_groups: [],
    hash_mode: false, paginated: true, search_id: null,
    has_more: false, next_cursor: null, totals_state: "pending",
    totals: null, loaded_groups: groups.length,
  }, meta || {});
}

async function startScanV4(kind, params) {
  const job = state.jobs[kind];
  job.scanResult = null;
  job.searchId = null;
  job.refreshOnly = false;
  job.stale = false;
  job.paused = false;
  job.stopping = false;
  job.phase = "query";
  job.active = true;
  renderResults(kind);
  renderDraft(kind, null);
  updateScanButton(kind);
  lockUI();
  resetProgress(kind);
  showProgress(kind, true, "подготовка поиска…");
  updateSlot(kind);
  try {
    resetProgress(kind);
    showProgress(kind, true, "поиск по индексу…");
    const s = await api("/api/search", "POST", params);
    job.searchId = s.search_id;
    const page = await api("/api/search/" + s.search_id + "?limit=50");
    const res = v4GroupsResult(kind, page.groups || [], {
      search_id: s.search_id, has_more: !!page.has_more,
      next_cursor: page.next_cursor || null,
    });
    job.active = false;
    job.scanResult = res;
    showProgress(kind, false);
    resetProgress(kind);
    updateScanButton(kind); lockUI(); updateButtons();
    renderResults(kind);
  } catch (e) {
    job.active = false;
    job.searchId = null;
    job.taskId = null;
    if (state.activeTask) clearActiveTask(state.activeTask.id);
    showProgress(kind, false);
    resetProgress(kind);
    updateScanButton(kind); lockUI();
    renderError(kind, e.message || String(e));
  }
}

async function loadSearchTotals(kind, rethrow) {
  const job = state.jobs[kind];
  const res = job.scanResult;
  if (!res || !res.paginated || !res.search_id) return;
  try {
    const t = await api("/api/search/" + res.search_id + "/totals",
                        undefined, undefined, 0);
    if (job.scanResult !== res) return;
    res.totals_state = "done";
    res.totals = t.totals || null;
    if (res.totals) {
      res.group_count = res.totals.groups;
      if (kind === "file") {
        res.files_total = res.totals.files_total;
        res.wasted_bytes = res.totals.wasted_bytes;
      } else {
        res.dirs_total = res.totals.dirs_total;
      }
    }
    renderResults(kind);
  } catch (e) {
    if (rethrow) throw e;
    /* итоги не критичны для первой страницы */
  }
}

async function requestSearchTotals(kind, btn) {
  const job = state.jobs[kind];
  const res = job.scanResult;
  if (!res || !res.search_id) return;
  if (btn) { btn.disabled = true; btn.textContent = "Считаю итоги…"; }
  try {
    await loadSearchTotals(kind, true);
  } catch (e) {
    if (btn) { btn.disabled = false; btn.textContent = "Посчитать точные итоги"; }
    alert("Не удалось посчитать точные итоги: " + e.message);
  }
}

async function loadMoreSearch(kind) {
  const job = state.jobs[kind];
  const res = job.scanResult;
  if (!res || !res.search_id || !res.has_more) return;
  const btn = document.getElementById(kind + "-load-more");
  if (btn) { btn.disabled = true; btn.textContent = "Загрузка…"; }
  try {
    const q = "/api/search/" + res.search_id + "?limit=50" +
      (res.next_cursor ? "&cursor=" + encodeURIComponent(res.next_cursor) : "");
    const page = await api(q);
    res.groups = res.groups.concat(page.groups || []);
    res.has_more = !!page.has_more;
    res.next_cursor = page.next_cursor || null;
    res.loaded_groups = res.groups.length;
    if (res.totals_state !== "done") {
      res.group_count = res.groups.length;
      if (kind === "file") {
        res.files_total = res.groups.reduce((a, g) => a + (g.count || 0), 0);
        res.wasted_bytes = res.groups.reduce((a, g) => a + (g.size || 0) * Math.max(0, (g.count || 1) - 1), 0);
      } else {
        res.dirs_total = res.groups.reduce((a, g) => a + (g.count || 0), 0);
      }
    }
    renderResults(kind);
  } catch (e) {
    if (btn) { btn.disabled = false; btn.textContent = "Показать ещё"; }
    alert("Не удалось загрузить следующую страницу: " + e.message);
  }
}

async function reloadV4SearchPage(kind) {
  const job = state.jobs[kind];
  if (!job.searchId) return;
  const page = await api("/api/search/" + job.searchId + "?limit=50");
  job.scanResult = v4GroupsResult(kind, page.groups || [], {
    search_id: job.searchId, has_more: !!page.has_more,
    next_cursor: page.next_cursor || null,
  });
  job.stale = false;
  renderResults(kind);
}

async function loadGroupMembers(kind, g) {
  const job = state.jobs[kind];
  const res = job.scanResult;
  if (!res || !res.search_id || !g.group_id) return;
  const key = kind === "file" ? "files" : "members";
  const loaded = (g[key] || []).length;
  try {
    const q = "/api/search/" + encodeURIComponent(res.search_id) +
      "/groups/" + encodeURIComponent(g.group_id) +
      "/members?cursor=" + encodeURIComponent(String(loaded)) + "&limit=100";
    const page = await api(q);
    g[key] = (g[key] || []).concat(page.members || []);
    g.members_loaded = g[key].length;
    g.has_more_members = !!page.has_more;
    if (page.count !== undefined) g.count = page.count;
    renderResults(kind);
  } catch (e) {
    alert("Не удалось загрузить участников: " + e.message);
  }
}

async function startScan(kind) {
  const job = state.jobs[kind];
  if (job.timer || (job.active && !job.paused)) return; // уже идёт
  const params = scanParams(kind, false);
  if (!params) return;
  if (state.isV4) {
    return startScanV4(kind, {
      kind: kind, min_size_mb: params.min_size_mb,
      use_date: params.use_date, use_hash: params.use_hash,
      hash_mb: params.hash_mb, ignore_names: params.ignore_names,
    });
  }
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
  resetProgress(kind);
  showProgress(kind, true, "запуск…");
  updateSlot(kind);
  try {
    const t = await api("/api/scan", "POST", params);
    job.taskId = t.id;
    poll(kind);
  } catch (e) {
    job.active = false;
    showProgress(kind, false);
    resetProgress(kind);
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
  resetProgress(kind);
  showProgress(kind, true, "обновление индекса…");
  updateSlot(kind);
  try {
    const t = await api("/api/scan", "POST", params);
    job.taskId = t.id;
    poll(kind);
  } catch (e) {
    job.active = false;
    job.refreshOnly = false;  // не запущено — пометку обновления не держим
    showProgress(kind, false);
    resetProgress(kind);
    updateScanButton(kind);
    lockUI();
    renderError(kind, e.message);
  }
}

async function checkRelevance(kind) {
  const job = state.jobs[kind];
  if (!job.scanResult) return;
  if (anyActive()) { alert("Дождитесь завершения текущей задачи — индекс в базе изменяется"); return; }
  const mb = hashField();
  if (mb === null) return;
  if (state.isV4 && job.searchId) {
    const vj = { active: true, taskId: null, timer: null, stopping: false };
    job.verifyJob = vj;
    lockUI(); updateButtons();
    resetProgress(kind);
    showProgress(kind, true, "запуск сверки всего результата поиска…");
    updateSlot(kind);
    try {
      const t = await api("/api/search/" + job.searchId + "/verify", "POST", {});
      vj.taskId = t.id;
      pollVerify(kind, vj);
    } catch (e) {
      job.verifyJob = null; vj.active = false;
      showProgress(kind, false); resetProgress(kind);
      lockUI(); updateButtons(); updateSlot(kind);
      renderRelevanceError(kind, "Не удалось начать проверку: " + e.message);
    }
    return;
  }
  const groups = (job.scanResult.groups || [])
    .concat(job.scanResult.incomplete_groups || [])
    .map((g) => ({
      name: g.name,
      size: g.size,
      date: g.date !== undefined ? g.date : null,
      hash: g.hash || null,
      paths: kind === "file"
        ? (g.all_files || g.files).map((f) => f.path)
        : (g.members || []).map((m) => m.path),
    }));
  const vj = { active: true, taskId: null, timer: null, stopping: false };
  job.verifyJob = vj;
  lockUI(); updateButtons();
  resetProgress(kind);
  showProgress(kind, true, "запуск сверки актуальности…");
  updateSlot(kind);
  try {
    const t = await api("/api/index/verify", "POST",
                        { tab: kind, groups: groups, hash_mb: mb,
                          use_date: $("use-date").checked, async: true });
    vj.taskId = t.id;
    pollVerify(kind, vj);
  } catch (e) {
    job.verifyJob = null;
    vj.active = false;
    showProgress(kind, false); resetProgress(kind);
    lockUI(); updateButtons(); updateSlot(kind);
    renderRelevanceError(kind, "Не удалось начать проверку: " + e.message);
  }
}

function finishVerifyUI(kind, vj) {
  vj.active = false;
  vj.timer = null;
  const job = state.jobs[kind];
  if (job.verifyJob === vj) job.verifyJob = null;
  showProgress(kind, false);
  resetProgress(kind);
  lockUI(); updateButtons(); updateSlot(kind);
}

function renderRelevanceError(kind, msg) {
  const box = $(kind + "-results");
  const old = box.querySelector(".relev");
  if (old) old.remove();
  const div = document.createElement("div");
  div.className = "error relev";
  div.textContent = msg;
  box.prepend(div);
}

function pollVerify(kind, vj) {
  const job = state.jobs[kind];
  pollTask(vj, {
    interval: 700,
    onNet: () => {
      if (!vj.stopping) setProgressText(kind, "связь с сервером потеряна — повторяю запрос…");
    },
    onGone: (e) => {
      clearActiveTask(vj.taskId);
      finishVerifyUI(kind, vj);
      renderRelevanceError(kind, "Проверка актуальности: " + e.message);
    },
    onTask: (t) => {
      if (t.state === "running") {
        publishActiveTask(t, kind, { stopping: vj.stopping });
        return false;
      }
      finishVerifyUI(kind, vj);
      clearActiveTask(t.id);
      if (t.state === "done" && t.result) {
        const rep = t.result;
        if (state.isV4 && job.searchId) {
          reloadV4SearchPage(kind).catch(() => {});
        } else if (rep.updated_result) {
          job.scanResult = rep.updated_result;
          job.searchId = null;
          job.stale = false;
          renderResults(kind);
        }
        renderRelevance(kind, rep);
        api("/api/state", "GET", undefined, 12000).then((st) => {
          state.index = st.index || state.index;
          renderFresh();
          syncStaleFromIndex();
        }).catch(() => {});
        if (state.tab === "history") loadHistory();
      } else if (t.state === "cancelled") {
        renderRelevanceError(kind, "Проверка актуальности остановлена.");
      } else {
        renderRelevanceError(kind, "Ошибка проверки актуальности: " +
          (t.error || "неизвестная"));
      }
      return true;
    },
  });
}

async function reconnectVerify(kind, info, attempt) {
  let t;
  try { t = await api("/api/task/" + info.id, undefined, undefined, 12000); }
  catch (e) {
    if (isTransientApiError(e)) {
      const n = attempt || 0;
      const job = state.jobs[kind];
      job.verifyJob = { active: true, taskId: info.id, timer: null, stopping: false };
      resetProgress(kind);
      showProgress(kind, true, "связь с сервером потеряна — переподключаюсь…");
      lockUI(); updateButtons(); updateSlot(kind);
      setTimeout(() => reconnectVerify(kind, info, n + 1),
                 Math.min(700 * Math.pow(1.5, Math.min(n, 5)), 5000));
    }
    return;
  }
  const applyDone = (rep) => {
    const job = state.jobs[kind];
    if (!rep) return;
    if (rep.updated_result) {
      job.scanResult = rep.updated_result;
      job.stale = false;
      renderResults(kind);
    }
    renderRelevance(kind, rep);
    syncStaleFromIndex();
  };
  if (t.state === "done") {
    applyDone(t.result);
    return;
  }
  if (t.state === "error") {
    renderRelevanceError(kind, "Ошибка проверки актуальности: " +
      (t.error || "неизвестная"));
    return;
  }
  if (t.state === "cancelled") return;
  const vj = { active: true, taskId: t.id, timer: null, stopping: false };
  state.jobs[kind].verifyJob = vj;
  lockUI(); updateButtons();
  publishActiveTask(t, kind);
  pollVerify(kind, vj);
}

function renderRelevance(kind, rep) {
  const box = $(kind + "-results");
  const old = box.querySelector(".relev");
  if (old) old.remove();
  const div = document.createElement("div");
  div.className = "warnbox relev";
  if (state.isV4) {
    const a = rep.updated_result || {};
    div.textContent = "Сверка всего результата завершена" +
      (rep.groups_count ? `; проверено групп: ${rep.groups_count}` : "") +
      (a.group_count !== undefined ? `; подтверждённых групп: ${a.group_count}` : "") +
      (a.files_total !== undefined ? `, файлов: ${a.files_total}` : "") +
      (a.dirs_total !== undefined ? `, каталогов: ${a.dirs_total}` : "") +
      ". Список и экспорт обновлены.";
    box.prepend(div);
    return;
  }
  const counts = { ok: 0, changed: 0, deleted: 0, new: 0 };
  let n_err = 0;  // L2: ошибки приходят полем error, а не статусом
  const non_ok = [];
  for (const g of rep.groups || []) {
    for (const s of g.statuses || []) {
      counts[s.status] = (counts[s.status] || 0) + 1;
      if (s.error) n_err++;
      if (s.status !== "ok") non_ok.push(s);
    }
  }
  const total_checked = Object.values(counts).reduce((a, b) => a + b, 0);
  const head = document.createElement("div");
  head.className = "relev-head";
  head.textContent = "Сверка с диском и хэшем завершена";
  div.appendChild(head);

  const what = document.createElement("div");
  what.className = "hint";
  what.textContent = `Использован выборочный хэш sample3-v1, N = ${rep.hash_mb} МБ. ` +
    `Проверено записей: ${total_checked}; состояние на диске совпадает с индексом (ok): ${counts.ok}; ` +
    `изменилось: ${counts.changed || 0}; удалено: ${counts.deleted || 0}; новых: ${counts.new || 0}; ` +
    `нет доступа: ${counts.inaccessible || 0}; тип изменён: ${counts.changed_type || 0}; ` +
    `ошибок: ${n_err}.`;
  div.appendChild(what);

  const record_changes = (counts.changed || 0) + (counts.deleted || 0) +
    (counts.new || 0) + (counts.changed_type || 0);
  const idxLine = document.createElement("div");
  idxLine.className = "hint";
  idxLine.textContent = rep.index_changed
    ? `Индекс обновлён: записей изменено/удалено/добавлено: ${record_changes}; хэши актуализированы.`
    : "Изменений записей индекса нет; хэши проверены (использован кэш или пересчёт без изменения состава).";
  div.appendChild(idxLine);

  const after = rep.updated_result;
  if (after) {
    const before = rep.summary_before;
    const upd = document.createElement("div");
    upd.className = "summary";
    let beforeText = "—";
    if (before) {
      const n = kind === "file"
        ? `${before.group_count} групп / ${before.files_total != null ? before.files_total : "—"} файлов` +
          (before.wasted_bytes != null ? ` / ${fmtSize(before.wasted_bytes)}` : "")
        : `${before.group_count} групп / ${before.dirs_total != null ? before.dirs_total : "—"} каталогов`;
      beforeText = n;
    }
    const afterText = kind === "file"
      ? `${after.group_count} групп / ${after.files_total != null ? after.files_total : 0} файлов / ${fmtSize(after.wasted_bytes || 0)}`
      : `${after.group_count} групп / ${after.dirs_total != null ? after.dirs_total : 0} каталогов`;
    upd.textContent = `Список дубликатов обновлён: было ${beforeText} → стало ${afterText}. ` +
      "Экспорт сканирования теперь выгружает именно этот обновлённый список.";
    div.appendChild(upd);
  }

  const details = document.createElement("details");
  details.open = true;
  const sm = document.createElement("summary");
  sm.textContent = "Подробности по группам и исключённые пути";
  details.appendChild(sm);
  const ul = document.createElement("ul");
  ul.className = "reportlist";
  for (const g of rep.groups || []) {
    const oldCount = (g.statuses || []).length;
    const buckets = g.buckets || [];
    const confirmed = buckets.reduce((a, b) => a + ((b.paths || []).length), 0);
    const dropped = g.dropped || [];
    const li = document.createElement("li");
    li.textContent = `«${g.name}»: было ${oldCount} → подтверждено ${confirmed}` +
      (buckets.length ? ` в ${buckets.length} групп(ах)` : " (подтверждённых дубликатов нет)") +
      (dropped.length ? `; исключено ${dropped.length}` : "");
    ul.appendChild(li);
    if (dropped.length) {
      const li2 = document.createElement("li");
      li2.className = "hint";
      li2.textContent = "  исключены: " + dropped.slice(0, 50).join(", ") +
        (dropped.length > 50 ? ` … ещё ${dropped.length - 50}` : "");
      ul.appendChild(li2);
    }
  }
  for (const s of non_ok) {
    const li = document.createElement("li");
    li.textContent = `${s.path}: ${s.status}` +
      (s.rehashed ? " (хэш пересчитан)" : "") +
      (s.error ? " — " + s.error : "");
    ul.appendChild(li);
  }
  details.appendChild(ul);
  div.appendChild(details);

  const note = document.createElement("div");
  note.className = "hint";
  note.textContent = "Файлы и каталоги на диске не удалялись и не перемещались — " +
    "они только исключены или переразбиты в обновлённом списке дубликатов по результатам проверки.";
  div.appendChild(note);
  box.prepend(div);
}

async function dropIndex(kind) {
  if (anyActive()) { alert("Дождитесь завершения текущей задачи — индекс изменяется"); return; }
  if (!confirm("Очистить индекс в базе приложения?\n\n" +
               "Будут удалены только записи индекса в базе: пути, размеры, " +
               "метаданные и хэши. Файлы и папки на Synology НЕ удаляются и не " +
               "изменяются. Источники поиска, исключения, история перемещений и " +
               "снимки экспорта сохранятся. Следующий поиск построит индекс заново.")) return;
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
  setProgressText(kind, "останавливаю хэширование… текущий файл будет досчитан");
  try {
    await api("/api/task/" + id + "/pause", "POST");
  } catch (e) {
    job.stopping = false;
    clearActiveStopping(id);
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
  resetProgress(kind);
  showProgress(kind, true, "продолжаю…");
  try {
    await api("/api/task/" + id + "/resume", "POST");
    poll(kind);
  } catch (e) {
    job.active = false;
    showProgress(kind, false);
    resetProgress(kind);
    updateScanButton(kind);
    lockUI();
    renderError(kind, "Продолжение: " + e.message);
  }
}

function poll(kind) {
  const job = state.jobs[kind];
  pollTask(job, {
    interval: 700,
    onNet: () => {
      // связь пропала: задача на сервере продолжается, UI не разблокируем
      if (!job.stopping) setProgressText(kind, "связь с сервером потеряна — повторяю запрос…");
    },
    onGone: (e) => {
      job.active = false;
      job.paused = false;
      job.stopping = false;
      job.phase = "";
      showProgress(kind, false);
      clearActiveTask(job.taskId);
      resetProgress(kind);
      updateScanButton(kind);
      lockUI();
      renderError(kind, e.message);
    },
    onTask: (t) => {
      if (t.state === "running") {
        job.phase = t.phase;
        publishActiveTask(t, kind, { stopping: job.stopping });
        return false;
      }
      if (t.state === "paused") {
        job.paused = true;
        job.stopping = false;
        job.phase = "";
        clearActiveTask(t.id);
        resetProgress(kind);
        showProgress(kind, true,
          "Пауза: хэширование остановлено, прогресс сохранён. «Продолжить» — с этого места.");
        updateScanButton(kind);
        updateSlot(kind);
        return true;
      }
      const wasRefresh = job.refreshOnly;
      job.active = false;
      job.paused = false;
      job.stopping = false;
      job.phase = "";
      job.refreshOnly = false;
      showProgress(kind, false);
      clearActiveTask(t.id);
      resetProgress(kind);
      updateScanButton(kind);
      lockUI();
      if (t.state === "cancelled") {
        renderError(kind, "Операция остановлена.");
        if (wasRefresh) {
          $("index-job-status").textContent =
            "Обновление индекса остановлено; индекс помечен неполным.";
        }
      } else if (t.state === "error") {
        renderError(kind, "Ошибка: " + (t.error || "неизвестная"));
        if (wasRefresh) {
          $("index-job-status").textContent =
            "Ошибка обновления индекса: " + (t.error || "неизвестная");
        }
      } else {
        // done
        if (wasRefresh) {
          // M6: служебное обновление не даёт нового списка групп —
          // прежний результат остаётся, помеченный устаревшим
          job.stale = true;
          renderResults(kind);
          $("index-job-status").textContent = "Обновление индекса завершено.";
        } else {
          job.scanResult = t.result;
          renderResults(kind);
        }
        updateButtons();
      }
      // подсказку свежести обновляем при любом исходе: прерванный обход
      // помечает индекс неполным, и это должно быть видно сразу
      api("/api/state", "GET", undefined, 12000).then((st) => {
        state.index = st.index;
        renderFresh();
        syncStaleFromIndex();
      }).catch(() => {});
      return true;
    },
  });
}

async function cancelTask(kind) {
  const job = state.jobs[kind];
  if (job.verifyJob && job.verifyJob.active) {
    const vj = job.verifyJob;
    vj.stopping = true;
    updateSlot(kind);
    setProgressText(kind, "останавливаю проверку актуальности…");
    try {
      await api("/api/task/" + vj.taskId + "/cancel", "POST", {});
    } catch (e) {
      vj.stopping = false;
      clearActiveStopping(vj.taskId);
      updateSlot(kind);
    }
    return;
  }
  const id = job.taskId;
  if (!id) return;
  job.stopping = true;
  updateSlot(kind);
  setProgressText(kind, "останавливаю… текущий каталог будет досмотрен");
  try {
    await api("/api/task/" + id, "POST");
  } catch (e) {
    job.stopping = false;
    clearActiveStopping(id);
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
  if (res.paginated) {
    const totalsReady = res.totals_state === "done" && res.totals;
    const totalTxt = totalsReady
      ? `Всего групп: <b>${res.totals.groups}</b>` +
        (res.kind === "file"
          ? ` · файлов: <b>${res.totals.files_total}</b> · лишний объём: <b>${fmtSize(res.totals.wasted_bytes || 0)}</b>`
          : ` · каталогов: <b>${res.totals.dirs_total}</b>`)
      : `Точные итоги не запрошены · показано групп: <b>${res.groups.length}</b>`;
    if (totalsReady) {
      sum.innerHTML = `${totalTxt} · показано групп: <b>${res.groups.length}</b>`;
    } else {
      sum.innerHTML = totalTxt + " ";
      const tb = document.createElement("button");
      tb.className = "btn small";
      tb.textContent = "Посчитать точные итоги";
      tb.onclick = () => requestSearchTotals(kind, tb);
      sum.appendChild(tb);
    }
    box.appendChild(sum);
  } else if (res.kind === "file") {
    sum.innerHTML = `Найдено групп: <b>${res.group_count}</b> · файлов: <b>${res.files_total}</b>` +
                    ` · лишний объём: <b>${fmtSize(res.wasted_bytes)}</b>` +
                    // M3: hardlink-имена одного inode место не занимают —
                    // физически освободится может меньше logical объёма
                    ` · освободится (оценка): <b>${fmtSize(res.freed_bytes || 0)}</b>` +
                    (res.verified ? ` · проверено sample3-v1, N = ${res.verified_hash_mb || res.prefix_mb} МБ`
                                  : (res.hash_mode ? ` · хэш первых ${res.prefix_mb} МБ` : ""));
  } else {
    sum.innerHTML = `Найдено групп: <b>${res.group_count}</b> · каталогов: <b>${res.dirs_total}</b>` +
                    (res.verified ? ` · проверено sample3-v1, N = ${res.verified_hash_mb || res.prefix_mb} МБ`
                                  : (res.hash_mode ? ` · хэш первых ${res.prefix_mb} МБ` : ""));
    box.appendChild(sum);
  }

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
    if (g.has_more_members) {
      const key = kind === "file" ? "files" : "members";
      const mb = document.createElement("button");
      mb.className = "btn small";
      mb.textContent = `Показать ещё участников (загружено ${(g[key] || []).length} из ${g.count})`;
      mb.onclick = () => loadGroupMembers(kind, g);
      div.appendChild(mb);
    }
    box.appendChild(div);
  }
  if (res.paginated) {
    const p = document.createElement("div");
    p.className = "controls";
    if (res.has_more) {
      const b = document.createElement("button");
      b.className = "btn";
      b.id = kind + "-load-more";
      b.textContent = "Показать ещё 50 групп";
      b.onclick = () => loadMoreSearch(kind);
      p.appendChild(b);
    } else {
      const h = document.createElement("span");
      h.className = "hint";
      h.textContent = "Загружены все найденные группы.";
      p.appendChild(h);
    }
    box.appendChild(p);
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

function fmtDbSize(n) {
  if (!n) return "0 Б";
  return fmtSize(n);
}

function renderDbInfo(d) {
  if (!d) return;
  const line = $("db-info-line");
  if (line) {
    const chk = d.db_check ? (" · проверка целостности: " + d.db_check.status) : "";
    line.textContent = `Файл базы: ${fmtDbSize(d.db_bytes)} · WAL: ${fmtDbSize(d.wal_bytes)}` + chk;
  }
  const iline = $("db-indexes-line");
  if (iline) {
    const ix = d.indexes || {};
    if (ix.ready) {
      iline.textContent = `Индексы поиска: построены (${ix.present.length} из ${ix.total}) — поиск по файлам и каталогам ускорен.`;
    } else {
      const have = (ix.present || []).length;
      iline.textContent = `Индексы поиска: не построены (${have} из ${ix.total || 0}) — поиск по файлам и каталогам может быть медленным. Нажмите «Построить индексы поиска» (разовая операция).`;
    }
  }
  updateButtons();
}

async function loadDbInfo() {
  try {
    const d = await api("/api/db/info");
    state.dbInfo = d;
    renderDbInfo(d);
  } catch (e) { /* не критично для работы */ }
}

function setIndexStopVisible(on, stopping) {
  const b = $("btn-db-indexes-stop");
  if (!b) return;
  b.hidden = !on;
  b.disabled = !!stopping;
  b.textContent = stopping ? "Останавливаю…" : "Остановить";
}

function finishIndexBuildUI() {
  const ij = state.indexJob;
  if (ij) { ij.active = false; ij.timer = null; }
  state.indexJob = null;
  showProgress("dbm", false);
  resetProgress("dbm");
  setIndexStopVisible(false, false);
  lockUI(); updateButtons();
}

function pollIndexBuild() {
  const ij = state.indexJob;
  if (!ij) return;
  const box = $("db-maint-status");
  pollTask(ij, {
    interval: 700,
    onNet: () => {
      if (!ij.stopping) setProgressText("dbm", "связь с сервером потеряна — повторяю запрос…");
    },
    onGone: (e) => {
      finishIndexBuildUI();
      clearActiveTask(ij.taskId);
      box.textContent = "Построение индексов: " + e.message;
    },
    onTask: (t) => {
      if (t.state === "running") {
        box.textContent = "";
        publishActiveTask(t, null, { stopping: ij.stopping });
        const stopping = !!(state.activeTask && state.activeTask.stopping);
        setIndexStopVisible(true, stopping);
        return false;
      }
      finishIndexBuildUI();
      clearActiveTask(t.id);
      if (t.state === "done") {
        const r = t.result || {};
        const n = (r.created || []).length;
        box.textContent = n > 0
          ? `Индексы поиска построены: создано ${n}. Поиск по файлам и каталогам ускорен.`
          : "Все индексы поиска уже были построены.";
        loadDbInfo().catch(() => {});
      } else if (t.state === "cancelled") {
        box.textContent = "Построение индексов остановлено; уже построенные индексы сохранены.";
        loadDbInfo().catch(() => {});
      } else {
        box.textContent = "Ошибка построения индексов: " + (t.error || "неизвестная");
        loadDbInfo().catch(() => {});
      }
      return true;
    },
  });
}

async function reconnectBuildIndexes(info, attempt) {
  let t;
  try { t = await api("/api/task/" + info.id, undefined, undefined, 12000); }
  catch (e) {
    if (isTransientApiError(e)) {
      const n = attempt || 0;
      state.indexJob = { active: true, taskId: info.id, timer: null, stopping: false };
      showProgress("dbm", true, "связь с сервером потеряна — переподключаюсь к построению индексов…");
      lockUI(); updateButtons();
      setTimeout(() => reconnectBuildIndexes(info, n + 1),
                 Math.min(700 * Math.pow(1.5, Math.min(n, 5)), 5000));
    }
    return;
  }
  if (t.state === "running") {
    state.indexJob = { active: true, taskId: t.id, timer: null, stopping: false };
    lockUI(); updateButtons();
    resetProgress("dbm");
    publishActiveTask(t, null);
    setIndexStopVisible(true, false);
    pollIndexBuild();
  } else {
    loadDbInfo().catch(() => {});
  }
}

async function buildSearchIndexes() {
  if (state.dbBusy || anyActive()) {
    alert("Дождитесь завершения текущей задачи или операции");
    return;
  }
  const box = $("db-maint-status");
  state.indexJob = { active: true, taskId: null, timer: null, stopping: false };
  lockUI(); updateButtons();
  box.textContent = "";
  resetProgress("dbm");
  showProgress("dbm", true, "Запуск построения индексов поиска…");
  try {
    const t = await api("/api/db/build-indexes", "POST", {});
    state.indexJob.taskId = t.id;
    setIndexStopVisible(true, false);
    pollIndexBuild();
  } catch (e) {
    state.indexJob = null;
    setIndexStopVisible(false, false);
    showProgress("dbm", false);
    resetProgress("dbm");
    box.textContent = "Не удалось начать построение индексов: " + e.message;
    lockUI(); updateButtons();
  }
}

async function stopIndexBuild() {
  const ij = state.indexJob;
  if (!ij || !ij.active || !ij.taskId || ij.stopping) return;
  ij.stopping = true;
  setIndexStopVisible(true, true);
  setProgressText("dbm", "останавливаю построение индексов…");
  try {
    await api("/api/task/" + ij.taskId + "/cancel", "POST", {});
  } catch (e) {
    ij.stopping = false;
    clearActiveStopping(ij.taskId);
    setIndexStopVisible(true, false);
  }
}

async function runDbMaintenance(kind) {
  if (state.dbBusy || anyActive()) {
    alert("Дождитесь завершения текущей задачи или операции");
    return;
  }
  const box = $("db-maint-status");
  const btn = kind === "check" ? $("btn-db-check")
            : kind === "wal" ? $("btn-db-wal") : $("btn-db-recount");
  state.dbBusy = true;
  lockUI(); updateButtons();
  if (btn) btn.disabled = true;
  if (kind === "check") {
    box.textContent = "Проверяется целостность базы… На большой базе это может занять время.";
  } else if (kind === "wal") {
    box.textContent = "Сжимаю WAL (checkpoint TRUNCATE)…";
  } else {
    box.textContent = "Пересчитываю счётчики индекса в базе…";
  }
  try {
    if (kind === "check") {
      const r = await api("/api/db/check", "POST", {});
      box.textContent = r.status === "ok"
        ? "Проверка целостности: ok."
        : "Проверка целостности: повреждения — " + (r.detail || "см. журнал");
    } else if (kind === "wal") {
      const r = await api("/api/db/checkpoint", "POST", {});
      box.textContent = r.ok
        ? `WAL сжат: ${fmtDbSize(r.wal_bytes_before)} → ${fmtDbSize(r.wal_bytes_after)}.`
        : `WAL не сжат (busy=${r.busy}); закройте другие процессы/задачи и повторите.`;
    } else {
      const r = await api("/api/db/recount", "POST", {});
      box.textContent = `Счётчики пересчитаны: ${r.stats.files} файлов, ${r.stats.dirs} каталогов.`;
      if (state.index) { state.index.files = r.stats.files; state.index.dirs = r.stats.dirs; state.index.stats_known = true; renderFresh(); }
    }
    await loadDbInfo();
  } catch (e) {
    box.textContent = "Ошибка обслуживания: " + e.message;
  } finally {
    state.dbBusy = false;
    lockUI(); updateButtons();
    if (btn) btn.disabled = false;
  }
}

function setIndexRefreshStop(on, stopping) {
  const b = $("btn-index-stop");
  if (!b) return;
  b.hidden = !on;
  b.disabled = !!stopping;
  b.textContent = stopping ? "Останавливаю…" : "Остановить";
}

function finishIndexRefreshUI() {
  const rj = state.refreshJob;
  if (rj) { rj.active = false; rj.timer = null; }
  state.refreshJob = null;
  showProgress("index", false);
  resetProgress("index");
  setIndexRefreshStop(false, false);
  lockUI(); updateButtons();
}

function pollIndexRefresh() {
  const rj = state.refreshJob;
  if (!rj) return;
  const box = $("index-job-status");
  pollTask(rj, {
    interval: 700,
    onNet: () => { if (!rj.stopping) setProgressText("index", "связь с сервером потеряна — повторяю запрос…"); },
    onGone: (e) => {
      finishIndexRefreshUI();
      clearActiveTask(rj.taskId);
      box.textContent = "Обновление индекса: " + e.message;
    },
    onTask: (t) => {
      if (t.state === "running") {
        box.textContent = "";
        publishActiveTask(t, "index_refresh", { stopping: rj.stopping });
        return false;
      }
      finishIndexRefreshUI();
      clearActiveTask(t.id);
      if (t.state === "done") box.textContent = "Обновление индекса завершено.";
      else if (t.state === "cancelled") box.textContent = "Обновление индекса остановлено; индекс помечен неполным.";
      else box.textContent = "Ошибка обновления индекса: " + (t.error || "неизвестная");
      api("/api/state", "GET", undefined, 12000).then((st) => {
        state.index = st.index || state.index;
        renderFresh(); syncStaleFromIndex();
        if (st.v4 && $("index-source-select")) {
          const sel = $("index-source-select");
          const cur = sel.value;
          sel.innerHTML = "";
          for (const s of (st.v4.sources || []).filter((x) => x.active)) {
            const o = document.createElement("option");
            o.value = String(s.id); o.textContent = s.path; sel.appendChild(o);
          }
          if (cur) sel.value = cur;
        }
      }).catch(() => {});
      return true;
    },
  });
}

async function reconnectIndexRefresh(info, attempt) {
  let t;
  try { t = await api("/api/task/" + info.id, undefined, undefined, 12000); }
  catch (e) {
    if (isTransientApiError(e)) {
      const n = attempt || 0;
      state.refreshJob = { active: true, taskId: info.id, timer: null, stopping: false };
      setTimeout(() => reconnectIndexRefresh(info, n + 1),
                 Math.min(700 * Math.pow(1.5, Math.min(n, 5)), 5000));
    }
    return;
  }
  if (t.state === "running") {
    state.refreshJob = { active: true, taskId: t.id, timer: null, stopping: false };
    lockUI(); updateButtons();
    const box = $("index-job-status");
    if (box) box.textContent = "";
    resetProgress("index");
    publishActiveTask(t, "index_refresh");
    pollIndexRefresh();
  }
}

async function startIndexRefresh(scope, payload) {
  if (state.dbBusy || anyActive()) {
    alert("Дождитесь завершения текущей задачи или операции");
    return;
  }
  const box = $("index-job-status");
  if (scope === "subtree" && !(payload && payload.path)) {
    alert("Укажите путь папки для обновления");
    return;
  }
  if (scope === "source" && !(payload && payload.source_id)) {
    alert("Выберите источник");
    return;
  }
  state.refreshJob = { active: true, taskId: null, timer: null, stopping: false };
  lockUI(); updateButtons();
  box.textContent = "";
  resetProgress("index");
  showProgress("index", true, "Запуск обновления индекса…");
  try {
    const body = Object.assign({ scope: scope }, payload || {});
    const t = await api("/api/index/refresh", "POST", body);
    state.refreshJob.taskId = t.id;
    setIndexRefreshStop(true, false);
    pollIndexRefresh();
  } catch (e) {
    state.refreshJob = null;
    setIndexRefreshStop(false, false);
    showProgress("index", false);
    resetProgress("index");
    box.textContent = "Не удалось начать обновление: " + e.message;
    lockUI(); updateButtons();
  }
}

async function stopIndexRefresh() {
  const at = state.activeTask;
  if (at && at.kind === "index_refresh") {
    await cancelActiveTask();
    return;
  }
  const rj = state.refreshJob;
  if (!rj || !rj.active || !rj.taskId || rj.stopping) return;
  rj.stopping = true;
  setIndexRefreshStop(true, true);
  setProgressText("index", "останавливаю обновление индекса…");
  try {
    await api("/api/task/" + rj.taskId + "/cancel", "POST", {});
  } catch (e) {
    rj.stopping = false;
    setIndexRefreshStop(true, false);
  }
}

async function loadDiagnostics() {
  const out = $("diagnostics-out");
  if (!out) return;
  if (anyActive()) {
    alert("Дождитесь завершения текущей задачи — метрики ещё меняются");
    return;
  }
  const btn = $("btn-diagnostics");
  if (btn) btn.disabled = true;
  out.hidden = false;
  out.textContent = "Собираю метрики (точные COUNT могут занять время)…";
  try {
    const d = await api("/api/diagnostics?exact=1");
    const c = d.counters || {};
    const t = d.timings || {};
    const p = d.pragmas || {};
    const lines = [
      `Версия: ${d.version || "?"}; БД: ${fmtDbSize(d.db_bytes || 0)}; WAL: ${fmtDbSize(d.wal_bytes || 0)}; RSS: ${d.rss_mb || 0} МБ; пик RSS: ${d.peak_rss_mb || 0} МБ`,
      `SQLite: page_size=${p.page_size}, page_count=${p.page_count}, freelist=${p.freelist_count}, journal=${p.journal_mode}, sync=${p.synchronous}, cache_size=${p.cache_size}, wal_autocheckpoint=${p.wal_autocheckpoint}`,
      `Пакеты: rows=${(d.config || {}).batch_rows}, seconds=${(d.config || {}).batch_seconds}; WAL soft/hard=${fmtDbSize((d.config || {}).wal_soft_limit || 0)}/${fmtDbSize((d.config || {}).wal_hard_limit || 0)}`,
      `ФС: scandir=${c.fs_scandir_calls ?? c.fs_scandir ?? 0}, stat=${c.fs_stat_calls ?? c.fs_stat ?? 0}, open=${c.fs_open_calls ?? c.fs_open ?? 0}`,
      `SQL: commits=${c.sql_commits || 0}, rows_read=${c.rows_read || 0}, inserted=${c.rows_inserted || 0}, updated=${c.rows_updated || 0}, deleted=${c.rows_deleted || 0}`,
      `Время, с: sql_write=${t.time_sql_write || 0}, sql_read=${t.time_sql_read || 0}, commit=${t.time_sql_commit || 0}, signatures=${t.time_signatures || 0}, fs_stat=${t.time_fs_stat || 0}, fs_scandir=${t.time_fs_scandir || 0}`,
      `Задачи, с: index=${t.time_index_total || 0}, groups=${t.time_groups || 0}, search=${t.time_search || 0}, totals=${t.time_search_totals || 0}, hash=${t.time_hash || 0}, export=${t.time_export || 0}, verify=${t.time_verify || 0}`,
      `Поиск: pages=${c.search_pages || 0}, totals_computed=${c.search_totals_computed || 0}, totals_cached=${c.search_totals_cached || 0}`,
    ];
    if (d.counts_exact) {
      lines.push("Строк в таблицах: " + Object.keys(d.counts_exact)
        .map((k) => `${k}=${d.counts_exact[k]}`).join(", "));
    }
    out.textContent = lines.join("\n");
  } catch (e) {
    out.textContent = "Ошибка диагностики: " + e.message;
  } finally {
    if (btn) btn.disabled = false;
  }
}

function initSettings() {
  if ($("btn-db-check")) {
    $("btn-db-check").onclick = () => runDbMaintenance("check");
    $("btn-db-wal").onclick = () => runDbMaintenance("wal");
    $("btn-db-recount").onclick = () => runDbMaintenance("recount");
  }
  if ($("btn-diagnostics")) {
    $("btn-diagnostics").onclick = () => loadDiagnostics();
  }
  if ($("btn-db-indexes")) {
    $("btn-db-indexes").onclick = buildSearchIndexes;
    $("btn-db-indexes-stop").onclick = stopIndexBuild;
  }
  if ($("btn-index-source")) {
    $("btn-index-source").onclick = () => startIndexRefresh(
      "source", { source_id: parseInt($("index-source-select").value, 10) });
    $("btn-index-subtree").onclick = () => startIndexRefresh(
      "subtree", { path: $("index-subtree-path").value.trim() });
    $("btn-index-all").onclick = () => startIndexRefresh("all", {});
    $("btn-index-stop").onclick = stopIndexRefresh;
  }
  $("btn-update").onclick = async () => {
    const btn = $("btn-update");
    if (btn.disabled) return;
    if (!confirm("Скачать новую версию, сделать бэкап прежнего кода " +
                 "и перезапустить приложение?")) return;
    btn.disabled = true;
    const box = $("update-status");
    const beforeBoot = state.bootId || null;
    const beforeMtime = state.code_mtime || 0;
    box.textContent = "скачиваю и проверяю код (проверка до 2 минут)…";
    try {
      await api("/api/update", "POST");
      box.textContent = "перезапускаюсь…";
      if (await waitNewCode(beforeBoot, beforeMtime)) {
        window.location.reload();
        return;
      }
      box.textContent = "перезапуск не подтверждён — новый код уже в " +
        "/config/app/current; перезапустите контейнер в DSM " +
        "(прежний код в /config/app/prev)";
    } catch (e) {
      box.textContent = "ошибка: " + e.message;
    } finally {
      // при любой ошибке/таймауте кнопка снова доступна; при успешном
      // перезапуске страница перезагружается и кнопка создаётся заново
      btn.disabled = false;
    }
  };
}

// Ждём подтверждения, что отвечает уже НОВЫЙ процесс (boot_id сменился),
// а не старый процесс, у которого на диске уже подменён server.py.
// Используем /api/health: он не обращается к БД и отвечает даже если
// старый процесс завис в закрытии SQLite; таймаут запроса не даёт UI
// навсегда остаться в «перезапускаюсь…».
async function waitNewCode(oldBootId, oldMtime) {
  for (let i = 0; i < 40; i++) {
    try {
      if (oldBootId) {
        const h = await api("/api/health", "GET", undefined, 1500);
        if (h && h.boot_id && h.boot_id !== oldBootId) return true;
      } else {
        const st = await api("/api/state", "GET", undefined, 1500);
        if (st.code_mtime !== oldMtime) return true;
      }
    } catch (e) { /* процесс перезапускается / старый ещё не отвечает */ }
    await new Promise((r) => setTimeout(r, 700));
  }
  return false;
}

// ---------------------------------------------------------------------------
// Диагностика скорости полного SHA-256 (Настройки)
// ---------------------------------------------------------------------------

function setBenchSlot(text, disabled, onclick) {
  const b = $("bench-slot");
  b.textContent = text;
  b.disabled = !!disabled;
  b.onclick = onclick || null;
}

function setBenchProgress(on, text) {
  if (on) {
    showProgress("bench", true, text);
  } else {
    showProgress("bench", false);
    resetProgress("bench");
  }
}

function closeBenchPicker() {
  $("bench-picker").hidden = true;
}

function openBenchPicker() {
  if (anyActive()) { alert("Дождитесь завершения текущей задачи"); return; }
  $("bench-picker-error").hidden = true;
  $("bench-picker-trunc").hidden = true;
  $("bench-picker").hidden = false;
  browseBench("/");
}

async function browseBench(path) {
  $("bench-picker-error").hidden = true;
  $("bench-picker-trunc").hidden = true;
  let data;
  try {
    data = await api("/api/bench/browse?path=" + encodeURIComponent(path || "/"));
  } catch (e) {
    $("bench-picker-error").textContent = e.message;
    $("bench-picker-error").hidden = false;
    $("bench-picker-list").innerHTML = "";
    $("bench-picker-input").value = path || "/";
    return;
  }
  if (data.is_file) {
    closeBenchPicker();
    startBenchHash(data.path);
    return;
  }
  state.benchPicker.path = data.path;
  $("bench-picker-input").value = data.path;
  const ul = $("bench-picker-list");
  ul.innerHTML = "";
  for (const d of (data.dirs || [])) {
    const li = document.createElement("li");
    li.className = "benchfile";
    const a = document.createElement("a");
    a.href = "#";
    a.textContent = "📁 " + d.split("/").pop() + "/";
    a.title = d;
    a.onclick = (ev) => { ev.preventDefault(); browseBench(d); };
    li.appendChild(a);
    li.onclick = (ev) => { if (ev.target === li) { ev.preventDefault(); browseBench(d); } };
    ul.appendChild(li);
  }
  for (const f of (data.files || [])) {
    const li = document.createElement("li");
    li.className = "benchfile";
    const name = document.createElement("span");
    name.className = "bname";
    name.textContent = "📄 " + f.name;
    name.title = f.path;
    const size = document.createElement("span");
    size.className = "bsize";
    size.textContent = fmtSize(f.size);
    li.appendChild(name);
    li.appendChild(size);
    li.title = f.path;
    li.onclick = () => { closeBenchPicker(); startBenchHash(f.path); };
    ul.appendChild(li);
  }
  if (!(data.dirs || []).length && !(data.files || []).length) {
    const li = document.createElement("li");
    li.className = "hint";
    li.textContent = "В этой папке нет вложенных каталогов и файлов";
    ul.appendChild(li);
  }
  if (data.truncated) {
    $("bench-picker-trunc").textContent =
      "Показана только часть списка — уточните путь через поле выше (можно ввести полный путь к файлу)";
    $("bench-picker-trunc").hidden = false;
  }
  $("bench-picker-up").disabled = !data.parent;
  $("bench-picker-up").dataset.parent = data.parent || "";
}

function renderBenchResult(res) {
  const box = $("bench-result");
  box.innerHTML = "";
  const lines = [
    ["Файл:", res.path],
    ["Размер:", fmtSize(res.file_size) + " (" + res.file_size + " байт)"],
    ["Время чтения и SHA-256:", res.elapsed_sec.toFixed(3) + " с"],
    ["Средняя скорость:", res.speed_mbps.toFixed(2) + " МиБ/с (" +
      (res.speed_mbps * 1.048576).toFixed(2) + " МБ/с)"],
    ["Блок чтения:", fmtSize(res.chunk_bytes)],
  ];
  for (const [k, v] of lines) {
    const row = document.createElement("div");
    const b = document.createElement("b");
    b.textContent = k + " ";
    row.appendChild(b);
    row.appendChild(document.createTextNode(v));
    box.appendChild(row);
  }
  const hrow = document.createElement("div");
  const hb = document.createElement("b");
  hb.textContent = "Полный SHA-256: ";
  hrow.appendChild(hb);
  const hcode = document.createElement("span");
  hcode.className = "bench-hash";
  hcode.textContent = res.sha256;
  hrow.appendChild(hcode);
  box.appendChild(hrow);
  if (res.changed) {
    const w = document.createElement("div");
    w.className = "warnbox";
    w.textContent = "Файл изменился во время чтения — замер может быть недостоверен.";
    box.appendChild(w);
  }
}

function pollBench() {
  const job = state.bench;
  pollTask(job, {
    interval: 500,
    onNet: () => {
      if (!job.stopping) setProgressText("bench", "связь с сервером потеряна — повторяю запрос…");
    },
    onGone: (e) => {
      job.active = false; job.stopping = false;
      setBenchProgress(false);
      clearActiveTask(job.taskId);
      lockUI(); updateButtons();
      $("bench-result").textContent = "Потеряна связь с задачей замера: " + e.message;
    },
    onTask: (t) => {
      if (t.state === "running") {
        publishActiveTask(t, null, { stopping: job.stopping });
        return false;
      }
      job.active = false; job.stopping = false;
      setBenchProgress(false);
      clearActiveTask(t.id);
      setBenchSlot("Остановить", false, cancelBench);
      lockUI(); updateButtons();
      if (t.state === "done" && t.result) {
        renderBenchResult(t.result);
      } else if (t.state === "cancelled") {
        $("bench-result").textContent = "Замер остановлен.";
      } else {
        $("bench-result").textContent = "Ошибка замера: " + (t.error || "неизвестная");
      }
      return true;
    },
  });
}

async function cancelBench() {
  const job = state.bench;
  if (!job.active || !job.taskId) return;
  job.stopping = true;
  setBenchSlot("Останавливаю…", true, null);
  try {
    await api("/api/task/" + job.taskId + "/cancel", "POST", {});
  } catch (e) {
    job.stopping = false;
    clearActiveStopping(job.taskId);
    setBenchSlot("Остановить", false, cancelBench);
  }
}

async function startBenchHash(path) {
  if (anyActive()) { alert("Дождитесь завершения текущей задачи"); return; }
  const job = state.bench;
  job.active = true;
  job.stopping = false;
  job.taskId = null;
  $("bench-result").textContent = "";
  lockUI(); updateButtons();
  resetProgress("bench");
  setBenchProgress(true, "запуск чтения…");
  setBenchSlot("Остановить", false, cancelBench);
  try {
    const t = await api("/api/bench/hash", "POST", { path: path });
    job.taskId = t.id;
    pollBench();
  } catch (e) {
    job.active = false;
    setBenchProgress(false);
    lockUI(); updateButtons();
    $("bench-result").textContent = "Ошибка запуска замера: " + e.message;
  }
}

function initBench() {
  $("btn-bench").onclick = () => openBenchPicker();
  $("bench-picker-close").onclick = closeBenchPicker;
  $("bench-picker-open").onclick = () => browseBench($("bench-picker-input").value);
  $("bench-picker-input").onkeydown = (ev) => {
    if (ev.key === "Enter") browseBench($("bench-picker-input").value);
  };
  $("bench-picker-up").onclick = () => {
    const parent = $("bench-picker-up").dataset.parent;
    if (parent) browseBench(parent);
  };
}

// ---------------------------------------------------------------------------
// Вкладка «Удаление»: загрузка XLSX, проверка, перемещение в корзину
// ---------------------------------------------------------------------------

function setMoveProgress(on, text) {
  if (on) {
    showProgress("move", true, text);
  } else {
    showProgress("move", false);
    resetProgress("move");
  }
}

function setMoveSlot(text, disabled, onclick) {
  const b = $("move-slot");
  b.textContent = text;
  b.disabled = !!disabled;
  b.onclick = onclick || null;
}

function renderConfirmList(body, items) {
  const ul = document.createElement("ul");
  for (const it of items) {
    const li = document.createElement("li");
    li.textContent = it;
    ul.appendChild(li);
  }
  body.appendChild(ul);
}

function showConfirm(opts) {
  return new Promise((resolve) => {
    const modal = $("confirm-modal");
    const box = $("confirm-box");
    $("confirm-title").textContent = opts.title || "";
    box.classList.toggle("danger-box", !!opts.danger);
    const body = $("confirm-body");
    body.innerHTML = "";
    if (opts.render) opts.render(body);
    else if (opts.text) {
      const p = document.createElement("p");
      p.textContent = opts.text;
      body.appendChild(p);
    }
    const okBtn = $("confirm-ok");
    okBtn.textContent = opts.okText || "Да";
    okBtn.className = "btn " + (opts.danger ? "danger" : "primary");
    modal.hidden = false;
    const close = (val) => {
      modal.hidden = true;
      okBtn.onclick = null;
      $("confirm-cancel").onclick = null;
      resolve(val);
    };
    $("confirm-cancel").onclick = () => close(false);
    okBtn.onclick = () => close(true);
  });
}

function renderMoveReport(report) {
  const box = $("move-report");
  box.innerHTML = "";
  if (!report) return;

  const sum = document.createElement("div");
  sum.className = "summary";
  sum.textContent = report.summary + ` (N = ${report.hash_mb} МБ; помечено: ${report.marked_count}, в плане: ${report.planned_count})`;
  box.appendChild(sum);

  if (report.errors && report.errors.length) {
    const d = document.createElement("div");
    d.className = "redreport";
    const h = document.createElement("h3");
    h.textContent = "БЛОКИРУЮЩИЕ ОШИБКИ — перемещение всего файла запрещено";
    d.appendChild(h);
    const ul = document.createElement("ul");
    ul.className = "reportlist";
    for (const e of report.errors) {
      const li = document.createElement("li");
      li.textContent = e.message;
      ul.appendChild(li);
    }
    d.appendChild(ul);
    box.appendChild(d);
  }

  if (report.all_marked && report.all_marked.length) {
    const d = document.createElement("div");
    d.className = "redreport";
    const h = document.createElement("div");
    h.className = "allmarked-head";
    h.textContent = "ПОМЕЧЕНЫ ВСЕ УЧАСТНИКИ ГРУППЫ!";
    d.appendChild(h);
    const items = [];
    for (const g of report.all_marked) {
      items.push(`Группа «${g.label}»: ` + (g.paths || []).join(", "));
    }
    renderConfirmList(d, items);
    box.appendChild(d);
  }

  const otherWarnings = (report.warnings || []).filter((w) => w.code !== "all_marked");
  if (otherWarnings.length) {
    const d = document.createElement("div");
    d.className = "warnbox";
    const h = document.createElement("b");
    h.textContent = "Предупреждения:";
    d.appendChild(h);
    const ul = document.createElement("ul");
    ul.className = "reportlist";
    for (const w of otherWarnings) {
      const li = document.createElement("li");
      li.textContent = w.message;
      ul.appendChild(li);
    }
    d.appendChild(ul);
    box.appendChild(d);
  }

  if (report.planned && report.planned.length) {
    // P1-07: план показывается частями с явным уведомлением и возможностью
    // досмотреть все записи (без молчаливого обрезания до 500)
    const plan = report.planned;
    const total = plan.length;
    const CHUNK = 500;
    const details = document.createElement("details");
    const sm = document.createElement("summary");
    sm.textContent = `Объекты к перемещению: ${total}`;
    details.appendChild(sm);
    const notice = document.createElement("div");
    notice.className = "hint";
    details.appendChild(notice);
    const ul = document.createElement("ul");
    ul.className = "reportlist";
    details.appendChild(ul);
    const more = document.createElement("div");
    more.className = "controls";
    details.appendChild(more);
    const btnMore = document.createElement("button");
    btnMore.className = "btn small";
    btnMore.textContent = "Показать ещё " + CHUNK;
    const btnAll = document.createElement("button");
    btnAll.className = "btn small";
    btnAll.textContent = "Показать все (" + total + ")";
    more.appendChild(btnMore);
    more.appendChild(btnAll);
    let shown = 0;
    const appendUntil = (limit) => {
      const upto = Math.min(total, limit);
      for (let i = shown; i < upto; i++) {
        const p = plan[i];
        const li = document.createElement("li");
        li.textContent = (p.kind === "dir" ? "Каталог: " : "Файл: ") + p.path;
        ul.appendChild(li);
      }
      shown = upto;
      if (shown >= total) {
        notice.textContent = `Показано ${shown} из ${total}`;
        more.hidden = true;
      } else {
        notice.textContent = `Показано ${shown} из ${total} — список сокращён, ` +
          "используйте кнопки ниже, чтобы увидеть остальные объекты";
        btnMore.textContent = "Показать ещё " + Math.min(CHUNK, total - shown);
        more.hidden = false;
      }
    };
    btnMore.onclick = () => appendUntil(shown + CHUNK);
    btnAll.onclick = () => appendUntil(total);
    appendUntil(CHUNK);
    details.appendChild(ul);
    box.appendChild(details);
  }

  if (report.bins && report.bins.length) {
    const d = document.createElement("div");
    d.className = "hint";
    d.textContent = "Корзина: " + report.bins.join("; ") +
      ". Очищать корзину нужно вручную (File Station).";
    box.appendChild(d);
  }
}

function renderMoveResult(res) {
  const box = $("move-report");
  box.innerHTML = "";
  if (res.cancelled) {
    const w = document.createElement("div");
    w.className = "warnbox";
    w.textContent = "Перемещение остановлено: новые объекты не перемещались. " +
      "Уже перемещённые объекты зафиксированы в !DEDUP.txt, журнале и индексе.";
    box.appendChild(w);
  }
  const sum = document.createElement("div");
  sum.className = "summary";
  sum.textContent = (res.cancelled ? "Перемещение остановлено" : "Перемещение завершено") +
    ` (партия ${res.batch_id || "—"}): ` +
    `успешно ${res.moved.length}, ошибок ${res.failed.length}, ` +
    `ошибок партии ${res.batch_errors.length}. ` +
    "Место на диске освободится только после ручной очистки корзины.";
  box.appendChild(sum);
  if (res.index_refresh_error) {
    const iw = document.createElement("div");
    iw.className = "warnbox";
    iw.textContent = "Внимание: " + res.index_refresh_error + ".";
    box.appendChild(iw);
  }
  const addList = (title, items, cls) => {
    if (!items.length) return;
    const d = document.createElement("div");
    d.className = cls || "warnbox";
    const h = document.createElement("b");
    h.textContent = title + ":";
    d.appendChild(h);
    renderConfirmList(d, items);
    box.appendChild(d);
  };
  addList("Перемещено в корзину", res.moved.map((m) =>
    `${m.path} → ${m.dest}`), "warnbox");
  addList("Не удалось переместить", res.failed.map((f) =>
    `${f.path}: ${f.reason}`), "redreport");
  addList("Ошибки партии", res.batch_errors.map((b) =>
    `${b.source}: ${b.reason}`), "redreport");
  addList("Ошибки журналирования", res.log_errors.map((e) =>
    `${e.path || e.source || ""}: ${e.error || ""}`), "redreport");
  if (!res.moved.length && !res.failed.length && !res.batch_errors.length) {
    const d = document.createElement("div");
    d.className = "hint";
    d.textContent = "Ничего не перемещено.";
    box.appendChild(d);
  }
}

async function uploadMoveFile(file) {
  if (!file) return;
  if (anyActive()) { alert("Дождитесь завершения текущей задачи"); return; }
  state.move.uploadId = null;
  state.move.filename = null;
  state.move.checkResult = null;
  renderMoveReport(null);
  $("move-filename").textContent = "загрузка…";
  updateButtons();
  try {
    const r = await fetch("/api/move/upload?filename=" + encodeURIComponent(file.name), {
      method: "POST", headers: { "Content-Type": "application/octet-stream" }, body: file,
    });
    let data = null;
    try { data = await r.json(); } catch (e) { /* not json */ }
    if (!r.ok) throw new Error((data && data.error) || ("HTTP " + r.status));
    state.move.uploadId = data.upload_id;
    state.move.filename = data.filename;
    state.move.checkResult = null;
    $("move-filename").textContent = data.filename + " (" + fmtSize(data.size) + ")";
    renderMoveReport(null);
    updateButtons();
  } catch (e) {
    state.move.uploadId = null;
    state.move.filename = null;
    $("move-filename").textContent = "файл не загружен";
    updateButtons();
    renderErrorTo("move-report", "Не удалось загрузить файл: " + e.message);
  }
}

function renderErrorTo(id, msg) {
  const box = $(id);
  box.innerHTML = "";
  const div = document.createElement("div");
  div.className = "error";
  div.textContent = msg;
  box.appendChild(div);
}

async function startMoveCheck() {
  if (!state.move.uploadId || anyActive()) return;
  const mb = parseInt($("hash-mb").value, 10);
  if (!mb || mb < 1) { alert("Размер выборочной проверки — целое число ≥ 1 МБ"); return; }
  const job = state.move;
  job.active = true;
  job.stopping = false;
  job.checkResult = null;
  renderMoveReport(null);
  lockUI();
  updateButtons();
  resetProgress("move");
  setMoveProgress(true, "запуск проверки…");
  setMoveSlot("Остановить", false, cancelMoveTask);
  try {
    const t = await api("/api/move/check", "POST", { upload_id: job.uploadId, hash_mb: mb });
    job.taskId = t.id;
    pollMoveCheck();
  } catch (e) {
    job.active = false;
    setMoveProgress(false);
    lockUI();
    updateButtons();
    renderErrorTo("move-report", "Не удалось начать проверку: " + e.message);
  }
}

function pollMoveCheck() {
  const job = state.move;
  pollTask(job, {
    interval: 700,
    onNet: () => {
      if (!job.stopping) setProgressText("move", "связь с сервером потеряна — повторяю запрос…");
    },
    onGone: (e) => {
      job.active = false; job.stopping = false;
      setMoveProgress(false);
      clearActiveTask(job.taskId);
      lockUI(); updateButtons();
      renderErrorTo("move-report", e.message);
    },
    onTask: (t) => {
      if (t.state === "running") {
        publishActiveTask(t, null, { stopping: job.stopping });
        return false;
      }
      job.active = false; job.stopping = false;
      setMoveProgress(false);
      clearActiveTask(t.id);
      setMoveSlot("Остановить", false, cancelMoveTask);
      lockUI(); updateButtons();
      if (t.state === "done") {
        job.checkResult = t.result;
        renderMoveReport(t.result);
        updateButtons();
        if (state.tab === "history") loadHistory();
      } else if (t.state === "cancelled") {
        renderErrorTo("move-report", "Проверка остановлена.");
      } else {
        renderErrorTo("move-report", "Ошибка проверки: " + (t.error || "неизвестная"));
      }
      return true;
    },
  });
}

async function cancelMoveTask() {
  const job = state.move;
  if (!job.active || !job.taskId) return;
  job.stopping = true;
  setMoveSlot("Останавливаю…", true, null);
  setProgressText("move", "останавливаю операцию…");
  try {
    await api("/api/task/" + job.taskId + "/cancel", "POST", {});
  } catch (e) {
    job.stopping = false;
    clearActiveStopping(job.taskId);
    setMoveSlot("Остановить", false, cancelMoveTask);
  }
}

async function executeMove() {
  const cr = state.move.checkResult;
  if (!cr || !cr.can_move || cr.blocking || anyActive()) return;

  if (cr.warnings && cr.warnings.length) {
    const ok = await showConfirm({
      title: "Проверка выполнена с предупреждениями",
      danger: true,
      okText: "Продолжить",
      render(body) {
        if (cr.all_marked && cr.all_marked.length) {
          const h = document.createElement("div");
          h.className = "allmarked-head";
          h.textContent = "ПОМЕЧЕНЫ ВСЕ УЧАСТНИКИ ГРУППЫ! ПОСЛЕ ПЕРЕМЕЩЕНИЯ НЕ ОСТАНЕТСЯ НИ ОДНОЙ КОПИИ!";
          body.appendChild(h);
          const items = cr.all_marked.map((g) =>
            `Группа «${g.label}»: ` + (g.paths || []).join(", "));
          renderConfirmList(body, items);
        }
        const p = document.createElement("p");
        p.textContent = "Обнаружены предупреждения:";
        body.appendChild(p);
        renderConfirmList(body, cr.warnings.map((w) => w.message));
      },
    });
    if (!ok) return;
  }

  const total = cr.planned.length;
  const nFiles = cr.planned.filter((p) => p.kind === "file").length;
  const nDirs = cr.planned.filter((p) => p.kind === "dir").length;
  const ok2 = await showConfirm({
    title: "Переместить в корзину?",
    danger: true,
    okText: "Да, переместить в корзину",
    render(body) {
      const p = document.createElement("p");
      p.textContent = `Будет перемещено объектов: ${total} ` +
        `(файлов: ${nFiles}, каталогов: ${nDirs}).`;
      body.appendChild(p);
      const p2 = document.createElement("p");
      p2.textContent = "Программа ничего не удаляет безвозвратно: объекты будут атомарно перемещены в корзину " +
        (cr.bins && cr.bins.length ? cr.bins.join("; ") : "<корень источника>/!DEDUP-RECYCLE-BIN/") +
        ". Место на диске освободится только после ручной очистки корзины (File Station).";
      body.appendChild(p2);
    },
  });
  if (!ok2) return;

  const job = state.move;
  job.active = true;
  job.stopping = false;
  lockUI(); updateButtons();
  resetProgress("move");
  setMoveProgress(true, "перемещение в корзину…");
  try {
    const t = await api("/api/move/execute", "POST", { check_id: cr.check_id });
    job.taskId = t.id;
    pollMoveExec();
  } catch (e) {
    job.active = false;
    setMoveProgress(false);
    lockUI(); updateButtons();
    renderErrorTo("move-report", "Не удалось начать перемещение: " + e.message);
  }
}

function pollMoveExec() {
  const job = state.move;
  pollTask(job, {
    interval: 700,
    onNet: () => {
      // перемещение на сервере продолжается — не сбрасываем состояние
      setProgressText("move",
        "связь с сервером потеряна — повторяю запрос… (перемещение продолжается на сервере)");
    },
    onGone: (e) => {
      job.active = false;
      setMoveProgress(false);
      clearActiveTask(job.taskId);
      lockUI(); updateButtons();
      renderErrorTo("move-report", e.message);
    },
    onTask: (t) => {
      if (t.state === "running") {
        publishActiveTask(t, null, { stopping: job.stopping });
        return false;
      }
      job.active = false;
      setMoveProgress(false);
      clearActiveTask(t.id);
      job.checkResult = null;
      job.uploadId = null;
      job.filename = null;
      $("move-file").value = "";
      $("move-filename").textContent = "файл не загружен";
      lockUI(); updateButtons();
      if (t.state === "done") {
        job.lastMoveResult = t.result;
        renderMoveResult(t.result);
        for (const kind of ["file", "dir"]) {
          if (state.jobs[kind].scanResult) {
            state.jobs[kind].stale = true;
            renderResults(kind);
          }
        }
        loadState().catch(() => {});
        if (state.tab === "history") loadHistory();
      } else if (t.state === "cancelled") {
        renderErrorTo("move-report", "Перемещение остановлено; часть объектов могла успеть переместиться — смотрите историю.");
      } else {
        renderErrorTo("move-report", "Ошибка перемещения: " + (t.error || "неизвестная"));
      }
      return true;
    },
  });
}

// ---------------------------------------------------------------------------
// Вкладка «История»
// ---------------------------------------------------------------------------

async function loadHistory() {
  try {
    const data = await api("/api/history?limit=10000");
    state.history.events = data.events || [];
    state.history.limit = 500;
    renderHistory();
  } catch (e) {
    $("history-body").innerHTML = "";
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 8;
    td.className = "error";
    td.textContent = "Не удалось загрузить историю: " + e.message;
    tr.appendChild(td);
    $("history-body").appendChild(tr);
  }
}

function renderHistory() {
  const want = $("history-status").value;
  const events = (state.history.events || []).filter((e) => !want || e.status === want);
  const total = events.length;
  const limit = state.history.limit || 500;
  const shown = Math.min(total, limit);
  $("history-count").textContent = total > shown
    ? `записей: ${total} (показано ${shown})`
    : `записей: ${total}`;
  if ($("history-more")) {
    $("history-more").hidden = total <= shown;
    $("history-all").hidden = total <= shown;
  }
  const body = $("history-body");
  body.innerHTML = "";
  const labels = { moved: "ПЕРЕМЕЩЁН", error: "ОШИБКА", batch_error: "ОШИБКА ПАРТИИ" };
  for (const ev of events.slice(0, shown)) {
    const tr = document.createElement("tr");
    const add = (text, cls) => {
      const td = document.createElement("td");
      if (cls) td.className = cls;
      td.textContent = text === null || text === undefined ? "" : String(text);
      tr.appendChild(td);
    };
    add(ev.ts ? new Date(ev.ts * 1000).toLocaleString("ru-RU") : "");
    add(ev.batch_id || "");
    add(labels[ev.status] || ev.status, "hstatus-" + (ev.status || ""));
    add(ev.item_type === "dir" ? "каталог" : ev.item_type === "file" ? "файл" : "");
    add(ev.source_path || "");
    add(ev.dest_path || ev.reason || "");
    add((ev.originals || []).join("\n"), "");
    add((ev.warnings || []).join("; "), "");
    body.appendChild(tr);
  }
  if (!events.length) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 8;
    td.className = "hint";
    td.textContent = "Записей пока нет.";
    tr.appendChild(td);
    body.appendChild(tr);
  }
}

// ---------------------------------------------------------------------------
// Старт
// ---------------------------------------------------------------------------

function init() {
  initTabs();
  initPicker();
  initLog();
  initSettings();
  initBench();
  $("move-upload").onclick = () => $("move-file").click();
  $("move-file").onchange = () => {
    const f = $("move-file").files && $("move-file").files[0];
    if (f) uploadMoveFile(f);
  };
  $("move-check").onclick = () => startMoveCheck();
  $("move-execute").onclick = () => executeMove();
  setMoveSlot("Остановить", false, cancelMoveTask);
  $("history-refresh").onclick = () => loadHistory();
  $("history-status").onchange = () => {
    state.history.limit = 500;
    renderHistory();
  };
  $("history-more").onclick = () => {
    state.history.limit = (state.history.limit || 500) + 500;
    renderHistory();
  };
  $("history-all").onclick = () => {
    state.history.limit = (state.history.events || []).length || 500;
    renderHistory();
  };
  $("btn-testdata").onclick = () => openPicker("testdata");
  $("hash-mb").addEventListener("input", updateCheckHashHint);
  $("use-hash").addEventListener("change", updateCheckHashHint);
  updateCheckHashHint();
  $("hash-mb").addEventListener("change", () => {
    updateCheckHashHint();
    if (state.move.checkResult) {
      state.move.checkResult = null;
      renderErrorTo("move-report", "Настройка N МБ изменилась — выполните проверку файла заново.");
      updateButtons();
    }
  });
  $("file-export").onclick = () => {
    const j = state.jobs.file;
    window.location = j.searchId ? "/api/export?search_id=" + encodeURIComponent(j.searchId)
                                 : "/api/export?kind=file";
  };
  $("dir-export").onclick = () => {
    const j = state.jobs.dir;
    window.location = j.searchId ? "/api/export?search_id=" + encodeURIComponent(j.searchId)
                                 : "/api/export?kind=dir";
  };
  $("file-scan").onclick = () => {
    const job = state.jobs.file;
    if (job.paused &&
        !confirm("Нынешний черновик выборочной проверки будет удалён. Запустить заново?")) return;
    startScan("file");
  };
  $("dir-scan").onclick = () => {
    const job = state.jobs.dir;
    if (job.paused &&
        !confirm("Нынешний черновик выборочной проверки будет удалён. Запустить заново?")) return;
    startScan("dir");
  };
  $("file-refresh").onclick = () => refreshIndex("file");
  $("dir-refresh").onclick = () => refreshIndex("dir");
  $("file-check").onclick = () => checkRelevance("file");
  $("dir-check").onclick = () => checkRelevance("dir");
  $("file-drop").onclick = () => dropIndex("file");
  $("dir-drop").onclick = () => dropIndex("dir");
  lockUI();
  loadState().catch((e) => alert("Не удалось загрузить состояние: " + e.message));
}

document.addEventListener("DOMContentLoaded", init);