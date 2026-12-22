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
    file: { taskId: null, verifyId: null, scanResult: null, verifyResult: null, timer: null },
    dir:  { taskId: null, verifyId: null, scanResult: null, verifyResult: null, timer: null },
  },
  picker: { target: null, path: null },
};

// ---------------------------------------------------------------------------
// Источники и исключения
// ---------------------------------------------------------------------------

async function loadLists() {
  const st = await api("/api/state");
  renderList("sources", st.sources);
  renderList("excludes", st.excludes);
  $("db-warn").hidden = !!st.db_persistent;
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
      try {
        await api("/api/" + (kind === "sources" ? "sources" : "excludes") +
                  "?path=" + encodeURIComponent(p), "DELETE");
        await loadLists();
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
      await loadLists();
    } catch (e) {
      $("picker-error").textContent = e.message;
      $("picker-error").hidden = false;
    }
  };
}

// ---------------------------------------------------------------------------
// Вкладки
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
// Прогресс
// ---------------------------------------------------------------------------

function showProgress(kind, on, text) {
  $(kind + "-progress").hidden = !on;
  if (text !== undefined) $(kind + "-ptext").textContent = text;
}

function progressText(t) {
  const phase = t.kind === "verify_file" || t.kind === "verify_dir" ? "хэширование" : "обход";
  return `${phase}: просмотрено ${t.files_seen} записей, каталогов ${t.dirs_seen}` +
         (t.message ? " · " + t.message : "");
}

// ---------------------------------------------------------------------------
// Поиск (быстрый) и расширенная проверка
// ---------------------------------------------------------------------------

async function startScan(kind) {
  const job = state.jobs[kind];
  if (job.timer) return; // уже идёт
  const minRaw = parseFloat($(kind + "-min").value);
  if (isNaN(minRaw) || minRaw < 0) { alert("Укажите минимальный размер числом ≥ 0"); return; }
  job.scanResult = null;
  job.verifyResult = null;
  renderResults(kind);
  showProgress(kind, true, "запуск…");
  try {
    const t = await api("/api/scan", "POST", {
      kind: kind,
      min_size_mb: minRaw,
      use_date: $("use-date").checked,
    });
    job.taskId = t.id;
    poll(kind);
  } catch (e) {
    showProgress(kind, false);
    renderError(kind, e.message);
  }
}

async function startVerify(kind) {
  const job = state.jobs[kind];
  if (job.timer || !job.scanResult) return;
  showProgress(kind, true, "запуск расширенной проверки…");
  try {
    const t = await api("/api/verify", "POST", { scan_id: job.scanResultTaskId });
    job.verifyId = t.id;
    poll(kind);
  } catch (e) {
    showProgress(kind, false);
    renderError(kind, "Расширенная проверка: " + e.message);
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
      showProgress(kind, false);
      renderError(kind, e.message);
      return;
    }
    if (t.state === "running") {
      showProgress(kind, true, progressText(t));
      return;
    }
    clearInterval(job.timer); job.timer = null;
    showProgress(kind, false);
    if (t.state === "cancelled") {
      renderError(kind, "Операция отменена.");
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

  // кнопка расширенной проверки
  if (res.group_count > 0 && !job.verifyResult) {
    const bar = document.createElement("div");
    bar.className = "verifybar";
    const btn = document.createElement("button");
    btn.className = "btn primary";
    btn.textContent = "Расширенная проверка — хэш первых 1 МБ";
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
      const i = info[f.path];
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
      const i = info[m.path];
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
  $("file-scan").onclick = () => startScan("file");
  $("dir-scan").onclick = () => startScan("dir");
  $("file-cancel").onclick = () => cancelTask("file");
  $("dir-cancel").onclick = () => cancelTask("dir");
  loadLists().catch((e) => alert("Не удалось загрузить состояние: " + e.message));
}

document.addEventListener("DOMContentLoaded", init);
