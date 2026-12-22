#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Поиск дубликатов файлов и каталогов — сервер.

Только стандартная библиотека Python (без внешних зависимостей).
Две ветки поиска («файлы» и «каталоги») с одинаковой логикой:
  1) быстрый поиск: имя + размер + опциональная дата изменения;
  2) расширенная проверка: SHA-256 от первых 1 МБ каждого файла
     (для каталогов — по каждому файлу внутри, со структурой).

Переменные окружения:
  PORT      — порт HTTP (по умолчанию 9000)
  DB_PATH   — файл базы настроек (по умолчанию /config/dedup.db;
              если недоступен для записи — работа без сохранения)
  PUID/PGID/PGIDS — UID/GID/доп. группы, от которых работает процесс
              (переключение происходит на старте, если процесс от root)
"""

import hashlib
import json
import os
import re
import sqlite3
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

VERSION = "1.0.0"
ONE_MB = 1024 * 1024
MAX_GROUP_FILES = 2000      # предел файлов в одной группе выдачи
BROWSE_LIMIT = 1000         # предел каталогов в пикере
TASKS_LIMIT = 50            # сколько задач храним в памяти

APP_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(APP_DIR, "static")


def log(msg):
    print("[dedup %s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


class Cancelled(Exception):
    pass


# ---------------------------------------------------------------------------
# права (PUID/PGID/PGIDS)
# ---------------------------------------------------------------------------

def drop_privileges():
    puid = (os.environ.get("PUID") or "").strip()
    pgid = (os.environ.get("PGID") or "").strip()
    pgids = (os.environ.get("PGIDS") or "").strip()
    if not (puid or pgid or pgids):
        return
    if os.geteuid() != 0:
        log("PUID/PGID заданы, но процесс не root — работаем под текущим пользователем")
        return
    try:
        if pgids:
            gids = [int(g) for g in re.split(r"[,;\s]+", pgids) if g]
            if gids:
                os.setgroups(gids)
        if pgid:
            os.setgid(int(pgid))
        if puid:
            os.setuid(int(puid))
        log("права переключены: uid=%s gid=%s" % (os.getuid(), os.getgid()))
    except (ValueError, OSError) as e:
        log("ВНИМАНИЕ: не удалось переключить UID/GID: %s" % e)


# ---------------------------------------------------------------------------
# хранилище настроек (SQLite; при недоступности — в памяти)
# ---------------------------------------------------------------------------

class Store:
    def __init__(self, path):
        self._lock = threading.Lock()
        self.persistent = True
        self._conn = None
        try:
            d = os.path.dirname(path)
            if d:
                os.makedirs(d, exist_ok=True)
            self._conn = sqlite3.connect(path, check_same_thread=False)
            with self._conn:
                self._conn.execute(
                    "CREATE TABLE IF NOT EXISTS sources (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")
                self._conn.execute(
                    "CREATE TABLE IF NOT EXISTS excludes (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")
        except (OSError, sqlite3.Error) as e:
            log("ВНИМАНИЕ: база %s недоступна (%s) — настройки не будут сохраняться" % (path, e))
            self.persistent = False
            self._conn = sqlite3.connect(":memory:", check_same_thread=False)
            with self._conn:
                self._conn.execute("CREATE TABLE sources (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")
                self._conn.execute("CREATE TABLE excludes (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")

    def list(self, table):
        with self._lock:
            return [r[0] for r in self._conn.execute("SELECT path FROM %s ORDER BY id" % table)]

    def add(self, table, path):
        with self._lock:
            try:
                self._conn.execute("INSERT INTO %s (path) VALUES (?)" % table, (path,))
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def remove(self, table, path):
        with self._lock:
            cur = self._conn.execute("DELETE FROM %s WHERE path = ?" % table, (path,))
            self._conn.commit()
            return cur.rowcount > 0


STORE = None  # инициализируется в main()


# ---------------------------------------------------------------------------
# утилиты
# ---------------------------------------------------------------------------

def normalize_path(p):
    if not isinstance(p, str):
        raise ValueError("путь должен быть строкой")
    p = p.strip()
    if not p:
        raise ValueError("пустой путь")
    p = os.path.expanduser(p)
    p = os.path.normpath(p)
    if not os.path.isabs(p):
        raise ValueError("путь должен быть абсолютным")
    return p


def make_excluder(excludes):
    ex = list(excludes)

    def excluded(path):
        for e in ex:
            base = e if e.endswith("/") else e + "/"
            if path == e or path.startswith(base):
                return True
        return False

    return excluded


def fast_file_hash(path):
    """SHA-256 от первых 1 МБ файла (для малых файлов — от всего файла)."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        h.update(f.read(ONE_MB))
    return h.hexdigest()


def dir_content_hash(root, st, cancel):
    """Хэш содержимого каталога: SHA-256 от отсортированных строк
    «относительный путь \\t размер \\t хэш первых 1 МБ файла» (рекурсивно)."""
    base = root.rstrip("/")
    lines = []
    stack = [base]
    n_files = 0
    while stack:
        if cancel.is_set():
            raise Cancelled()
        d = stack.pop()
        st["dirs_seen"] += 1
        st["message"] = d
        with os.scandir(d) as it:
            for ent in it:
                if ent.is_symlink():
                    continue
                if ent.is_dir(follow_symlinks=False):
                    stack.append(ent.path)
                elif ent.is_file(follow_symlinks=False):
                    info = ent.stat(follow_symlinks=False)
                    rel = ent.path[len(base) + 1:]
                    h = fast_file_hash(ent.path)
                    lines.append("%s\t%d\t%s" % (rel, info.st_size, h))
                    n_files += 1
                    st["files_seen"] += 1
                    st["message"] = ent.path
    lines.sort()
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest(), n_files


# ---------------------------------------------------------------------------
# быстрый поиск: файлы
# ---------------------------------------------------------------------------

def scan_files(sources, excludes, min_bytes, use_date, st, cancel):
    excluded = make_excluder(excludes)
    groups = {}
    seen_inodes = set()
    inaccessible = []
    stack = [s for s in sources if not excluded(s)]
    while stack:
        if cancel.is_set():
            raise Cancelled()
        d = stack.pop()
        st["dirs_seen"] += 1
        st["message"] = d
        try:
            with os.scandir(d) as it:
                entries = list(it)
        except OSError as e:
            inaccessible.append({"path": d, "error": str(e)})
            continue
        st["files_seen"] += len(entries)
        for ent in entries:
            try:
                if ent.is_symlink():
                    continue
                if ent.is_dir(follow_symlinks=False):
                    if not excluded(ent.path):
                        stack.append(ent.path)
                elif ent.is_file(follow_symlinks=False):
                    info = ent.stat(follow_symlinks=False)
                    inode_key = (info.st_dev, info.st_ino)
                    if inode_key in seen_inodes:
                        continue
                    seen_inodes.add(inode_key)
                    if info.st_size <= min_bytes:
                        continue
                    mtime = int(info.st_mtime)
                    gkey = (ent.name, info.st_size, mtime) if use_date else (ent.name, info.st_size)
                    groups.setdefault(gkey, []).append(
                        {"path": ent.path, "size": info.st_size, "mtime": mtime})
            except OSError:
                continue
    result_groups = []
    for gkey, files in groups.items():
        if len(files) < 2:
            continue
        name, size = gkey[0], gkey[1]
        date = gkey[2] if use_date else None
        files.sort(key=lambda f: f["path"])
        truncated = len(files) > MAX_GROUP_FILES
        result_groups.append({
            "name": name, "size": size, "date": date,
            "count": len(files), "files": files[:MAX_GROUP_FILES],
            "truncated": truncated,
        })
    result_groups.sort(key=lambda g: (-(g["size"] * (g["count"] - 1)), g["name"]))
    return {
        "kind": "file",
        "groups": result_groups,
        "group_count": len(result_groups),
        "files_total": sum(g["count"] for g in result_groups),
        "wasted_bytes": sum(g["size"] * (g["count"] - 1) for g in result_groups),
        "files_seen": st.get("files_seen", 0),
        "inaccessible": inaccessible,
    }


# ---------------------------------------------------------------------------
# быстрый поиск: каталоги
# ---------------------------------------------------------------------------

def scan_dirs(sources, excludes, min_bytes, use_date, st, cancel):
    excluded = make_excluder(excludes)
    inaccessible = []
    children = {}    # dir -> [вложенные каталоги]
    own_stats = {}   # dir -> [сумма размеров своих файлов, число своих файлов]
    entered = set()
    postorder = []
    stack = [(s, False) for s in reversed(sources)]
    while stack:
        if cancel.is_set():
            raise Cancelled()
        d, processed = stack.pop()
        if processed:
            postorder.append(d)
            continue
        if d in entered:
            continue
        entered.add(d)
        stack.append((d, True))  # маркер ниже детей → извлечётся после них
        st["dirs_seen"] += 1
        st["message"] = d
        kids = []
        fsum = 0
        fcount = 0
        try:
            with os.scandir(d) as it:
                entries = list(it)
        except OSError as e:
            inaccessible.append({"path": d, "error": str(e)})
            entries = []
        for ent in entries:
            try:
                if ent.is_symlink():
                    continue
                if ent.is_dir(follow_symlinks=False):
                    if not excluded(ent.path):
                        kids.append(ent.path)
                        stack.append((ent.path, False))
                elif ent.is_file(follow_symlinks=False):
                    info = ent.stat(follow_symlinks=False)
                    fsum += info.st_size
                    fcount += 1
            except OSError:
                continue
        children[d] = kids
        own_stats[d] = [fsum, fcount]
        st["files_seen"] += fcount

    size_of = {}
    count_of = {}
    for d in postorder:
        s, c = own_stats[d]
        for k in children[d]:
            s += size_of.get(k, 0)
            c += count_of.get(k, 0)
        size_of[d] = s
        count_of[d] = c

    groups = {}
    for d in postorder:
        size = size_of[d]
        if size <= min_bytes:
            continue
        try:
            mtime = int(os.stat(d).st_mtime)
        except OSError:
            mtime = 0
        name = os.path.basename(d.rstrip("/")) or d
        gkey = (name, size, mtime) if use_date else (name, size)
        groups.setdefault(gkey, []).append(
            {"path": d, "size": size, "files": count_of[d], "mtime": mtime})

    result_groups = []
    for gkey, members in groups.items():
        if len(members) < 2:
            continue
        # отбрасываем вложенные друг в друга каталоги (каталог не «дубликат» себя же)
        members.sort(key=lambda m: m["path"])
        kept = []
        for m in members:
            if any(m["path"].startswith(k["path"].rstrip("/") + "/") for k in kept):
                continue
            kept.append(m)
        if len(kept) < 2:
            continue
        name, size = gkey[0], gkey[1]
        date = gkey[2] if use_date else None
        result_groups.append({
            "name": name, "size": size, "date": date,
            "count": len(kept), "members": kept,
        })
    result_groups.sort(key=lambda g: (-g["size"], g["name"]))
    return {
        "kind": "dir",
        "groups": result_groups,
        "group_count": len(result_groups),
        "dirs_total": sum(g["count"] for g in result_groups),
        "files_seen": st.get("files_seen", 0),
        "inaccessible": inaccessible,
    }


# ---------------------------------------------------------------------------
# расширенная проверка (хэш первых 1 МБ)
# ---------------------------------------------------------------------------

def verify_files(scan_result, st, cancel):
    out_groups = []
    errors_total = 0
    for g in scan_result["groups"]:
        by_hash = {}
        gerrors = []
        for f in g["files"]:
            if cancel.is_set():
                raise Cancelled()
            st["files_seen"] += 1
            st["message"] = f["path"]
            try:
                h = fast_file_hash(f["path"])
            except OSError as e:
                gerrors.append({"path": f["path"], "error": str(e)})
                continue
            by_hash.setdefault(h, []).append(f["path"])
        errors_total += len(gerrors)
        out_groups.append({
            "name": g["name"], "size": g["size"], "count": g["count"],
            "hashes": [{"hash": h, "files": sorted(paths)} for h, paths in sorted(by_hash.items())],
            "errors": gerrors,
        })
    return {"kind": "verify_file", "groups": out_groups, "errors_total": errors_total}


def verify_dirs(scan_result, st, cancel):
    out_groups = []
    errors_total = 0
    for g in scan_result["groups"]:
        by_hash = {}
        gerrors = []
        for m in g["members"]:
            if cancel.is_set():
                raise Cancelled()
            st["message"] = m["path"]
            try:
                h, _n = dir_content_hash(m["path"], st, cancel)
            except OSError as e:
                gerrors.append({"path": m["path"], "error": str(e)})
                continue
            by_hash.setdefault(h, []).append(m["path"])
        errors_total += len(gerrors)
        out_groups.append({
            "name": g["name"], "size": g["size"], "count": g["count"],
            "hashes": [{"hash": h, "dirs": sorted(paths)} for h, paths in sorted(by_hash.items())],
            "errors": gerrors,
        })
    return {"kind": "verify_dir", "groups": out_groups, "errors_total": errors_total}


# ---------------------------------------------------------------------------
# задачи (фоновые потоки)
# ---------------------------------------------------------------------------

TASKS = {}
_TASKS_LOCK = threading.Lock()
_task_seq = 0


def create_task(kind, verify_of=None):
    global _task_seq
    with _TASKS_LOCK:
        _task_seq += 1
        tid = "%05d" % _task_seq
        task = {
            "id": tid, "kind": kind, "verify_of": verify_of,
            "state": "running", "phase": "", "message": "",
            "files_seen": 0, "dirs_seen": 0,
            "result": None, "error": None,
            "created": time.time(), "finished": None,
            "cancel": threading.Event(),
        }
        TASKS[tid] = task
        done_ids = [k for k in sorted(TASKS) if TASKS[k]["state"] in ("done", "error", "cancelled")]
        excess = len(TASKS) - TASKS_LIMIT
        for k in done_ids[:max(0, excess)]:
            del TASKS[k]
    return task


def public_task(t):
    return {k: v for k, v in t.items() if k != "cancel"}


def _worker(fn, task):
    try:
        task["result"] = fn(task)
        task["state"] = "done"
    except Cancelled:
        task["state"] = "cancelled"
    except Exception as e:
        task["state"] = "error"
        task["error"] = "%s: %s" % (type(e).__name__, e)
        log("ошибка задачи %s:\n%s" % (task["id"], traceback.format_exc()))
    finally:
        task["finished"] = time.time()


def start_thread(fn, task):
    th = threading.Thread(target=_worker, args=(fn, task), daemon=True)
    th.start()


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

STATIC_TYPES = {
    "index.html": "text/html; charset=utf-8",
    "app.js": "application/javascript; charset=utf-8",
    "style.css": "text/css; charset=utf-8",
}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "dedup/" + VERSION

    def log_message(self, fmt, *args):
        pass

    # ---- низкоуровневые ответы ----

    def _send(self, code, body=b"", ctype="application/json; charset=utf-8"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD" and body:
            self.wfile.write(body)

    def _json(self, code, obj):
        self._send(code, json.dumps(obj, ensure_ascii=False).encode("utf-8"))

    def _err(self, code, msg):
        self._json(code, {"error": msg})

    def _read_json(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        if n <= 0:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except Exception:
            return None

    def _static(self, name):
        try:
            with open(os.path.join(STATIC_DIR, name), "rb") as f:
                data = f.read()
        except OSError:
            return self._err(404, "не найдено")
        self._send(200, data, STATIC_TYPES[name])

    # ---- маршрутизация ----

    def do_GET(self):
        self._route("GET")

    def do_HEAD(self):
        self._route("GET")

    def do_POST(self):
        self._route("POST")

    def do_DELETE(self):
        self._route("DELETE")

    def _route(self, method):
        try:
            self._dispatch(method)
        except BrokenPipeError:
            pass
        except Exception as e:
            log("внутренняя ошибка: %s" % traceback.format_exc())
            try:
                self._err(500, "внутренняя ошибка: %s" % e)
            except Exception:
                pass

    def _dispatch(self, method):
        u = urlparse(self.path)
        p = u.path
        qs = parse_qs(u.query)

        # --- статика ---
        if p in ("/", "/index.html"):
            return self._static("index.html")
        if p in ("/app.js", "/style.css"):
            return self._static(p.lstrip("/"))

        # --- API ---
        if p == "/api/health":
            return self._json(200, {"ok": True, "version": VERSION,
                                    "uid": os.getuid(), "gid": os.getgid(),
                                    "db_persistent": STORE.persistent})

        if p == "/api/state":
            return self._json(200, {"sources": STORE.list("sources"),
                                    "excludes": STORE.list("excludes"),
                                    "db_persistent": STORE.persistent,
                                    "version": VERSION})

        if p == "/api/browse":
            return self._browse(qs.get("path", [None])[0])

        if p in ("/api/sources", "/api/excludes"):
            table = "sources" if p == "/api/sources" else "excludes"
            if method == "POST":
                body = self._read_json()
                if body is None:
                    return self._err(400, "некорректный JSON")
                raw = body.get("path")
                try:
                    norm = normalize_path(raw)
                except ValueError as e:
                    return self._err(400, str(e))
                if not os.path.isdir(norm):
                    return self._err(400, "папка не существует: %s" % norm)
                STORE.add(table, norm)
                return self._json(200, {"ok": True, "path": norm})
            if method == "DELETE":
                raw = qs.get("path", [None])[0]
                if raw is None:
                    return self._err(400, "не передан path")
                try:
                    norm = normalize_path(raw)
                except ValueError as e:
                    return self._err(400, str(e))
                removed = STORE.remove(table, norm)
                return self._json(200, {"ok": True, "removed": removed})
            return self._err(405, "метод не поддерживается")

        if p == "/api/scan" and method == "POST":
            return self._scan_start()

        if p == "/api/verify" and method == "POST":
            return self._verify_start()

        m = re.fullmatch(r"/api/task/([\w-]+)", p)
        if m:
            if method == "GET":
                t = TASKS.get(m.group(1))
                if t is None:
                    return self._err(404, "задача не найдена")
                return self._json(200, public_task(t))
            if method == "POST":
                t = TASKS.get(m.group(1))
                if t is None:
                    return self._err(404, "задача не найдена")
                t["cancel"].set()
                return self._json(200, {"ok": True})
            return self._err(405, "метод не поддерживается")

        if re.fullmatch(r"/api/task/[\w-]+/cancel", p) and method == "POST":
            tid = p[len("/api/task/"):-len("/cancel")]
            t = TASKS.get(tid)
            if t is None:
                return self._err(404, "задача не найдена")
            t["cancel"].set()
            return self._json(200, {"ok": True})

        return self._err(404, "не найдено")

    # ---- обработчики API ----

    def _browse(self, raw):
        try:
            p = normalize_path(raw or "/")
        except ValueError as e:
            return self._err(400, str(e))
        if not os.path.isdir(p):
            return self._err(404, "папка не существует: %s" % p)
        dirs = []
        try:
            with os.scandir(p) as it:
                for ent in it:
                    try:
                        if ent.is_dir(follow_symlinks=False):
                            dirs.append(ent.name)
                    except OSError:
                        continue
        except OSError as e:
            return self._err(403, "нет доступа: %s" % e)
        dirs.sort(key=str.lower)
        truncated = len(dirs) > BROWSE_LIMIT
        dirs = dirs[:BROWSE_LIMIT]
        full = [os.path.join(p, n) for n in dirs]
        parent = None if p == "/" else (os.path.dirname(p.rstrip("/")) or "/")
        return self._json(200, {"path": p, "parent": parent, "dirs": full, "truncated": truncated})

    def _scan_start(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        kind = body.get("kind")
        if kind not in ("file", "dir"):
            return self._err(400, "kind должен быть file или dir")
        sources = STORE.list("sources")
        if not sources:
            return self._err(400, "добавьте хотя бы один источник (папку для поиска)")
        missing = [s for s in sources if not os.path.isdir(s)]
        if missing:
            return self._err(400, "источники недоступны: " + ", ".join(missing))
        try:
            min_mb = float(body.get("min_size_mb", 0))
        except (TypeError, ValueError):
            return self._err(400, "минимальный размер должен быть числом")
        if min_mb != min_mb or min_mb < 0:
            return self._err(400, "минимальный размер должен быть числом ≥ 0")
        use_date = bool(body.get("use_date"))
        excludes = STORE.list("excludes")
        min_bytes = int(min_mb * ONE_MB)

        task = create_task("scan_" + kind)

        def fn(t):
            t["phase"] = "walk"
            if kind == "file":
                return scan_files(sources, excludes, min_bytes, use_date, t, t["cancel"])
            return scan_dirs(sources, excludes, min_bytes, use_date, t, t["cancel"])

        start_thread(fn, task)
        log("запуск %s-скана: источников=%d, порог=%.3f МБ, дата=%s"
            % (kind, len(sources), min_mb, use_date))
        return self._json(200, {"id": task["id"]})

    def _verify_start(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        scan_id = body.get("scan_id")
        t = TASKS.get(scan_id) if scan_id else None
        if t is None:
            return self._err(404, "задача поиска не найдена")
        if t["state"] != "done" or not t["result"]:
            return self._err(409, "результаты поиска ещё не готовы")
        base_kind = t["result"]["kind"]
        scan_result = t["result"]
        vt = create_task("verify_" + base_kind, verify_of=scan_id)

        def fn(task):
            task["phase"] = "hash"
            if base_kind == "file":
                return verify_files(scan_result, task, task["cancel"])
            return verify_dirs(scan_result, task, task["cancel"])

        start_thread(fn, vt)
        log("запуск расширенной проверки для задачи %s" % scan_id)
        return self._json(200, {"id": vt["id"]})


# ---------------------------------------------------------------------------
# точка входа
# ---------------------------------------------------------------------------

def main():
    global STORE
    drop_privileges()
    db_path = os.environ.get("DB_PATH") or "/config/dedup.db"
    STORE = Store(db_path)
    port = int(os.environ.get("PORT") or 9000)
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    httpd.daemon_threads = True
    actual = httpd.server_address[1]
    log("слушаем 0.0.0.0:%d; БД: %s (%s); uid=%s gid=%s"
        % (actual, db_path, "постоянная" if STORE.persistent else "в памяти",
           os.getuid(), os.getgid()))
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
