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

import csv
import hashlib
import io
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
COMPLETED_LIMIT = 100 * ONE_MB  # порог сохранения результата вкладки в БД

APP_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(APP_DIR, "static")


def log(msg):
    print("[dedup %s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


class Cancelled(Exception):
    pass


class Paused(Exception):
    """Задача приостановлена; ckpt — состояние для продолжения;
    scan_result нужен для возобновления расширенной проверки."""

    def __init__(self, ckpt, scan_result=None):
        super().__init__("paused")
        self.ckpt = ckpt
        self.scan_result = scan_result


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
                self._conn.execute(
                    "CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
                self._conn.execute(
                    "CREATE TABLE IF NOT EXISTS paused_jobs (tab TEXT PRIMARY KEY, kind TEXT, "
                    "params TEXT, payload TEXT, created REAL)")
                self._conn.execute(
                    "CREATE TABLE IF NOT EXISTS completed_jobs (tab TEXT PRIMARY KEY, created REAL, body TEXT)")
        except (OSError, sqlite3.Error) as e:
            log("ВНИМАНИЕ: база %s недоступна (%s) — настройки не будут сохраняться" % (path, e))
            self.persistent = False
            self._conn = sqlite3.connect(":memory:", check_same_thread=False)
            with self._conn:
                self._conn.execute("CREATE TABLE sources (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")
                self._conn.execute("CREATE TABLE excludes (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")
                self._conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
                self._conn.execute("CREATE TABLE paused_jobs (tab TEXT PRIMARY KEY, kind TEXT, "
                                   "params TEXT, payload TEXT, created REAL)")
                self._conn.execute("CREATE TABLE completed_jobs (tab TEXT PRIMARY KEY, created REAL, body TEXT)")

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

    # ---- настройки, черновики пауз, сохранённые результаты ----

    def _exec(self, sql, args=()):
        with self._lock:
            self._conn.execute(sql, args)
            self._conn.commit()

    def save_setting(self, tab, obj):
        self._exec("INSERT OR REPLACE INTO settings (key, value) VALUES (?,?)",
                   (tab, json.dumps(obj)))

    def get_setting(self, tab):
        with self._lock:
            r = self._conn.execute("SELECT value FROM settings WHERE key = ?",
                                   (tab,)).fetchone()
            return json.loads(r[0]) if r else None

    def save_paused(self, tab, kind, params, payload):
        self._exec(
            "INSERT OR REPLACE INTO paused_jobs (tab, kind, params, payload, created) "
            "VALUES (?,?,?,?,?)",
            (tab, kind, json.dumps(params), json.dumps(payload), time.time()))

    def get_paused(self, tab):
        with self._lock:
            r = self._conn.execute(
                "SELECT kind, params, payload, created FROM paused_jobs WHERE tab = ?",
                (tab,)).fetchone()
            if not r:
                return None
            return {"kind": r[0], "params": json.loads(r[1]),
                    "payload": json.loads(r[2]), "created": r[3]}

    def delete_paused(self, tab):
        self._exec("DELETE FROM paused_jobs WHERE tab = ?", (tab,))

    def save_completed(self, tab, obj):
        body = json.dumps(obj, ensure_ascii=False)
        if len(body.encode("utf-8")) > COMPLETED_LIMIT:
            log("результат вкладки %s превышает %d МБ — не сохранён"
                % (tab, COMPLETED_LIMIT // ONE_MB))
            return False
        self._exec("INSERT OR REPLACE INTO completed_jobs (tab, created, body) VALUES (?,?,?)",
                   (tab, time.time(), body))
        return True

    def get_completed(self, tab):
        with self._lock:
            r = self._conn.execute(
                "SELECT created, body FROM completed_jobs WHERE tab = ?", (tab,)).fetchone()
            if not r:
                return None
            return {"created": r[0], "data": json.loads(r[1])}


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


def fast_file_hash(path, prefix=ONE_MB):
    """SHA-256 от первых prefix байт файла (для меньших файлов — от всего)."""
    h = hashlib.sha256()
    left = prefix
    with open(path, "rb") as f:
        while left > 0:
            chunk = f.read(min(ONE_MB, left))
            if not chunk:
                break
            h.update(chunk)
            left -= len(chunk)
    return h.hexdigest()


def dir_content_hash(root, st, cancel, prefix=ONE_MB):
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
                    h = fast_file_hash(ent.path, prefix)
                    lines.append("%s\t%d\t%s" % (rel, info.st_size, h))
                    n_files += 1
                    st["files_seen"] += 1
                    st["message"] = ent.path
    lines.sort()
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest(), n_files


# ---------------------------------------------------------------------------
# быстрый поиск: файлы
# ---------------------------------------------------------------------------

def scan_files(sources, excludes, min_bytes, use_date, st, cancel,
               use_hash=False, hash_mb=ONE_MB, resume=None):
    excluded = make_excluder(excludes)
    inaccessible = []
    if resume:
        cands = [(tuple(g["gkey"]), g["files"]) for g in resume["walk_groups"]]
    else:
        groups = {}
        seen_inodes = set()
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
        cands = [(gk, fs) for gk, fs in groups.items() if len(fs) >= 2]
        for _gk, fs in cands:
            fs.sort(key=lambda f: f["path"])
    snapshot = [{"gkey": list(gk), "files": fs} for gk, fs in cands]

    def date_of(gkey):
        return gkey[2] if use_date else None

    if not use_hash:
        result_groups = []
        for gkey, files in cands:
            truncated = len(files) > MAX_GROUP_FILES
            result_groups.append({
                "name": gkey[0], "size": gkey[1], "date": date_of(gkey),
                "count": len(files), "files": files[:MAX_GROUP_FILES],
                "all_files": files,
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
            "hash_mode": False,
            "inaccessible": inaccessible,
        }

    # фаза хэширования кандидатов (с поддержкой паузы/продолжения)
    st["phase"] = "hash"
    st["total"] = sum(len(fs) for _gk, fs in cands)
    done = resume["done"] if resume else {}
    st["hashed"] = sum(len(v) for v in done.values())
    errors = resume["errors"] if resume else {}
    result_groups = []
    for gi, (gkey, files) in enumerate(cands):
        gdone = done.setdefault(str(gi), {})
        gerr = errors.setdefault(str(gi), [])
        by_hash = {}
        for f in files:
            if cancel.is_set():
                raise Cancelled()
            if st.get("pause") is not None and st["pause"].is_set():
                raise Paused({"walk_groups": snapshot, "done": done,
                              "errors": errors, "prefix_mb": hash_mb})
            h = gdone.get(f["path"])
            if h is None:
                st["files_seen"] += 1
                st["message"] = f["path"]
                try:
                    h = fast_file_hash(f["path"], hash_mb)
                except OSError as e:
                    gerr.append({"path": f["path"], "error": str(e)})
                    continue
                gdone[f["path"]] = h
                st["hashed"] += 1
            by_hash.setdefault(h, []).append(f)
        for h, bucket in sorted(by_hash.items()):
            if len(bucket) < 2:
                continue
            result_groups.append({
                "name": gkey[0], "size": gkey[1], "date": date_of(gkey),
                "count": len(bucket), "files": bucket[:MAX_GROUP_FILES],
                "all_files": bucket, "truncated": len(bucket) > MAX_GROUP_FILES,
                "hash": h, "errors": gerr,
            })
    result_groups.sort(key=lambda g: (-(g["size"] * (g["count"] - 1)), g["name"]))
    return {
        "kind": "file",
        "groups": result_groups,
        "group_count": len(result_groups),
        "files_total": sum(g["count"] for g in result_groups),
        "wasted_bytes": sum(g["size"] * (g["count"] - 1) for g in result_groups),
        "files_seen": st.get("files_seen", 0),
        "hash_mode": True,
        "prefix_mb": hash_mb / ONE_MB,
        "inaccessible": inaccessible,
    }


# ---------------------------------------------------------------------------
# быстрый поиск: каталоги
# ---------------------------------------------------------------------------

def scan_dirs(sources, excludes, min_bytes, use_date, st, cancel,
              use_hash=False, hash_mb=ONE_MB, resume=None):
    excluded = make_excluder(excludes)
    inaccessible = []
    if resume:
        cands = [(tuple(g["gkey"]), g["members"]) for g in resume["walk_groups"]]
    else:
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

        cands = []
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
            cands.append((gkey, kept))
    snapshot = [{"gkey": list(gk), "members": ms} for gk, ms in cands]

    def date_of(gkey):
        return gkey[2] if use_date else None

    if not use_hash:
        result_groups = []
        for gkey, kept in cands:
            result_groups.append({
                "name": gkey[0], "size": gkey[1], "date": date_of(gkey),
                "count": len(kept), "members": kept,
            })
        result_groups.sort(key=lambda g: (-g["size"], g["name"]))
        return {
            "kind": "dir",
            "groups": result_groups,
            "group_count": len(result_groups),
            "dirs_total": sum(g["count"] for g in result_groups),
            "files_seen": st.get("files_seen", 0),
            "hash_mode": False,
            "inaccessible": inaccessible,
        }

    # фаза хэширования кандидатов (с поддержкой паузы/продолжения)
    st["phase"] = "hash"
    st["total"] = sum(m.get("files", 0) for _gk, kept in cands for m in kept)
    done = resume["done"] if resume else {}
    st["hashed"] = sum(len(v) for v in done.values())
    errors = resume["errors"] if resume else {}
    result_groups = []
    for gi, (gkey, kept) in enumerate(cands):
        gdone = done.setdefault(str(gi), {})
        gerr = errors.setdefault(str(gi), [])
        by_hash = {}
        for m in kept:
            if cancel.is_set():
                raise Cancelled()
            if st.get("pause") is not None and st["pause"].is_set():
                raise Paused({"walk_groups": snapshot, "done": done, "errors": errors})
            h = gdone.get(m["path"])
            if h is None:
                st["message"] = m["path"]
                try:
                    h, _n = dir_content_hash(m["path"], st, cancel, hash_mb)
                except OSError as e:
                    gerr.append({"path": m["path"], "error": str(e)})
                    continue
                gdone[m["path"]] = h
                st["hashed"] += 1
            by_hash.setdefault(h, []).append(m)
        for h, bucket in sorted(by_hash.items()):
            if len(bucket) < 2:
                continue
            result_groups.append({
                "name": gkey[0], "size": gkey[1], "date": date_of(gkey),
                "count": len(bucket), "members": bucket,
                "hash": h, "errors": gerr,
            })
    result_groups.sort(key=lambda g: (-g["size"], g["name"]))
    return {
        "kind": "dir",
        "groups": result_groups,
        "group_count": len(result_groups),
        "dirs_total": sum(g["count"] for g in result_groups),
        "files_seen": st.get("files_seen", 0),
        "hash_mode": True,
        "prefix_mb": hash_mb / ONE_MB,
        "inaccessible": inaccessible,
    }


# ---------------------------------------------------------------------------
# расширенная проверка (хэш первых 1 МБ)
# ---------------------------------------------------------------------------

def verify_files(scan_result, st, cancel, hash_mb=ONE_MB, resume=None):
    out_groups = []
    st["total"] = sum(len(g.get("all_files") or g["files"]) for g in scan_result["groups"])
    done = resume["done"] if resume else {}
    st["hashed"] = sum(len(v) for v in done.values())
    errors = resume["errors"] if resume else {}
    for gi, g in enumerate(scan_result["groups"]):
        by_hash = {}
        gerrors = errors.setdefault(str(gi), [])
        gdone = done.setdefault(str(gi), {})
        for f in (g.get("all_files") or g["files"]):
            if cancel.is_set():
                raise Cancelled()
            if st.get("pause") is not None and st["pause"].is_set():
                raise Paused({"done": done, "errors": errors}, scan_result)
            h = gdone.get(f["path"])
            if h is None:
                st["files_seen"] += 1
                st["message"] = f["path"]
                try:
                    h = fast_file_hash(f["path"], hash_mb)
                except OSError as e:
                    gerrors.append({"path": f["path"], "error": str(e)})
                    continue
                gdone[f["path"]] = h
                st["hashed"] += 1
            by_hash.setdefault(h, []).append(f["path"])
        out_groups.append({
            "name": g["name"], "size": g["size"], "count": g["count"],
            "hashes": [{"hash": h, "files": sorted(paths)} for h, paths in sorted(by_hash.items())],
            "errors": gerrors,
        })
    return {"kind": "verify_file", "groups": out_groups,
            "errors_total": sum(len(v) for v in errors.values()),
            "prefix_mb": hash_mb / ONE_MB}


def verify_dirs(scan_result, st, cancel, hash_mb=ONE_MB, resume=None):
    out_groups = []
    st["total"] = sum(m.get("files", 0) for g in scan_result["groups"] for m in g["members"])
    done = resume["done"] if resume else {}
    st["hashed"] = sum(len(v) for v in done.values())
    errors = resume["errors"] if resume else {}
    for gi, g in enumerate(scan_result["groups"]):
        by_hash = {}
        gerrors = errors.setdefault(str(gi), [])
        gdone = done.setdefault(str(gi), {})
        for m in g["members"]:
            if cancel.is_set():
                raise Cancelled()
            if st.get("pause") is not None and st["pause"].is_set():
                raise Paused({"done": done, "errors": errors}, scan_result)
            h = gdone.get(m["path"])
            if h is None:
                st["message"] = m["path"]
                try:
                    h, _n = dir_content_hash(m["path"], st, cancel, hash_mb)
                except OSError as e:
                    gerrors.append({"path": m["path"], "error": str(e)})
                    continue
                gdone[m["path"]] = h
                st["hashed"] += 1
            by_hash.setdefault(h, []).append(m["path"])
        out_groups.append({
            "name": g["name"], "size": g["size"], "count": g["count"],
            "hashes": [{"hash": h, "dirs": sorted(paths)} for h, paths in sorted(by_hash.items())],
            "errors": gerrors,
        })
    return {"kind": "verify_dir", "groups": out_groups,
            "errors_total": sum(len(v) for v in errors.values()),
            "prefix_mb": hash_mb / ONE_MB}


def synthetic_verify(scan_result):
    """Результат «проверки» для хэш-режима поиска: группы уже разложены по хэшам."""
    is_dir = scan_result["kind"] == "dir"
    out = []
    uniq_err = set()
    for g in scan_result["groups"]:
        errs = g.get("errors") or []
        for e in errs:
            uniq_err.add(e["path"])
        if is_dir:
            paths = sorted(m["path"] for m in g["members"])
            bucket = {"hash": g["hash"], "dirs": paths}
        else:
            paths = sorted(f["path"] for f in (g.get("all_files") or g["files"]))
            bucket = {"hash": g["hash"], "files": paths}
        out.append({"name": g["name"], "size": g["size"], "count": g["count"],
                    "hashes": [bucket], "errors": errs})
    return {"kind": "verify_dir" if is_dir else "verify_file", "groups": out,
            "errors_total": len(uniq_err),
            "prefix_mb": scan_result.get("prefix_mb")}


# ---------------------------------------------------------------------------
# задачи (фоновые потоки)
# ---------------------------------------------------------------------------

TASKS = {}
_TASKS_LOCK = threading.Lock()
_task_seq = 0

# последние результаты по каждому виду (для экспорта):
#   {"file"|"dir": {"scan": результат|None, "verify": результат|None, "params": dict|None}}
LAST_RESULTS = {"file": {"scan": None, "verify": None, "params": None},
                "dir":  {"scan": None, "verify": None, "params": None}}
_LAST_LOCK = threading.Lock()


def load_persisted():
    """Восстановить последние результаты вкладок из БД после перезапуска."""
    with _LAST_LOCK:
        for tab in ("file", "dir"):
            rec = STORE.get_completed(tab)
            if rec:
                LAST_RESULTS[tab] = rec["data"]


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
            "cancel": threading.Event(), "pause": threading.Event(),
        }
        TASKS[tid] = task
        done_ids = [k for k in sorted(TASKS) if TASKS[k]["state"] in ("done", "error", "cancelled")]
        excess = len(TASKS) - TASKS_LIMIT
        for k in done_ids[:max(0, excess)]:
            del TASKS[k]
    return task


def public_task(t):
    return {k: v for k, v in t.items() if k not in ("cancel", "pause", "fn", "resume")}


def _worker(fn, task):
    try:
        task["result"] = fn(task)
        task["state"] = "done"
        base = task["kind"].split("_", 1)[1]
        slot = "scan" if task["kind"].startswith("scan") else "verify"
        with _LAST_LOCK:
            LAST_RESULTS[base][slot] = task["result"]
        if slot == "scan" and task["result"].get("hash_mode"):
            with _LAST_LOCK:
                LAST_RESULTS[base]["verify"] = synthetic_verify(task["result"])
        with _LAST_LOCK:
            snap = {"scan": LAST_RESULTS[base]["scan"], "verify": LAST_RESULTS[base]["verify"],
                    "params": LAST_RESULTS[base]["params"]}
        STORE.save_completed(base, snap)
        STORE.delete_paused(base)
    except Paused as p:
        base = task["kind"].split("_", 1)[1]
        STORE.save_paused(base, task["kind"], task.get("params") or {},
                          {"ckpt": p.ckpt, "scan_result": p.scan_result})
        task["state"] = "paused"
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
            return self._json(200, self._state())

        if p == "/api/browse":
            return self._browse(qs.get("path", [None])[0])

        if p == "/api/export":
            if method == "GET":
                return self._export(qs.get("format", ["csv"])[0])
            return self._err(405, "метод не поддерживается")

        if p == "/api/last":
            if method == "GET":
                return self._last(qs.get("tab", [""])[0])
            return self._err(405, "метод не поддерживается")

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

        m = re.fullmatch(r"/api/task/([\w-]+)/(pause|resume)", p)
        if m and method == "POST":
            t = TASKS.get(m.group(1))
            if t is None:
                return self._err(404, "задача не найдена")
            if m.group(2) == "pause":
                if t["state"] != "running":
                    return self._err(409, "задача не выполняется")
                if t.get("phase") != "hash":
                    return self._err(409, "пауза доступна только во время хэширования")
                t["pause"].set()
                return self._json(200, {"ok": True})
            if t["state"] != "paused":
                return self._err(409, "задача не на паузе")
            base = t["kind"].split("_", 1)[1]
            rec = STORE.get_paused(base)
            if rec is None:
                return self._err(409, "черновик задачи утрачен — запустите заново")
            t["resume"] = rec["payload"].get("ckpt")
            t["params"] = rec["params"]
            t["pause"].clear()
            t["state"] = "running"
            t["finished"] = None
            start_thread(t["fn"], t)
            return self._json(200, {"ok": True})

        m = re.fullmatch(r"/api/draft/(file|dir)/(resume|delete)", p)
        if m and method == "POST":
            tab, act = m.group(1), m.group(2)
            rec = STORE.get_paused(tab)
            if rec is None:
                return self._err(404, "черновик не найден")
            if act == "delete":
                STORE.delete_paused(tab)
                return self._json(200, {"ok": True})
            kind = rec["kind"]
            params = rec["params"]
            payload = rec["payload"]
            sources = STORE.list("sources")
            if not sources:
                return self._err(400, "источники поиска пусты — удалите черновик")
            missing = [s for s in sources if not os.path.isdir(s)]
            if missing:
                return self._err(400, "источники недоступны: " + ", ".join(missing))
            excludes = STORE.list("excludes")
            try:
                min_bytes = int(float(params.get("min_size_mb", 0)) * ONE_MB)
                hash_bytes = int(params.get("hash_mb", 1)) * ONE_MB
                use_date = bool(params.get("use_date"))
            except (TypeError, ValueError):
                return self._err(400, "параметры черновика повреждены")
            ck = payload.get("ckpt")
            if kind.startswith("scan_"):
                t = create_task(kind)

                def fn(t, kind=kind, min_bytes=min_bytes, hash_bytes=hash_bytes,
                       use_date=use_date, ck=ck):
                    t["phase"] = "walk"
                    if kind == "scan_file":
                        return scan_files(sources, excludes, min_bytes, use_date,
                                          t, t["cancel"], use_hash=True,
                                          hash_mb=hash_bytes, resume=ck)
                    return scan_dirs(sources, excludes, min_bytes, use_date,
                                     t, t["cancel"], use_hash=True,
                                     hash_mb=hash_bytes, resume=ck)
            else:
                scan_result = payload.get("scan_result")
                if scan_result is None:
                    return self._err(400, "черновик проверки повреждён")
                t = create_task(kind)

                def fn(t, kind=kind, scan_result=scan_result, hash_bytes=hash_bytes, ck=ck):
                    t["phase"] = "hash"
                    if kind == "verify_file":
                        return verify_files(scan_result, t, t["cancel"], hash_bytes, resume=ck)
                    return verify_dirs(scan_result, t, t["cancel"], hash_bytes, resume=ck)
            t["params"] = params
            t["fn"] = fn
            STORE.delete_paused(tab)
            start_thread(fn, t)
            return self._json(200, {"id": t["id"]})

        return self._err(404, "не найдено")

    # ---- обработчики API ----

    def _state(self):
        tasks = {}
        with _TASKS_LOCK:
            for tid, t in TASKS.items():
                base = t["kind"].split("_", 1)[1]
                cur = tasks.get(base)
                if cur is None or t["created"] > cur["created"]:
                    tasks[base] = {"id": tid, "state": t["state"], "kind": t["kind"],
                                   "created": t["created"]}
        drafts = {}
        saved = {}
        for tab in ("file", "dir"):
            rec = STORE.get_paused(tab)
            if rec:
                done_n = sum(len(v) for v in rec["payload"].get("ckpt", {}).get("done", {}).values())
                drafts[tab] = {"kind": rec["kind"], "params": rec["params"],
                               "created": rec["created"], "done": done_n}
            cred = STORE.get_completed(tab)
            if cred:
                saved[tab] = {"params": cred["data"].get("params"), "created": cred["created"]}
        return {"sources": STORE.list("sources"),
                "excludes": STORE.list("excludes"),
                "db_persistent": STORE.persistent,
                "version": VERSION,
                "settings": {k: STORE.get_setting(k) for k in ("file", "dir")},
                "tasks": tasks, "drafts": drafts, "saved": saved}

    def _last(self, tab):
        if tab not in ("file", "dir"):
            return self._err(400, "tab должен быть file или dir")
        with _LAST_LOCK:
            slot = LAST_RESULTS[tab]
        if not slot["scan"]:
            return self._err(404, "сохранённого результата нет")
        return self._json(200, slot)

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

    # ---- экспорт результатов ----

    CSV_HEADER = ["exported_at", "kind", "group_id", "group_name", "group_size_bytes",
                  "group_date", "min_size_mb", "use_date", "use_hash", "hash_mb",
                  "verified", "member_path", "member_size_bytes", "member_files_count",
                  "member_mtime", "hash", "hash_prefix_mb", "match_count", "note"]

    def _export(self, fmt):
        if fmt not in ("csv", "json"):
            return self._err(400, "format должен быть csv или json")
        with _LAST_LOCK:
            snap = {k: {"scan": v["scan"], "verify": v["verify"], "params": v["params"]}
                    for k, v in LAST_RESULTS.items() if v["scan"]}
        if not snap:
            return self._err(400, "нет результатов для экспорта — сначала выполните поиск")
        ts = time.strftime("%Y%m%d-%H%M%S")
        exported_at = time.strftime("%Y-%m-%dT%H:%M:%S")
        if fmt == "json":
            body = json.dumps({"exported_at": exported_at, "results": snap},
                              ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
            fname = "dedup-export-%s.json" % ts
        else:
            buf = io.StringIO()
            w = csv.writer(buf)
            w.writerow(self.CSV_HEADER)
            for kind in ("file", "dir"):
                slot = snap.get(kind)
                if not slot:
                    continue
                params = slot["params"] or {}
                ver = slot["verify"]
                prefix_mb = params.get("hash_mb", "") if params.get("use_hash") else \
                    (ver or {}).get("prefix_mb", "")
                if prefix_mb == "":
                    prefix_mb = ""
                for gi, g in enumerate(slot["scan"]["groups"]):
                    vg = ver["groups"][gi] if ver and gi < len(ver["groups"]) else None
                    hmap = {}
                    if vg:
                        for h in vg["hashes"]:
                            paths = h.get("files") or h.get("dirs") or []
                            for pth in paths:
                                hmap[pth] = (h["hash"], len(paths))
                    base = [exported_at, kind, gi, g["name"], g["size"],
                            g["date"] if g["date"] is not None else "",
                            params.get("min_size_mb", ""), params.get("use_date", ""),
                            params.get("use_hash", ""), params.get("hash_mb", ""),
                            "yes" if ver else "no"]
                    if kind == "file":
                        entries = [(f["path"], f["size"], "", f["mtime"])
                                   for f in (g.get("all_files") or g["files"])]
                    else:
                        entries = [(m["path"], m["size"], m["files"], m["mtime"])
                                   for m in g["members"]]
                    for path, size, cnt, mtime in entries:
                        h, n = hmap.get(path, ("", ""))
                        w.writerow(base + [path, size, cnt, mtime, h, prefix_mb, n, ""])
                    if vg:
                        for e in vg["errors"]:
                            w.writerow(base + [e["path"], "", "", "", "", "", "", e["error"]])
            body = ("\ufeff" + buf.getvalue()).encode("utf-8")
            ctype = "text/csv; charset=utf-8"
            fname = "dedup-export-%s.csv" % ts
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Disposition", 'attachment; filename="%s"' % fname)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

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
        use_hash = bool(body.get("use_hash"))
        try:
            hash_mb = int(body.get("hash_mb", 1))
        except (TypeError, ValueError):
            return self._err(400, "размер контрольной суммы должен быть целым числом МБ")
        if hash_mb < 1:
            return self._err(400, "размер контрольной суммы должен быть ≥ 1 МБ")
        hash_bytes = hash_mb * ONE_MB
        excludes = STORE.list("excludes")
        min_bytes = int(min_mb * ONE_MB)

        params = {"min_size_mb": min_mb, "use_date": use_date,
                  "use_hash": use_hash, "hash_mb": hash_mb}
        with _LAST_LOCK:
            LAST_RESULTS[kind] = {"scan": None, "verify": None, "params": params}
        STORE.save_setting(kind, params)
        STORE.delete_paused(kind)  # новый поиск сбрасывает черновик этой вкладки

        task = create_task("scan_" + kind)
        task["params"] = params

        def fn(t):
            t["phase"] = "walk"
            ck = t.get("resume")
            if kind == "file":
                return scan_files(sources, excludes, min_bytes, use_date, t, t["cancel"],
                                  use_hash=use_hash, hash_mb=hash_bytes, resume=ck)
            return scan_dirs(sources, excludes, min_bytes, use_date, t, t["cancel"],
                             use_hash=use_hash, hash_mb=hash_bytes, resume=ck)

        task["fn"] = fn
        start_thread(fn, task)
        log("запуск %s-скана: источников=%d, порог=%.3f МБ, дата=%s, хэш=%s (%d МБ)"
            % (kind, len(sources), min_mb, use_date, use_hash, hash_mb))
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
        if t["result"].get("hash_mode"):
            return self._err(409, "поиск уже выполнялся с учётом контрольной суммы")
        try:
            hash_mb = int(body.get("hash_mb", 1))
        except (TypeError, ValueError):
            return self._err(400, "размер контрольной суммы должен быть целым числом МБ")
        if hash_mb < 1:
            return self._err(400, "размер контрольной суммы должен быть ≥ 1 МБ")
        hash_bytes = hash_mb * ONE_MB
        scan_result = t["result"]
        with _LAST_LOCK:
            LAST_RESULTS[base_kind]["verify"] = None
            LAST_RESULTS[base_kind]["params"] = dict(LAST_RESULTS[base_kind]["params"] or {},
                                                     hash_mb=hash_mb)
        params = {"hash_mb": hash_mb}
        vt = create_task("verify_" + base_kind, verify_of=scan_id)
        vt["params"] = params

        def fn(task):
            task["phase"] = "hash"
            ck = task.get("resume")
            if base_kind == "file":
                return verify_files(scan_result, task, task["cancel"], hash_bytes, resume=ck)
            return verify_dirs(scan_result, task, task["cancel"], hash_bytes, resume=ck)

        vt["fn"] = fn
        start_thread(fn, vt)
        log("запуск расширенной проверки для задачи %s (хэш %d МБ)" % (scan_id, hash_mb))
        return self._json(200, {"id": vt["id"]})


# ---------------------------------------------------------------------------
# точка входа
# ---------------------------------------------------------------------------

def main():
    global STORE
    drop_privileges()
    db_path = os.environ.get("DB_PATH") or "/config/dedup.db"
    STORE = Store(db_path)
    load_persisted()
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
