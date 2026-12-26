#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""dedup2 v4 — ядро физического индекса и активного представления.

Реализует основу этапа 1 спецификации SPEC-v4.md:
  * физическое дерево roots/dirs/files с целочисленными id и parent_id;
  * иерархические подписи raw_nsig/raw_dsig по непосредственным детям;
  * пакетную индексацию с ограниченным числом транзакций;
  * источники/исключения как активную область;
  * разреженные dir_overrides и локальный пересчёт предков без обхода NAS;
  * операции обновления поддерева/источника/всего;
  * счётчики ФС/БД для приёмочных тестов.

Модуль не импортирует server.py. С v4.4 основной поиск потоковый:
групповые ключи читаются из покрывающих индексов, участники — отдельно
и лениво; материализация search_groups/search_members осталась только
явной/служебной операцией и эталоном для сравнений.
"""

import hashlib
import json
import os
import base64
import resource
import secrets
import sqlite3
import struct
import threading
import time
from collections import defaultdict, deque

import move_engine  # служебные имена/корзина

SCHEMA_VERSION = 1
SIGNATURE_VERSION = 1
MODE_F1, MODE_F2 = 1, 2
MODE_D1, MODE_D2, MODE_D3, MODE_D4 = 11, 12, 13, 14

def _env_int(name, default):
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


# Этап 3: размеры пакетов/буферы можно настраивать на конкретном NAS без
# изменения кода; значения по умолчанию подобраны по нагрузочным тестам.
BATCH_ROWS_DEFAULT = max(1, _env_int("DEDUP_BATCH_ROWS", 5000))
BATCH_SECONDS_DEFAULT = max(0.05, float(os.environ.get(
    "DEDUP_BATCH_SECONDS", "1.5")))
WAL_SOFT_LIMIT = max(1, _env_int("DEDUP_WAL_SOFT_MB", 256)) * 1024 * 1024
WAL_HARD_LIMIT = max(1, _env_int("DEDUP_WAL_HARD_MB", 1024)) * 1024 * 1024
SQLITE_CACHE_MB = max(4, _env_int("DEDUP_SQLITE_CACHE_MB", 64))
WAL_CKPT_INTERVAL = float(os.environ.get("DEDUP_WAL_CKPT_INTERVAL", "10.0"))
METRICS_ENABLED = os.environ.get("DEDUP_METRICS", "1") != "0"

# Пробный BFS для оценки объёма нового источника: только scandir, без
# записи в БД. Ограничен временем и числом каталогов, чтобы не тормозить
# старт первичной индексации.
PROBE_MAX_SECONDS = 1.5
PROBE_MAX_DIRS = 2000
PROGRESS_EMIT_INTERVAL = 0.2  # не чаще 5 раз/с: не тормозим обход SQL-записями

MODE_LABELS = {
    MODE_F1: "файлы: имя и размер",
    MODE_F2: "файлы: имя, размер и дата",
    MODE_D1: "каталоги: имя и размер",
    MODE_D2: "каталоги: имя, размер и содержимое",
    MODE_D3: "каталоги: размер и структура",
    MODE_D4: "каталоги: размер и содержимое с датой",
}


class V4Error(Exception):
    pass


class IndexCancelled(Exception):
    pass


def _rss_mb():
    """Текущий RSS процесса в МБ (для счётчика peak_rss_mb)."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    try:
        v = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return v / (1024.0 * 1024.0) if os.uname().sysname == "Darwin" else v / 1024.0
    except Exception:
        return 0.0


def normalize_path(path):
    if not isinstance(path, str) or not path or "\x00" in path:
        raise V4Error("некорректный путь")
    if not os.path.isabs(path):
        raise V4Error("путь должен быть абсолютным")
    return os.path.normpath(path).rstrip("/") or "/"


def make_excluder(paths):
    """Предикат исключения за O(глубину пути), а не O(число правил).

    Большое число исключений (десятки тысяч) не должно линейно замедлять
    проверку каждого участника/ребёнка широкого каталога.
    """
    rules = {normalize_path(p) for p in (paths or [])}
    if not rules:
        return lambda _path: False
    if "/" in rules:
        return lambda _path: True

    def excluded(path):
        p = path.rstrip("/") or "/"
        while True:
            if p in rules:
                return True
            if p == "/":
                return False
            idx = p.rfind("/")
            p = p[:idx] if idx > 0 else "/"

    return excluded


def _path_scope_sql(column, roots):
    """SQL-предикат «путь входит в один из корней» через BINARY-диапазоны."""
    parts = []
    args = []
    for raw in roots:
        root = normalize_path(raw)
        if root == "/":
            parts.append("(%s >= '/' AND %s < '0')" % (column, column))
        else:
            parts.append("(%s = ? OR (%s >= ? AND %s < ?))"
                         % (column, column, column))
            args.extend([root, root + "/", root + "0"])
    if not parts:
        return "1=0", []
    return "(" + " OR ".join(parts) + ")", args


def _path_range_sql(column, root):
    root = normalize_path(root)
    if root == "/":
        return "(%s >= '/' AND %s < '0')" % (column, column), []
    return ("(%s = ? OR (%s >= ? AND %s < ?))"
            % (column, column, column),
            [root, root + "/", root + "0"])


def _sig(entries, dated):
    """Иерархическая подпись каталога по непосредственным детям.

    entries: отсортированный список (name, kind, payload):
      kind == 'f': payload = (size, mtime_sec)
      kind == 'd': payload = (nsig_bytes, dsig_bytes)
    Кодирование однозначное: префикс длины для имени, фиксированные теги.
    """
    h = hashlib.sha256()
    for name, kind, payload in entries:
        nb = name.encode("utf-8")
        if kind == "f":
            h.update(b"F")
            h.update(struct.pack(">I", len(nb)))
            h.update(nb)
            size, mtime_sec = payload
            h.update(struct.pack(">q", int(size)))
            if dated:
                h.update(struct.pack(">q", int(mtime_sec)))
        else:
            nsig, dsig = payload
            h.update(b"D")
            h.update(struct.pack(">I", len(nb)))
            h.update(nb)
            h.update(nsig if not dated else dsig)
    return h.digest()


def _sort_entries(entries):
    entries.sort(key=lambda e: (e[0].encode("utf-8"), e[1]))


class V4Store:
    """Хранилище v4. Один писатель; методы сериализуются RLock."""

    def __init__(self, path=":memory:", batch_rows=BATCH_ROWS_DEFAULT,
                 batch_seconds=BATCH_SECONDS_DEFAULT, log_fn=None):
        self.path = path
        self._path = None if path == ":memory:" else path
        self.is_v4 = True
        self.persistent = self._path is not None
        self.db_check = None
        self._lock = threading.RLock()
        self._ro_lock = threading.Lock()
        self._ro_conn = None
        self.batch_rows = max(1, int(batch_rows))
        self.batch_seconds = float(batch_seconds)
        self._log = log_fn or (lambda _m: None)
        self.counters = defaultdict(int)
        self._init_metric_counters()
        self.conn = sqlite3.connect(path, check_same_thread=False,
                                    timeout=30.0)
        self.conn.execute("PRAGMA busy_timeout=30000")
        try:
            if path != ":memory:":
                self.conn.execute("PRAGMA journal_mode=WAL")
                self.conn.execute("PRAGMA synchronous=NORMAL")
                # checkpoint'ы делает только писатель по расписанию/порогам
                # (_maybe_checkpoint), чтобы не ловить внезапные паузы
                self.conn.execute("PRAGMA wal_autocheckpoint=0")
            self.conn.execute("PRAGMA cache_size=-%d" % (SQLITE_CACHE_MB * 1024))
            self.conn.execute("PRAGMA foreign_keys=ON")
        except sqlite3.Error:
            pass
        self._pending_writes = 0
        self._batch_started = time.monotonic()
        self._last_checkpoint = time.monotonic()
        self._metrics_enabled = METRICS_ENABLED
        self._dir_hashes_exist = False
        self._init_schema()
        try:
            self.cleanup_finished_move_plans()
        except sqlite3.Error as e:
            self._log("ВНИМАНИЕ: очистка завершённых планов move_runs: %s" % e)
        if self.persistent:
            try:
                self._dir_hashes_exist = bool(self.conn.execute(
                    "SELECT 1 FROM dir_hashes LIMIT 1").fetchone())
            except sqlite3.Error:
                self._dir_hashes_exist = False
            # Короткое read-only соединение для /api/state: чтение состояния
            # не должно ждать долгий SQL писателя (WAL).
            try:
                ro = sqlite3.connect(self._path, check_same_thread=False,
                                     timeout=2.0)
                ro.execute("PRAGMA busy_timeout=2000")
                ro.execute("PRAGMA query_only=ON")
                ro.execute("PRAGMA cache_size=-16384")
                self._ro_conn = ro
            except sqlite3.Error as e:
                self._log("ВНИМАНИЕ: read-only соединение v4 недоступно: %s" % e)
                self._ro_conn = None

    # ------------------------------------------------------------------
    # схема и служебные операции
    # ------------------------------------------------------------------

    def _init_schema(self):
        with self._lock:
            self.conn.executescript(_SCHEMA_SQL)
            self.conn.commit()
            self.conn.execute("PRAGMA user_version = %d" % SCHEMA_VERSION)
            self.conn.execute(
                "INSERT OR IGNORE INTO schema_meta(key, value) VALUES "
                "('schema_version', ?), ('signature_version', ?), "
                "('hash_scheme_version', 'sample3-v1'), "
                "('data_generation', '0'), ('scope_generation', '0'), "
                "('scan_gen', '0')",
                (str(SCHEMA_VERSION), str(SIGNATURE_VERSION)))
            self.conn.commit()

    def close(self):
        try:
            if self._ro_conn is not None:
                with self._ro_lock:
                    self._ro_conn.close()
                self._ro_conn = None
        except sqlite3.Error:
            pass
        with self._lock:
            try:
                self.conn.commit()
            except sqlite3.Error:
                pass
            self.conn.close()

    def _exec_count(self, sql, args=()):
        before = self.conn.total_changes
        t0 = time.perf_counter() if self._metrics_enabled else 0.0
        cur = self.conn.execute(sql, args)
        if self._metrics_enabled:
            self.counters["time_sql_write"] += time.perf_counter() - t0
        delta = self.conn.total_changes - before
        if delta > 0:
            self.counters["rows_affected"] += delta
            u = sql.lstrip().upper()
            if u.startswith("INSERT"):
                self.counters["rows_inserted"] += delta
            elif u.startswith("DELETE"):
                self.counters["rows_deleted"] += delta
            else:
                self.counters["rows_updated"] += delta
            self._pending_writes += delta
        return cur

    def _exec_many_count(self, sql, rows):
        """Пакетная запись с теми же счётчиками, что у _exec_count."""
        rows = list(rows)
        if not rows:
            return 0
        before = self.conn.total_changes
        t0 = time.perf_counter() if self._metrics_enabled else 0.0
        self.conn.executemany(sql, rows)
        if self._metrics_enabled:
            self.counters["time_sql_write"] += time.perf_counter() - t0
        delta = self.conn.total_changes - before
        if delta > 0:
            self.counters["rows_affected"] += delta
            u = sql.lstrip().upper()
            if u.startswith("INSERT"):
                self.counters["rows_inserted"] += delta
            elif u.startswith("DELETE"):
                self.counters["rows_deleted"] += delta
            else:
                self.counters["rows_updated"] += delta
            self._pending_writes += delta
        return delta

    def _commit(self):
        t0 = time.perf_counter() if self._metrics_enabled else 0.0
        self.conn.commit()
        if self._metrics_enabled:
            self.counters["time_sql_commit"] += time.perf_counter() - t0
        self.counters["sql_commits"] += 1
        rss = _rss_mb()
        if rss > self.counters.get("peak_rss_mb", 0.0):
            self.counters["peak_rss_mb"] = round(rss, 1)
        self._pending_writes = 0
        self._batch_started = time.monotonic()

    def _rollback(self):
        try:
            self.conn.rollback()
        except sqlite3.Error:
            pass

    def _maybe_commit(self, cancel=None):
        now = time.monotonic()
        if (self._pending_writes >= self.batch_rows or
                (self._pending_writes > 0 and
                 now - self._batch_started >= self.batch_seconds)):
            self._commit()
            self._maybe_checkpoint(now)
        if cancel is not None and cancel():
            self._commit()
            raise IndexCancelled()

    def _maybe_checkpoint(self, now=None, force=False):
        if self.path == ":memory:":
            return
        if now is None:
            now = time.monotonic()
        if not force and now - self._last_checkpoint < WAL_CKPT_INTERVAL:
            return
        self._last_checkpoint = now
        try:
            wal = 0
            try:
                wal = os.path.getsize(self.path + "-wal")
            except OSError:
                pass
            if force and wal <= 0:
                return
            t0 = time.perf_counter() if self._metrics_enabled else 0.0
            if wal > WAL_SOFT_LIMIT:
                row = self.conn.execute(
                    "PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            else:
                row = self.conn.execute(
                    "PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            if self._metrics_enabled:
                self.counters["time_wal_checkpoint"] += \
                    time.perf_counter() - t0
            self.counters["wal_checkpoints"] += 1
            if wal > WAL_HARD_LIMIT and row and int(row[0]) != 0:
                raise V4Error("WAL не сбрасывается (busy=%s)" % row[0])
            t1 = time.perf_counter() if self._metrics_enabled else 0.0
            self.conn.commit()
            if self._metrics_enabled:
                self.counters["time_sql_commit"] += time.perf_counter() - t1
        except sqlite3.Error as e:
            self._log("ВНИМАНИЕ: checkpoint WAL: %s" % e)

    def get_meta(self, key, default=None):
        with self._lock:
            r = self.conn.execute(
                "SELECT value FROM schema_meta WHERE key = ?", (key,)).fetchone()
        return r[0] if r else default

    def _meta_int(self, key, default=0):
        try:
            return int(self.get_meta(key, default) or 0)
        except (TypeError, ValueError):
            return default

    def _set_meta(self, key, value):
        self._exec_count(
            "INSERT INTO schema_meta(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)))

    def data_generation(self):
        return self._meta_int("data_generation", 0)

    def scope_generation(self):
        return self._meta_int("scope_generation", 0)

    def _bump_data_generation(self):
        val = self._meta_int("data_generation", 0) + 1
        self._set_meta("data_generation", val)
        return val

    def _bump_scope_generation(self):
        val = self._meta_int("scope_generation", 0) + 1
        self._set_meta("scope_generation", val)
        return val

    # ------------------------------------------------------------------
    # корни, источники, исключения
    # ------------------------------------------------------------------

    def list_roots(self):
        with self._lock:
            cols = ("id", "path", "dev", "ino", "state", "generation",
                    "last_scan_at", "files_count", "dirs_count")
            rows = self.conn.execute(
                "SELECT %s FROM roots ORDER BY id" % ",".join(cols)).fetchall()
        return [dict(zip(cols, r)) for r in rows]

    def list_sources(self, active_only=True):
        with self._lock:
            q = ("SELECT id, path, root_id, active FROM sources "
                 + ("WHERE active = 1 " if active_only else "")
                 + "ORDER BY id")
            rows = self.conn.execute(q).fetchall()
        return [{"id": r[0], "path": r[1], "root_id": r[2],
                 "active": bool(r[3])} for r in rows]

    def list_exclusions(self):
        with self._lock:
            return [r[0] for r in self.conn.execute(
                "SELECT path FROM exclusions ORDER BY path")]

    def _root_by_id(self, root_id):
        with self._lock:
            r = self.conn.execute(
                "SELECT id, path, dev, ino, state, generation FROM roots "
                "WHERE id = ?", (root_id,)).fetchone()
        if not r:
            return None
        return {"id": r[0], "path": r[1], "dev": r[2], "ino": r[3],
                "state": r[4], "generation": r[5]}

    def _find_root_for_path(self, path):
        path = normalize_path(path)
        best = None
        with self._lock:
            for r in self.conn.execute(
                    "SELECT id, path FROM roots").fetchall():
                rp = r[1]
                if (rp == "/" or path == rp or path.startswith(rp + "/")):
                    if best is None or len(rp) > len(best[1]):
                        best = (r[0], rp)
        return best[0] if best else None

    def add_source(self, path):
        """Добавить пользовательский источник.

        Возвращает dict источника и флаг need_index (новая физическая
        область требует явной/первичной индексации). Операция не выполняет
        обход; для нового корня создаётся state=NEW.
        """
        norm = normalize_path(path)
        if not os.path.isdir(norm):
            raise V4Error("папка не существует: %s" % norm)
        if move_engine.is_service_path(norm):
            raise V4Error("служебный каталог не может быть источником")
        self.counters["fs_stat"] += 1
        st = os.stat(norm)
        now = time.time()
        with self._lock:
            try:
                r = self.conn.execute(
                    "SELECT id FROM sources WHERE path = ?", (norm,)).fetchone()
                if r:
                    raise V4Error("источник уже добавлен: %s" % norm)
                # физическая идентичность: тот же корень через другое
                # монтирование/ссылку не создаёт второй индекс
                for root in self.conn.execute(
                        "SELECT id, path, dev, ino FROM roots").fetchall():
                    if root[2] == st.st_dev and root[3] == st.st_ino:
                        raise V4Error(
                            "тот же физический каталог уже проиндексирован "
                            "как корень: %s" % root[1])
                root_id = self._find_root_for_path(norm)
                need_index = False
                if root_id is None:
                    cur = self._exec_count(
                        "INSERT INTO roots(path, dev, ino, state, generation, "
                        "created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                        (norm, st.st_dev, st.st_ino, "NEW", 0, now, now))
                    root_id = cur.lastrowid
                    need_index = True
                else:
                    state = self.conn.execute(
                        "SELECT state FROM roots WHERE id = ?",
                        (root_id,)).fetchone()[0]
                    need_index = state != "READY"
                cur = self._exec_count(
                    "INSERT INTO sources(path, root_id, active, created_at, "
                    "updated_at) VALUES (?,?,1,?,?)",
                    (norm, root_id, now, now))
                sid = cur.lastrowid
                self._bump_scope_generation()
                self._commit()
            except sqlite3.Error as e:
                self._rollback()
                raise V4Error("не удалось добавить источник: %s" % e)
        return {"id": sid, "path": norm, "root_id": root_id,
                "active": True, "need_index": need_index}

    def deactivate_source(self, path_or_id):
        """Отключить источник: меняется только активная область."""
        now = time.time()
        with self._lock:
            if isinstance(path_or_id, int) or (
                    isinstance(path_or_id, str) and path_or_id.isdigit()
                    and not path_or_id.startswith("/")):
                row = self.conn.execute(
                    "SELECT id, path FROM sources WHERE id = ?",
                    (int(path_or_id),)).fetchone()
            else:
                normal = normalize_path(path_or_id)
                row = self.conn.execute(
                    "SELECT id, path FROM sources WHERE path = ?",
                    (normal,)).fetchone()
            if not row:
                raise V4Error("источник не найден")
            self._exec_count(
                "UPDATE sources SET active = 0, updated_at = ? WHERE id = ?",
                (now, row[0]))
            self._bump_scope_generation()
            self._commit()
            return {"id": row[0], "path": row[1], "active": False}

    def cleanup_disabled_sources(self):
        """Явно удалить физические данные корней без активных источников."""
        with self._lock:
            rows = self.conn.execute(
                "SELECT r.id, r.path FROM roots r WHERE NOT EXISTS "
                "(SELECT 1 FROM sources s WHERE s.root_id = r.id AND s.active=1)"
            ).fetchall()
            removed = []
            for root_id, root_path in rows:
                root_dir = self.conn.execute(
                    "SELECT id FROM dirs WHERE root_id = ? AND parent_id IS NULL "
                    "LIMIT 1", (root_id,)).fetchone()
                if root_dir:
                    did = root_dir[0]
                    self._exec_count(
                        "DELETE FROM file_hashes WHERE file_id IN "
                        "(SELECT id FROM files WHERE root_id = ?)", (root_id,))
                    self._exec_count(
                        "DELETE FROM dir_hashes WHERE dir_id IN "
                        "(SELECT id FROM dirs WHERE root_id = ?)", (root_id,))
                    self._exec_count(
                        "DELETE FROM search_members WHERE root_id = ?",
                        (root_id,))
                    self._exec_count(
                        "DELETE FROM files WHERE root_id = ?", (root_id,))
                    self._exec_count(
                        "DELETE FROM dirs WHERE root_id = ?", (root_id,))
                    self._exec_count(
                        "DELETE FROM dir_overrides WHERE dir_id NOT IN "
                        "(SELECT id FROM dirs)")
                self._exec_count("DELETE FROM sources WHERE root_id = ?",
                                 (root_id,))
                self._exec_count("DELETE FROM roots WHERE id = ?", (root_id,))
                removed.append({"root_id": root_id, "path": root_path})
            if removed:
                self._bump_data_generation()
                self._bump_scope_generation()
                self._commit()
            return {"removed_roots": removed}

    # ---- исключения и активное представление ----

    def add_exclusion(self, path):
        """Добавить правило исключения. Ноль обходов NAS, локальный пересчёт."""
        norm = normalize_path(path)
        with self._lock:
            cur = self._exec_count(
                "INSERT OR IGNORE INTO exclusions(path, created_at) "
                "VALUES (?, ?)", (norm, time.time()))
            if cur.rowcount:
                rules = [r[0] for r in self.conn.execute(
                    "SELECT path FROM exclusions ORDER BY path")]
                if not self._path_has_indexed_rows(norm):
                    # правило не затрагивает ни одну проиндексированную
                    # запись — активное представление/override не меняются
                    self._bump_scope_generation()
                else:
                    self._recompute_overrides_for_path(norm, rules)
                self._commit()
        return {"ok": True, "path": norm}

    def remove_exclusion(self, path):
        norm = normalize_path(path)
        with self._lock:
            cur = self._exec_count(
                "DELETE FROM exclusions WHERE path = ?", (norm,))
            if cur.rowcount:
                rules = [r[0] for r in self.conn.execute(
                    "SELECT path FROM exclusions ORDER BY path")]
                if not rules:
                    self._recompute_overrides_locked()
                elif not self._path_has_indexed_rows(norm):
                    self._bump_scope_generation()
                else:
                    self._recompute_overrides_for_path(norm, rules)
                self._commit()
        return {"ok": True, "path": norm}

    def _path_has_indexed_rows(self, norm):
        clause, args = _path_range_sql("path", norm)
        if self.conn.execute(
                "SELECT 1 FROM dirs WHERE " + clause + " LIMIT 1",
                tuple(args)).fetchone():
            return True
        return bool(self.conn.execute(
            "SELECT 1 FROM files WHERE " + clause + " LIMIT 1",
            tuple(args)).fetchone())

    def _recompute_overrides_for_path(self, norm, rules):
        """Инкрементальный пересчёт override только для затронутых предков.

        Полный `_recompute_overrides_locked` нужен при обходе (могли
        появиться новые файлы под старыми правилами); при одиночном
        добавлении/снятии правила достаточно цепочки предков этого пути и
        уже существующих override-каталогов под ним.
        """
        old_gen = self.scope_generation()
        new_gen = old_gen + 1
        candidates = set()

        def add_dir_and_ancestors(did):
            cur = did
            while cur and cur not in candidates:
                candidates.add(cur)
                pr = self.conn.execute(
                    "SELECT parent_id FROM dirs WHERE id = ?",
                    (cur,)).fetchone()
                cur = pr[0] if pr else None

        p = norm
        while True:
            row = self.conn.execute(
                "SELECT id FROM dirs WHERE path = ?", (p,)).fetchone()
            if row:
                add_dir_and_ancestors(row[0])
                break
            if p == "/":
                break
            parent = os.path.dirname(p.rstrip("/")) or "/"
            if parent == p:
                break
            p = parent
        clause, args = _path_range_sql("d.path", norm)
        for (did,) in self.conn.execute(
                "SELECT d.id FROM dirs d JOIN dir_overrides o "
                "ON o.dir_id = d.id WHERE " + clause, tuple(args)).fetchall():
            add_dir_and_ancestors(did)
        if not candidates:
            self._bump_scope_generation()
            return
        path_by_id = {}
        cand_list = sorted(candidates)
        for start in range(0, len(cand_list), 400):
            chunk = cand_list[start:start + 400]
            q = ",".join("?" * len(chunk))
            for did, dpath in self.conn.execute(
                    "SELECT id, path FROM dirs WHERE id IN (" + q + ")",
                    tuple(chunk)).fetchall():
                path_by_id[did] = dpath
        excluded_fn = make_excluder(rules)
        for did in sorted(path_by_id, reverse=True,
                          key=lambda x: path_by_id[x].count("/")):
            self._recompute_effective_dir(did, rules, new_gen,
                                          excluded=excluded_fn)
        self._set_meta("scope_generation", new_gen)

    def _recompute_overrides_locked(self):
        rules = [r[0] for r in self.conn.execute(
            "SELECT path FROM exclusions ORDER BY path")]
        old_gen = self.scope_generation()
        new_gen = old_gen + 1
        if not rules:
            # все override-записи больше не нужны
            self._exec_count("DELETE FROM dir_overrides")
            self._set_meta("scope_generation", new_gen)
            return
        # Кандидаты — только предки исключённых путей (включая сам путь,
        # если это каталог). Никакого перебора всех каталогов.
        candidates = set()
        id_cache = {}
        path_by_id = {}

        def dir_id_for(path):
            if path in id_cache:
                return id_cache[path]
            row = self.conn.execute(
                "SELECT id FROM dirs WHERE path = ?", (path,)).fetchone()
            did = row[0] if row else None
            id_cache[path] = did
            if did is not None:
                path_by_id[did] = path
            return did

        for rule in rules:
            did0 = dir_id_for(rule)
            if did0 is not None:
                candidates.add(did0)
            cur_path = rule
            while True:
                parent = os.path.dirname(cur_path.rstrip("/")) or "/"
                if parent == cur_path:
                    break
                did = dir_id_for(parent)
                if did is not None:
                    candidates.add(did)
                if parent == "/":
                    break
                cur_path = parent
        # глубина: сначала более глубокие предки
        ordered = sorted(candidates, reverse=True,
                         key=lambda did: path_by_id.get(did, "").count("/"))
        keep = set()
        excluded_fn = make_excluder(rules)
        for did in ordered:
            if self._recompute_effective_dir(did, rules, new_gen,
                                             excluded=excluded_fn):
                keep.add(did)
        # удалить устаревшие override-записи, которых больше нет
        if keep:
            q = ",".join("?" * len(keep))
            self._exec_count(
                "DELETE FROM dir_overrides WHERE dir_id NOT IN (%s)" % q,
                tuple(keep))
        else:
            self._exec_count("DELETE FROM dir_overrides")
        self._set_meta("scope_generation", new_gen)

    def _dir_effective_locked(self, dir_id, rules, new_gen, excluded=None):
        """Пересчитать активные значения каталога; вернуть (row, differs)."""
        if excluded is None:
            excluded = make_excluder(rules)
        r = self.conn.execute(
            "SELECT id, root_id, path, raw_size, raw_files, raw_dirs, "
            "raw_nsig, raw_dsig, read_ok, incomplete_count "
            "FROM dirs WHERE id = ?", (dir_id,)).fetchone()
        if not r:
            return None, False
        raw_size, raw_files, raw_dirs = r[3], r[4], r[5]
        raw_nsig, raw_dsig = r[6], r[7]
        # непосредственные файлы
        frows = self.conn.execute(
            "SELECT name, path, size, mtime_sec FROM files "
            "WHERE parent_id = ? ORDER BY name", (dir_id,)).fetchall()
        # непосредственные каталоги
        drows = self.conn.execute(
            "SELECT d.id, d.name, d.path, d.raw_size, d.raw_files, d.raw_dirs, "
            "d.raw_nsig, d.raw_dsig, d.incomplete_count, "
            "o.effective_size, o.effective_files, o.effective_dirs, "
            "o.effective_nsig, o.effective_dsig, o.effective_incomplete "
            "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id = d.id "
            "WHERE d.parent_id = ? ORDER BY d.name", (dir_id,)).fetchall()
        entries = []
        eff_size = 0
        eff_files = 0
        eff_dirs = 1
        incomplete = 0
        for name, path, size, mtime_sec in frows:
            if excluded(path):
                continue
            entries.append((name, "f", (size, mtime_sec)))
            eff_size += int(size or 0)
            eff_files += 1
        for drow in drows:
            cid, cname, cpath = drow[0], drow[1], drow[2]
            if excluded(cpath):
                continue
            if drow[9] is not None:  # есть override
                c_size, c_files, c_dirs = drow[9], drow[10], drow[11]
                c_nsig, c_dsig = drow[12], drow[13]
                c_inc = drow[14] or 0
            else:
                c_size, c_files, c_dirs = drow[3], drow[4], drow[5]
                c_nsig, c_dsig = drow[6], drow[7]
                c_inc = drow[8] or 0
            entries.append((cname, "d", (c_nsig, c_dsig)))
            eff_size += int(c_size or 0)
            eff_files += int(c_files or 0)
            eff_dirs += int(c_dirs or 0)
            incomplete += int(c_inc or 0)
        _sort_entries(entries)
        nsig = _sig(entries, False)
        dsig = _sig(entries, True)
        differs = (eff_size != raw_size or eff_files != raw_files or
                   eff_dirs != raw_dirs or nsig != raw_nsig or
                   dsig != raw_dsig or incomplete != (r[9] or 0))
        row = {
            "dir_id": dir_id, "effective_size": eff_size,
            "effective_files": eff_files, "effective_dirs": eff_dirs,
            "effective_nsig": nsig, "effective_dsig": dsig,
            "effective_incomplete": incomplete,
        }
        return row, differs

    def _recompute_effective_dir(self, dir_id, rules, new_gen, excluded=None):
        row, differs = self._dir_effective_locked(
            dir_id, rules, new_gen, excluded=excluded)
        if row is None:
            return False
        if differs:
            self._exec_count(
                "INSERT INTO dir_overrides(dir_id, effective_size, "
                "effective_files, effective_dirs, effective_nsig, "
                "effective_dsig, effective_incomplete, scope_generation, "
                "updated_at) VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(dir_id) DO UPDATE SET "
                "effective_size=excluded.effective_size, "
                "effective_files=excluded.effective_files, "
                "effective_dirs=excluded.effective_dirs, "
                "effective_nsig=excluded.effective_nsig, "
                "effective_dsig=excluded.effective_dsig, "
                "effective_incomplete=excluded.effective_incomplete, "
                "scope_generation=excluded.scope_generation, "
                "updated_at=excluded.updated_at",
                (dir_id, row["effective_size"], row["effective_files"],
                 row["effective_dirs"], row["effective_nsig"],
                 row["effective_dsig"], row["effective_incomplete"],
                 new_gen, time.time()))
            return True
        self._exec_count("DELETE FROM dir_overrides WHERE dir_id = ?",
                         (dir_id,))
        return False

    # ------------------------------------------------------------------
    # индексация
    # ------------------------------------------------------------------

    def _next_scan_gen(self):
        gen = self._meta_int("scan_gen", 0) + 1
        self._set_meta("scan_gen", gen)
        return gen

    def _upsert_dir_row(self, root_id, parent_id, name, path, st, gen,
                        now, read_ok=1):
        row = self.conn.execute(
            "SELECT id FROM dirs WHERE path = ?", (path,)).fetchone()
        if row:
            did = row[0]
            self._exec_count(
                "UPDATE dirs SET root_id=?, parent_id=?, name=?, mtime_ns=?, "
                "mtime_sec=?, dev=?, ino=?, scan_generation=?, updated_at=? "
                "WHERE id=?",
                (root_id, parent_id, name, getattr(st, "st_mtime_ns", None),
                 int(getattr(st, "st_mtime", 0) or 0),
                 getattr(st, "st_dev", None), getattr(st, "st_ino", None),
                 gen, now, did))
            return did
        cur = self._exec_count(
            "INSERT INTO dirs(root_id, parent_id, name, path, mtime_ns, "
            "mtime_sec, dev, ino, raw_size, raw_files, raw_dirs, raw_nsig, "
            "raw_dsig, sig_version, read_ok, incomplete_count, "
            "scan_generation, updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,0,0,0,NULL,NULL,?,?,0,?,?)",
            (root_id, parent_id, name, path,
             getattr(st, "st_mtime_ns", None),
             int(getattr(st, "st_mtime", 0) or 0),
             getattr(st, "st_dev", None), getattr(st, "st_ino", None),
             SIGNATURE_VERSION, read_ok, gen, now))
        return cur.lastrowid

    def _upsert_file_row(self, root_id, parent_id, name, path, info, gen,
                         now):
        if self._groups_ready():
            old = self.conn.execute(
                "SELECT id, size, name, mtime_sec FROM files WHERE path = ?",
                (path,)).fetchone()
            if old:
                self._groups_remove_object("f", old[0], old[1], old[2], old[3])
        self._exec_count(
            "INSERT INTO files(root_id, parent_id, name, path, size, "
            "mtime_ns, mtime_sec, ctime_ns, dev, ino, scan_generation, "
            "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(path) DO UPDATE SET root_id=excluded.root_id, "
            "parent_id=excluded.parent_id, name=excluded.name, "
            "size=excluded.size, mtime_ns=excluded.mtime_ns, "
            "mtime_sec=excluded.mtime_sec, ctime_ns=excluded.ctime_ns, "
            "dev=excluded.dev, ino=excluded.ino, "
            "scan_generation=excluded.scan_generation, "
            "updated_at=excluded.updated_at",
            (root_id, parent_id, name, path, int(info.st_size),
             getattr(info, "st_mtime_ns", None), int(info.st_mtime),
             getattr(info, "st_ctime_ns", None), getattr(info, "st_dev", None),
             getattr(info, "st_ino", None), gen, now))
        if self._groups_ready():
            r = self.conn.execute(
                "SELECT id, root_id, size, name, mtime_sec FROM files "
                "WHERE path = ?", (path,)).fetchone()
            if r:
                self._groups_add_object("f", r[0], r[1], r[2], r[3], r[4])

    def _recompute_raw_dir(self, dir_id, gen=None, now=None):
        """Пересчитать сырые агрегаты/подписи по непосредственным детям.

        Потоковое слияние двух упорядоченных выборок (файлы/каталоги) по
        индексам (parent_id, name): память O(1) на каталог независимо от
        его ширины (важно для каталогов с сотнями тысяч файлов).
        gen=None — учитывать всех текущих детей (для предков после cleanup);
        gen=N — только детей, посещённых текущим обходом (на выходе из dir).
        """
        if now is None:
            now = time.time()
        if self._groups_ready():
            self._groups_remove_by_id("d", dir_id)
        if gen is None:
            fq = ("SELECT name, size, mtime_sec FROM files "
                  "WHERE parent_id = ? ORDER BY name")
            dq = ("SELECT name, raw_size, raw_files, raw_dirs, raw_nsig, "
                  "raw_dsig, incomplete_count FROM dirs "
                  "WHERE parent_id = ? ORDER BY name")
            fargs = (dir_id,)
        else:
            fq = ("SELECT name, size, mtime_sec FROM files "
                  "WHERE parent_id = ? AND scan_generation = ? ORDER BY name")
            dq = ("SELECT name, raw_size, raw_files, raw_dirs, raw_nsig, "
                  "raw_dsig, incomplete_count FROM dirs "
                  "WHERE parent_id = ? AND scan_generation = ? ORDER BY name")
            fargs = (dir_id, gen)
        met = self._metrics_enabled
        t_query = time.perf_counter() if met else 0.0
        fcur = self.conn.execute(fq, fargs)
        dcur = self.conn.execute(dq, fargs)
        t_fetch = time.perf_counter() if met else 0.0
        frow = fcur.fetchone()
        drow = dcur.fetchone()
        fetch_time = (time.perf_counter() - t_fetch) if met else 0.0
        query_time = (time.perf_counter() - t_query) if met else 0.0
        hn = hashlib.sha256()
        hd = hashlib.sha256()
        size = 0
        files = 0
        dirs = 1
        incomplete = 0
        rows_local = 0
        t_loop = time.perf_counter() if met else 0.0
        while frow is not None or drow is not None:
            # каталог ("d") идёт раньше файла ("f") с тем же именем —
            # как в _sort_entries: (name.encode, kind)
            take_dir = (drow is not None and
                        (frow is None or (drow[0], "d") < (frow[0], "f")))
            if take_dir:
                name, csz, cfiles, cdirs, cns, cds, cinc = drow
                nb = name.encode("utf-8")
                head = b"D" + struct.pack(">I", len(nb)) + nb
                hn.update(head)
                hn.update(cns or b"")
                hd.update(head)
                hd.update(cds or b"")
                size += int(csz or 0)
                files += int(cfiles or 0)
                dirs += int(cdirs or 0)
                incomplete += int(cinc or 0)
                if met:
                    tf = time.perf_counter()
                drow = dcur.fetchone()
                if met:
                    fetch_time += time.perf_counter() - tf
            else:
                name, sz, mtime_sec = frow
                nb = name.encode("utf-8")
                head = (b"F" + struct.pack(">I", len(nb)) + nb +
                        struct.pack(">q", int(sz or 0)))
                hn.update(head)
                hd.update(head)
                hd.update(struct.pack(">q", int(mtime_sec or 0)))
                size += int(sz or 0)
                files += 1
                if met:
                    tf = time.perf_counter()
                frow = fcur.fetchone()
                if met:
                    fetch_time += time.perf_counter() - tf
            rows_local += 1
        loop_time = (time.perf_counter() - t_loop) if met else 0.0
        if met:
            self.counters["time_sql_read"] += query_time + fetch_time
            self.counters["time_signatures"] += max(0.0, loop_time - fetch_time)
            self.counters["rows_read"] += rows_local
        nsig = hn.digest()
        dsig = hd.digest()
        self._exec_count(
            "UPDATE dirs SET raw_size=?, raw_files=?, raw_dirs=?, "
            "raw_nsig=?, raw_dsig=?, sig_version=?, read_ok=1, "
            "incomplete_count=?, scan_generation=COALESCE(?, "
            "scan_generation), updated_at=? WHERE id=?",
            (size, files, dirs, nsig, dsig, SIGNATURE_VERSION,
             incomplete, gen, now, dir_id))
        if self._dir_hashes_exist:
            # содержимое/подпись каталога изменились — кэш dir_hashes
            # больше не соответствует актуальному дереву
            self._exec_count("DELETE FROM dir_hashes WHERE dir_id = ?",
                             (dir_id,))
        if self._groups_ready():
            self._groups_update_directory(dir_id)

    def _walk_scope(self, root_id, start_path, start_parent_id, gen,
                    progress=None, cancel=None):
        now = time.time()
        stack = [(start_path, start_parent_id, os.path.basename(start_path.rstrip("/")) or "/",
                  "enter", None)]
        files_seen = 0
        dirs_seen = 0
        last_emit = 0.0
        met = self._metrics_enabled
        t_fs_stat = 0.0
        t_fs_scandir = 0.0
        t_index_sql = 0.0

        def emit_progress(path, force=False):
            nonlocal last_emit
            if not progress:
                return
            now_m = time.monotonic()
            if not force and (now_m - last_emit) < PROGRESS_EMIT_INTERVAL:
                return
            last_emit = now_m
            progress({"phase": "walk", "unit": "objects",
                      "done": dirs_seen + files_seen,
                      "files_seen": files_seen, "dirs_seen": dirs_seen,
                      "message": path})

        def flush_metrics():
            if not met:
                return
            self.counters["time_fs_stat"] += t_fs_stat
            self.counters["time_fs_scandir"] += t_fs_scandir
            self.counters["time_index_sql"] += t_index_sql
            self.counters["time_walk_total"] += (
                time.perf_counter() - walk_started)

        walk_started = time.perf_counter() if met else 0.0
        try:
            while stack:
                if cancel is not None and cancel():
                    self._commit()
                    raise IndexCancelled()
                path, parent_id, name, phase, did = stack.pop()
                if phase == "enter":
                    self.counters["fs_stat"] += 1
                    ts = time.perf_counter() if met else 0.0
                    try:
                        st = os.stat(path)
                    except OSError:
                        # каталог исчез/недоступен
                        if met:
                            t_fs_stat += time.perf_counter() - ts
                        if parent_id is not None:
                            self._upsert_dir_row(root_id, parent_id, name,
                                                 path, None, gen, now,
                                                 read_ok=0)
                        continue
                    if met:
                        t_fs_stat += time.perf_counter() - ts
                    read_ok = 1
                    child_dirs = []
                    try:
                        self.counters["fs_scandir"] += 1
                        it = os.scandir(path)
                    except OSError:
                        read_ok = 0
                        it = None
                    t3 = time.perf_counter() if met else 0.0
                    did = self._upsert_dir_row(root_id, parent_id, name, path,
                                               st, gen, now, read_ok=read_ok)
                    if met:
                        t_index_sql += time.perf_counter() - t3
                    dirs_seen += 1
                    if read_ok:
                        t_scan0 = time.perf_counter() if met else 0.0
                        scan_stat = 0.0
                        scan_sql = 0.0
                        try:
                            with it:
                                entries_seen = 0
                                for ent in it:
                                    entries_seen += 1
                                    if (entries_seen & 127) == 0:
                                        emit_progress(path)
                                    if move_engine.is_service_name(ent.name):
                                        continue
                                    try:
                                        if ent.is_symlink():
                                            continue
                                        if ent.is_dir(follow_symlinks=False):
                                            child_dirs.append(
                                                (ent.path, did, ent.name))
                                        elif ent.is_file(follow_symlinks=False):
                                            self.counters["fs_stat"] += 1
                                            t1 = (time.perf_counter()
                                                  if met else 0.0)
                                            info = ent.stat(follow_symlinks=False)
                                            if met:
                                                scan_stat += \
                                                    time.perf_counter() - t1
                                            t2 = (time.perf_counter()
                                                  if met else 0.0)
                                            self._upsert_file_row(
                                                root_id, did, ent.name, ent.path,
                                                info, gen, now)
                                            if met:
                                                scan_sql += \
                                                    time.perf_counter() - t2
                                            files_seen += 1
                                    except OSError:
                                        continue
                        except OSError:
                            read_ok = 0
                            self._exec_count(
                                "UPDATE dirs SET read_ok=0 WHERE id=?", (did,))
                        if met:
                            scan_total = time.perf_counter() - t_scan0
                            t_fs_stat += scan_stat
                            t_fs_scandir += max(
                                0.0, scan_total - scan_stat - scan_sql)
                            t_index_sql += scan_sql
                    if not read_ok:
                        self._exec_count(
                            "UPDATE dirs SET raw_size=0, raw_files=0, raw_dirs=1, "
                            "raw_nsig=?, raw_dsig=?, sig_version=?, read_ok=0, "
                            "incomplete_count=1, updated_at=? WHERE id=?",
                            (_sig([], False), _sig([], True), SIGNATURE_VERSION,
                             time.time(), did))
                        self._maybe_commit(cancel)
                        emit_progress(path)
                        continue
                    stack.append((path, parent_id, name, "exit", did))
                    for cpath, cparent, cname in reversed(child_dirs):
                        stack.append((cpath, cparent, cname, "enter", None))
                    self._maybe_commit(cancel)
                    emit_progress(path)
                else:
                    self._recompute_raw_dir(did, gen=gen, now=time.time())
                    self._maybe_commit(cancel)
                    emit_progress(path)
            self._commit()
            emit_progress(start_path, force=True)
            return files_seen, dirs_seen
        finally:
            flush_metrics()

    def _probe_volume(self, start_path, progress=None, cancel=None):
        """Короткий BFS-пробник для грубой оценки объёма нового источника.

        Не пишет в БД и не считает подписи. Если успевает обойти дерево
        целиком — оценка точная (complete=True). Иначе возвращает грубую
        оценку числа объектов; во время основного обхода она уточняется.
        """
        t0 = time.monotonic()
        q = deque([(start_path, 0)])
        scanned = 0
        files = 0
        edges = 0
        last_emit = 0.0
        while q and scanned < PROBE_MAX_DIRS \
                and (time.monotonic() - t0) < PROBE_MAX_SECONDS:
            if cancel is not None and cancel():
                raise IndexCancelled()
            path, _depth = q.popleft()
            try:
                self.counters["fs_scandir"] += 1
                ts = time.perf_counter() if self._metrics_enabled else 0.0
                with os.scandir(path) as it:
                    for ent in it:
                        if move_engine.is_service_name(ent.name):
                            continue
                        try:
                            if ent.is_symlink():
                                continue
                            if ent.is_dir(follow_symlinks=False):
                                q.append((ent.path, _depth + 1))
                                edges += 1
                            elif ent.is_file(follow_symlinks=False):
                                files += 1
                        except OSError:
                            continue
                if self._metrics_enabled:
                    self.counters["time_fs_scandir"] += \
                        time.perf_counter() - ts
            except OSError:
                scanned += 1
                continue
            scanned += 1
            if progress:
                now_m = time.monotonic()
                if now_m - last_emit >= PROGRESS_EMIT_INTERVAL:
                    last_emit = now_m
                    progress({"phase": "probe", "unit": "dirs",
                              "done": scanned, "files_seen": files,
                              "dirs_seen": scanned, "message": path})
        complete = not q
        if complete:
            total = scanned + files
        else:
            frontier = len(q)
            observed = scanned + files
            r = (edges / scanned) if scanned else 0.0
            # грубая экстраполяция по ветвлению BFS-выборки; лучше
            # переоценить, чем остановить полосу на 99% в самом начале
            if r <= 0.75:
                est_dirs = scanned / max(0.25, 1.0 - r)
            else:
                est_dirs = scanned + frontier * 4.0
            est_dirs = max(est_dirs, float(scanned + frontier), 1.0)
            avg_obj = observed / max(1, scanned)
            total = int(round(est_dirs * avg_obj * 1.25))
            total = max(total, observed, scanned + frontier)
        return {"total": total, "complete": complete,
                "scanned_dirs": scanned, "files": files,
                "frontier": len(q)}

    def _scope_prev_total(self, root_id, start_path, full_root):
        if full_root:
            r = self.conn.execute(
                "SELECT raw_dirs, raw_files FROM dirs "
                "WHERE root_id = ? AND parent_id IS NULL LIMIT 1",
                (root_id,)).fetchone()
        else:
            r = self.conn.execute(
                "SELECT raw_dirs, raw_files FROM dirs WHERE path = ?",
                (normalize_path(start_path),)).fetchone()
        if r:
            total = int(r[0] or 0) + int(r[1] or 0)
            if total > 0:
                return total
        return None

    def _cleanup_scope(self, root_id, start_path, gen):
        clause, args = _path_range_sql("path", start_path)
        if self._groups_ready():
            for (fid_,) in self.conn.execute(
                    "SELECT id FROM files WHERE path IS NOT NULL AND " + clause +
                    " AND scan_generation != ?", tuple(args) + (gen,)).fetchall():
                self._groups_remove_by_id("f", fid_)
            for (did_,) in self.conn.execute(
                    "SELECT id FROM dirs WHERE " + clause +
                    " AND scan_generation != ?", tuple(args) + (gen,)).fetchall():
                self._groups_remove_by_id("d", did_)
        self._exec_count(
            "DELETE FROM files WHERE path IS NOT NULL AND " + clause +
            " AND scan_generation != ?", tuple(args) + (gen,))
        # дочерние override-записи удалятся при пересчёте/каскадно
        self._exec_count(
            "DELETE FROM dirs WHERE " + clause +
            " AND scan_generation != ?", tuple(args) + (gen,))
        self._exec_count(
            "DELETE FROM dir_overrides WHERE dir_id NOT IN "
            "(SELECT id FROM dirs)")
        self._commit()

    def _ancestors_of_dir(self, dir_id):
        out = []
        cur = dir_id
        seen = set()
        while cur and cur not in seen:
            seen.add(cur)
            r = self.conn.execute(
                "SELECT parent_id FROM dirs WHERE id = ?", (cur,)).fetchone()
            if not r:
                break
            cur = r[0]
            if cur:
                out.append(cur)
        return out

    def _update_root_counts(self, root_id, now=None):
        now = now or time.time()
        r = self.conn.execute(
            "SELECT id, raw_files, raw_dirs FROM dirs "
            "WHERE root_id = ? AND parent_id IS NULL LIMIT 1",
            (root_id,)).fetchone()
        if r:
            self._exec_count(
                "UPDATE roots SET files_count=?, dirs_count=?, "
                "last_scan_at=?, updated_at=? WHERE id=?",
                (r[1] or 0, r[2] or 0, now, now, root_id))
            return r[0]

    def _run_scope(self, root_id, start_path, parent_id, progress=None,
                   cancel=None, full_root=False):
        roots = self._root_by_id(root_id)
        if not roots:
            raise V4Error("корень не найден")
        now = time.time()
        gen = self._next_scan_gen()
        scope_started = time.perf_counter() if self._metrics_enabled else 0.0
        self._exec_count(
            "UPDATE roots SET state='BUILDING', updated_at=? WHERE id=?",
            (now, root_id))
        self._commit()
        try:
            total = self._scope_prev_total(root_id, start_path, full_root)
            if total is not None:
                source = "prev_index"
                estimated = True
            else:
                if progress:
                    progress({"phase": "probe", "unit": "dirs", "done": 0,
                              "files_seen": 0, "dirs_seen": 0,
                              "message": start_path})
                pr = self._probe_volume(start_path, progress=progress,
                                        cancel=cancel)
                total = pr["total"]
                if pr["complete"]:
                    source = "exact"
                    estimated = False
                else:
                    source = "sample"
                    estimated = True
                if progress:
                    progress({"phase": "probe", "unit": "objects",
                              "done": pr["scanned_dirs"] + pr["files"],
                              "files_seen": pr["files"],
                              "dirs_seen": pr["scanned_dirs"],
                              "total": total, "estimated": estimated,
                              "estimate_source": source,
                              "message": "оценка объёма: %d объектов%s"
                                         % (total, "" if pr["complete"]
                                            else " (грубо)")})
            state = {"total": total, "source": source,
                     "estimated": estimated}

            def emit(info):
                if not progress:
                    return
                info = dict(info)
                if info.get("phase") == "walk":
                    done = info.get("done", 0)
                    cur = state["total"]
                    if cur is not None:
                        if state["source"] == "sample":
                            if done >= cur * 0.9 and done > 0:
                                state["total"] = int(max(cur * 2, done * 2))
                                info["estimate_revised"] = True
                        elif state["source"] == "prev_index":
                            if done > cur:
                                state["total"] = int(max(
                                    cur * 1.5, done + max(cur // 2, 1024)))
                                info["estimate_revised"] = True
                        elif state["source"] == "exact" and done > cur:
                            state["source"] = "sample"
                            state["estimated"] = True
                            state["total"] = int(max(cur * 2, done * 2))
                            info["estimate_revised"] = True
                    info["total"] = state["total"]
                    info["estimated"] = state["source"] != "exact"
                    info["estimate_source"] = state["source"]
                progress(info)

            fseen, dseen = self._walk_scope(root_id, start_path, parent_id,
                                            gen, progress=emit,
                                            cancel=cancel)
            total_seen = fseen + dseen

            def final_step(msg):
                if progress:
                    progress({"phase": "finalize", "unit": "objects",
                              "done": total_seen, "files_seen": fseen,
                              "dirs_seen": dseen, "message": msg})

            final_step("очистка устаревших записей…")
            self._cleanup_scope(root_id, start_path, gen)
            final_step("пересчёт подписей предков…")
            # локальный пересчёт предков выбранного поддерева
            start_row = self.conn.execute(
                "SELECT id, parent_id FROM dirs WHERE path = ?",
                (start_path,)).fetchone()
            if start_row and not full_root:
                for anc in self._ancestors_of_dir(start_row[0]):
                    if anc:
                        self._recompute_raw_dir(anc, gen=None, now=time.time())
                        self._maybe_commit(cancel)
            # активное представление зависит от исключений; пересчитываем
            # только предков исключений (без обхода ФС)
            final_step("применение исключений…")
            self._recompute_overrides_locked()
            final_step("обновление счётчиков…")
            self._update_root_counts(root_id, time.time())
            self._bump_data_generation()
            self._exec_count(
                "UPDATE roots SET state='READY', updated_at=? WHERE id=?",
                (time.time(), root_id))
            self._commit()
            final_step("обновление индекса завершено")
            return {"files_seen": fseen, "dirs_seen": dseen,
                    "root_id": root_id, "scope": start_path,
                    "data_generation": self.data_generation(),
                    "scope_generation": self.scope_generation()}
        except IndexCancelled:
            self._exec_count(
                "UPDATE roots SET state='PARTIAL', updated_at=? WHERE id=?",
                (time.time(), root_id))
            self._commit()
            raise
        except Exception:
            self._rollback()
            try:
                self._exec_count(
                    "UPDATE roots SET state='PARTIAL', updated_at=? WHERE id=?",
                    (time.time(), root_id))
                self._commit()
            except sqlite3.Error:
                pass
            raise
        finally:
            if self._metrics_enabled:
                self.counters["time_index_total"] += (
                    time.perf_counter() - scope_started)

    def index_root(self, root_id, progress=None, cancel=None):
        root = self._root_by_id(root_id)
        if not root:
            raise V4Error("корень не найден")
        norm = normalize_path(root["path"])
        if not os.path.isdir(norm):
            raise V4Error("путь корня недоступен: %s" % norm)
        # корневая строка dir создаётся в _walk_scope; для нового корня
        # parent_id=None; для старого обновляем.
        return self._run_scope(root_id, norm, None, progress=progress,
                               cancel=cancel, full_root=True)

    def _find_dir_row(self, path):
        r = self.conn.execute(
            "SELECT id, root_id, parent_id, path FROM dirs WHERE path = ?",
            (normalize_path(path),)).fetchone()
        return r

    def update_subtree(self, path, progress=None, cancel=None):
        norm = normalize_path(path)
        row = self._find_dir_row(norm)
        if row:
            did, root_id, parent_id, _ = row
        else:
            # возможно, папка новая под существующим корнем: ищем родителя
            parent_path = os.path.dirname(norm.rstrip("/")) or "/"
            prow = self._find_dir_row(parent_path)
            root_id = None
            if prow:
                root_id = prow[1]
                parent_id = prow[0]
            else:
                root_id = self._find_root_for_path(norm)
                parent_id = None
            if root_id is None:
                raise V4Error("папка вне проиндексированных корней: %s" % norm)
        if not os.path.isdir(norm):
            # удалённое поддерево: удалить строки и обновить предков
            if not row:
                return {"files_seen": 0, "dirs_seen": 0, "removed": True}
            root_id = row[1]
            parent_id = row[2]
            # цепочка предков нужна ДО удаления строки поддерева
            ancs = []
            cur = parent_id
            while cur:
                ancs.append(cur)
                pr = self.conn.execute(
                    "SELECT parent_id FROM dirs WHERE id = ?",
                    (cur,)).fetchone()
                cur = pr[0] if pr else None
            gen = self._next_scan_gen()
            self._cleanup_removed_subtree(norm, gen)
            for anc in ancs:
                self._recompute_raw_dir(anc, gen=None, now=time.time())
            self._recompute_overrides_locked()
            self._update_root_counts(root_id, time.time())
            self._bump_data_generation()
            self._commit()
            return {"files_seen": 0, "dirs_seen": 0, "removed": True,
                    "root_id": root_id, "scope": norm}
        return self._run_scope(root_id, norm, parent_id, progress=progress,
                               cancel=cancel, full_root=False)

    def _cleanup_removed_subtree(self, path, gen):
        clause, args = _path_range_sql("path", path)
        if self._groups_ready():
            for (fid_,) in self.conn.execute(
                    "SELECT id FROM files WHERE " + clause,
                    tuple(args)).fetchall():
                self._groups_remove_by_id("f", fid_)
            for (did_,) in self.conn.execute(
                    "SELECT id FROM dirs WHERE " + clause,
                    tuple(args)).fetchall():
                self._groups_remove_by_id("d", did_)
        self._exec_count(
            "DELETE FROM files WHERE " + clause, tuple(args))
        self._exec_count(
            "DELETE FROM dirs WHERE " + clause, tuple(args))
        self._exec_count(
            "DELETE FROM dir_overrides WHERE dir_id NOT IN "
            "(SELECT id FROM dirs)")
        self._commit()

    def update_source(self, source_id, progress=None, cancel=None):
        with self._lock:
            row = self.conn.execute(
                "SELECT id, path, root_id FROM sources WHERE id = ?",
                (int(source_id),)).fetchone()
        if not row:
            raise V4Error("источник не найден")
        sid, spath, root_id = row
        root = self._root_by_id(root_id)
        if root and normalize_path(root["path"]) == normalize_path(spath):
            return self.index_root(root_id, progress=progress, cancel=cancel)
        # источник внутри существующего корня: обновляем его поддерево
        if self._find_dir_row(spath):
            return self.update_subtree(spath, progress=progress,
                                       cancel=cancel)
        return self.index_root(root_id, progress=progress, cancel=cancel)

    def update_all(self, progress=None, cancel=None):
        """Обновить все активные источники; повторяющиеся корни — один раз."""
        seen = set()
        results = []
        with self._lock:
            rows = self.conn.execute(
                "SELECT s.id, s.path, s.root_id, r.path FROM sources s "
                "JOIN roots r ON r.id = s.root_id WHERE s.active = 1 "
                "ORDER BY s.id").fetchall()
        # обновляем самые верхние/корневые пути; вложенные источники
        # покрываются обновлением родителя
        paths = sorted({normalize_path(r[1]) for r in rows},
                       key=lambda p: (p.count("/"), len(p)))
        chosen = []
        for p in paths:
            if any(p == q or p.startswith(q.rstrip("/") + "/")
                   for q in chosen):
                continue
            chosen.append(p)
        total_roots = len(chosen)
        for ri, p in enumerate(chosen):
            if cancel is not None and cancel():
                raise IndexCancelled()
            root_id = self._find_root_for_path(p)
            if root_id is None:
                continue

            def root_progress(info, _i=ri + 1, _n=total_roots, _p=p):
                if progress:
                    info = dict(info)
                    info["root_index"] = _i
                    info["root_count"] = _n
                    info["root_path"] = _p
                    info["phase_index"] = _i
                    info["phase_count"] = _n
                    progress(info)

            root = self._root_by_id(root_id)
            if root and normalize_path(root["path"]) == p:
                res = self.index_root(root_id, progress=root_progress,
                                      cancel=cancel)
            else:
                res = self.update_subtree(p, progress=root_progress,
                                          cancel=cancel)
            results.append(res)
        return {"results": results, "data_generation": self.data_generation()}

    def run_index_job(self, kind, source_id=None, path=None, progress=None,
                      cancel=None):
        """Обёртка с записью index_jobs (прогресс/отмена/статус)."""
        now = time.time()
        job_started = time.perf_counter()
        counters_before = dict(self.counters)
        with self._lock:
            cur = self._exec_count(
                "INSERT INTO index_jobs(kind, state, phase, created_at, "
                "updated_at) VALUES (?,?,?,?,?)",
                (kind, "running", "init", now, now))
            jid = cur.lastrowid
            self._commit()

        def cb(info):
            if progress:
                progress(info)
            with self._lock:
                self._exec_count(
                    "UPDATE index_jobs SET phase=?, done=?, message=?, "
                    "updated_at=? WHERE id=?",
                    (info.get("phase"), info.get("dirs_seen", 0),
                     info.get("message", ""), time.time(), jid))

        def wrapped_cancel():
            if cancel is not None and cancel():
                return True
            with self._lock:
                r = self.conn.execute(
                    "SELECT state FROM index_jobs WHERE id = ?",
                    (jid,)).fetchone()
            return bool(r and r[0] == "cancelling")

        try:
            if kind == "UPDATE_SUBTREE":
                res = self.update_subtree(path, progress=cb,
                                          cancel=wrapped_cancel)
            elif kind == "UPDATE_SOURCE":
                res = self.update_source(source_id, progress=cb,
                                         cancel=wrapped_cancel)
            elif kind == "UPDATE_ALL":
                res = self.update_all(progress=cb, cancel=wrapped_cancel)
            elif kind == "INIT":
                res = self.index_root(source_id, progress=cb,
                                      cancel=wrapped_cancel)
            else:
                raise V4Error("неизвестный вид задания: %s" % kind)
            with self._lock:
                self._exec_count(
                    "UPDATE index_jobs SET state='done', finished_at=?, "
                    "updated_at=? WHERE id=?", (time.time(), time.time(), jid))
                self._commit()
                try:
                    self._maybe_checkpoint(force=True)
                except Exception as _ce:
                    self._log("ВНИМАНИЕ: checkpoint после задания: %s" % _ce)
            self._log_index_job_summary(kind, jid, job_started,
                                        counters_before, res)
            return {"job_id": jid, "state": "done", "result": res}
        except IndexCancelled:
            with self._lock:
                self._exec_count(
                    "UPDATE index_jobs SET state='cancelled', finished_at=?, "
                    "updated_at=? WHERE id=?", (time.time(), time.time(), jid))
                self._commit()
            elapsed = time.perf_counter() - job_started
            self._log("v4 job %s #%s отменено через %.1f с"
                      % (kind, jid, elapsed))
            return {"job_id": jid, "state": "cancelled"}
        except Exception as e:
            with self._lock:
                self._exec_count(
                    "UPDATE index_jobs SET state='error', error=?, "
                    "finished_at=?, updated_at=? WHERE id=?",
                    (str(e), time.time(), time.time(), jid))
                self._commit()
            raise

    def _log_index_job_summary(self, kind, jid, started, before, res):
        elapsed = time.perf_counter() - started

        def delta(key):
            return self.counters.get(key, 0) - before.get(key, 0)

        files = dirs = 0
        if isinstance(res, dict):
            if "files_seen" in res:
                files = int(res.get("files_seen") or 0)
                dirs = int(res.get("dirs_seen") or 0)
            for part in (res.get("results") or []):
                if isinstance(part, dict):
                    files += int(part.get("files_seen") or 0)
                    dirs += int(part.get("dirs_seen") or 0)
        self._log(
            "v4 job %s #%s: %.1f с, файлов=%d, каталогов=%d, "
            "SQL записи=%.2f с / чтение=%.2f с / commit=%.2f с, "
            "подписи=%.2f с, fs stat=%.2f с / scandir=%.2f с, "
            "commits=%d, RSS=%s МБ, WAL=%.1f МБ"
            % (kind, jid, elapsed, files, dirs,
               delta("time_sql_write"), delta("time_sql_read"),
               delta("time_sql_commit"), delta("time_signatures"),
               delta("time_fs_stat"), delta("time_fs_scandir"),
               int(delta("sql_commits")), _rss_mb(),
               self.wal_size() / (1024.0 * 1024.0)))

    # ------------------------------------------------------------------
    # поиск этапа 1 (базовая SQL-группировка по v4-индексу)
    # ------------------------------------------------------------------

    def _active_sources(self):
        return [s["path"] for s in self.list_sources(active_only=True)]

    def search_file_groups(self, min_bytes=0, use_date=False, cancel=None):
        sources = self._active_sources()
        if not sources:
            return []
        excludes = self.list_exclusions()
        excluded = make_excluder(excludes)
        scope, sargs = _path_scope_sql("path", sources)
        scope_f, sargs_f = _path_scope_sql("f.path", sources)
        if use_date:
            inner = ("SELECT size, name, mtime_sec FROM files "
                     "WHERE size > ? AND " + scope +
                     " GROUP BY size, name, mtime_sec HAVING COUNT(*) >= 2")
            cond = ("f.size=g.size AND f.name=g.name "
                    "AND f.mtime_sec=g.mtime_sec")
            order = "f.size, f.name, f.mtime_sec, f.path"
        else:
            inner = ("SELECT size, name FROM files WHERE size > ? AND " +
                     scope + " GROUP BY size, name HAVING COUNT(*) >= 2")
            cond = "f.size=g.size AND f.name=g.name"
            order = "f.size, f.name, f.path"
        sql = ("SELECT f.id, f.name, f.size, f.mtime_sec, f.path, "
               "f.ino, f.dev FROM (" + inner + ") g CROSS JOIN files f ON " +
               cond + " WHERE " + scope_f + " ORDER BY " + order)
        args = (int(min_bytes),) + tuple(sargs) + tuple(sargs_f)
        with self._lock:
            if cancel is not None:
                self.conn.set_progress_handler(
                    lambda: 1 if cancel.is_set() else 0, 10000)
            try:
                rows = self.conn.execute(sql, args).fetchall()
            finally:
                if cancel is not None:
                    self.conn.set_progress_handler(None, 0)
        groups = {}
        for i, (fid, name, size, mtime_sec, path, ino, dev) in enumerate(rows):
            if cancel is not None and (i & 1023) == 0 and cancel.is_set():
                raise IndexCancelled()
            if excluded(path):
                continue
            key = (name, int(size), int(mtime_sec) if use_date else None)
            groups.setdefault(key, []).append(
                (path, int(size), int(mtime_sec or 0), None, None, ino, dev))
        return [(k, v) for k, v in groups.items() if len(v) >= 2]

    def search_dir_groups(self, min_bytes=0, use_date=False, ignore_names=False,
                          cancel=None):
        sources = self._active_sources()
        if not sources:
            return []
        excludes = self.list_exclusions()
        excluded = make_excluder(excludes)
        scope, sargs = _path_scope_sql("d.path", sources)
        base = ("SELECT d.id, d.name, d.path, d.mtime_sec, "
                "COALESCE(o.effective_size, d.raw_size) AS eff_size, "
                "COALESCE(o.effective_files, d.raw_files) AS eff_files, "
                "COALESCE(o.effective_nsig, d.raw_nsig) AS eff_nsig, "
                "COALESCE(o.effective_dsig, d.raw_dsig) AS eff_dsig "
                "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id = d.id "
                "WHERE " + scope)
        if ignore_names:
            sig = "eff_dsig" if use_date else "eff_nsig"
            inner = ("SELECT y.eff_size, y.%s FROM (" % sig + base +
                     ") y WHERE y.eff_size > ? AND y.%s IS NOT NULL "
                     "GROUP BY y.eff_size, y.%s HAVING COUNT(*) >= 2" % (sig, sig))
            sql = ("SELECT x.id, x.name, x.path, x.eff_size, x.eff_files, "
                   "x.mtime_sec, g.%s FROM (" % sig + base +
                   ") x CROSS JOIN (" + inner + ") g ON "
                   "x.eff_size = g.eff_size AND x.%s = g.%s "
                   "ORDER BY x.eff_size, g.%s, x.path" % (sig, sig, sig))
            args = tuple(sargs) + tuple(sargs) + (int(min_bytes),)
            group_sig = sig
        elif use_date:
            inner = ("SELECT y.name, y.eff_size, y.eff_dsig FROM (" + base +
                     ") y WHERE y.eff_size > ? AND y.eff_dsig IS NOT NULL "
                     "GROUP BY y.name, y.eff_size, y.eff_dsig "
                     "HAVING COUNT(*) >= 2")
            sql = ("SELECT x.id, x.name, x.path, x.eff_size, x.eff_files, "
                   "x.mtime_sec, g.eff_dsig FROM (" + base +
                   ") x CROSS JOIN (" + inner + ") g ON x.name=g.name "
                   "AND x.eff_size=g.eff_size AND x.eff_dsig=g.eff_dsig "
                   "ORDER BY x.name, x.eff_size, g.eff_dsig, x.path")
            args = tuple(sargs) + tuple(sargs) + (int(min_bytes),)
            group_sig = "eff_dsig"
        else:
            inner = ("SELECT y.name, y.eff_size FROM (" + base +
                     ") y WHERE y.eff_size > ? GROUP BY y.name, y.eff_size "
                     "HAVING COUNT(*) >= 2")
            sql = ("SELECT x.id, x.name, x.path, x.eff_size, x.eff_files, "
                   "x.mtime_sec, NULL FROM (" + base +
                   ") x CROSS JOIN (" + inner + ") g ON x.name=g.name "
                   "AND x.eff_size=g.eff_size ORDER BY x.name, x.eff_size, "
                   "x.path")
            args = tuple(sargs) + tuple(sargs) + (int(min_bytes),)
            group_sig = None
        with self._lock:
            if cancel is not None:
                self.conn.set_progress_handler(
                    lambda: 1 if cancel.is_set() else 0, 10000)
            try:
                rows = self.conn.execute(sql, args).fetchall()
            finally:
                if cancel is not None:
                    self.conn.set_progress_handler(None, 0)
        groups = {}
        for i, (did, name, path, size, files, mtime_sec, sigv) in enumerate(rows):
            if cancel is not None and (i & 1023) == 0 and cancel.is_set():
                raise IndexCancelled()
            if excluded(path):
                continue
            if ignore_names:
                key = (size, sigv)
            elif use_date:
                key = (name, size, sigv)
            else:
                key = (name, size, None)
            groups.setdefault(key, []).append(
                (path, int(size), int(files or 0), int(mtime_sec or 0)))
        result = []
        for key, members in groups.items():
            if len(members) < 2:
                continue
            if ignore_names:
                gkey = (os.path.basename(members[0][0]), key[0], None)
            elif use_date:
                gkey = (key[0], key[1], None)
            else:
                gkey = (key[0], key[1], None)
            result.append((gkey, members))
        return result

    # ------------------------------------------------------------------
    # подготовленные группы дубликатов (этап 2)
    # ------------------------------------------------------------------

    def _groups_ready(self):
        return str(self.get_meta("groups_ready", "0")) == "1"

    @staticmethod
    def _file_key(mode, size, name, mtime_sec):
        nb = (name or "").encode("utf-8")
        if mode == 1:  # F1
            return struct.pack(">I", len(nb)) + nb + struct.pack(">q", int(size))
        return (struct.pack(">I", len(nb)) + nb + struct.pack(">q", int(size)) +
                struct.pack(">q", int(mtime_sec or 0)))

    @staticmethod
    def _dir_key(mode, name, size, nsig, dsig):
        nb = (name or "").encode("utf-8")
        if mode == 11:  # D1
            return struct.pack(">I", len(nb)) + nb + struct.pack(">q", int(size))
        if mode == 12:  # D2
            return (struct.pack(">I", len(nb)) + nb + struct.pack(">q", int(size)) +
                    (dsig or b""))
        if mode == 13:  # D3
            return struct.pack(">q", int(size)) + (nsig or b"")
        return struct.pack(">q", int(size)) + (dsig or b"")  # D4

    def _groups_memberships(self, obj_type):
        return self.conn.execute(
            "SELECT sm.group_id, g.mode, g.size FROM search_members sm "
            "JOIN search_groups g ON g.id = sm.group_id "
            "WHERE sm.object_type = ?", (obj_type,)).fetchall()

    def _groups_remove_by_id(self, obj_type, obj_id):
        rows = self.conn.execute(
            "SELECT sm.group_id FROM search_members sm WHERE sm.object_type=? "
            "AND sm.object_id=?", (obj_type, obj_id)).fetchall()
        for (gid,) in rows:
            self._exec_count(
                "DELETE FROM search_members WHERE group_id=? AND "
                "object_type=? AND object_id=?", (gid, obj_type, obj_id))
            r = self.conn.execute(
                "SELECT member_count FROM search_groups WHERE id=?",
                (gid,)).fetchone()
            if not r:
                continue
            n = int(r[0]) - 1
            if n < 2:
                self._exec_count(
                    "DELETE FROM search_members WHERE group_id=?", (gid,))
                self._exec_count("DELETE FROM search_groups WHERE id=?", (gid,))
            else:
                self._exec_count(
                    "UPDATE search_groups SET member_count=?, updated_at=? "
                    "WHERE id=?", (n, time.time(), gid))

    def _groups_remove_many(self, obj_type, ids):
        """Пакетное удаление объектов из групп (для move/удаления поддерева).

        Вместо SELECT/UPDATE на каждый объект — выборка участий и удаление
        пачками с агрегированным пересчётом member_count групп.
        """
        if not self._groups_ready():
            return
        ids = sorted({int(x) for x in ids})
        if not ids:
            return
        counts = defaultdict(int)
        for start in range(0, len(ids), 400):
            chunk = ids[start:start + 400]
            q = ",".join("?" * len(chunk))
            rows = self.conn.execute(
                "SELECT group_id, object_id FROM search_members "
                "WHERE object_type=? AND object_id IN (" + q + ")",
                (obj_type,) + tuple(chunk)).fetchall()
            self.counters["rows_read"] += len(rows)
            for gid, _oid in rows:
                counts[gid] += 1
            self._exec_count(
                "DELETE FROM search_members WHERE object_type=? AND "
                "object_id IN (" + q + ")", (obj_type,) + tuple(chunk))
        for gid, dec in counts.items():
            r = self.conn.execute(
                "SELECT member_count FROM search_groups WHERE id=?",
                (gid,)).fetchone()
            if not r:
                continue
            n = int(r[0]) - int(dec)
            if n < 2:
                self._exec_count(
                    "DELETE FROM search_members WHERE group_id=?", (gid,))
                self._exec_count(
                    "DELETE FROM search_groups WHERE id=?", (gid,))
            else:
                self._exec_count(
                    "UPDATE search_groups SET member_count=?, updated_at=? "
                    "WHERE id=?", (n, time.time(), gid))

    def _groups_remove_object(self, obj_type, obj_id, size=None, name=None,
                              mtime_sec=None):
        self._groups_remove_by_id(obj_type, obj_id)

    def _groups_add_to_existing(self, gid, obj_type, obj_id, root_id, key,
                                mode, size):
        cur = self._exec_count(
            "INSERT OR IGNORE INTO search_members(group_id, object_type, "
            "object_id, root_id) VALUES (?,?,?,?)",
            (gid, obj_type, obj_id, root_id))
        if cur.rowcount:
            self._exec_count(
                "UPDATE search_groups SET member_count=member_count+1, "
                "updated_at=? WHERE id=?", (time.time(), gid))

    def _groups_add_object(self, obj_type, obj_id, root_id, size, name,
                           mtime_sec=0, nsig=None, dsig=None):
        if not self._groups_ready():
            return
        if obj_type == "f":
            keys = [(MODE_F1, size, self._file_key(MODE_F1, size, name, mtime_sec)),
                    (MODE_F2, size, self._file_key(MODE_F2, size, name, mtime_sec))]
        else:
            keys = [(MODE_D1, size, self._dir_key(MODE_D1, name, size, nsig, dsig)),
                    (MODE_D2, size, self._dir_key(MODE_D2, name, size, nsig, dsig)),
                    (MODE_D3, size, self._dir_key(MODE_D3, name, size, nsig, dsig)),
                    (MODE_D4, size, self._dir_key(MODE_D4, name, size, nsig, dsig))]
        for mode, sz, key in keys:
            # если объект уже в группе этого режима — не дублировать
            if self.conn.execute(
                    "SELECT 1 FROM search_members sm JOIN search_groups g "
                    "ON g.id=sm.group_id WHERE sm.object_type=? AND "
                    "sm.object_id=? AND g.mode=?",
                    (obj_type, obj_id, mode)).fetchone():
                continue
            r = self.conn.execute(
                "SELECT id FROM search_groups WHERE mode=? AND comparison_key=?",
                (mode, sqlite3.Binary(key))).fetchone()
            if r:
                self._groups_add_to_existing(r[0], obj_type, obj_id, root_id,
                                             key, mode, sz)
                continue
            # ищем других участников с тем же ключом
            others = self._find_objects_by_key(mode, obj_type, size, name,
                                               mtime_sec, nsig, dsig, exclude_id=obj_id)
            if not others:
                continue
            cur = self._exec_count(
                "INSERT INTO search_groups(mode, size, comparison_key, "
                "member_count, updated_at) VALUES (?,?,?,?,?)",
                (mode, int(sz), sqlite3.Binary(key), len(others) + 1,
                 time.time()))
            gid = cur.lastrowid
            self._exec_count(
                "INSERT OR IGNORE INTO search_members(group_id, object_type, "
                "object_id, root_id) VALUES (?,?,?,?)",
                (gid, obj_type, obj_id, root_id))
            for oid, oroot in others:
                self._exec_count(
                    "INSERT OR IGNORE INTO search_members(group_id, "
                    "object_type, object_id, root_id) VALUES (?,?,?,?)",
                    (gid, obj_type, oid, oroot))

    def _find_objects_by_key(self, mode, obj_type, size, name, mtime_sec=0,
                             nsig=None, dsig=None, exclude_id=None):
        if obj_type == "f":
            if mode == MODE_F1:
                q = "SELECT id, root_id FROM files WHERE size=? AND name=?"
                args = (int(size), name)
            else:
                q = ("SELECT id, root_id FROM files WHERE size=? AND name=? "
                     "AND mtime_sec=?")
                args = (int(size), name, int(mtime_sec or 0))
        else:
            if mode == MODE_D1:
                q = "SELECT id, root_id FROM dirs WHERE raw_size=? AND name=?"
                args = (int(size), name)
            elif mode == MODE_D2:
                q = ("SELECT id, root_id FROM dirs WHERE raw_size=? AND name=? "
                     "AND raw_dsig=?")
                args = (int(size), name, sqlite3.Binary(dsig or b""))
            elif mode == MODE_D3:
                q = "SELECT id, root_id FROM dirs WHERE raw_size=? AND raw_nsig=?"
                args = (int(size), sqlite3.Binary(nsig or b""))
            else:
                q = "SELECT id, root_id FROM dirs WHERE raw_size=? AND raw_dsig=?"
                args = (int(size), sqlite3.Binary(dsig or b""))
        rows = self.conn.execute(q, args).fetchall()
        return [(r[0], r[1]) for r in rows if r[0] != exclude_id]

    def _groups_remove_directory(self, dir_id):
        if not self._groups_ready():
            return
        self._groups_remove_by_id("d", dir_id)

    def _groups_update_directory(self, dir_id):
        if not self._groups_ready():
            return
        r = self.conn.execute(
            "SELECT root_id, raw_size, name, raw_nsig, raw_dsig FROM dirs "
            "WHERE id = ?", (dir_id,)).fetchone()
        if r:
            self._groups_add_object("d", dir_id, r[0], r[1], r[2],
                                    nsig=r[3], dsig=r[4])

    def build_search_groups(self, mode=None, progress=None, cancel=None):
        """Построить подготовленные группы по готовому индексу БЕЗ обхода
        NAS. Потоковое чтение/пакетная запись: не держит в памяти список
        всех групп и участников (важно на масштабе миллионов файлов)."""
        with self._lock:
            modes = [MODE_F1, MODE_F2, MODE_D1, MODE_D2, MODE_D3, MODE_D4]
            if mode is not None:
                modes = [int(mode)]
            self._set_meta("groups_ready", "0")
            self._commit()
            t_groups = time.perf_counter() if self._metrics_enabled else 0.0
            total_groups = 0
            for mi, m in enumerate(modes):
                if cancel is not None and cancel():
                    raise IndexCancelled()
                label = MODE_LABELS.get(m, "режим %d" % m)
                if progress:
                    progress({"phase": "groups", "unit": "modes",
                              "message": "%s — поиск групп (режим %d из %d)"
                                         % (label, mi + 1, len(modes)),
                              "total": len(modes), "done": mi})
                obj_type = "f" if m in (MODE_F1, MODE_F2) else "d"
                self._exec_count(
                    "DELETE FROM search_members WHERE group_id IN "
                    "(SELECT id FROM search_groups WHERE mode=?)", (m,))
                self._exec_count("DELETE FROM search_groups WHERE mode=?", (m,))
                self._commit()
                if m == MODE_F1:
                    sql = (
                        "SELECT f.size, f.name, NULL, f.id, f.root_id "
                        "FROM files f JOIN (SELECT size, name FROM files "
                        "GROUP BY size, name HAVING COUNT(*) >= 2) g "
                        "ON f.size=g.size AND f.name=g.name "
                        "ORDER BY f.size, f.name, f.id")
                    count_sql = (
                        "SELECT COUNT(*) FROM (SELECT size, name FROM files "
                        "GROUP BY size, name HAVING COUNT(*) >= 2)")
                elif m == MODE_F2:
                    sql = (
                        "SELECT f.size, f.name, f.mtime_sec, f.id, f.root_id "
                        "FROM files f JOIN (SELECT size, name, mtime_sec "
                        "FROM files GROUP BY size, name, mtime_sec "
                        "HAVING COUNT(*) >= 2) g ON f.size=g.size "
                        "AND f.name=g.name AND f.mtime_sec=g.mtime_sec "
                        "ORDER BY f.size, f.name, f.mtime_sec, f.id")
                    count_sql = (
                        "SELECT COUNT(*) FROM (SELECT size, name, mtime_sec "
                        "FROM files GROUP BY size, name, mtime_sec "
                        "HAVING COUNT(*) >= 2)")
                elif m == MODE_D1:
                    sql = (
                        "SELECT d.raw_size, d.name, NULL, d.id, d.root_id "
                        "FROM dirs d JOIN (SELECT raw_size, name FROM dirs "
                        "GROUP BY raw_size, name HAVING COUNT(*) >= 2) g "
                        "ON d.raw_size=g.raw_size AND d.name=g.name "
                        "ORDER BY d.raw_size, d.name, d.id")
                    count_sql = (
                        "SELECT COUNT(*) FROM (SELECT raw_size, name FROM dirs "
                        "GROUP BY raw_size, name HAVING COUNT(*) >= 2)")
                elif m == MODE_D2:
                    sql = (
                        "SELECT d.raw_size, d.name, d.raw_dsig, d.id, d.root_id "
                        "FROM dirs d JOIN (SELECT raw_size, name, raw_dsig "
                        "FROM dirs WHERE raw_dsig IS NOT NULL GROUP BY "
                        "raw_size, name, raw_dsig HAVING COUNT(*) >= 2) g "
                        "ON d.raw_size=g.raw_size AND d.name=g.name "
                        "AND d.raw_dsig=g.raw_dsig "
                        "ORDER BY d.raw_size, d.name, d.raw_dsig, d.id")
                    count_sql = (
                        "SELECT COUNT(*) FROM (SELECT raw_size, name, raw_dsig "
                        "FROM dirs WHERE raw_dsig IS NOT NULL GROUP BY "
                        "raw_size, name, raw_dsig HAVING COUNT(*) >= 2)")
                elif m == MODE_D3:
                    sql = (
                        "SELECT d.raw_size, NULL, d.raw_nsig, d.id, d.root_id "
                        "FROM dirs d JOIN (SELECT raw_size, raw_nsig FROM dirs "
                        "WHERE raw_nsig IS NOT NULL GROUP BY raw_size, raw_nsig "
                        "HAVING COUNT(*) >= 2) g ON d.raw_size=g.raw_size "
                        "AND d.raw_nsig=g.raw_nsig "
                        "ORDER BY d.raw_size, d.raw_nsig, d.id")
                    count_sql = (
                        "SELECT COUNT(*) FROM (SELECT raw_size, raw_nsig "
                        "FROM dirs WHERE raw_nsig IS NOT NULL GROUP BY "
                        "raw_size, raw_nsig HAVING COUNT(*) >= 2)")
                else:
                    sql = (
                        "SELECT d.raw_size, NULL, d.raw_dsig, d.id, d.root_id "
                        "FROM dirs d JOIN (SELECT raw_size, raw_dsig FROM dirs "
                        "WHERE raw_dsig IS NOT NULL GROUP BY raw_size, raw_dsig "
                        "HAVING COUNT(*) >= 2) g ON d.raw_size=g.raw_size "
                        "AND d.raw_dsig=g.raw_dsig "
                        "ORDER BY d.raw_size, d.raw_dsig, d.id")
                    count_sql = (
                        "SELECT COUNT(*) FROM (SELECT raw_size, raw_dsig "
                        "FROM dirs WHERE raw_dsig IS NOT NULL GROUP BY "
                        "raw_size, raw_dsig HAVING COUNT(*) >= 2)")
                tc = time.perf_counter() if self._metrics_enabled else 0.0
                hb_last = [0.0]
                hb_steps = [0]

                def on_sql_progress():
                    hb_steps[0] += 1
                    if cancel is not None and cancel():
                        return 1
                    now_m = time.monotonic()
                    if progress and now_m - hb_last[0] >= 0.5:
                        hb_last[0] = now_m
                        progress({
                            "phase": "groups", "unit": "modes",
                            "message": "%s — SQL-группировка (режим %d из %d), "
                                       "шагов %d"
                                       % (label, mi + 1, len(modes),
                                          hb_steps[0]),
                            "total": len(modes), "done": mi})
                    return 0

                self.conn.set_progress_handler(on_sql_progress, 10000)
                try:
                    groups_total_mode = int(
                        self.conn.execute(count_sql).fetchone()[0] or 0)
                    if self._metrics_enabled:
                        self.counters["time_sql_read"] += \
                            time.perf_counter() - tc
                    self.counters["rows_read"] += 1
                    cur = self.conn.execute(sql)
                    cur_key = None
                    cur_gid = None
                    cur_size = 0
                    cur_count = 0
                    member_buf = []
                    rows_in_mode = 0
                    groups_in_mode = 0
                    last_emit = 0.0

                    def flush_members():
                        if member_buf:
                            self._exec_many_count(
                                "INSERT OR IGNORE INTO search_members(group_id, "
                                "object_type, object_id, root_id) "
                                "VALUES (?,?,?,?)", member_buf)
                            member_buf.clear()

                    def close_group():
                        nonlocal cur_gid, cur_count, cur_key, total_groups
                        nonlocal groups_in_mode
                        if cur_gid is None:
                            return
                        flush_members()
                        if cur_count >= 2:
                            self._exec_count(
                                "UPDATE search_groups SET member_count=?, "
                                "updated_at=? WHERE id=?",
                                (cur_count, time.time(), cur_gid))
                            total_groups += 1
                            groups_in_mode += 1
                        else:
                            self._exec_count(
                                "DELETE FROM search_members WHERE group_id=?",
                                (cur_gid,))
                            self._exec_count(
                                "DELETE FROM search_groups WHERE id=?", (cur_gid,))
                        cur_gid = None
                        cur_count = 0
                        cur_key = None

                    row_checks = 0
                    while True:
                        tf = time.perf_counter() if self._metrics_enabled else 0.0
                        chunk = cur.fetchmany(1000)
                        if self._metrics_enabled:
                            self.counters["time_sql_read"] += \
                                time.perf_counter() - tf
                        if not chunk:
                            break
                        rows_in_mode += len(chunk)
                        if self._metrics_enabled:
                            self.counters["rows_read"] += len(chunk)
                        for row in chunk:
                            row_checks += 1
                            if (cancel is not None and
                                    (row_checks & 4095) == 0 and cancel()):
                                close_group()
                                self._commit()
                                raise IndexCancelled()
                            size, name, extra, oid, root_id = row
                            size = int(size or 0)
                            if m == MODE_F1:
                                key = (size, name)
                            elif m == MODE_F2:
                                key = (size, name, int(extra or 0))
                            elif m == MODE_D1:
                                key = (size, name)
                            elif m == MODE_D2:
                                key = (size, name, bytes(extra or b""))
                            else:
                                key = (size, bytes(extra or b""))
                            if key != cur_key:
                                close_group()
                                cur_key = key
                                cur_size = size
                                if m == MODE_F1:
                                    ckey = self._file_key(m, size, name, 0)
                                elif m == MODE_F2:
                                    ckey = self._file_key(m, size, name, extra)
                                elif m == MODE_D1:
                                    ckey = self._dir_key(m, name, size, None, None)
                                elif m == MODE_D2:
                                    ckey = self._dir_key(m, name, size, None, extra)
                                elif m == MODE_D3:
                                    ckey = self._dir_key(m, "", size, extra, None)
                                else:
                                    ckey = self._dir_key(m, "", size, None, extra)
                                ins = self._exec_count(
                                    "INSERT INTO search_groups(mode, size, "
                                    "comparison_key, member_count, updated_at) "
                                    "VALUES (?,?,?,?,?)",
                                    (m, cur_size, sqlite3.Binary(ckey), 0,
                                     time.time()))
                                cur_gid = ins.lastrowid
                                cur_count = 0
                            member_buf.append((cur_gid, obj_type, int(oid),
                                               int(root_id or 0)))
                            cur_count += 1
                            if len(member_buf) >= 1000:
                                flush_members()
                        if progress:
                            now_m = time.monotonic()
                            if now_m - last_emit >= PROGRESS_EMIT_INTERVAL:
                                last_emit = now_m
                                progress({
                                    "phase": "groups", "unit": "modes",
                                    "message": "%s: групп %d из %d, строк %d "
                                               "(режим %d из %d)"
                                               % (label, groups_in_mode,
                                                  groups_total_mode,
                                                  rows_in_mode, mi + 1,
                                                  len(modes)),
                                    "total": len(modes),
                                    "done": mi + min(
                                        0.99, groups_in_mode /
                                        max(1, groups_total_mode))})
                        self._maybe_commit(cancel)
                    close_group()
                    self._commit()
                except sqlite3.OperationalError:
                    self._rollback()
                    if cancel is not None and cancel():
                        raise IndexCancelled()
                    raise
                finally:
                    self.conn.set_progress_handler(None, 0)
                if progress:
                    progress({"phase": "groups", "unit": "modes",
                              "message": "%s — готово (режим %d из %d)"
                                         % (label, mi + 1, len(modes)),
                              "total": len(modes), "done": mi + 1})
            self._set_meta("groups_ready", "1")
            self._set_meta("groups_built_data_generation",
                           self.data_generation())
            self._set_meta("groups_built_scope_generation",
                           self.scope_generation())
            self._commit()
            try:
                self._maybe_checkpoint(force=True)
            except Exception as _ce:
                self._log("ВНИМАНИЕ: checkpoint после групп: %s" % _ce)
            if self._metrics_enabled:
                self.counters["time_groups"] += time.perf_counter() - t_groups
                self.counters["groups_built"] += total_groups
            return {"groups": total_groups, "modes": modes}

    # ---- поисковые сессии и постраничная выдача ----

    def create_search(self, kind, params):
        import json as _json
        sid = "s-" + secrets.token_hex(8)
        now = time.time()
        with self._lock:
            self._exec_count(
                "INSERT INTO searches(id, kind, params, data_generation, "
                "scope_generation, signature_version, state, totals_state, "
                "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (sid, kind, _json.dumps(params, ensure_ascii=False),
                 self.data_generation(), self.scope_generation(),
                 SIGNATURE_VERSION, "active", "pending", now, now))
            self._commit()
        return {"search_id": sid, "kind": kind,
                "data_generation": self.data_generation(),
                "scope_generation": self.scope_generation()}

    def get_search(self, search_id):
        import json as _json
        with self._lock:
            r = self.conn.execute(
                "SELECT id, kind, params, data_generation, scope_generation, "
                "state, totals_state, totals FROM searches WHERE id = ?",
                (search_id,)).fetchone()
        if not r:
            return None
        return {"id": r[0], "kind": r[1], "params": _json.loads(r[2]),
                "data_generation": r[3], "scope_generation": r[4],
                "state": r[5], "totals_state": r[6],
                "totals": _json.loads(r[7]) if r[7] else None}

    def _search_visible(self, sources, excludes):
        covered = set(normalize_path(x) for x in sources)
        excluded = make_excluder(excludes)

        def visible(path):
            if excluded(path):
                return False
            for s in covered:
                if s == "/" or path == s or path.startswith(s + "/"):
                    return True
            return False
        return visible

    # ---- хэширование кандидатов этапа 2 ----

    def _file_hash_cached(self, path, mb):
        norm = normalize_path(path)
        r = self.conn.execute(
            "SELECT id, size, mtime_ns, ctime_ns, dev, ino FROM files "
            "WHERE path = ?", (norm,)).fetchone()
        if not r:
            raise V4Error("файл отсутствует в индексе: " + norm)
        h = self.conn.execute(
            "SELECT size, mtime_ns, ctime_ns, dev, ino, hash FROM file_hashes "
            "WHERE file_id=? AND hash_scheme=? AND hash_mb=?",
            (r[0], "sample3-v1", int(mb))).fetchone()
        if h and tuple(h[:5]) == tuple(r[1:6]):
            return h[5]
        st = os.stat(norm, follow_symlinks=False)
        fp = (st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_dev, st.st_ino)
        if fp != (r[1], r[2], r[3], r[4], r[5]):
            # метаданные индекса устарели: фиксируем и считаем заново
            self.upsert_file(norm, os.path.basename(norm), fp[0], int(st.st_mtime),
                             fp[1], time.time(), fp[2], fp[4], fp[3])
        self.counters["fs_open"] += 1
        th = time.perf_counter() if self._metrics_enabled else 0.0
        val = move_engine.sample3_hash(norm, int(mb) * 1024 * 1024)
        if self._metrics_enabled:
            self.counters["time_hash"] += time.perf_counter() - th
        r2 = self.conn.execute(
            "SELECT id, size, mtime_ns, ctime_ns, dev, ino FROM files "
            "WHERE path = ?", (norm,)).fetchone()
        if r2:
            self._exec_count(
                "INSERT INTO file_hashes(file_id, hash_scheme, hash_mb, size, "
                "mtime_ns, ctime_ns, dev, ino, hash, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(file_id, "
                "hash_scheme, hash_mb) DO UPDATE SET size=excluded.size, "
                "mtime_ns=excluded.mtime_ns, ctime_ns=excluded.ctime_ns, "
                "dev=excluded.dev, ino=excluded.ino, hash=excluded.hash, "
                "updated_at=excluded.updated_at",
                (r2[0], "sample3-v1", int(mb), r2[1], r2[2], r2[3],
                 r2[4], r2[5], val, time.time()))
            # кэш хэшей — производные данные: коммитим пакетно, а не на
            # каждый файл (на HDD/сети это главный источник пауз)
            self._maybe_commit()
        return val

    def _dir_hash_cached(self, path, mb, excluded_fn):
        norm = normalize_path(path)
        r = self.conn.execute(
            "SELECT id FROM dirs WHERE path = ?", (norm,)).fetchone()
        if not r:
            raise V4Error("каталог отсутствует в индексе: " + norm)
        h = self.conn.execute(
            "SELECT hash FROM dir_hashes WHERE dir_id=? AND hash_scheme=? "
            "AND hash_mb=?", (r[0], "sample3-v1", int(mb))).fetchone()
        if h:
            return h[0]
        base = norm.rstrip("/")
        lines = []
        stack = [norm]
        while stack:
            cur = stack.pop()
            dc = self.conn.execute(
                "SELECT id FROM dirs WHERE path = ?", (cur,)).fetchone()
            if not dc:
                continue
            did = dc[0]
            for pth, size in self.conn.execute(
                    "SELECT path, size FROM files WHERE parent_id = ?",
                    (did,)).fetchall():
                if excluded_fn is not None and excluded_fn(pth):
                    continue
                rel = pth[len(base) + 1:]
                lines.append("%d\t%s\t%d\t%s" % (
                    len(rel), rel, int(size or 0),
                    self._file_hash_cached(pth, mb)))
            for pth in self.conn.execute(
                    "SELECT path FROM dirs WHERE parent_id = ?",
                    (did,)).fetchall():
                p = pth[0]
                if excluded_fn is not None and excluded_fn(p):
                    continue
                stack.append(p)
        lines.sort()
        val = hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()
        self._exec_count(
            "INSERT INTO dir_hashes(dir_id, hash_scheme, hash_mb, hash, "
            "updated_at) VALUES (?,?,?,?,?) ON CONFLICT(dir_id, hash_scheme, "
            "hash_mb) DO UPDATE SET hash=excluded.hash, "
            "updated_at=excluded.updated_at",
            (r[0], "sample3-v1", int(mb), val, time.time()))
        self._dir_hashes_exist = True
        self._maybe_commit()
        return val

    def _hash_members(self, kind, members, params, excluded_fn):
        mb = int(params.get("hash_mb", 1) or 1)
        buckets = {}
        for m in members:
            try:
                if kind == "file":
                    h = self._file_hash_cached(m[0], mb)
                else:
                    h = self._dir_hash_cached(m[0], mb, excluded_fn)
            except (OSError, V4Error):
                continue
            buckets.setdefault(h, []).append(m)
        return [(h, bucket) for h, bucket in buckets.items() if len(bucket) >= 2]

    # ---- страницы по подготовленным группам ----

    def _override_dir_groups(self, mode, params, visible):
        use_date = bool(params.get("use_date"))
        ignore_names = bool(params.get("ignore_names"))
        min_bytes = int(float(params.get("min_size_mb", 0)) * 1024 * 1024)
        rows = self.conn.execute(
            "SELECT d.id, d.path, d.name, d.mtime_sec, "
            "o.effective_size, o.effective_files, o.effective_nsig, "
            "o.effective_dsig FROM dir_overrides o JOIN dirs d ON d.id=o.dir_id"
        ).fetchall()
        eff = {}
        for did, path, name, mt, sz, files, nsig, dsig in rows:
            if not visible(path) or int(sz or 0) <= min_bytes:
                continue
            key = self._dir_key(mode, name, sz, nsig, dsig)
            eff.setdefault(key, (int(sz), []))[1].append(
                (path, int(sz), int(files or 0), int(mt or 0)))
        out = []
        for key, (size, omembers) in eff.items():
            # подходящие обычные каталоги с тем же сырым ключом
            if mode == MODE_D1:
                nm = os.path.basename(omembers[0][0])
                q = ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec "
                     "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                     "WHERE o.dir_id IS NULL AND d.raw_size=? AND d.name=?")
                args = (size, nm)
            elif mode == MODE_D2:
                nm = os.path.basename(omembers[0][0])
                q = ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec "
                     "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                     "WHERE o.dir_id IS NULL AND d.raw_size=? AND d.name=? "
                     "AND d.raw_dsig=?")
                args = (size, nm, sqlite3.Binary(
                    self.conn.execute(
                        "SELECT effective_dsig FROM dir_overrides WHERE dir_id IN "
                        "(SELECT id FROM dirs WHERE path=?)",
                        (omembers[0][0],)).fetchone()[0]))
            elif mode == MODE_D3:
                q = ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec "
                     "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                     "WHERE o.dir_id IS NULL AND d.raw_size=? "
                     "AND d.raw_nsig=?")
                args = (size, sqlite3.Binary(
                    self.conn.execute(
                        "SELECT effective_nsig FROM dir_overrides WHERE dir_id IN "
                        "(SELECT id FROM dirs WHERE path=?)",
                        (omembers[0][0],)).fetchone()[0]))
            else:
                q = ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec "
                     "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                     "WHERE o.dir_id IS NULL AND d.raw_size=? AND d.raw_dsig=?")
                args = (size, sqlite3.Binary(
                    self.conn.execute(
                        "SELECT effective_dsig FROM dir_overrides WHERE dir_id IN "
                        "(SELECT id FROM dirs WHERE path=?)",
                        (omembers[0][0],)).fetchone()[0]))
            members = list(omembers)
            for path, rsz, rfiles, mt in self.conn.execute(q, args).fetchall():
                if visible(path):
                    members.append((path, int(rsz or 0), int(rfiles or 0),
                                    int(mt or 0)))
            if len(members) >= 2:
                out.append({"key": key, "size": size, "members": members})
        out.sort(key=lambda x: (-x["size"], x["key"]))
        return out

    # ------------------------------------------------------------------
    # потоковый поиск напрямую по покрывающим индексам (v4.4)
    # ------------------------------------------------------------------

    @staticmethod
    def _stream_mode(kind, params):
        if kind == "file":
            return MODE_F2 if params.get("use_date") else MODE_F1
        if params.get("ignore_names"):
            return MODE_D4 if params.get("use_date") else MODE_D3
        return MODE_D2 if params.get("use_date") else MODE_D1

    @staticmethod
    def _b64_blob(raw):
        return base64.urlsafe_b64encode(bytes(raw)).decode("ascii").rstrip("=")

    @staticmethod
    def _unb64_blob(text):
        pad = "=" * ((4 - len(text) % 4) % 4)
        return base64.urlsafe_b64decode((text + pad).encode("ascii"))

    @staticmethod
    def _stream_key_to_json(mode, key):
        if mode in (MODE_F1, MODE_D1):
            return [int(key[0]), key[1]]
        if mode == MODE_F2:
            return [int(key[0]), key[1], int(key[2])]
        if mode == MODE_D2:
            return [int(key[0]), key[1], V4Store._b64_blob(key[2])]
        return [int(key[0]), V4Store._b64_blob(key[1])]

    @staticmethod
    def _stream_key_from_json(mode, arr):
        try:
            if mode in (MODE_F1, MODE_D1):
                if len(arr) != 2:
                    raise ValueError
                return (int(arr[0]), str(arr[1]))
            if mode == MODE_F2:
                if len(arr) != 3:
                    raise ValueError
                return (int(arr[0]), str(arr[1]), int(arr[2]))
            if mode == MODE_D2:
                if len(arr) != 3:
                    raise ValueError
                return (int(arr[0]), str(arr[1]),
                        V4Store._unb64_blob(str(arr[2])))
            if mode in (MODE_D3, MODE_D4):
                if len(arr) != 2:
                    raise ValueError
                return (int(arr[0]), V4Store._unb64_blob(str(arr[1])))
        except Exception:
            raise ValueError
        raise ValueError

    def _encode_stream_gid(self, prefix, mode, key):
        obj = [int(mode)] + self._stream_key_to_json(mode, key)
        raw = json.dumps(obj, ensure_ascii=False,
                         separators=(",", ":")).encode("utf-8")
        return prefix + base64.urlsafe_b64encode(raw).decode(
            "ascii").rstrip("=")

    def _decode_stream_gid(self, gid):
        if not gid or gid[0] not in ("g", "o"):
            return None
        token = gid[1:]
        if not token or token.isdigit():
            return None
        try:
            pad = "=" * ((4 - len(token) % 4) % 4)
            obj = json.loads(base64.urlsafe_b64decode(
                (token + pad).encode("ascii")).decode("utf-8"))
            if not isinstance(obj, list) or len(obj) < 2:
                return None
            mode = int(obj[0])
            if mode not in (MODE_F1, MODE_F2, MODE_D1, MODE_D2,
                            MODE_D3, MODE_D4):
                return None
            key = self._stream_key_from_json(mode, obj[1:])
        except Exception:
            return None
        return gid[0], mode, key

    @staticmethod
    def _stream_cursor(obj):
        return base64.urlsafe_b64encode(json.dumps(
            obj, ensure_ascii=False, separators=(",", ":")).encode()).decode()

    def _open_search_conn(self, use_hash=False):
        """Отдельное read-only соединение для поиска без хэширования:
        чтение не ждёт писателя и не смешивается с его транзакцией."""
        if self._path is not None and not use_hash:
            try:
                conn = sqlite3.connect(self._path, check_same_thread=False,
                                       timeout=5.0)
                conn.execute("PRAGMA busy_timeout=5000")
                conn.execute("PRAGMA query_only=ON")
                conn.execute("PRAGMA cache_size=-16384")
                return conn, True
            except sqlite3.Error:
                pass
        return self.conn, False

    def _stream_context(self, kind, params, conn):
        sources = [r[0] for r in conn.execute(
            "SELECT path FROM sources WHERE active = 1 ORDER BY id")]
        excludes = [r[0] for r in conn.execute(
            "SELECT path FROM exclusions ORDER BY path")]
        roots = [r[0] for r in conn.execute("SELECT path FROM roots")]
        visible = self._search_visible(sources, excludes)
        covered = {normalize_path(x) for x in sources}
        trivial = not excludes and all(
            any(s == "/" or normalize_path(r) == s or
                normalize_path(r).startswith(s + "/") for s in covered)
            for r in roots)
        has_overrides = False
        if kind == "dir":
            has_overrides = bool(conn.execute(
                "SELECT 1 FROM dir_overrides LIMIT 1").fetchone())
            if has_overrides:
                trivial = False
        return {
            "sources": sources, "excludes": excludes, "visible": visible,
            "excluded_fn": make_excluder(excludes),
            "trivial_visible": bool(trivial),
            "has_overrides": has_overrides,
            "params": params,
            "mode": self._stream_mode(kind, params),
            "min_bytes": int(float(params.get("min_size_mb", 0) or 0) *
                             1024 * 1024),
            "use_date": bool(params.get("use_date")),
            "ignore_names": bool(params.get("ignore_names")),
            "use_hash": bool(params.get("use_hash")),
            "hash_mb": int(params.get("hash_mb", 1) or 1),
        }

    @staticmethod
    def _guarded_fetchall(conn, sql, args, cancel=None):
        if cancel is not None:
            conn.set_progress_handler(
                lambda: 1 if cancel() else 0, 10000)
        try:
            return conn.execute(sql, args).fetchall()
        except sqlite3.OperationalError:
            if cancel is not None and cancel():
                raise IndexCancelled()
            raise
        finally:
            if cancel is not None:
                conn.set_progress_handler(None, 0)

    def _stream_group_sql(self, mode, min_bytes, after, limit):
        args = []
        if mode == MODE_F1:
            select = "size, name, COUNT(*)"
            frm = "files INDEXED BY ix_files_size_name_mtime"
            where = "size > ?"
            args.append(int(min_bytes))
            group = "size, name"
            order = "size DESC, name DESC"
            cols = ("size", "name")
            if after is not None:
                where += " AND (size, name) < (?, ?)"
                args.extend([int(after[0]), after[1]])
        elif mode == MODE_F2:
            select = "size, name, mtime_sec, COUNT(*)"
            frm = "files INDEXED BY ix_files_size_name_mtime"
            where = "size > ?"
            args.append(int(min_bytes))
            group = "size, name, mtime_sec"
            order = "size DESC, name DESC, mtime_sec DESC"
            cols = ("size", "name", "mtime_sec")
            if after is not None:
                where += " AND (size, name, mtime_sec) < (?, ?, ?)"
                args.extend([int(after[0]), after[1], int(after[2])])
        elif mode == MODE_D1:
            select = "raw_size, name, COUNT(*)"
            frm = "dirs INDEXED BY ix_dirs_raw_size_name_dsig"
            where = "raw_size > ?"
            args.append(int(min_bytes))
            group = "raw_size, name"
            order = "raw_size DESC, name DESC"
            cols = ("raw_size", "name")
            if after is not None:
                where += " AND (raw_size, name) < (?, ?)"
                args.extend([int(after[0]), after[1]])
        elif mode == MODE_D2:
            select = "raw_size, name, raw_dsig, COUNT(*)"
            frm = "dirs INDEXED BY ix_dirs_raw_size_name_dsig"
            where = "raw_size > ? AND raw_dsig IS NOT NULL"
            args.append(int(min_bytes))
            group = "raw_size, name, raw_dsig"
            order = "raw_size DESC, name DESC, raw_dsig DESC"
            cols = ("raw_size", "name", "raw_dsig")
            if after is not None:
                where += " AND (raw_size, name, raw_dsig) < (?, ?, ?)"
                args.extend([int(after[0]), after[1],
                             sqlite3.Binary(after[2])])
        elif mode == MODE_D3:
            select = "raw_size, raw_nsig, COUNT(*)"
            frm = "dirs INDEXED BY ix_dirs_nsig"
            where = "raw_size > ? AND raw_nsig IS NOT NULL"
            args.append(int(min_bytes))
            group = "raw_size, raw_nsig"
            order = "raw_size DESC, raw_nsig DESC"
            cols = ("raw_size", "raw_nsig")
            if after is not None:
                where += " AND (raw_size, raw_nsig) < (?, ?)"
                args.extend([int(after[0]), sqlite3.Binary(after[1])])
        else:
            select = "raw_size, raw_dsig, COUNT(*)"
            frm = "dirs INDEXED BY ix_dirs_dsig"
            where = "raw_size > ? AND raw_dsig IS NOT NULL"
            args.append(int(min_bytes))
            group = "raw_size, raw_dsig"
            order = "raw_size DESC, raw_dsig DESC"
            cols = ("raw_size", "raw_dsig")
            if after is not None:
                where += " AND (raw_size, raw_dsig) < (?, ?)"
                args.extend([int(after[0]), sqlite3.Binary(after[1])])
        sql = ("SELECT " + select + " FROM " + frm + " WHERE " + where +
               " GROUP BY " + group + " HAVING COUNT(*) >= 2 ORDER BY " +
               order + " LIMIT ?")
        args.append(int(limit))
        return sql, tuple(args)

    @staticmethod
    def _stream_row_key(mode, row):
        if mode == MODE_F1:
            return (int(row[0] or 0), row[1])
        if mode == MODE_F2:
            return (int(row[0] or 0), row[1], int(row[2] or 0))
        if mode == MODE_D1:
            return (int(row[0] or 0), row[1])
        if mode == MODE_D2:
            return (int(row[0] or 0), row[1], bytes(row[2] or b""))
        if mode == MODE_D3:
            return (int(row[0] or 0), bytes(row[1] or b""))
        return (int(row[0] or 0), bytes(row[1] or b""))

    def _iter_stream_group_keys(self, conn, mode, min_bytes, after, batch_size,
                                cancel=None):
        cur_after = after
        last_key = after
        while True:
            if cancel is not None and cancel():
                raise IndexCancelled()
            sql, args = self._stream_group_sql(
                mode, min_bytes, cur_after, batch_size)
            rows = self._guarded_fetchall(conn, sql, args, cancel)
            if not rows:
                return
            for row in rows:
                key = self._stream_row_key(mode, row)
                last_key = key
                yield key, int(row[-1])
            if len(rows) < int(batch_size):
                return
            cur_after = last_key

    def _raw_member_sql(self, kind, mode, key):
        if kind == "file":
            if mode == MODE_F1:
                return ("SELECT path, size, mtime_sec, ino, dev FROM files "
                        "INDEXED BY ix_files_size_name_mtime "
                        "WHERE size=? AND name=?", (key[0], key[1]))
            return ("SELECT path, size, mtime_sec, ino, dev FROM files "
                    "INDEXED BY ix_files_size_name_mtime "
                    "WHERE size=? AND name=? AND mtime_sec=?",
                    (key[0], key[1], key[2]))
        if mode == MODE_D1:
            return ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec, "
                    "d.id, o.dir_id FROM dirs d "
                    "INDEXED BY ix_dirs_raw_size_name_dsig "
                    "LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                    "WHERE d.raw_size=? AND d.name=?", (key[0], key[1]))
        if mode == MODE_D2:
            return ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec, "
                    "d.id, o.dir_id FROM dirs d "
                    "INDEXED BY ix_dirs_raw_size_name_dsig "
                    "LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                    "WHERE d.raw_size=? AND d.name=? AND d.raw_dsig=?",
                    (key[0], key[1], sqlite3.Binary(key[2])))
        if mode == MODE_D3:
            return ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec, "
                    "d.id, o.dir_id FROM dirs d INDEXED BY ix_dirs_nsig "
                    "LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                    "WHERE d.raw_size=? AND d.raw_nsig=?",
                    (key[0], sqlite3.Binary(key[1])))
        return ("SELECT d.path, d.raw_size, d.raw_files, d.mtime_sec, "
                "d.id, o.dir_id FROM dirs d INDEXED BY ix_dirs_dsig "
                "LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                "WHERE d.raw_size=? AND d.raw_dsig=?",
                (key[0], sqlite3.Binary(key[1])))

    @staticmethod
    def _override_member_sql(mode, key):
        base = ("SELECT d.path, o.effective_size, o.effective_files, "
                "d.mtime_sec FROM dir_overrides o JOIN dirs d "
                "ON d.id=o.dir_id WHERE ")
        if mode == MODE_D1:
            return base + "o.effective_size=? AND d.name=?", (key[0], key[1])
        if mode == MODE_D2:
            return (base + "o.effective_size=? AND d.name=? "
                    "AND o.effective_dsig=?",
                    (key[0], key[1], sqlite3.Binary(key[2])))
        if mode == MODE_D3:
            return (base + "o.effective_size=? AND o.effective_nsig=?",
                    (key[0], sqlite3.Binary(key[1])))
        return (base + "o.effective_size=? AND o.effective_dsig=?",
                (key[0], sqlite3.Binary(key[1])))

    def _fetch_iter(self, conn, sql, args, cancel=None, batch=1000):
        cur = conn.execute(sql, args)
        try:
            while True:
                if cancel is not None and cancel():
                    raise IndexCancelled()
                rows = cur.fetchmany(batch)
                if not rows:
                    break
                self.counters["rows_read"] += len(rows)
                for row in rows:
                    yield row
        finally:
            try:
                cur.close()
            except sqlite3.Error:
                pass

    def _iter_visible_members(self, conn, kind, mode, key, override, ctx,
                              cancel=None):
        visible = ctx["visible"]
        if kind == "file":
            sql, args = self._raw_member_sql(kind, mode, key)
            for row in self._fetch_iter(conn, sql, args, cancel):
                path = row[0]
                if not visible(path):
                    continue
                yield (path, int(row[1] or 0), int(row[2] or 0),
                       None, None, row[3], row[4])
            return
        if override:
            sql, args = self._override_member_sql(mode, key)
            for row in self._fetch_iter(conn, sql, args, cancel):
                path = row[0]
                if not visible(path):
                    continue
                yield (path, int(row[1] or 0), int(row[2] or 0),
                       int(row[3] or 0))
        # обычные каталоги с тем же сырым ключом (без override)
        sql, args = self._raw_member_sql("dir", mode, key)
        for row in self._fetch_iter(conn, sql, args, cancel):
            if row[5] is not None:
                continue
            path = row[0]
            if not visible(path):
                continue
            yield (path, int(row[1] or 0), int(row[2] or 0),
                   int(row[3] or 0))

    @staticmethod
    def _dir_effective_info(conn, path):
        return conn.execute(
            "SELECT d.name, COALESCE(o.effective_size, d.raw_size), "
            "COALESCE(o.effective_nsig, d.raw_nsig), "
            "COALESCE(o.effective_dsig, d.raw_dsig), o.dir_id "
            "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id=d.id "
            "WHERE d.path=?", (path,)).fetchone()

    @staticmethod
    def _dir_effective_key(mode, row, min_bytes):
        if row is None:
            return None
        name, size, nsig, dsig, _ov = row
        size = int(size or 0)
        if size <= int(min_bytes):
            return None
        if mode == MODE_D1:
            return (size, name)
        if mode == MODE_D2:
            if dsig is None:
                return None
            return (size, name, bytes(dsig))
        if mode == MODE_D3:
            if nsig is None:
                return None
            return (size, bytes(nsig))
        if dsig is None:
            return None
        return (size, bytes(dsig))

    def _dir_key_confirmed(self, conn, mode, key, ctx, cache, cancel):
        ck = ("key", mode, key)
        if ck in cache:
            return cache[ck]
        count, _preview = self._collect_stream_group(
            conn, "dir", mode, key, True, ctx, 0, False, None, cancel,
            apply_containment=False)
        ok = count >= 2
        cache[ck] = ok
        return ok

    def _dir_path_confirmed(self, conn, mode, path, ctx, cache, cancel):
        ck = ("confirmed", path)
        if ck in cache:
            return cache[ck]
        if not ctx["visible"](path):
            cache[ck] = False
            return False
        row = self._dir_effective_info(conn, path)
        key = self._dir_effective_key(mode, row, ctx["min_bytes"])
        if key is None:
            cache[ck] = False
            return False
        ok = self._dir_key_confirmed(conn, mode, key, ctx, cache, cancel)
        cache[ck] = ok
        return ok

    def _dir_path_nested_confirmed(self, conn, mode, path, ctx, cache,
                                   cancel):
        ck = ("nested", path)
        if ck in cache:
            return cache[ck]
        anc = os.path.dirname(path.rstrip("/"))
        res = False
        while anc and anc != "/":
            if self._dir_path_confirmed(conn, mode, anc, ctx, cache, cancel):
                res = True
                break
            nxt = os.path.dirname(anc)
            if nxt == anc:
                break
            anc = nxt
        cache[ck] = res
        return res

    def _dir_hash_confirmed_paths(self, conn, mode, key, ctx, params, cache,
                                  cancel):
        ck = ("hkey", mode, key)
        if ck in cache:
            return cache[ck]
        members = list(self._iter_visible_members(
            conn, "dir", mode, key, True, ctx, cancel))
        if len(members) < 2:
            cache[ck] = set()
            return set()
        buckets = self._hash_members(
            "dir", members, params, ctx["excluded_fn"])
        confirmed = set()
        for _h, bucket in buckets:
            if len(bucket) >= 2:
                confirmed.update(m[0] for m in bucket)
        cache[ck] = confirmed
        return confirmed

    def _dir_path_confirmed_hash(self, conn, mode, path, ctx, params, cache,
                                 cancel):
        ck = ("hconfirmed", path)
        if ck in cache:
            return cache[ck]
        if not ctx["visible"](path):
            cache[ck] = False
            return False
        row = self._dir_effective_info(conn, path)
        key = self._dir_effective_key(mode, row, ctx["min_bytes"])
        if key is None:
            cache[ck] = False
            return False
        confirmed = self._dir_hash_confirmed_paths(
            conn, mode, key, ctx, params, cache, cancel)
        ok = path in confirmed
        cache[ck] = ok
        return ok

    def _dir_path_nested_confirmed_hash(self, conn, mode, path, ctx, params,
                                        cache, cancel):
        ck = ("hnested", path)
        if ck in cache:
            return cache[ck]
        anc = os.path.dirname(path.rstrip("/"))
        res = False
        while anc and anc != "/":
            if self._dir_path_confirmed_hash(
                    conn, mode, anc, ctx, params, cache, cancel):
                res = True
                break
            nxt = os.path.dirname(anc)
            if nxt == anc:
                break
            anc = nxt
        cache[ck] = res
        return res

    def _collect_stream_group(self, conn, kind, mode, key, override, ctx,
                              preview_limit, full_members, known_count=None,
                              cancel=None, containment_cache=None,
                              apply_containment=True):
        if ctx["use_hash"]:
            members = list(self._iter_visible_members(
                conn, kind, mode, key, override, ctx, cancel))
            return len(members), members
        if kind == "dir" and apply_containment:
            # «только верхний дубликат»: вложенные в подтверждённый
            # дубликат каталоги не показываем; проверка по требованию с
            # кэшем, без материализации всех групп
            preview = []
            count = 0
            if containment_cache is None:
                containment_cache = {}
            for member in self._iter_visible_members(
                    conn, kind, mode, key, override, ctx, cancel):
                if self._dir_path_nested_confirmed(
                        conn, mode, member[0], ctx, containment_cache,
                        cancel):
                    continue
                count += 1
                if full_members or len(preview) < preview_limit:
                    preview.append(member)
            return count, preview
        if full_members:
            members = list(self._iter_visible_members(
                conn, kind, mode, key, override, ctx, cancel))
            return len(members), members
        if known_count is not None and ctx["trivial_visible"] and not override:
            preview = []
            gen = self._iter_visible_members(
                conn, kind, mode, key, override, ctx, cancel)
            try:
                for member in gen:
                    preview.append(member)
                    if len(preview) >= preview_limit:
                        break
            finally:
                gen.close()
            return int(known_count), preview
        preview = []
        count = 0
        for member in self._iter_visible_members(
                conn, kind, mode, key, override, ctx, cancel):
            count += 1
            if len(preview) < preview_limit:
                preview.append(member)
        return count, preview

    def _stream_override_descs(self, conn, mode, ctx, cancel=None):
        sql = ("SELECT d.path, d.name, o.effective_size, o.effective_nsig, "
               "o.effective_dsig FROM dir_overrides o JOIN dirs d "
               "ON d.id=o.dir_id")
        counts = {}
        visible = ctx["visible"]
        min_bytes = ctx["min_bytes"]
        for path, name, size, nsig, dsig in self._fetch_iter(
                conn, sql, (), cancel):
            if not visible(path):
                continue
            size = int(size or 0)
            if size <= min_bytes:
                continue
            if mode == MODE_D1:
                key = (size, name)
            elif mode == MODE_D2:
                if dsig is None:
                    continue
                key = (size, name, bytes(dsig))
            elif mode == MODE_D3:
                if nsig is None:
                    continue
                key = (size, bytes(nsig))
            else:
                if dsig is None:
                    continue
                key = (size, bytes(dsig))
            counts[key] = counts.get(key, 0) + 1
        if not counts:
            return set(), []
        keys = sorted(counts, key=lambda k: (-int(k[0]), k[1:]))
        return set(counts), keys

    def _stream_group_json(self, kind, mode, key, gid, count, members,
                           use_date):
        if kind == "file":
            files = [{"path": m[0], "size": int(m[1]),
                      "mtime": int(m[2] or 0)} for m in members]
            return {
                "group_id": gid,
                "name": os.path.basename(members[0][0]) if members
                        else str(key[1]),
                "size": int(key[0]),
                "date": int(key[2]) if use_date and mode == MODE_F2 else None,
                "count": int(count), "files": files, "all_files": files,
                "truncated": False,
            }
        mem = [{"path": m[0], "size": int(m[1]), "files": int(m[2]),
                "mtime": int(m[3])} for m in members]
        return {
            "group_id": gid,
            "name": os.path.basename(members[0][0]) if members else "",
            "size": int(key[0]), "date": None,
            "count": int(count), "members": mem,
        }

    def _page_streaming(self, kind, params, cursor, limit, full_members, conn,
                        cancel=None):
        import json as _json
        ctx = self._stream_context(kind, params, conn)
        if not ctx["sources"]:
            return {"groups": [], "has_more": False, "next_cursor": None}
        mode = ctx["mode"]
        phase = "raw"
        after = None
        ov_idx = 0
        if cursor:
            try:
                raw = base64.urlsafe_b64decode(cursor.encode()).decode()
                arr = _json.loads(raw)
                if not isinstance(arr, dict):
                    raise ValueError
                phase = arr.get("p", "raw")
                if phase == "raw":
                    if arr.get("k") is not None:
                        after = self._stream_key_from_json(mode, arr["k"])
                elif phase == "override":
                    ov_idx = int(arr.get("i", 0))
                else:
                    raise ValueError
            except V4Error:
                raise
            except Exception:
                raise V4Error("некорректный курсор")
        groups_out = []
        has_more = False
        next_cursor = None
        override_keys = set()
        override_descs = []
        if kind == "dir" and ctx.get("has_overrides"):
            override_keys, override_descs = self._stream_override_descs(
                conn, mode, ctx, cancel)
        containment_cache = {} if (kind == "dir" and
                                   not ctx["use_hash"]) else None
        hash_containment_cache = {} if (kind == "dir" and
                                        ctx["use_hash"]) else None

        def append_group(key, override, known_count=None):
            base_gid = self._encode_stream_gid(
                "o" if override else "g", mode, key)
            count, members = self._collect_stream_group(
                conn, kind, mode, key, override, ctx,
                self.PREVIEW_MEMBERS, full_members, known_count, cancel,
                containment_cache)
            if ctx["use_hash"]:
                buckets = self._hash_members(
                    kind, members, params, ctx["excluded_fn"])
                added = 0
                for h, bucket in buckets:
                    if len(bucket) < 2:
                        continue
                    if kind == "dir":
                        bucket = [
                            m for m in bucket
                            if not self._dir_path_nested_confirmed_hash(
                                conn, mode, m[0], ctx, params,
                                hash_containment_cache, cancel)]
                    if len(bucket) < 2:
                        continue
                    out_members = bucket if full_members else \
                        bucket[:self.PREVIEW_MEMBERS]
                    g = self._stream_group_json(
                        kind, mode, key, base_gid + "|" + h, len(bucket),
                        out_members, ctx["use_date"])
                    g["hash"] = h
                    g["hash_mode"] = True
                    groups_out.append(g)
                    added += 1
                return added
            if count < 2 or not members:
                return 0
            g = self._stream_group_json(
                kind, mode, key, base_gid, count, members, ctx["use_date"])
            groups_out.append(g)
            return 1

        if phase == "raw":
            batch = max(64, min(1000, int(limit) * 4))
            gen = self._iter_stream_group_keys(
                conn, mode, ctx["min_bytes"], after, batch, cancel)
            raw_done = False
            try:
                while len(groups_out) < limit:
                    try:
                        key, cnt = next(gen)
                    except StopIteration:
                        raw_done = True
                        break
                    if kind == "dir" and key in override_keys:
                        continue
                    known = cnt if (kind == "file" and
                                    ctx["trivial_visible"] and
                                    not override_keys) else None
                    append_group(key, False, known)
                    if len(groups_out) >= limit:
                        try:
                            next(gen)
                            has_more = True
                            next_cursor = self._stream_cursor({
                                "p": "raw",
                                "k": self._stream_key_to_json(mode, key)})
                        except StopIteration:
                            raw_done = True
                        break
            finally:
                gen.close()
            if len(groups_out) >= limit:
                if raw_done:
                    if kind == "dir" and override_descs:
                        has_more = True
                        next_cursor = self._stream_cursor(
                            {"p": "override", "i": 0})
                    else:
                        has_more = False
                        next_cursor = None
                return {"groups": groups_out, "has_more": has_more,
                        "next_cursor": next_cursor}
            if raw_done:
                phase = "override"
                ov_idx = 0
        if phase == "override" and kind == "dir":
            while len(groups_out) < limit and ov_idx < len(override_descs):
                key = override_descs[ov_idx]
                ci = ov_idx
                ov_idx += 1
                append_group(key, True, None)
                if len(groups_out) >= limit:
                    if ov_idx < len(override_descs):
                        has_more = True
                        next_cursor = self._stream_cursor(
                            {"p": "override", "i": ov_idx})
                    else:
                        has_more = False
                        next_cursor = None
                    break
            else:
                has_more = False
                next_cursor = None
        return {"groups": groups_out, "has_more": has_more,
                "next_cursor": next_cursor}

    def _page_prepared(self, kind, params, cursor, limit):
        import json as _json
        use_date = bool(params.get("use_date"))
        ignore_names = bool(params.get("ignore_names"))
        use_hash = bool(params.get("use_hash"))
        min_bytes = int(float(params.get("min_size_mb", 0)) * 1024 * 1024)
        sources = self._active_sources()
        if not sources:
            return {"groups": [], "has_more": False, "next_cursor": None}
        excludes = self.list_exclusions()
        visible = self._search_visible(sources, excludes)
        excluded_fn = make_excluder(excludes)
        if kind == "file":
            mode = MODE_F2 if use_date else MODE_F1
            members_sql = ("SELECT f.path, f.size, f.mtime_sec, f.ino, f.dev "
                           "FROM search_members sm JOIN files f ON f.id=sm.object_id "
                           "WHERE sm.group_id = ? AND sm.object_type='f' "
                           "AND sm.root_id IN (SELECT root_id FROM sources "
                           "WHERE active=1)")
            override_keys = set()
            override_groups = []
        else:
            if ignore_names:
                mode = MODE_D4 if use_date else MODE_D3
            else:
                mode = MODE_D2 if use_date else MODE_D1
            members_sql = ("SELECT d.path, "
                           "COALESCE(o.effective_size,d.raw_size), "
                           "COALESCE(o.effective_files,d.raw_files), "
                           "d.mtime_sec, d.id, o.dir_id "
                           "FROM search_members sm JOIN dirs d ON d.id=sm.object_id "
                           "LEFT JOIN dir_overrides o ON o.dir_id=d.id "
                           "WHERE sm.group_id = ? AND sm.object_type='d' "
                           "AND sm.root_id IN (SELECT root_id FROM sources "
                           "WHERE active=1)")
            has_ov = bool(self.conn.execute(
                "SELECT 1 FROM dir_overrides LIMIT 1").fetchone())
            override_groups = (self._override_dir_groups(mode, params, visible)
                               if has_ov else [])
            override_keys = {g["key"] for g in override_groups}
        phase = "raw"
        after_size = None
        after_id = None
        ov_idx = 0
        if cursor:
            try:
                arr = _json.loads(base64.urlsafe_b64decode(cursor.encode()).decode())
                if isinstance(arr, dict):
                    phase = arr.get("phase", "raw")
                    after_size = arr.get("size")
                    after_id = arr.get("id")
                    ov_idx = int(arr.get("idx", 0))
                else:
                    after_size, after_id = int(arr[0]), int(arr[1])
            except Exception:
                raise V4Error("некорректный курсор")
        groups_out = []
        next_cursor = None
        has_more = False

        def emit(size, name, date, members, gid, key_bytes=None):
            nonlocal groups_out
            if use_hash:
                for h, bucket in self._hash_members(kind, members, params,
                                                    excluded_fn):
                    if kind == "file":
                        files = [{"path": m[0], "size": m[1], "mtime": m[2]}
                                 for m in bucket]
                        groups_out.append({
                            "group_id": "g%s|%s" % (gid, h),
                            "name": name, "size": size, "date": date,
                            "count": len(files), "files": files,
                            "all_files": files, "truncated": False,
                            "hash": h, "hash_mode": True,
                        })
                    else:
                        mem = [{"path": m[0], "size": m[1], "files": m[2],
                                "mtime": m[3]} for m in bucket]
                        groups_out.append({
                            "group_id": "g%s|%s" % (gid, h),
                            "name": name, "size": size, "date": None,
                            "count": len(mem), "members": mem,
                            "hash": h, "hash_mode": True,
                        })
            else:
                if kind == "file":
                    files = [{"path": m[0], "size": m[1], "mtime": m[2]}
                             for m in members]
                    groups_out.append({
                        "group_id": "g%s" % gid, "name": name, "size": size,
                        "date": date, "count": len(files), "files": files,
                        "all_files": files, "truncated": False,
                    })
                else:
                    mem = [{"path": m[0], "size": m[1], "files": m[2],
                            "mtime": m[3]} for m in members]
                    groups_out.append({
                        "group_id": "g%s" % gid, "name": name, "size": size,
                        "date": None, "count": len(mem), "members": mem,
                    })

        if phase == "raw":
            q = ("SELECT id, size, comparison_key FROM search_groups "
                 "WHERE mode=? AND size>? ")
            args = [mode, min_bytes]
            if after_size is not None:
                q += "AND (size < ? OR (size = ? AND id > ?)) "
                args += [after_size, after_size, after_id]
            q += "ORDER BY size DESC, id ASC"
            cur = self.conn.execute(q, args)
            last_raw = None
            while True:
                row = cur.fetchone()
                if not row:
                    break
                gid, size, ckey = row
                last_raw = (size, gid)
                if kind == "dir" and bytes(ckey) in override_keys:
                    continue
                mem = self.conn.execute(members_sql, (gid,)).fetchall()
                self.counters["rows_read"] += len(mem)
                if kind == "file":
                    arr = []
                    for path, fsize, mt, ino, dev in mem:
                        if not visible(path):
                            continue
                        arr.append((path, int(fsize), int(mt or 0), None,
                                    None, ino, dev))
                    if len(arr) < 2:
                        continue
                    emit(size, os.path.basename(arr[0][0]),
                         int(arr[0][2]) if use_date else None, arr, gid, ckey)
                else:
                    arr = []
                    for path, esize, efiles, mt, did, ov in mem:
                        if ov is not None or not visible(path):
                            continue
                        arr.append((path, int(esize), int(efiles or 0),
                                    int(mt or 0)))
                    if len(arr) < 2:
                        continue
                    emit(size, os.path.basename(arr[0][0]), None, arr, gid,
                         ckey)
                if len(groups_out) >= limit:
                    # есть ли ещё строки или override-группы
                    if cur.fetchone() is not None or override_groups:
                        has_more = True
                        next_cursor = base64.urlsafe_b64encode(
                            _json.dumps({"phase": "raw",
                                         "size": last_raw[0],
                                         "id": last_raw[1]}).encode()
                        ).decode()
                    break
            else:
                pass
            if len(groups_out) < limit and not has_more:
                # переходим к override-группам, если они есть
                phase = "override"
                ov_idx = 0
                has_more = False
                next_cursor = None
        if phase == "override" and kind == "dir" and override_groups:
            while ov_idx < len(override_groups) and len(groups_out) < limit:
                og = override_groups[ov_idx]
                ov_idx += 1
                emit(og["size"], os.path.basename(og["members"][0][0]),
                     None, og["members"], "o" + og["key"].hex(), og["key"])
                if len(groups_out) >= limit and ov_idx < len(override_groups):
                    has_more = True
                    next_cursor = base64.urlsafe_b64encode(
                        _json.dumps({"phase": "override", "idx": ov_idx}).encode()
                    ).decode()
                    break
            if ov_idx < len(override_groups) and not has_more:
                has_more = True
                next_cursor = base64.urlsafe_b64encode(
                    _json.dumps({"phase": "override", "idx": ov_idx}).encode()
                ).decode()
        return {"groups": groups_out, "has_more": has_more,
                "next_cursor": next_cursor}

    # ---- ленивая догрузка участников и потоковые результаты verify ----

    PREVIEW_MEMBERS = 10

    def _slice_group(self, g, kind, full_members=False, preview=None):
        if full_members:
            return g
        preview = preview or self.PREVIEW_MEMBERS
        g = dict(g)
        key = "files" if kind == "file" else "members"
        arr = g.get("all_files") if kind == "file" and g.get("all_files") is not None else g.get(key)
        arr = list(arr or [])
        total = int(g.get("count") or len(arr))
        g[key] = arr[:preview]
        g.pop("all_files", None)
        g["count"] = total
        g["members_loaded"] = len(g[key])
        g["has_more_members"] = total > len(g[key])
        return g

    def verified_clear(self, search_id):
        with self._lock:
            self._exec_count("DELETE FROM verified_groups WHERE search_id = ?",
                             (search_id,))
            self._exec_count("DELETE FROM verified_meta WHERE search_id = ?",
                             (search_id,))
            self._commit()

    def verified_append(self, search_id, kind, seq, group, commit=False):
        with self._lock:
            self._exec_count(
                "INSERT OR REPLACE INTO verified_groups(search_id, kind, seq, "
                "group_json) VALUES (?,?,?,?)",
                (search_id, kind, int(seq),
                 json.dumps(group, ensure_ascii=False)))
            if commit:
                self._commit()

    def verified_finish(self, search_id, summary, total_groups):
        with self._lock:
            self._exec_count(
                "INSERT INTO verified_meta(search_id, state, summary_json, "
                "total_groups, completed_at) VALUES (?,?,?,?,?) "
                "ON CONFLICT(search_id) DO UPDATE SET state=excluded.state, "
                "summary_json=excluded.summary_json, "
                "total_groups=excluded.total_groups, "
                "completed_at=excluded.completed_at",
                (search_id, "done", json.dumps(summary, ensure_ascii=False),
                 int(total_groups), time.time()))
            self._exec_count(
                "UPDATE searches SET state='verified', totals_state='pending', "
                "totals=NULL, updated_at=? WHERE id=?",
                (time.time(), search_id))
            self._commit()
            try:
                self._maybe_checkpoint(force=True)
            except Exception as _ce:
                self._log("ВНИМАНИЕ: checkpoint после операции: %s" % _ce)

    def verified_meta(self, search_id):
        with self._lock:
            r = self.conn.execute(
                "SELECT state, summary_json, total_groups, completed_at "
                "FROM verified_meta WHERE search_id = ?",
                (search_id,)).fetchone()
        if not r:
            return None
        try:
            summary = json.loads(r[1]) if r[1] else None
        except (TypeError, ValueError):
            summary = None
        return {"state": r[0], "summary": summary,
                "total_groups": r[2], "completed_at": r[3]}

    def _verified_page(self, search_id, kind, cursor, limit, full_members):
        off = 0
        if cursor:
            try:
                off = int(cursor)
            except (TypeError, ValueError):
                raise V4Error("некорректный курсор")
        with self._lock:
            rows = self.conn.execute(
                "SELECT seq, group_json FROM verified_groups WHERE "
                "search_id=? AND kind='result' AND seq >= ? "
                "ORDER BY seq LIMIT ?",
                (search_id, off, limit + 1)).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        groups = []
        for seq, raw in rows:
            try:
                g = json.loads(raw)
            except (TypeError, ValueError):
                continue
            g.setdefault("group_id", "v%d" % seq)
            groups.append(self._slice_group(g, kind, full_members=full_members))
        nxt = None
        if has_more and rows:
            nxt = str(rows[-1][0] + 1)
        return {"groups": groups, "has_more": has_more, "next_cursor": nxt}

    def _resolve_group_members(self, s, group_id):
        """Полный список участников группы по её group_id."""
        import json as _json
        kind = s["kind"]
        params = s["params"]
        sources = self._active_sources()
        excludes = self.list_exclusions()
        visible = self._search_visible(sources, excludes)
        excluded_fn = make_excluder(excludes)
        use_date = bool(params.get("use_date"))
        ignore_names = bool(params.get("ignore_names"))
        use_hash = bool(params.get("use_hash"))
        gid_full = group_id
        want_hash = None
        if "|" in group_id:
            group_id, want_hash = group_id.split("|", 1)
        dec = self._decode_stream_gid(group_id)
        if dec is not None:
            prefix, mode, key = dec
            if kind == "file" and mode not in (MODE_F1, MODE_F2):
                raise V4Error("некорректный group_id")
            if kind == "dir" and mode not in (MODE_D1, MODE_D2,
                                              MODE_D3, MODE_D4):
                raise V4Error("некорректный group_id")
            conn, owned = self._open_search_conn(False)
            try:
                ctx = self._stream_context(kind, params, conn)
                members = list(self._iter_visible_members(
                    conn, kind, mode, key, prefix == "o", ctx))
                if kind == "dir" and (use_hash or want_hash):
                    buckets = self._hash_members(
                        "dir", members, params, excluded_fn)
                    if want_hash:
                        members = [m for h, b in buckets if h == want_hash
                                   for m in b]
                    else:
                        members = [m for h, b in buckets for m in b]
                    hcache = {}
                    members = [
                        m for m in members
                        if not self._dir_path_nested_confirmed_hash(
                            conn, mode, m[0], ctx, params, hcache, None)]
                elif kind == "dir":
                    ccache = {}
                    members = [
                        m for m in members
                        if not self._dir_path_nested_confirmed(
                            conn, mode, m[0], ctx, ccache, None)]
            finally:
                if owned:
                    conn.close()
            members.sort(key=lambda m: m[0])
            if kind == "file" and (use_hash or want_hash):
                buckets = self._hash_members(kind, members, params, excluded_fn)
                if want_hash:
                    members = [m for h, b in buckets if h == want_hash
                               for m in b]
                else:
                    members = [m for h, b in buckets for m in b]
            return kind, members
        if kind == "file":
            mode = MODE_F2 if use_date else MODE_F1
            if group_id.startswith("g"):
                try:
                    gid = int(group_id[1:])
                except ValueError:
                    raise V4Error("некорректный group_id")
                row = self.conn.execute(
                    "SELECT mode, size, comparison_key FROM search_groups "
                    "WHERE id=?", (gid,)).fetchone()
                if not row:
                    raise V4Error("группа не найдена")
                mem = self.conn.execute(
                    "SELECT f.path, f.size, f.mtime_sec, f.ino, f.dev "
                    "FROM search_members sm JOIN files f ON f.id=sm.object_id "
                    "WHERE sm.group_id=? AND sm.object_type='f'", (gid,)).fetchall()
                self.counters["rows_read"] += len(mem)
                members = []
                for path, fsize, mt, ino, dev in mem:
                    if not visible(path):
                        continue
                    members.append((path, int(fsize), int(mt or 0), None, None,
                                    ino, dev))
            else:
                raise V4Error("группа не найдена")
            members.sort(key=lambda m: m[0])
            if use_hash or want_hash:
                buckets = self._hash_members("file", members, params, excluded_fn)
                if want_hash:
                    members = [m for h, b in buckets if h == want_hash for m in b]
                else:
                    members = [m for h, b in buckets for m in b]
            return "file", members
        else:
            if ignore_names:
                mode = MODE_D4 if use_date else MODE_D3
            else:
                mode = MODE_D2 if use_date else MODE_D1
            if group_id.startswith("g"):
                try:
                    gid = int(group_id[1:])
                except ValueError:
                    raise V4Error("некорректный group_id")
                mem = self.conn.execute(
                    "SELECT d.path, COALESCE(o.effective_size,d.raw_size), "
                    "COALESCE(o.effective_files,d.raw_files), d.mtime_sec, "
                    "o.dir_id FROM search_members sm JOIN dirs d ON "
                    "d.id=sm.object_id LEFT JOIN dir_overrides o ON "
                    "o.dir_id=d.id WHERE sm.group_id=? AND sm.object_type='d'",
                    (gid,)).fetchall()
                self.counters["rows_read"] += len(mem)
                members = []
                for path, esize, efiles, mt, ov in mem:
                    if ov is not None or not visible(path):
                        continue
                    members.append((path, int(esize), int(efiles or 0),
                                    int(mt or 0)))
            elif group_id.startswith("o"):
                try:
                    want_key = bytes.fromhex(group_id[1:])
                except ValueError:
                    raise V4Error("некорректный group_id")
                groups = self._override_dir_groups(mode, params, visible)
                members = []
                for og in groups:
                    if og["key"] == want_key:
                        members = list(og["members"])
                        break
            else:
                raise V4Error("группа не найдена")
            members.sort(key=lambda m: m[0])
            if use_hash or want_hash:
                buckets = self._hash_members("dir", members, params, excluded_fn)
                if want_hash:
                    members = [m for h, b in buckets if h == want_hash for m in b]
                else:
                    members = [m for h, b in buckets for m in b]
            return "dir", members

    def _raw_group_count(self, conn, kind, mode, key):
        if kind == "file":
            if mode == MODE_F1:
                sql = ("SELECT COUNT(*) FROM files "
                       "INDEXED BY ix_files_size_name_mtime "
                       "WHERE size=? AND name=?")
                args = (key[0], key[1])
            else:
                sql = ("SELECT COUNT(*) FROM files "
                       "INDEXED BY ix_files_size_name_mtime "
                       "WHERE size=? AND name=? AND mtime_sec=?")
                args = (key[0], key[1], key[2])
            return int(conn.execute(sql, args).fetchone()[0] or 0)
        if mode == MODE_D1:
            sql = ("SELECT COUNT(*) FROM dirs "
                   "INDEXED BY ix_dirs_raw_size_name_dsig "
                   "WHERE raw_size=? AND name=?")
            args = (key[0], key[1])
        elif mode == MODE_D2:
            sql = ("SELECT COUNT(*) FROM dirs "
                   "INDEXED BY ix_dirs_raw_size_name_dsig "
                   "WHERE raw_size=? AND name=? AND raw_dsig=?")
            args = (key[0], key[1], sqlite3.Binary(key[2]))
        elif mode == MODE_D3:
            sql = ("SELECT COUNT(*) FROM dirs INDEXED BY ix_dirs_nsig "
                   "WHERE raw_size=? AND raw_nsig=?")
            args = (key[0], sqlite3.Binary(key[1]))
        else:
            sql = ("SELECT COUNT(*) FROM dirs INDEXED BY ix_dirs_dsig "
                   "WHERE raw_size=? AND raw_dsig=?")
            args = (key[0], sqlite3.Binary(key[1]))
        return int(conn.execute(sql, args).fetchone()[0] or 0)

    def get_group_members(self, search_id, group_id, cursor=None, limit=100,
                          cancel=None):
        s = self.get_search(search_id)
        if not s:
            raise V4Error("поиск не найден")
        limit = max(1, min(int(limit), 500))
        off = 0
        if cursor:
            try:
                off = int(cursor)
            except (TypeError, ValueError):
                raise V4Error("некорректный курсор")
        vm = self.verified_meta(search_id)
        if vm and vm["state"] == "done" and group_id.startswith("v"):
            try:
                seq = int(group_id[1:])
            except ValueError:
                raise V4Error("некорректный group_id")
            with self._lock:
                r = self.conn.execute(
                    "SELECT group_json FROM verified_groups WHERE search_id=? "
                    "AND kind='result' AND seq=?", (search_id, seq)).fetchone()
            if not r:
                raise V4Error("группа не найдена")
            g = json.loads(r[0])
            key = "files" if s["kind"] == "file" else "members"
            arr = g.get("all_files") if s["kind"] == "file" and g.get("all_files") is not None else g.get(key) or []
            total = len(arr)
            part = arr[off:off + limit]
            has_more = off + limit < total
            return {"members": part, "count": total, "has_more": has_more,
                    "next_cursor": str(off + limit) if has_more else None}
        params = s["params"]
        kind = s["kind"]
        base_id = group_id.split("|", 1)[0]
        want_hash = "|" in group_id
        dec = self._decode_stream_gid(base_id)
        if (dec is not None and not want_hash and
                not bool(params.get("use_hash"))):
            prefix, mode, key = dec
            if kind == "file" and mode not in (MODE_F1, MODE_F2):
                raise V4Error("некорректный group_id")
            if kind == "dir" and mode not in (MODE_D1, MODE_D2,
                                              MODE_D3, MODE_D4):
                raise V4Error("некорректный group_id")
            override = prefix == "o"
            conn, owned = self._open_search_conn(False)
            try:
                ctx = self._stream_context(kind, params, conn)
                if not ctx["sources"]:
                    total = 0
                    part = []
                    has_more = False
                elif kind == "file" and ctx["trivial_visible"] and not override:
                    # быстрый путь: видимы все, override отсутствуют
                    total = self._raw_group_count(conn, kind, mode, key)
                    if off >= total:
                        part = []
                        has_more = False
                    else:
                        sql, args = self._raw_member_sql(kind, mode, key)
                        rows = conn.execute(
                            sql + " LIMIT ? OFFSET ?",
                            tuple(args) + (int(limit), int(off))).fetchall()
                        part = [
                            (row[0], int(row[1] or 0), int(row[2] or 0),
                             None, None, row[3], row[4]) for row in rows]
                        has_more = off + limit < total
                else:
                    total = 0
                    want_lo = int(off)
                    want_hi = int(off) + int(limit)
                    part = []
                    containment_cache = {} if kind == "dir" else None
                    for m in self._iter_visible_members(
                            conn, kind, mode, key, override, ctx,
                            cancel=cancel):
                        if cancel is not None and cancel():
                            raise IndexCancelled()
                        if kind == "dir" and self._dir_path_nested_confirmed(
                                conn, mode, m[0], ctx, containment_cache,
                                cancel):
                            continue
                        if want_lo <= total < want_hi:
                            part.append(m)
                        total += 1
                    has_more = off + limit < total
            finally:
                if owned:
                    conn.close()
            if kind == "file":
                out = [{"path": m[0], "size": m[1], "mtime": m[2]}
                       for m in part]
            else:
                out = [{"path": m[0], "size": m[1], "files": m[2],
                        "mtime": m[3]} for m in part]
            return {"members": out, "count": total, "has_more": has_more,
                    "next_cursor": str(off + limit) if has_more else None}
        kind, members = self._resolve_group_members(s, group_id)
        with self._lock:
            if self._pending_writes:
                self._commit()
        total = len(members)
        part = members[off:off + limit]
        if kind == "file":
            out = [{"path": m[0], "size": m[1], "mtime": m[2]} for m in part]
        else:
            out = [{"path": m[0], "size": m[1], "files": m[2],
                    "mtime": m[3]} for m in part]
        has_more = off + limit < total
        return {"members": out, "count": total, "has_more": has_more,
                "next_cursor": str(off + limit) if has_more else None}

    def search_page(self, search_id, cursor=None, limit=50, allow_stale=False,
                    full_members=False, cancel=None):
        t0 = time.perf_counter() if self._metrics_enabled else 0.0
        s = self.get_search(search_id)
        if not s:
            raise V4Error("поиск не найден")
        params = s["params"]
        if not allow_stale and (
                s["data_generation"] != self.data_generation() or
                s["scope_generation"] != self.scope_generation()):
            raise V4Error("результат поиска устарел — выполните поиск заново")
        limit = max(1, min(int(limit), 200))
        vm = self.verified_meta(search_id)
        if vm and vm["state"] == "done":
            page = self._verified_page(search_id, s["kind"], cursor, limit,
                                       full_members)
        else:
            use_hash = bool(params.get("use_hash"))
            conn, owned = self._open_search_conn(use_hash)
            try:
                page = self._page_streaming(
                    s["kind"], params, cursor, limit, full_members, conn,
                    cancel=cancel)
            finally:
                if owned:
                    conn.close()
            if not full_members:
                page["groups"] = [self._slice_group(g, s["kind"], False)
                                  for g in page["groups"]]
        with self._lock:
            if self._pending_writes:
                self._commit()
        if self._metrics_enabled:
            self.counters["time_search"] += time.perf_counter() - t0
            self.counters["search_pages"] += 1
        return page

    def search_totals(self, search_id):
        """Точные итоги поиска с кэшированием в searches.totals.

        Повторный запрос итогов не перечитывает весь результат; при
        изменении данных/области или после verify кэш сбрасывается.
        """
        t0 = time.perf_counter() if self._metrics_enabled else 0.0
        s = self.get_search(search_id)
        if not s:
            raise V4Error("поиск не найден")
        if (s["data_generation"] != self.data_generation() or
                s["scope_generation"] != self.scope_generation()):
            raise V4Error("результат поиска устарел — выполните поиск заново")
        if s["totals_state"] == "done" and isinstance(s["totals"], dict):
            if self._metrics_enabled:
                self.counters["time_search"] += time.perf_counter() - t0
                self.counters["search_totals_cached"] = \
                    self.counters.get("search_totals_cached", 0) + 1
            return s["totals"]
        out = self._search_totals_fast(s)
        if out is None:
            total_groups = 0
            files_total = 0
            dirs_total = 0
            wasted = 0
            cursor = None
            # один read-only коннект на весь явный подсчёт итогов, без
            # повторного открытия соединения на каждую порцию групп
            conn, owned = self._open_search_conn(
                bool(s["params"].get("use_hash")))
            try:
                while True:
                    page = self._page_streaming(
                        s["kind"], s["params"], cursor, 200, False, conn)
                    for g in page["groups"]:
                        total_groups += 1
                        if "files" in g:
                            files_total += g["count"]
                            wasted += g["size"] * max(0, g["count"] - 1)
                        else:
                            dirs_total += g["count"]
                    if not page["has_more"]:
                        break
                    cursor = page["next_cursor"]
            finally:
                if owned:
                    conn.close()
            out = {"groups": total_groups, "files_total": files_total,
                   "dirs_total": dirs_total, "wasted_bytes": wasted}
        with self._lock:
            self._exec_count(
                "UPDATE searches SET totals_state='done', totals=?, "
                "updated_at=? WHERE id=?",
                (json.dumps(out, ensure_ascii=False), time.time(), search_id))
            self._commit()
        if self._metrics_enabled:
            self.counters["search_totals_computed"] += 1
            self.counters["time_search"] += time.perf_counter() - t0
            self.counters["time_search_totals"] = self.counters.get(
                "time_search_totals", 0.0) + (time.perf_counter() - t0)
        return out

    def _search_totals_fast(self, s):
        """Итоги без обхода результата доступны только для уже
        проверенного search_id (сводка verify). Обычный поиск потоковый и
        не зависит от материализованных search_groups."""
        vm = self.verified_meta(s["id"])
        if vm and vm["state"] == "done" and isinstance(vm.get("summary"), dict):
            sm = vm["summary"]
            return {
                "groups": int(sm.get("group_count") or 0),
                "files_total": int(sm.get("files_total") or 0),
                "dirs_total": int(sm.get("dirs_total") or 0),
                "wasted_bytes": int(sm.get("wasted_bytes") or 0),
            }
        return None

    @staticmethod
    def _groups_status_conn(conn):
        def meta(key, default=0):
            r = conn.execute(
                "SELECT value FROM schema_meta WHERE key=?", (key,)).fetchone()
            if not r:
                return default
            try:
                return int(r[0])
            except (TypeError, ValueError):
                return default

        r = conn.execute(
            "SELECT value FROM schema_meta WHERE key='groups_ready'").fetchone()
        ready = bool(r and str(r[0]) == "1")
        n = conn.execute("SELECT COUNT(*) FROM search_groups").fetchone()[0]
        dg = meta("data_generation", 0)
        sg = meta("scope_generation", 0)
        return {"ready": ready, "groups": int(n),
                "data_generation": dg, "scope_generation": sg,
                "built_data_generation": meta(
                    "groups_built_data_generation", -1),
                "built_scope_generation": meta(
                    "groups_built_scope_generation", -1)}

    def groups_status(self):
        return self._read_ro(self._groups_status_conn)

    # ------------------------------------------------------------------
    # совместимый слой пользовательских данных и перемещения
    # ------------------------------------------------------------------

    def get_setting(self, key):
        with self._lock:
            r = self.conn.execute(
                "SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
        if not r:
            return None
        try:
            return json.loads(r[0])
        except (TypeError, ValueError):
            return None

    def save_setting(self, key, obj):
        with self._lock:
            self._exec_count(
                "INSERT INTO settings(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, json.dumps(obj, ensure_ascii=False)))
            self._commit()

    def save_paused(self, tab, kind, params, payload):
        with self._lock:
            self._exec_count(
                "INSERT OR REPLACE INTO paused_jobs(tab, kind, params, "
                "payload, created) VALUES (?,?,?,?,?)",
                (tab, kind, json.dumps(params, ensure_ascii=False),
                 json.dumps(payload, ensure_ascii=False), time.time()))
            self._commit()

    def get_paused(self, tab):
        with self._lock:
            r = self.conn.execute(
                "SELECT kind, params, payload, created FROM paused_jobs "
                "WHERE tab = ?", (tab,)).fetchone()
        if not r:
            return None
        try:
            return {"kind": r[0], "params": json.loads(r[1]),
                    "payload": json.loads(r[2]), "created": r[3]}
        except (TypeError, ValueError):
            return None

    def delete_paused(self, tab):
        with self._lock:
            self._exec_count("DELETE FROM paused_jobs WHERE tab = ?", (tab,))
            self._commit()

    def history_add(self, ev):
        with self._lock:
            self._exec_count(
                "INSERT INTO move_history (ts, batch_id, status, item_type, "
                "source_path, dest_path, originals, warnings, reason, "
                "source_root, export_id, row_id, log_written) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (ev.get("ts"), ev.get("batch_id"), ev.get("status"),
                 ev.get("item_type"), ev.get("source_path"),
                 ev.get("dest_path"),
                 json.dumps(ev.get("originals") or [], ensure_ascii=False),
                 json.dumps(ev.get("warnings") or [], ensure_ascii=False),
                 ev.get("reason"), ev.get("source_root"), ev.get("export_id"),
                 ev.get("row_id"), 1 if ev.get("log_written") else 0))
            self._commit()

    def history_list(self, limit=2000):
        with self._lock:
            rows = self.conn.execute(
                "SELECT id, ts, batch_id, status, item_type, source_path, "
                "dest_path, originals, warnings, reason, source_root, export_id, "
                "row_id, log_written FROM move_history ORDER BY id DESC "
                "LIMIT ?", (int(limit),)).fetchall()
        out = []
        for r in rows:
            try:
                originals = json.loads(r[7]) if r[7] else []
            except (TypeError, ValueError):
                originals = []
            try:
                warnings = json.loads(r[8]) if r[8] else []
            except (TypeError, ValueError):
                warnings = []
            out.append({
                "id": r[0], "ts": r[1], "batch_id": r[2], "status": r[3],
                "item_type": r[4], "source_path": r[5], "dest_path": r[6],
                "originals": originals, "warnings": warnings,
                "reason": r[9], "source_root": r[10], "export_id": r[11],
                "row_id": r[12], "log_written": bool(r[13]),
            })
        return out

    def history_has_moved(self, batch_id, source_path):
        with self._lock:
            r = self.conn.execute(
                "SELECT 1 FROM move_history WHERE batch_id = ? AND "
                "source_path = ? AND status = 'moved' LIMIT 1",
                (batch_id, source_path)).fetchone()
        return bool(r)

    def move_run_start(self, run_id, batch_id, plan):
        with self._lock:
            self._exec_count(
                "INSERT OR REPLACE INTO move_runs(id, ts, batch_id, plan, "
                "state, finished) VALUES (?,?,?,?,?,NULL)",
                (run_id, time.time(), batch_id,
                 json.dumps(plan, ensure_ascii=False), "running"))
            self._commit()

    def move_run_finish(self, run_id, state="finished"):
        with self._lock:
            self._exec_count(
                "UPDATE move_runs SET state=?, finished=?, plan='{}' WHERE id=?",
                (state, time.time(), run_id))
            self._commit()

    def cleanup_finished_move_plans(self):
        """P2-06: у завершённых партий (в т.ч. перенесённых миграцией)
        тяжёлый JSON плана не храним; running не трогаем."""
        with self._lock:
            self.conn.execute(
                "UPDATE move_runs SET plan='{}' "
                "WHERE state != 'running' AND plan IS NOT NULL "
                "AND plan != '{}'")
            self.conn.commit()

    def open_move_runs(self):
        with self._lock:
            rows = self.conn.execute(
                "SELECT id, ts, batch_id, plan FROM move_runs "
                "WHERE state = 'running' ORDER BY ts").fetchall()
        out = []
        for rid, ts, batch_id, raw in rows:
            try:
                plan = json.loads(raw) if raw else {}
            except (TypeError, ValueError):
                plan = {}
            if not isinstance(plan, dict):
                plan = {}
            out.append({"id": rid, "ts": ts, "batch_id": batch_id,
                        "plan": plan})
        return out

    def index_generation(self):
        """Совместимый составной номер версии для снимков/перемещения."""
        return self.data_generation() * 1000000 + self.scope_generation()

    def bump_index_generation(self):
        val = self._bump_data_generation()
        with self._lock:
            self._commit()
        return val

    def file_identities(self, paths):
        items = list(paths)
        out = {}
        with self._lock:
            for i in range(0, len(items), 500):
                part = items[i:i + 500]
                q = ("SELECT path, mtime_ns, ctime_ns, ino, dev FROM files "
                     "WHERE path IN (%s)" % ",".join("?" * len(part)))
                for path, mt, ct, ino, dev in self.conn.execute(q, part):
                    out[path] = {"mtime_ns": mt, "ctime_ns": ct,
                                 "ino": ino, "dev": dev}
        return out

    def get_file(self, path):
        with self._lock:
            r = self.conn.execute(
                "SELECT id, root_id, parent_id, name, path, size, mtime_ns, "
                "mtime_sec, ctime_ns, ino, dev FROM files WHERE path = ?",
                (normalize_path(path),)).fetchone()
            if not r:
                return None
            h = self.conn.execute(
                "SELECT hash, hash_mb, hash_scheme FROM file_hashes "
                "WHERE file_id = ? ORDER BY updated_at DESC LIMIT 1",
                (r[0],)).fetchone()
        return {"id": r[0], "name": r[3], "path": r[4], "size": r[5],
                "mtime": r[7], "mtime_ns": r[6], "ctime_ns": r[8],
                "ino": r[9], "dev": r[10],
                "hash": h[0] if h else None,
                "hash_mb": h[1] if h else None,
                "hash_scheme": h[2] if h else None}

    def apply_removed_paths(self, items, now=None):
        """Точечно удалить перемещённые объекты после move и обновить
        иерархические подписи/активное представление (без обхода NAS).

        Пакетная обработка: 10 000 файлов из папки — несколько запросов на
        выборку/удаление и один пересчёт общего предка, а не 10 000 цепочек
        предков и одиночных UPDATE групп.
        """
        now = now or time.time()
        with self._lock:
            ancestors = set()
            file_ids = set()
            dir_ids = set()

            def add_ancestors(parent_id):
                cur = parent_id
                while cur and cur not in ancestors:
                    ancestors.add(cur)
                    pr = self.conn.execute(
                        "SELECT parent_id FROM dirs WHERE id = ?",
                        (cur,)).fetchone()
                    cur = pr[0] if pr else None

            def chunks(seq, n=400):
                seq = list(seq)
                for i in range(0, len(seq), n):
                    yield seq[i:i + n]

            file_paths = []
            for path, kind in items:
                norm = normalize_path(path)
                if kind == "dir":
                    row = self.conn.execute(
                        "SELECT id, parent_id FROM dirs WHERE path = ?",
                        (norm,)).fetchone()
                    if not row:
                        continue
                    clause, args = _path_range_sql("path", norm)
                    sub_dirs = [r[0] for r in self.conn.execute(
                        "SELECT id FROM dirs WHERE " + clause,
                        tuple(args)).fetchall()]
                    sub_files = [r[0] for r in self.conn.execute(
                        "SELECT id FROM files WHERE " + clause,
                        tuple(args)).fetchall()]
                    dir_ids.update(sub_dirs)
                    file_ids.update(sub_files)
                    add_ancestors(row[1])
                else:
                    file_paths.append(norm)
            for chunk in chunks(file_paths):
                q = ",".join("?" * len(chunk))
                rows = self.conn.execute(
                    "SELECT id, parent_id FROM files WHERE path IN (" + q + ")",
                    tuple(chunk)).fetchall()
                self.counters["rows_read"] += len(rows)
                for fid, pid in rows:
                    file_ids.add(fid)
                    add_ancestors(pid)
            if not file_ids and not dir_ids:
                return
            self._groups_remove_many("f", file_ids)
            self._groups_remove_many("d", dir_ids)
            for chunk in chunks(file_ids):
                q = ",".join("?" * len(chunk))
                args = tuple(chunk)
                self._exec_count(
                    "DELETE FROM file_hashes WHERE file_id IN (" + q + ")",
                    args)
                self._exec_count(
                    "DELETE FROM files WHERE id IN (" + q + ")", args)
            for chunk in chunks(dir_ids):
                q = ",".join("?" * len(chunk))
                args = tuple(chunk)
                self._exec_count(
                    "DELETE FROM dir_hashes WHERE dir_id IN (" + q + ")",
                    args)
                self._exec_count(
                    "DELETE FROM dirs WHERE id IN (" + q + ")", args)
            ancestors -= dir_ids
            path_by_id = {}
            anc_ids = sorted(ancestors)
            for chunk in chunks(anc_ids):
                q = ",".join("?" * len(chunk))
                for did, dpath in self.conn.execute(
                        "SELECT id, path FROM dirs WHERE id IN (" + q + ")",
                        tuple(chunk)).fetchall():
                    path_by_id[did] = dpath
            for did in sorted(path_by_id, reverse=True,
                              key=lambda x: path_by_id[x].count("/")):
                self._recompute_raw_dir(did, gen=None, now=now)
            self._recompute_overrides_locked()
            self._bump_data_generation()
            self._commit()
            try:
                self._maybe_checkpoint(force=True)
            except Exception as _ce:
                self._log("ВНИМАНИЕ: checkpoint после операции: %s" % _ce)

    # ------------------------------------------------------------------
    # совместимость с Handler/старыми helper-интерфейсами
    # ------------------------------------------------------------------

    def list(self, table):
        if table == "sources":
            return [s["path"] for s in self.list_sources(active_only=True)]
        if table == "excludes":
            return self.list_exclusions()
        return []

    def add(self, table, path):
        if table == "sources":
            self.add_source(path)
            return True
        if table == "excludes":
            self.add_exclusion(path)
            return True
        return False

    def remove(self, table, path):
        if table == "sources":
            try:
                self.deactivate_source(path)
                return True
            except V4Error:
                return False
        if table == "excludes":
            norm = normalize_path(path)
            existed = bool(self.conn.execute(
                "SELECT 1 FROM exclusions WHERE path = ?", (norm,)).fetchone())
            self.remove_exclusion(norm)
            return existed
        return False

    def clear_dir_hashes(self):
        # v4: точечные override-обновления, глобальная эпоха не нужна
        return None

    def dir_cache_epoch(self):
        return 0

    def index_stats(self):
        with self._lock:
            roots = self.conn.execute(
                "SELECT DISTINCT r.id, r.files_count, r.dirs_count FROM roots r "
                "JOIN sources s ON s.root_id = r.id WHERE s.active = 1"
            ).fetchall()
        return {"files": sum(int(r[1] or 0) for r in roots),
                "dirs": sum(int(r[2] or 0) for r in roots)}

    def index_stats_known(self):
        return True

    @staticmethod
    def _state_bundle_conn(conn):
        sources = [r[0] for r in conn.execute(
            "SELECT path FROM sources WHERE active = 1 ORDER BY id")]
        excludes = [r[0] for r in conn.execute(
            "SELECT path FROM exclusions ORDER BY path")]
        settings = {}
        for key, val in conn.execute("SELECT key, value FROM settings"):
            try:
                settings[key] = json.loads(val)
            except (TypeError, ValueError):
                pass
        drafts = {}
        for tab, kind, params, payload, created in conn.execute(
                "SELECT tab, kind, params, payload, created FROM paused_jobs"):
            try:
                p = json.loads(params) if params else {}
                pay = json.loads(payload) if payload else {}
            except (TypeError, ValueError):
                continue
            ck = pay.get("ckpt") if isinstance(pay, dict) else None
            drafts[tab] = {"kind": kind, "params": p, "created": created,
                           "done": len(ck.get("done", {}))
                           if isinstance(ck, dict) else 0}
        roots = conn.execute(
            "SELECT state, last_scan_at, files_count, dirs_count FROM roots"
        ).fetchall()
        last_walk = max([int(r[1] or 0) for r in roots] or [0]) or None
        walk_inc = any(r[0] in ("BUILDING", "PARTIAL") for r in roots)
        stats = {"files": sum(int(r[2] or 0) for r in roots),
                 "dirs": sum(int(r[3] or 0) for r in roots)}
        row = conn.execute(
            "SELECT value FROM schema_meta WHERE key = 'data_generation'"
        ).fetchone()
        try:
            data_gen = int(row[0]) if row else 0
        except (TypeError, ValueError):
            data_gen = 0
        row = conn.execute(
            "SELECT value FROM schema_meta WHERE key = 'scope_generation'"
        ).fetchone()
        try:
            scope_gen = int(row[0]) if row else 0
        except (TypeError, ValueError):
            scope_gen = 0
        return {"sources": sources, "excludes": excludes,
                "settings": settings, "drafts": drafts, "stats": stats,
                "stats_known": True, "stats_pending": False,
                "last_walk": last_walk, "walk_incomplete": walk_inc,
                "generation": data_gen * 1000000 + scope_gen}

    def _read_ro(self, fn):
        if self._ro_conn is not None:
            try:
                with self._ro_lock:
                    return fn(self._ro_conn)
            except sqlite3.Error:
                # не падаем в очередь писателя: пробуем короткое новое
                # read-only соединение (WAL), но не ждём self._lock
                if self._path is not None:
                    tmp = sqlite3.connect(self._path, timeout=1.0,
                                          check_same_thread=False)
                    try:
                        tmp.execute("PRAGMA query_only=ON")
                        return fn(tmp)
                    finally:
                        tmp.close()
                raise
        with self._lock:
            return fn(self.conn)

    def state_bundle(self):
        return self._read_ro(self._state_bundle_conn)

    def get_dir(self, path):
        norm = normalize_path(path)
        with self._lock:
            r = self.conn.execute(
                "SELECT id, root_id, parent_id, name, path, mtime_ns, "
                "mtime_sec, raw_size, raw_files, read_ok, raw_nsig, raw_dsig "
                "FROM dirs WHERE path = ?", (norm,)).fetchone()
            if not r:
                return None
            did = r[0]
            meta = []
            for nm, sz, mt in self.conn.execute(
                    "SELECT name, size, mtime_sec FROM files WHERE parent_id=? "
                    "ORDER BY name", (did,)).fetchall():
                meta.append([nm, "f", sz, mt or 0])
            for nm, mt in self.conn.execute(
                    "SELECT name, mtime_sec FROM dirs WHERE parent_id=? "
                    "ORDER BY name", (did,)).fetchall():
                meta.append([nm, "d", 0, mt or 0])
            h = self.conn.execute(
                "SELECT hash, hash_mb, hash_scheme FROM dir_hashes WHERE "
                "dir_id = ? ORDER BY updated_at DESC LIMIT 1",
                (did,)).fetchone()
        return {"id": did, "name": r[3], "path": r[4],
                "mtime": r[6], "mtime_ns": r[5], "meta": meta,
                "size": r[7], "count": r[8], "read_ok": r[9],
                "dsig": r[11], "nsig": r[10],
                "hash": h[0] if h else None, "hash_mb": h[1] if h else None,
                "hash_scheme": h[2] if h else None}

    def subtree_sig_index(self, path):
        norm = normalize_path(path)
        with self._lock:
            root = self.conn.execute(
                "SELECT id FROM dirs WHERE path = ?", (norm,)).fetchone()
            if not root:
                return None
            base = norm.rstrip("/")
            out = []
            stack = [root[0]]
            while stack:
                did = stack.pop()
                dr = self.conn.execute(
                    "SELECT path, mtime_sec FROM dirs WHERE id = ?",
                    (did,)).fetchone()
                if not dr:
                    continue
                dpath = dr[0]
                for pth, mt in self.conn.execute(
                        "SELECT path, mtime_sec FROM dirs WHERE parent_id = ?",
                        (did,)).fetchall():
                    rel = pth[len(base) + 1:]
                    out.append((rel, "d", 0, int(mt or 0), 0))
                    ch = self.conn.execute(
                        "SELECT id FROM dirs WHERE path = ?", (pth,)).fetchone()
                    if ch:
                        stack.append(ch[0])
                for pth, size, mt_ns, ct_ns in self.conn.execute(
                        "SELECT path, size, mtime_ns, ctime_ns FROM files "
                        "WHERE parent_id = ?", (did,)).fetchall():
                    rel = pth[len(base) + 1:]
                    out.append((rel, "f", int(size or 0), mt_ns or 0,
                                ct_ns or 0))
            out.sort()
        return out

    def db_size(self):
        if not self._path:
            return 0
        try:
            return os.path.getsize(self._path)
        except OSError:
            return 0

    def wal_size(self):
        if not self._path:
            return 0
        try:
            return os.path.getsize(self._path + "-wal")
        except OSError:
            return 0

    def wal_checkpoint(self, mode="PASSIVE"):
        mode = str(mode).upper()
        if mode not in ("PASSIVE", "TRUNCATE"):
            raise ValueError("недопустимый режим checkpoint")
        with self._lock:
            row = self.conn.execute(
                "PRAGMA wal_checkpoint(%s)" % mode).fetchone()
            self.conn.commit()
        return {"busy": int(row[0]) if row else 0,
                "log": int(row[1]) if row else 0,
                "checkpointed": int(row[2]) if row else 0,
                "wal_bytes": self.wal_size()}

    def integrity_check(self, cancel=None):
        with self._lock:
            rows = self.conn.execute("PRAGMA quick_check").fetchall()
        bad = [str(r[0]) for r in rows if r and str(r[0]).lower() != "ok"]
        return ({"status": "corrupt", "detail": "; ".join(bad[:5])}
                if bad else {"status": "ok"})

    def search_indexes_status(self):
        return {"ready": True, "present": [], "missing": [],
                "total": 0}

    def refresh_stats(self, sources=None, cancel=None):
        # v4 считает активные счётчики по roots без полного COUNT
        return self.index_stats()

    def zero_stats(self):
        with self._lock:
            self._exec_count("UPDATE roots SET files_count=0, dirs_count=0")
            self._commit()

    def clear_index(self):
        """Явная очистка физического индекса: источники/исключения/история
        сохраняются, корни переводятся в NEW."""
        with self._lock:
            self._exec_count("DELETE FROM file_hashes")
            self._exec_count("DELETE FROM dir_hashes")
            self._dir_hashes_exist = False
            self._exec_count("DELETE FROM search_members")
            self._exec_count("DELETE FROM search_groups")
            self._exec_count("DELETE FROM dir_overrides")
            self._exec_count("DELETE FROM files")
            self._exec_count("DELETE FROM dirs")
            self._exec_count(
                "UPDATE roots SET state='NEW', files_count=0, dirs_count=0, "
                "last_scan_at=NULL, updated_at=?", (time.time(),))
            self._bump_data_generation()
            self._bump_scope_generation()
            self._commit()

    def invalidate_ancestors(self, path):
        """Совместимость для hash/verify: пересчитать предков файла."""
        with self._lock:
            r = self.conn.execute(
                "SELECT parent_id FROM files WHERE path = ?",
                (normalize_path(path),)).fetchone()
            if not r or not r[0]:
                return
            cur = r[0]
            while cur:
                self._recompute_raw_dir(cur, gen=None, now=time.time())
                pr = self.conn.execute(
                    "SELECT parent_id FROM dirs WHERE id = ?", (cur,)).fetchone()
                cur = pr[0] if pr else None
            self._recompute_overrides_locked()
            self._bump_data_generation()
            self._commit()

    def refresh_agg_chain(self, dirpath):
        self.invalidate_ancestors(os.path.join(normalize_path(dirpath), "x"))

    def set_file_hash(self, path, h, mb, now):
        with self._lock:
            r = self.conn.execute(
                "SELECT id, size, mtime_ns, ctime_ns, dev, ino FROM files "
                "WHERE path = ?", (normalize_path(path),)).fetchone()
            if not r:
                return
            self._exec_count(
                "INSERT INTO file_hashes(file_id, hash_scheme, hash_mb, size, "
                "mtime_ns, ctime_ns, dev, ino, hash, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(file_id, "
                "hash_scheme, hash_mb) DO UPDATE SET size=excluded.size, "
                "mtime_ns=excluded.mtime_ns, ctime_ns=excluded.ctime_ns, "
                "dev=excluded.dev, ino=excluded.ino, hash=excluded.hash, "
                "updated_at=excluded.updated_at",
                (r[0], "sample3-v1", int(mb), r[1], r[2], r[3], r[4], r[5],
                 h, now))
            self._commit()

    def fill_identity(self, path, ctime_ns, ino, dev):
        with self._lock:
            self._exec_count(
                "UPDATE files SET ctime_ns=?, ino=?, dev=? WHERE path=?",
                (ctime_ns, ino, dev, normalize_path(path)))
            self._commit()

    def set_dir_hash(self, path, h, mb, now):
        with self._lock:
            r = self.conn.execute(
                "SELECT id FROM dirs WHERE path = ?", (normalize_path(path),)
            ).fetchone()
            if not r:
                return
            self._exec_count(
                "INSERT INTO dir_hashes(dir_id, hash_scheme, hash_mb, hash, "
                "updated_at) VALUES (?,?,?,?,?) ON CONFLICT(dir_id, "
                "hash_scheme, hash_mb) DO UPDATE SET hash=excluded.hash, "
                "updated_at=excluded.updated_at",
                (r[0], "sample3-v1", int(mb), h, now))
            self.conn.commit()

    def upsert_file(self, path, name, size, mtime, mtime_ns, now,
                    ctime_ns=None, ino=None, dev=None):
        norm = normalize_path(path)
        with self._lock:
            r = self.conn.execute(
                "SELECT id, parent_id, root_id FROM files WHERE path = ?",
                (norm,)).fetchone()
            if r:
                self._exec_count(
                    "UPDATE files SET name=?, size=?, mtime_ns=?, mtime_sec=?, "
                    "ctime_ns=?, ino=?, dev=?, updated_at=? WHERE id=?",
                    (name, size, mtime_ns, int(mtime), ctime_ns, ino, dev,
                     now, r[0]))
                self._exec_count(
                    "DELETE FROM file_hashes WHERE file_id = ?", (r[0],))
                self._refresh_path_parent_locked(norm, now)
                self._commit()
                return True
            # новый файл внутри проиндексированного каталога
            parent_path = os.path.dirname(norm)
            pr = self.conn.execute(
                "SELECT id, root_id FROM dirs WHERE path = ?",
                (parent_path,)).fetchone()
            if not pr:
                return False
            cur = self._exec_count(
                "INSERT INTO files(root_id, parent_id, name, path, size, "
                "mtime_ns, mtime_sec, ctime_ns, dev, ino, scan_generation, "
                "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,0,?)",
                (pr[1], pr[0], name, norm, size, mtime_ns, int(mtime),
                 ctime_ns, dev, ino, now))
            self._refresh_path_parent_locked(norm, now)
            self._commit()
            return False

    def _refresh_path_parent_locked(self, path, now=None):
        now = now or time.time()
        parent_path = os.path.dirname(normalize_path(path))
        r = self.conn.execute(
            "SELECT id, parent_id FROM dirs WHERE path = ?",
            (parent_path,)).fetchone()
        if not r:
            return
        rid, parent = r[0], r[1]
        chain = [rid]
        cur = parent
        while cur:
            chain.append(cur)
            pr = self.conn.execute(
                "SELECT parent_id FROM dirs WHERE id = ?", (cur,)).fetchone()
            cur = pr[0] if pr else None
        for did in chain:
            self._recompute_raw_dir(did, gen=None, now=now)
        self._recompute_overrides_locked()
        self._bump_data_generation()

    def refresh_path_parent(self, path):
        with self._lock:
            self._refresh_path_parent_locked(path)
            self._commit()

    def index_mutation_seq(self):
        return self.data_generation() * 1000000 + self.scope_generation()

    def delete_file(self, path):
        norm = normalize_path(path)
        with self._lock:
            self.apply_removed_paths([(norm, "file")])

    def drop_path(self, path):
        norm = normalize_path(path)
        with self._lock:
            isdir = self.conn.execute(
                "SELECT 1 FROM dirs WHERE path = ?", (norm,)).fetchone()
            self.apply_removed_paths([(norm, "dir" if isdir else "file")])

    # ------------------------------------------------------------------
    # состояние/диагностика
    # ------------------------------------------------------------------

    def diagnostics(self, exact=False):
        """Подробные метрики для этапа 3 (без тяжёлых COUNT по умолчанию)."""
        with self._lock:
            counters = self.snapshot_counters()
            db_bytes = self.db_size()
            wal_bytes = self.wal_size()
            pag = {}
            for key, sql in (
                    ("page_size", "PRAGMA page_size"),
                    ("page_count", "PRAGMA page_count"),
                    ("freelist_count", "PRAGMA freelist_count"),
                    ("journal_mode", "PRAGMA journal_mode"),
                    ("synchronous", "PRAGMA synchronous"),
                    ("cache_size", "PRAGMA cache_size"),
                    ("wal_autocheckpoint", "PRAGMA wal_autocheckpoint")):
                try:
                    r = self.conn.execute(sql).fetchone()
                    pag[key] = r[0] if r else None
                except sqlite3.Error:
                    pag[key] = None
            if exact:
                counts = {}
                for table in ("roots", "sources", "exclusions", "dirs",
                              "files", "dir_overrides", "search_groups",
                              "search_members", "file_hashes", "dir_hashes",
                              "searches", "verified_groups", "index_jobs"):
                    try:
                        counts[table] = int(self.conn.execute(
                            "SELECT COUNT(*) FROM " + table).fetchone()[0])
                    except sqlite3.Error:
                        counts[table] = None
            else:
                counts = None
        return {
            "db_persistent": self.persistent,
            "db_bytes": db_bytes,
            "wal_bytes": wal_bytes,
            "rss_mb": round(_rss_mb(), 1),
            "peak_rss_mb": counters.get("peak_rss_mb", 0),
            "pragmas": pag,
            "counters": counters,
            "timings": {k: round(v, 4) for k, v in counters.items()
                        if str(k).startswith("time_")},
            "config": {
                "batch_rows": self.batch_rows,
                "batch_seconds": self.batch_seconds,
                "wal_soft_limit": WAL_SOFT_LIMIT,
                "wal_hard_limit": WAL_HARD_LIMIT,
                "sqlite_cache_mb": SQLITE_CACHE_MB,
                "wal_ckpt_interval": WAL_CKPT_INTERVAL,
                "metrics_enabled": self._metrics_enabled,
            },
            "counts_exact": counts,
            "generations": {
                "data": self.data_generation(),
                "scope": self.scope_generation(),
                "scan": self._meta_int("scan_gen", 0),
            },
        }

    def state(self):
        root_cols = ("id", "path", "dev", "ino", "state", "generation",
                     "last_scan_at", "files_count", "dirs_count")

        def read(conn):
            roots = [dict(zip(root_cols, r)) for r in conn.execute(
                "SELECT %s FROM roots ORDER BY id" % ",".join(root_cols))]
            sources = [{"id": r[0], "path": r[1], "root_id": r[2],
                        "active": bool(r[3])} for r in conn.execute(
                "SELECT id, path, root_id, active FROM sources ORDER BY id")]
            exclusions = [r[0] for r in conn.execute(
                "SELECT path FROM exclusions ORDER BY path")]
            jobs = [dict(zip(("id", "kind", "root_id", "scope_path", "state",
                               "phase", "total", "done", "checkpoint", "error",
                               "created_at", "updated_at", "finished_at"), r))
                    for r in conn.execute(
                        "SELECT id, kind, root_id, scope_path, state, phase, "
                        "total, done, checkpoint, error, created_at, "
                        "updated_at, finished_at FROM index_jobs "
                        "ORDER BY id DESC LIMIT 50").fetchall()]
            dg = self._state_meta_int_conn(conn, "data_generation", 0)
            sg = self._state_meta_int_conn(conn, "scope_generation", 0)
            return roots, sources, exclusions, jobs, dg, sg

        roots, sources, exclusions, jobs, dg, sg = self._read_ro(read)
        counters = self.snapshot_counters()
        groups = self._read_ro(self._groups_status_conn)
        return {
            "schema_version": SCHEMA_VERSION,
            "signature_version": SIGNATURE_VERSION,
            "data_generation": dg,
            "scope_generation": sg,
            "roots": roots,
            "sources": sources,
            "exclusions": exclusions,
            "jobs": jobs,
            "groups": groups,
            "counters": counters,
            "timings": {k: round(v, 4) for k, v in counters.items()
                        if str(k).startswith("time_")},
        }

    @staticmethod
    def _state_meta_int_conn(conn, key, default=0):
        r = conn.execute(
            "SELECT value FROM schema_meta WHERE key=?", (key,)).fetchone()
        if not r:
            return default
        try:
            return int(r[0])
        except (TypeError, ValueError):
            return default

    def _init_metric_counters(self):
        for _k in ("fs_scandir", "fs_stat", "fs_open", "rows_read",
                   "rows_affected", "rows_inserted", "rows_updated",
                   "rows_deleted", "sql_commits", "wal_checkpoints",
                   "peak_rss_mb", "time_fs_stat", "time_fs_scandir",
                   "time_sql_write", "time_sql_commit", "time_sql_read",
                   "time_signatures", "time_index_total", "time_index_sql",
                   "time_walk_total", "time_groups",
                   "time_groups_sql", "time_search", "time_search_totals",
                   "time_hash", "time_export", "time_verify",
                   "time_wal_checkpoint", "search_pages",
                   "search_totals_computed", "search_totals_cached",
                   "groups_built", "exports_count", "verify_count"):
            self.counters.setdefault(_k, 0.0 if _k.startswith("time_") else 0)

    def snapshot_counters(self):
        # Не берём self._lock: /api/state должен отвечать и во время
        # длинного SQL писателя (dict(self.counters) — атомарный снимок
        # в CPython; при редкой гонке просто повторим).
        try:
            c = dict(self.counters)
        except RuntimeError:
            c = dict(self.counters)
        c.setdefault("fs_scandir", 0)
        c.setdefault("fs_stat", 0)
        c.setdefault("fs_open", 0)
        c["fs_scandir_calls"] = c.get("fs_scandir", 0)
        c["fs_stat_calls"] = c.get("fs_stat", 0)
        c["fs_open_calls"] = c.get("fs_open", 0)
        return c

    def reset_counters(self):
        with self._lock:
            self.counters.clear()
            self._init_metric_counters()


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS paused_jobs (
    tab TEXT PRIMARY KEY, kind TEXT, params TEXT, payload TEXT, created REAL
);
CREATE TABLE IF NOT EXISTS move_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, batch_id TEXT,
    status TEXT, item_type TEXT, source_path TEXT, dest_path TEXT,
    originals TEXT, warnings TEXT, reason TEXT, source_root TEXT,
    export_id TEXT, row_id TEXT, log_written INTEGER
);
CREATE TABLE IF NOT EXISTS move_runs (
    id TEXT PRIMARY KEY, ts REAL, batch_id TEXT, plan TEXT,
    state TEXT, finished REAL
);
CREATE TABLE IF NOT EXISTS roots (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE,
    dev INTEGER,
    ino INTEGER,
    state TEXT NOT NULL DEFAULT 'NEW',
    generation INTEGER NOT NULL DEFAULT 0,
    last_scan_at REAL,
    files_count INTEGER NOT NULL DEFAULT 0,
    dirs_count INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS sources (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE,
    root_id INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS exclusions (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS dirs (
    id INTEGER PRIMARY KEY,
    root_id INTEGER NOT NULL,
    parent_id INTEGER,
    name TEXT NOT NULL,
    path TEXT NOT NULL UNIQUE,
    mtime_ns INTEGER,
    mtime_sec INTEGER,
    dev INTEGER,
    ino INTEGER,
    raw_size INTEGER NOT NULL DEFAULT 0,
    raw_files INTEGER NOT NULL DEFAULT 0,
    raw_dirs INTEGER NOT NULL DEFAULT 0,
    raw_nsig BLOB,
    raw_dsig BLOB,
    sig_version INTEGER NOT NULL DEFAULT 1,
    read_ok INTEGER NOT NULL DEFAULT 0,
    incomplete_count INTEGER NOT NULL DEFAULT 0,
    scan_generation INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_dirs_parent_name ON dirs(parent_id, name);
CREATE INDEX IF NOT EXISTS ix_dirs_root_path ON dirs(root_id, path);
CREATE INDEX IF NOT EXISTS ix_dirs_name_size ON dirs(name, raw_size);
CREATE INDEX IF NOT EXISTS ix_dirs_nsig ON dirs(raw_size, raw_nsig);
CREATE INDEX IF NOT EXISTS ix_dirs_dsig ON dirs(raw_size, raw_dsig);
-- D1/D2: потоковый поиск по покрывающему индексу (raw_size, name, raw_dsig)
CREATE INDEX IF NOT EXISTS ix_dirs_raw_size_name_dsig
    ON dirs(raw_size, name, raw_dsig);
CREATE TABLE IF NOT EXISTS files (
    id INTEGER PRIMARY KEY,
    root_id INTEGER NOT NULL,
    parent_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    path TEXT NOT NULL UNIQUE,
    size INTEGER NOT NULL,
    mtime_ns INTEGER,
    mtime_sec INTEGER,
    ctime_ns INTEGER,
    dev INTEGER,
    ino INTEGER,
    scan_generation INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ix_files_parent_name ON files(parent_id, name);
CREATE INDEX IF NOT EXISTS ix_files_name_size ON files(name, size);
CREATE INDEX IF NOT EXISTS ix_files_size_name_mtime
    ON files(size, name, mtime_sec);
CREATE INDEX IF NOT EXISTS ix_files_root_path ON files(root_id, path);
CREATE TABLE IF NOT EXISTS dir_overrides (
    dir_id INTEGER PRIMARY KEY,
    effective_size INTEGER NOT NULL,
    effective_files INTEGER NOT NULL,
    effective_dirs INTEGER NOT NULL,
    effective_nsig BLOB,
    effective_dsig BLOB,
    effective_incomplete INTEGER NOT NULL DEFAULT 0,
    scope_generation INTEGER NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS search_groups (
    id INTEGER PRIMARY KEY,
    mode INTEGER NOT NULL,
    size INTEGER NOT NULL,
    comparison_key BLOB NOT NULL,
    member_count INTEGER NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(mode, comparison_key)
);
CREATE INDEX IF NOT EXISTS ix_search_groups_page
    ON search_groups(mode, size DESC, id);
CREATE TABLE IF NOT EXISTS search_members (
    group_id INTEGER NOT NULL,
    object_type TEXT NOT NULL CHECK(object_type IN ('f','d')),
    object_id INTEGER NOT NULL,
    root_id INTEGER NOT NULL,
    PRIMARY KEY(group_id, object_type, object_id)
);
CREATE INDEX IF NOT EXISTS ix_search_members_object
    ON search_members(object_type, object_id);
CREATE TABLE IF NOT EXISTS file_hashes (
    file_id INTEGER NOT NULL,
    hash_scheme TEXT NOT NULL,
    hash_mb INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER,
    ctime_ns INTEGER,
    dev INTEGER,
    ino INTEGER,
    hash TEXT NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(file_id, hash_scheme, hash_mb)
);
CREATE TABLE IF NOT EXISTS dir_hashes (
    dir_id INTEGER NOT NULL,
    hash_scheme TEXT NOT NULL,
    hash_mb INTEGER NOT NULL,
    hash TEXT NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(dir_id, hash_scheme, hash_mb)
);
CREATE TABLE IF NOT EXISTS index_jobs (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    root_id INTEGER,
    scope_path TEXT,
    state TEXT NOT NULL,
    phase TEXT,
    total INTEGER,
    done INTEGER,
    checkpoint TEXT,
    error TEXT,
    message TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    finished_at REAL
);
CREATE TABLE IF NOT EXISTS searches (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    params TEXT NOT NULL,
    data_generation INTEGER NOT NULL,
    scope_generation INTEGER NOT NULL,
    signature_version INTEGER NOT NULL,
    state TEXT NOT NULL,
    totals_state TEXT NOT NULL DEFAULT 'pending',
    totals TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS verified_groups (
    search_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    seq INTEGER NOT NULL,
    group_json TEXT NOT NULL,
    PRIMARY KEY(search_id, kind, seq)
);
CREATE TABLE IF NOT EXISTS verified_meta (
    search_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    summary_json TEXT,
    total_groups INTEGER NOT NULL DEFAULT 0,
    completed_at REAL
);
"""
