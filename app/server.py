#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Поиск дубликатов файлов и каталогов — сервер.

Только стандартная библиотека Python (без внешних зависимостей).
Две ветки поиска («файлы» и «каталоги») с одинаковой логикой:
  1) быстрый поиск: имя + размер + опциональная дата изменения;
  2) расширенная проверка: SHA-256 от первых N МБ каждого файла
     (N задаётся в интерфейсе; для каталогов — по каждому файлу внутри,
     со структурой).

Переменные окружения:
  PORT      — порт HTTP (по умолчанию 9000)
  DB_PATH   — файл базы настроек (по умолчанию /config/dedup.db;
              если недоступен для записи — работа без сохранения)
  LOG_PATH  — файл журнала (по умолчанию dedup.log рядом с БД;
              два файла по 5 МБ с ротацией)
  PUID/PGID/PGIDS — UID/GID/доп. группы, от которых работает процесс
              (переключение происходит на старте, если процесс от root)
"""

import errno
import hashlib
import json
import math
import os
import re
import secrets
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import threading
import time
import traceback
import urllib.request
from collections import deque
from contextlib import contextmanager
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

VERSION = "4.4.1"
SCHEMA_VERSION = 5
HASH_SCHEME = "sample3-v1"
BOOT_ID = secrets.token_hex(8)      # уникален для каждого запуска процесса
ONE_MB = 1024 * 1024
BENCH_CHUNK = 4 * ONE_MB    # блок чтения диагностики полного SHA-256
MAX_GROUP_FILES = 2000      # предел файлов в одной группе выдачи
BROWSE_LIMIT = 1000         # предел каталогов в пикере
TASKS_LIMIT = 50            # сколько задач храним в памяти
MAX_UPLOAD_BYTES = 50 * 1024 * 1024  # = xlsx_io.MAX_FILE_BYTES

APP_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(APP_DIR, "static")
# mtime запущенного файла фиксируется при импорте: подмена файла на диске
# при обновлении не меняет идентичность ещё работающего процесса.
APP_MTIME = int(os.path.getmtime(os.path.join(APP_DIR, "server.py")))
if APP_DIR not in sys.path:
    sys.path.insert(0, APP_DIR)

import move_engine  # noqa: E402
import progress as progress_mod  # noqa: E402
import testdata  # noqa: E402
import xlsx_io  # noqa: E402

MAX_UPLOAD_BYTES = xlsx_io.MAX_FILE_BYTES  # P2-05: единый лимит с импортом


def log(msg):
    line = "[dedup %s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    with _LOG_LOCK:
        global _LOG_SEQ
        _LOG_SEQ += 1
        _LOG_BUF.append((_LOG_SEQ, line))
        if LOG_PATH:
            _log_file(line)
    print(line, flush=True)


# --- журнал (P3): кольцевой буфер для терминальной панели + ротируемый файл ---
_LOG_BUF = deque(maxlen=2000)   # последние 2000 строк — источник /api/logs
_LOG_SEQ = 0
_LOG_LOCK = threading.Lock()
LOG_PATH = None                 # файл журнала; None — не писать (тесты)
_LOG_MAX = 5 * 1024 * 1024      # 5 МБ на файл, два файла (текущий + .1)


def _log_file(line):
    """Ротируемый файл журнала: при >=5 МБ сдвиг в .1. Вызывать под _LOG_LOCK.
    Недоступный файл не должен ронять основной путь — глотаем OSError."""
    try:
        if os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) >= _LOG_MAX:
            try:
                os.replace(LOG_PATH, LOG_PATH + ".1")
            except OSError:
                pass
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def logs_since(seq):
    """Строки журнала с seq > seq и текущий номер — для терминальной панели."""
    with _LOG_LOCK:
        return [ln for s, ln in _LOG_BUF if s > seq], _LOG_SEQ


def rss_mb():
    """Текущий RSS процесса в МБ строкой; '—' если не удалось прочитать.
    /proc/self/status (Linux/NAS) — текущий; fallback — maxrss (macOS: байты,
    Linux: КБ). Для журнала памяти, не для точных замеров."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return "%.0f" % (int(line.split()[1]) / 1024.0)
    except (OSError, ValueError, IndexError):
        pass
    try:
        import resource
        import sys
        r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return "%.0f" % (r / 1048576.0 if sys.platform == "darwin" else r / 1024.0)
    except Exception:
        return "—"


# --- обновление из UI (v2): код живёт в томе, образ замирает ---
# Контейнер запускает launcher.py: если есть <config>/app/current/server.py —
# исполняет его, иначе встроенную копию. Поэтому образ пересобирается один
# раз (launcher), все обновления — кнопкой в «Настройках»: скачать в
# staging → проверить (compile+import) → бэкап кода в prev → swap → execv.
GH_RAW = "https://raw.githubusercontent.com/mdugaev/dedup2/main/app/"
DEFAULT_FILES = ("server.py", "xlsx_io.py", "move_engine.py", "testdata.py",
                 "v4_store.py", "v4_migrate.py", "progress.py",
                 "acceptance_checklist.md",
                 "static/app.js", "static/index.html", "static/style.css")
HB_INTERVAL = 60        # хартбит журнала: строка не реже раза в минуту
WALK_FILE_BATCH = 1000  # пакетная запись файлов обхода в индекс
WALK_CHECK_EVERY = 256  # как часто внутри каталога обновлять прогресс/отмену
RESTART_DELAY = 1.0     # пауза перед execv — дать ответу дойти до клиента
SHUTDOWN_CLOSE_TIMEOUT = 3.0  # максимум ждём закрытия БД при остановке
WAL_SOFT_LIMIT = 256 * ONE_MB   # предупреждение о размере WAL
WAL_HARD_LIMIT = 1024 * ONE_MB  # остановка обхода, если WAL не сбрасывается
WAL_CHECK_INTERVAL = 10.0       # как часто делать inline PASSIVE checkpoint
# Поисковые SQL-индексы (B-tree). Строятся один раз: для новой пустой базы —
# сразу при инициализации схемы; для уже накопленной базы — явной кнопкой
# «Построить индексы поиска» в обслуживании (тяжёлая разовая операция).
# Формат: (имя, таблица, колонки). Колонки подобраны под GROUP BY запросов
# query_file_groups/query_dir_groups: ведущий size даёт range по порогу,
# path в индексе покрывает фильтр активных источников без чтения таблицы.
SEARCH_INDEXES = (
    ("ix_files_search", "files", "size, name, mtime, path"),
    ("ix_dirs_search_name", "dirs", "size, name, path"),
    ("ix_dirs_search_name_date", "dirs",
     "sig_epoch, size, name, dsig, path"),
    ("ix_dirs_search_nsig", "dirs", "sig_epoch, size, nsig, path"),
    ("ix_dirs_search_dsig", "dirs", "sig_epoch, size, dsig, path"),
)
UPDATE_CHECK_TIMEOUT = 120  # секунд на проверку нового кода (compile+import)
_UPDATE_LOCK = threading.Lock()  # одно обновление одновременно


def fetch_url(url, timeout=30, attempts=3):
    """Скачать URL с несколькими попытками при сетевых сбоях."""
    last = None
    for i in range(max(1, int(attempts))):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return r.read()
        except Exception as e:
            last = e
            if i + 1 < attempts:
                time.sleep(0.4 * (i + 1))
    raise last


def update_root():
    base = os.path.dirname(getattr(STORE, "_path", None) or "") or "/config"
    return os.path.join(base, "app")


def _check_code(d):
    """Проверка скачанного кода ДО подмены: py_compile + импорт модуля в
    дочернем процессе. Сломанный или зависший код не станет current:
    общая проверка (compile+import) ограничена UPDATE_CHECK_TIMEOUT секунд."""
    deadline = time.monotonic() + UPDATE_CHECK_TIMEOUT
    py = os.path.join(d, "server.py")

    def remaining(stage):
        left = deadline - time.monotonic()
        if left <= 0:
            raise RuntimeError("проверка нового кода (%s) превысила таймаут %d с"
                               % (stage, UPDATE_CHECK_TIMEOUT))
        return left

    try:
        r = subprocess.run([sys.executable, "-m", "py_compile", py],
                           capture_output=True, timeout=remaining("compile"))
    except subprocess.TimeoutExpired:
        raise RuntimeError("проверка нового кода (compile) превысила таймаут %d с"
                           % UPDATE_CHECK_TIMEOUT)
    if r.returncode != 0:
        raise RuntimeError("compile: %s" % r.stderr.decode("utf-8", "replace")[-400:])
    try:
        r = subprocess.run(
            [sys.executable, "-c",
             "import sys; sys.path.insert(0, %r); import server" % d],
            capture_output=True, timeout=remaining("import"))
    except subprocess.TimeoutExpired:
        raise RuntimeError("проверка нового кода (import) превысила таймаут %d с"
                           % UPDATE_CHECK_TIMEOUT)
    if r.returncode != 0:
        raise RuntimeError("import: %s" % r.stderr.decode("utf-8", "replace")[-400:])


def do_update():
    """Скачать новую версию в staging, проверить, заменить current
    (бэкап кода в prev), вернуть путь к новому server.py. Бэкап — только
    кода: индекс производный, худший случай лечится пересборкой обходом."""
    root = update_root()
    os.makedirs(root, exist_ok=True)
    staging = os.path.join(root, "staging-" + time.strftime("%Y%m%d-%H%M%S")
                           + "-" + secrets.token_hex(3))
    cur = os.path.join(root, "current")
    prev = os.path.join(root, "prev")
    os.makedirs(staging)
    try:
        try:
            manifest = fetch_url(GH_RAW + "FILES").decode("utf-8")
            files = [x.strip() for x in manifest.splitlines() if x.strip()]
        except Exception:
            files = list(DEFAULT_FILES)
            log("update: манифест не получен, список файлов по умолчанию")
        for rel in files:
            dst = os.path.join(staging, rel)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(dst, "wb") as f:
                f.write(fetch_url(GH_RAW + rel))
            log("update: скачан %s" % rel)
        _check_code(staging)
        log("update: код проверен (compile+import)")
        moved_cur = False
        if os.path.isdir(cur):
            if os.path.isdir(prev):
                shutil.rmtree(prev)
            os.replace(cur, prev)
            moved_cur = True
            log("update: бэкап прежнего кода в prev")
        try:
            os.replace(staging, cur)
        except BaseException:
            if moved_cur and not os.path.exists(cur) and os.path.isdir(prev):
                try:
                    os.replace(prev, cur)
                    log("update: откат — прежний код возвращён в current")
                except OSError as re:
                    log("update: не удалось вернуть prev в current: %s" % re)
            raise
        log("update: новый код — current")
        return os.path.join(cur, "server.py")
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def _release_update_lock():
    try:
        _UPDATE_LOCK.release()
    except RuntimeError:
        pass


def restart_into(path, on_fail=None):
    """Перезапуск на месте: execv нового server.py.
    Закрытие SQLite намеренно НЕ выполняется синхронно: checkpoint WAL
    после огромного обхода способен блокироваться на минуты (и держать
    замок БД, из-за чего старый процесс перестаёт отвечать на /api/state).
    WAL crash-safe: дескрипторы закроются при execv, новый процесс
    восстановит журнал при открытии базы. Если execv не удался (или
    вернулся в тестовом окружении), блокировка обновления снимается,
    чтобы кнопку можно было нажать снова."""
    def _go():
        try:
            log("update: execv %s" % path)
            os.execv(sys.executable, [sys.executable, path])
        except BaseException as e:
            log("update: ошибка перезапуска: %s: %s" % (type(e).__name__, e))
        finally:
            if on_fail:
                on_fail()
    try:
        threading.Timer(RESTART_DELAY, _go).start()
    except BaseException:
        if on_fail:
            on_fail()
        raise


def _close_store_best_effort(timeout=None):
    """Попытаться закрыть БД не дольше timeout секунд. Возвращает True,
    если закрытие успело завершиться; при зависании (большой WAL на
    медленном диске/занятый замок) не блокируем остановку процесса — WAL
    восстановится при следующем старте."""
    if timeout is None:
        timeout = SHUTDOWN_CLOSE_TIMEOUT
    th = threading.Thread(target=STORE.close, daemon=True, name="store-close")
    try:
        th.start()
        th.join(timeout)
    except Exception as e:
        log("ВНИМАНИЕ: не удалось запустить закрытие БД: %s" % e)
        return False
    if th.is_alive():
        log("ВНИМАНИЕ: закрытие БД не завершилось за %.1f с — "
            "останавливаюсь без checkpoint (WAL восстановится при старте)"
            % timeout)
        return False
    return True


class Cancelled(Exception):
    pass


class Paused(Exception):
    """Задача приостановлена; ckpt — состояние для продолжения."""

    def __init__(self, ckpt):
        super().__init__("paused")
        self.ckpt = ckpt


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

def _parent_of(path):
    """H9: ключ родителя для индексируемого поиска детей; root — NULL
    (дети корня имеют parent_path "/")."""
    p = os.path.dirname(path)
    return p if p != path else None


def scope_sql(sources, column="path"):
    """SQL-условие «путь принадлежит одному из активных источников» через
    диапазоны по индексу path (BINARY): строки старых/отключённых
    источников не читаются запросом. Возвращает (clause, args)."""
    if not sources:
        return "1=0", []
    parts = []
    args = []
    for s in sources:
        root = str(s).rstrip("/")
        if not root:
            parts.append("(%s >= '/' AND %s < '0')" % (column, column))
        else:
            parts.append("(%s = ? OR (%s >= ? AND %s < ?))"
                         % (column, column, column))
            args.extend([root, root + "/", root + "0"])
    return "(" + " OR ".join(parts) + ")", args


def _path_in_root(path, root):
    root = str(root).rstrip("/")
    if root == "":
        return path == "/" or path.startswith("/")
    return path == root or path.startswith(root + "/")


def disjoint_sources(sources):
    """Нормализовать активные источники в непересекающиеся корни:
    вложенный источник не суммируется дважды, если уже покрыт родителем."""
    cleaned = sorted({str(x).rstrip("/") or "/" for x in sources},
                     key=lambda x: (x != "/", len(x), x))
    out = []
    for s in cleaned:
        if any(_path_in_root(s, r) for r in out):
            continue
        out.append(s)
    return out


class Store:
    def __init__(self, path):
        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._stats_refreshing = False
        self._stats_dirty = False
        self._stats_epoch = 0
        self.persistent = True
        self._conn = None
        self._path = None
        self._stats = None  # совместимость; счётчики теперь в source_counts
        self._ro_conn = None
        self._ro_lock = threading.Lock()
        self._gen = None     # глобальная версия индекса (P1-03)
        self._dir_epoch = None  # эпоха кэшей хэшей/подписей каталогов (M5)
        self._mut = 0        # счётчик мутаций индекса в процессе
        self._db_check = None  # проверка целостности после аварии (startup_db_check)
        try:
            d = os.path.dirname(path)
            if d:
                os.makedirs(d, exist_ok=True)
            self._conn = sqlite3.connect(path, check_same_thread=False,
                                         timeout=30)
            self._conn.execute("PRAGMA busy_timeout=30000")
            # поисковые GROUP BY и построение индексов: 64 МБ кэша вместо
            # стандартных 2 МБ — меньше случайных чтений с HDD NAS
            self._conn.execute("PRAGMA cache_size=-65536")
            self._path = path
            # производительность: WAL + synchronous=NORMAL убирают fsync
            # на каждый коммит (обход 3000+ файлов с commit на вставку
            # занимал минуты на медленных дисках); при падении процесса
            # записанные транзакции не теряются, при потере питания —
            # последние транзакции могут не дойти до диска
            try:
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
            except sqlite3.Error as e:
                log("ВНИМАНИЕ: не удалось включить WAL: %s" % e)
            if self._conn.execute("PRAGMA user_version").fetchone()[0] \
                    < SCHEMA_VERSION:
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
                        "CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, name TEXT, "
                        "size INTEGER, mtime INTEGER, hash TEXT, hash_mb INTEGER, "
                        "hash_scheme TEXT, updated REAL, "
                        "ctime_ns INTEGER, ino INTEGER, dev INTEGER)")
                    self._conn.execute(
                        "CREATE INDEX IF NOT EXISTS ix_files_name ON files (name, size)")
                    self._conn.execute(
                        "CREATE TABLE IF NOT EXISTS dirs (path TEXT PRIMARY KEY, name TEXT, "
                        "size INTEGER, count INTEGER, mtime INTEGER, meta TEXT, "
                        "hash TEXT, hash_mb INTEGER, hash_scheme TEXT, updated REAL, read_ok INTEGER, "
                        "hash_epoch INTEGER NOT NULL DEFAULT 0, sig_epoch INTEGER NOT NULL DEFAULT 0)")
                    self._conn.execute(
                        "CREATE INDEX IF NOT EXISTS ix_dirs_name ON dirs (name, size)")
                    self._conn.execute(
                        "CREATE TABLE IF NOT EXISTS index_meta (key TEXT PRIMARY KEY, value TEXT)")
                    self._conn.execute(
                        "CREATE TABLE IF NOT EXISTS move_history ("
                        "id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, batch_id TEXT, "
                        "status TEXT, item_type TEXT, source_path TEXT, dest_path TEXT, "
                        "originals TEXT, warnings TEXT, reason TEXT, source_root TEXT, "
                        "export_id TEXT, row_id TEXT, log_written INTEGER)")
                    self._conn.execute(
                        "CREATE TABLE IF NOT EXISTS move_runs ("
                        "id TEXT PRIMARY KEY, ts REAL, batch_id TEXT, plan TEXT, "
                        "state TEXT, finished REAL)")
                    self._conn.execute(
                        "CREATE TABLE IF NOT EXISTS source_counts ("
                        "path TEXT PRIMARY KEY, files INTEGER NOT NULL DEFAULT 0, "
                        "dirs INTEGER NOT NULL DEFAULT 0, "
                        "known INTEGER NOT NULL DEFAULT 1)")
        except (OSError, sqlite3.Error) as e:
            log("ВНИМАНИЕ: база %s недоступна (%s) — настройки не будут сохраняться" % (path, e))
            self._fallback_memory()
        # Защита от повреждённой схемы: если миграцию применить нельзя
        # (битые страницы, чужой файл), деградируем в память, а не падаем —
        # иначе на NAS контейнер ушёл бы в crash-loop и интерфейс не открылся
        try:
            self._ensure_schema()
        except (OSError, sqlite3.Error) as e:
            log("ВНИМАНИЕ: схема базы %s повреждена (%s) — работаем в памяти" % (path, e))
            self._fallback_memory()
        if self.persistent:
            # P2-06: у старых завершённых партий очищаем тяжёлый JSON плана
            try:
                self.cleanup_finished_move_plans()
            except sqlite3.Error as e:
                log("ВНИМАНИЕ: очистка завершённых планов move_runs: %s" % e)
            # короткое read-only соединение для /api/state и быстрых чтений
            # UI: не блокируется длинными SQL писателя и не держит долгих
            # транзакций (WAL-checkpoint не тормозит)
            try:
                ro = sqlite3.connect(self._path, check_same_thread=False,
                                     timeout=5)
                ro.execute("PRAGMA busy_timeout=5000")
                ro.execute("PRAGMA cache_size=-16384")
                ro.execute("PRAGMA query_only=ON")
                self._ro_conn = ro
            except sqlite3.Error as e:
                log("ВНИМАНИЕ: read-only соединение недоступно: %s" % e)
                self._ro_conn = None

    def _fallback_memory(self):
        """Деградация в in-memory: старое соединение (если было) закрыть,
        создать полную схему в памяти. persistent=False — UI покажет плашку
        «настройки не сохраняются»; индекс пересоберётся обходом в рамках
        сессии. Вызывается при недоступной БД и при неприменимой схеме —
        приложение обязано остаться живым (без crash-loop на NAS)."""
        try:
            if self._conn is not None:
                self._conn.close()
        except sqlite3.Error:
            pass
        self.persistent = False
        self._path = None
        self._stats = None
        self._stats_refreshing = False
        self._stats_dirty = False
        self._stats_epoch = 0
        self._gen = None
        self._dir_epoch = None
        self._mut = 0
        self._ro_conn = None
        self._db_check = None
        self._conn = sqlite3.connect(":memory:", check_same_thread=False)
        with self._conn:
            self._conn.execute("CREATE TABLE sources (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")
            self._conn.execute("CREATE TABLE excludes (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL)")
            self._conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
            self._conn.execute("CREATE TABLE paused_jobs (tab TEXT PRIMARY KEY, kind TEXT, "
                               "params TEXT, payload TEXT, created REAL)")
            self._conn.execute("CREATE TABLE files (path TEXT PRIMARY KEY, name TEXT, "
                               "size INTEGER, mtime INTEGER, hash TEXT, hash_mb INTEGER, "
                               "hash_scheme TEXT, updated REAL, "
                               "ctime_ns INTEGER, ino INTEGER, dev INTEGER, parent_path TEXT)")
            self._conn.execute("CREATE INDEX ix_files_name ON files (name, size)")
            self._conn.execute("CREATE INDEX ix_files_parent ON files (parent_path)")
            self._conn.execute("CREATE TABLE dirs (path TEXT PRIMARY KEY, name TEXT, "
                               "size INTEGER, count INTEGER, mtime INTEGER, meta TEXT, "
                               "hash TEXT, hash_mb INTEGER, hash_scheme TEXT, updated REAL, read_ok INTEGER, "
                               "hash_epoch INTEGER NOT NULL DEFAULT 0, sig_epoch INTEGER NOT NULL DEFAULT 0, "
                               "dsig TEXT, nsig TEXT, parent_path TEXT)")
            self._conn.execute("CREATE INDEX ix_dirs_name ON dirs (name, size)")
            self._conn.execute("CREATE INDEX ix_dirs_parent ON dirs (parent_path)")
            self._conn.execute("CREATE TABLE index_meta (key TEXT PRIMARY KEY, value TEXT)")
            self._conn.execute(
                "CREATE TABLE move_history ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, batch_id TEXT, "
                "status TEXT, item_type TEXT, source_path TEXT, dest_path TEXT, "
                "originals TEXT, warnings TEXT, reason TEXT, source_root TEXT, "
                "export_id TEXT, row_id TEXT, log_written INTEGER)")
            self._conn.execute(
                "CREATE TABLE move_runs ("
                "id TEXT PRIMARY KEY, ts REAL, batch_id TEXT, plan TEXT, "
                "state TEXT, finished REAL)")
            self._conn.execute(
                "CREATE TABLE source_counts ("
                "path TEXT PRIMARY KEY, files INTEGER NOT NULL DEFAULT 0, "
                "dirs INTEGER NOT NULL DEFAULT 0, "
                "known INTEGER NOT NULL DEFAULT 1)")
        for name, table, cols in SEARCH_INDEXES:
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS %s ON %s (%s)" % (name, table, cols))
        self._create_count_triggers()
        self._conn.execute("PRAGMA user_version = %d" % SCHEMA_VERSION)
        self._conn.commit()

    def _create_count_triggers(self):
        cond = ("{ref}.path = source_counts.path OR "
                "(source_counts.path = '/' AND {ref}.path >= '/' AND "
                "{ref}.path < '0') OR "
                "(source_counts.path != '/' AND {ref}.path >= "
                "source_counts.path || '/' AND {ref}.path < "
                "source_counts.path || '0')")
        for table, field in (("files", "files"), ("dirs", "dirs")):
            for ev, ref, expr in (
                    ("INSERT", "NEW", "%s + 1" % field),
                    ("DELETE", "OLD", "MAX(0, %s - 1)" % field)):
                self._conn.execute(
                    "CREATE TRIGGER IF NOT EXISTS trg_%s_count_%s AFTER %s "
                    "ON %s BEGIN UPDATE source_counts SET %s = %s WHERE %s; "
                    "END"
                    % (table, ev.lower(), ev, table, field, expr,
                       cond.format(ref=ref)))

    def _ensure_schema(self):
        """Идемпотентная миграция: БД, созданной старой версией, могут не
        иметь столбцов dirs.dsig (датовая подпись вложенных элементов, C1),
        dirs.nsig (подпись «имена+размеры без дат» для режима игнорирования
        имён) и files.mtime_ns (субсекундное время для инвалидации хэшей, H6).
        У старых строк значения останутся NULL: dsig — не участвует в
        use_date-группировке до полного переобхода; mtime_ns — при первом
        же обходе проставится, хэши пересчитаются; nsig — дособирается
        один раз из dirs.meta под гейтом user_version (без обращения к диску)."""
        try:
            ver_before = self._conn.execute(
                "PRAGMA user_version").fetchone()[0]
            if ver_before >= SCHEMA_VERSION:
                return
            cols = [r[1] for r in self._conn.execute("PRAGMA table_info(dirs)")]
            if "dsig" not in cols:
                self._conn.execute("ALTER TABLE dirs ADD COLUMN dsig TEXT")
                self._conn.commit()
            if "nsig" not in cols:
                self._conn.execute("ALTER TABLE dirs ADD COLUMN nsig TEXT")
                self._conn.commit()
            fcols = [r[1] for r in self._conn.execute("PRAGMA table_info(files)")]
            if "mtime_ns" not in fcols:
                self._conn.execute("ALTER TABLE files ADD COLUMN mtime_ns INTEGER")
                self._conn.commit()
            # H2/M3: отпечаток состояния файла — ctime и идентичность
            # (ino, dev). Старые строки: NULL → при первом обходе/хэшировании
            # проставятся, хэши с неподтверждённым отпечатком пересчитаются.
            if "ctime_ns" not in fcols:
                self._conn.execute("ALTER TABLE files ADD COLUMN ctime_ns INTEGER")
                self._conn.commit()
            if "ino" not in fcols:
                self._conn.execute("ALTER TABLE files ADD COLUMN ino INTEGER")
                self._conn.commit()
            if "dev" not in fcols:
                self._conn.execute("ALTER TABLE files ADD COLUMN dev INTEGER")
                self._conn.commit()
            if "hash_scheme" not in fcols:
                self._conn.execute("ALTER TABLE files ADD COLUMN hash_scheme TEXT")
                self._conn.commit()
            # C1: полнота чтения поддерева каталога (1 — полностью,
            # 0 — есть непрочитанное; NULL — неизвестно, считается неполным)
            dcols = [r[1] for r in self._conn.execute("PRAGMA table_info(dirs)")]
            if "read_ok" not in dcols:
                self._conn.execute("ALTER TABLE dirs ADD COLUMN read_ok INTEGER")
                self._conn.commit()
            if "hash_scheme" not in dcols:
                self._conn.execute("ALTER TABLE dirs ADD COLUMN hash_scheme TEXT")
                self._conn.commit()
            # эпоха кэшей каталогов: смена excludes не обновляет всю таблицу,
            # а лениво инвалидирует кэши (hash/nsig/dsig)
            if "hash_epoch" not in dcols:
                self._conn.execute(
                    "ALTER TABLE dirs ADD COLUMN hash_epoch INTEGER NOT NULL DEFAULT 0")
                self._conn.commit()
            if "sig_epoch" not in dcols:
                self._conn.execute(
                    "ALTER TABLE dirs ADD COLUMN sig_epoch INTEGER NOT NULL DEFAULT 0")
                self._conn.commit()
            # H9: индексируемый ключ родителя — дети выбираются равенством,
            # без префиксного сканирования всего индекса путей (линейный
            # рост времени обхода с числом каталогов). Root «/» хранит
            # parent_path = NULL; дети корня — parent_path = '/'.
            if "parent_path" not in dcols:
                self._conn.execute("ALTER TABLE dirs ADD COLUMN parent_path TEXT")
            if "parent_path" not in fcols:
                self._conn.execute("ALTER TABLE files ADD COLUMN parent_path TEXT")
                self._conn.commit()
            if self._conn.execute(
                    "SELECT COUNT(*) FROM files WHERE parent_path IS NULL "
                    "AND path != '/'").fetchone()[0] or \
                    self._conn.execute(
                        "SELECT COUNT(*) FROM dirs WHERE parent_path IS NULL "
                        "AND path != '/'").fetchone()[0]:
                self._backfill_parent_path()
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS ix_files_parent "
                "ON files (parent_path)")
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS ix_dirs_parent "
                "ON dirs (parent_path)")
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS move_runs ("
                "id TEXT PRIMARY KEY, ts REAL, batch_id TEXT, plan TEXT, "
                "state TEXT, finished REAL)")
            self._conn.commit()
            ver = self._conn.execute("PRAGMA user_version").fetchone()[0]
            if ver < 1:  # M9: версия схемы (текущая — 2)
                self._conn.execute("PRAGMA user_version = 1")
                self._conn.commit()
            if ver < 2:  # nsig: одноразовый backfill NULL-строк из meta
                self._backfill_nsig()
                self._conn.execute("PRAGMA user_version = 2")
                self._conn.commit()
            # v4: инкрементальные счётчики по источникам, триггеры, индексы
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS source_counts ("
                "path TEXT PRIMARY KEY, files INTEGER NOT NULL DEFAULT 0, "
                "dirs INTEGER NOT NULL DEFAULT 0, "
                "known INTEGER NOT NULL DEFAULT 1)")
            if ver < 4:
                # старые строки индекса не пересчитываем COUNT'ом при старте:
                # счётчики источников помечаются unknown до обхода/пересчёта
                self._conn.execute(
                    "INSERT OR IGNORE INTO source_counts(path, files, dirs, known) "
                    "SELECT path, 0, 0, 0 FROM sources")
            self._create_count_triggers()
            # Новая пустая база: поисковые индексы создаются сразу (это
            # мгновенно). Уже накопленную базу не индексируем скрытно при
            # старте — для неё есть явная кнопка «Построить индексы поиска».
            empty = not self._conn.execute(
                "SELECT 1 FROM files LIMIT 1").fetchone() and \
                not self._conn.execute(
                    "SELECT 1 FROM dirs LIMIT 1").fetchone()
            if empty:
                for name, table, cols in SEARCH_INDEXES:
                    self._conn.execute(
                        "CREATE INDEX IF NOT EXISTS %s ON %s (%s)"
                        % (name, table, cols))
            self._conn.execute("PRAGMA user_version = %d" % SCHEMA_VERSION)
            self._conn.commit()
        except sqlite3.Error as e:
            # не глотаем: __init__ по этой ошибке деградирует в память —
            # БД с битой схемой роняла бы каждый запрос
            log("ВНИМАНИЕ: не удалось применить схему (H6/C1/nsig): %s" % e)
            raise

    def list(self, table):
        with self._lock:
            return [r[0] for r in self._conn.execute("SELECT path FROM %s ORDER BY id" % table)]

    def q(self, sql, args=()):
        with self._lock:
            return self._conn.execute(sql, args).fetchall()

    def q_cancel(self, sql, args=(), cancel=None):
        """Запрос с поддержкой отмены: SQLite progress-handler прерывает
        длинный запрос, если задача отменена."""
        if cancel is None:
            return self.q(sql, args)
        with self._lock:
            self._conn.set_progress_handler(
                lambda: 1 if cancel.is_set() else 0, 10000)
            try:
                return self._conn.execute(sql, args).fetchall()
            except sqlite3.OperationalError:
                if cancel.is_set():
                    raise Cancelled()
                raise
            finally:
                self._conn.set_progress_handler(None, 0)

    def add(self, table, path):
        with self._lock:
            try:
                self._conn.execute("INSERT INTO %s (path) VALUES (?)" % table, (path,))
                if table == "sources":
                    self._conn.execute(
                        "INSERT OR IGNORE INTO source_counts(path, files, dirs, known) "
                        "VALUES (?, 0, 0, 1)", (path,))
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
            try:
                return {"kind": r[0], "params": json.loads(r[1]),
                        "payload": json.loads(r[2]), "created": r[3]}
            except (TypeError, ValueError):
                return None  # M7: повреждённая запись = черновика нет

    def delete_paused(self, tab):
        self._exec("DELETE FROM paused_jobs WHERE tab = ?", (tab,))

    # ---- индекс проиндексированных файлов и каталогов ----

    def upsert_file(self, path, name, size, mtime, mtime_ns, now,
                    ctime_ns=None, ino=None, dev=None):
        """True — существующая строка заменена (состояние изменилось): хэш
        строки обнуляется, хэши каталогов-предков нужно инвалидировать
        (H6: время сравнивается с точностью до наносекунд; H2: отпечаток
        включает ctime/ino/dev — замена содержимого с сохранёнными датой,
        размером и inode-переиспользованием видна). Новая вставка —
        False: meta родителя обновляет сам обход."""
        with self._lock:
            row = self._conn.execute(
                "SELECT size, mtime, mtime_ns, ctime_ns, ino, dev FROM files "
                "WHERE path = ?", (path,)).fetchone()
            if row is not None and row[0] == size and row[1] == mtime \
                    and row[2] == mtime_ns and row[3] == ctime_ns \
                    and row[4] == ino and row[5] == dev:
                return False  # без изменений — хэш сохраняем
            self._conn.execute(
                "INSERT INTO files (path, name, size, mtime, mtime_ns, updated, "
                "ctime_ns, ino, dev, parent_path) VALUES (?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(path) DO UPDATE SET name=excluded.name, "
                "size=excluded.size, mtime=excluded.mtime, "
                "mtime_ns=excluded.mtime_ns, updated=excluded.updated, "
                "ctime_ns=excluded.ctime_ns, ino=excluded.ino, dev=excluded.dev, "
                "parent_path=excluded.parent_path, hash=NULL, hash_mb=NULL, "
                "hash_scheme=NULL",
                (path, name, size, mtime, mtime_ns, now, ctime_ns, ino, dev,
                 _parent_of(path)))
            self._mut += 1
            self._conn.commit()  # M1: каждая мутация долговечна сама по себе
            return row is not None

    def upsert_files_batch(self, items, now):
        """Пакетная запись файлов обхода: один SELECT существующих
        отпечатков на пачку (до 500 путей) и один commit на вызов.
        items — [(path, name, size, mtime, mtime_ns, ctime_ns, ino, dev)].
        Возвращает пути существовавших строк, состояние которых изменилось
        (их предков нужно инвалидировать); новые строки не возвращаются."""
        items = list(items)
        if not items:
            return []
        changed = []
        wrote = False
        with self._lock:
            try:
                for start in range(0, len(items), 500):
                    chunk = items[start:start + 500]
                    paths = [it[0] for it in chunk]
                    sql = ("SELECT path, size, mtime, mtime_ns, ctime_ns, ino, dev "
                           "FROM files WHERE path IN (%s)" % ",".join("?" * len(paths)))
                    existing = {}
                    for row in self._conn.execute(sql, paths):
                        existing[row[0]] = (row[1], row[2], row[3],
                                            row[4], row[5], row[6])
                    rows = []
                    for it in chunk:
                        path, name, size, mtime, mtime_ns, ctime_ns, ino, dev = it
                        old = existing.get(path)
                        if old is not None and old == (size, mtime, mtime_ns,
                                                      ctime_ns, ino, dev):
                            continue  # без изменений — хэш сохраняем
                        if old is not None:
                            changed.append(path)
                        rows.append((path, name, size, mtime, mtime_ns, now,
                                     ctime_ns, ino, dev, _parent_of(path)))
                    if rows:
                        self._conn.executemany(
                            "INSERT INTO files (path, name, size, mtime, "
                            "mtime_ns, updated, ctime_ns, ino, dev, parent_path) "
                            "VALUES (?,?,?,?,?,?,?,?,?,?) "
                            "ON CONFLICT(path) DO UPDATE SET "
                            "name=excluded.name, size=excluded.size, "
                            "mtime=excluded.mtime, mtime_ns=excluded.mtime_ns, "
                            "updated=excluded.updated, ctime_ns=excluded.ctime_ns, "
                            "ino=excluded.ino, dev=excluded.dev, "
                            "parent_path=excluded.parent_path, hash=NULL, "
                            "hash_mb=NULL, hash_scheme=NULL", rows)
                        wrote = True
                if wrote:
                    self._mut += 1
                    self._conn.commit()
            except BaseException:
                try:
                    self._conn.rollback()
                except sqlite3.Error:
                    pass
                raise
        return changed

    def fill_identity(self, path, ctime_ns, ino, dev):
        """Дописать идентичность файла (H2) НЕ трогая хэш — для строк,
        созданных до появления столбцов, когда хэш пересчитан по текущему
        состоянию и его нужно закрепить отпечатком. Это не изменение
        содержимого/состава индекса, версию не увеличиваем."""
        with self._lock:
            self._conn.execute(
                "UPDATE files SET ctime_ns = ?, ino = ?, dev = ? WHERE path = ?",
                (ctime_ns, ino, dev, path))
            self._conn.commit()

    def delete_file(self, path):
        with self._lock:
            cur = self._conn.execute("DELETE FROM files WHERE path = ?", (path,))
            if cur.rowcount > 0:
                self._mut += 1
            self._conn.commit()

    def set_file_hash(self, path, h, mb, now):
        """Запись/обновление кэша хэша неизменённого файла: это не
        изменение состава индекса, поэтому _mut/index_generation не
        меняются (P1-10)."""
        with self._lock:
            self._conn.execute(
                "UPDATE files SET hash = ?, hash_mb = ?, hash_scheme = ?, "
                "updated = ? WHERE path = ?",
                (h, mb, HASH_SCHEME, now, path))
            self._conn.commit()

    def get_file(self, path):
        with self._lock:
            r = self._conn.execute(
                "SELECT name, size, mtime, mtime_ns, hash, hash_mb, "
                "ctime_ns, ino, dev, hash_scheme FROM files WHERE path = ?",
                (path,)).fetchone()
            return {"name": r[0], "size": r[1], "mtime": r[2],
                    "mtime_ns": r[3], "hash": r[4], "hash_mb": r[5],
                    "ctime_ns": r[6], "ino": r[7], "dev": r[8],
                    "hash_scheme": r[9]} if r else None

    def file_identities(self, paths):
        """Пакетно прочитать отпечатки файлов для экспорта (P2-04/P2-03:
        без N+1 SELECT на каждую строку)."""
        items = list(paths)
        out = {}
        with self._lock:
            for i in range(0, len(items), 500):
                part = items[i:i + 500]
                sql = ("SELECT path, mtime_ns, ctime_ns, ino, dev FROM files "
                       "WHERE path IN (%s)" % ",".join("?" * len(part)))
                for path, mtime_ns, ctime_ns, ino, dev in                         self._conn.execute(sql, part):
                    out[path] = {"mtime_ns": mtime_ns, "ctime_ns": ctime_ns,
                                 "ino": ino, "dev": dev}
        return out

    def upsert_dir(self, path, name, mtime, meta, now):
        """True — строка каталога заменена (состав/время изменились):
        её хэш обнулён, а хэши и подписи предков нужно инвалидировать (C3)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT mtime, meta FROM dirs WHERE path = ?", (path,)).fetchone()
            if row and row[0] == mtime and row[1] == meta:
                return False  # состав не изменился — хэш и агрегаты сохраняем
            self._conn.execute(
                "INSERT INTO dirs (path, name, mtime, meta, updated, parent_path) "
                "VALUES (?,?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET "
                "name=excluded.name, mtime=excluded.mtime, meta=excluded.meta, "
                "updated=excluded.updated, parent_path=excluded.parent_path, "
                "size=NULL, count=NULL, hash=NULL, hash_mb=NULL, "
                "hash_scheme=NULL, read_ok=NULL, dsig=NULL, nsig=NULL, "
                "hash_epoch=0, sig_epoch=0",
                (path, name, mtime, meta, now, _parent_of(path)))
            self._mut += 1
            self._conn.commit()
            return True

    def set_dir_dsig(self, path, dsig):
        with self._lock:
            self._conn.execute(
                "UPDATE dirs SET dsig = ?, sig_epoch = ? WHERE path = ?",
                (dsig, self._dir_cache_epoch_locked(), path))
            self._mut += 1
            self._conn.commit()

    def set_dir_nsig(self, path, nsig):
        with self._lock:
            self._conn.execute(
                "UPDATE dirs SET nsig = ?, sig_epoch = ? WHERE path = ?",
                (nsig, self._dir_cache_epoch_locked(), path))
            self._mut += 1
            self._conn.commit()

    def _backfill_parent_path(self):
        """H9: одноразовое заполнение parent_path из path для строк,
        созданных до появления столбца. Root «/» остаётся NULL."""
        for table in ("files", "dirs"):
            for (path,) in self._conn.execute(
                    "SELECT path FROM %s WHERE parent_path IS NULL" % table
            ).fetchall():
                self._conn.execute(
                    "UPDATE %s SET parent_path = ? WHERE path = ?" % table,
                    (_parent_of(path), path))
        self._conn.commit()

    def _backfill_nsig(self):
        """Одноразовый (гейт user_version) расчёт dirs.nsig для строк,
        записанных до появления столбца, из dirs.meta — без обращения к
        диску. Подпись строится снизу вверх: дети раньше родителей (пути
        больше глубины — раньше). Пропавшие/NULL-дети ведут себя как в
        обходе: их поддерево в подпись не входит."""
        rows = self._conn.execute(
            "SELECT path, meta FROM dirs WHERE nsig IS NULL").fetchall()
        rows.sort(key=lambda r: r[0].count("/"), reverse=True)
        nlines = {}
        for path, meta_json in rows:
            try:
                meta = json.loads(meta_json) if meta_json else []
            except (TypeError, ValueError):
                meta = []
            lines = []
            base = path.rstrip("/")
            for name, kind, size, _m in meta:
                pl = "%s\t%s\t%d" % (name, kind, size)
                lines.append("%d\t%s" % (len(pl.encode("utf-8")), pl))
                if kind == "d":
                    cl = nlines.get(base + "/" + name)
                    if cl is not None:
                        for ln in cl:
                            dl = name + "/" + ln
                            lines.append("%d\t%s" % (len(dl.encode("utf-8")), dl))
            lines.sort()
            nlines[path] = lines
            self._conn.execute(
                "UPDATE dirs SET nsig = ? WHERE path = ?",
                (hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest(),
                 path))
        self._conn.commit()

    def invalidate_ancestors(self, path):
        """Сбросить хэши, датовые и безымянные подписи всех каталогов-предков
        path (C3). Изменение потомков на глубине не меняет meta/ctime самого
        предка, но делает его кэш недействительным."""
        with self._lock:
            p = os.path.dirname(path.rstrip("/"))
            while p:
                self._conn.execute(
                    "UPDATE dirs SET hash = NULL, hash_mb = NULL, "
                    "hash_scheme = NULL, dsig = NULL, nsig = NULL WHERE path = ?",
                    (p,))
                nxt = os.path.dirname(p)
                if nxt == p:
                    break
                p = nxt
            self._mut += 1
            self._conn.commit()

    def invalidate_ancestors_batch(self, paths):
        """Пакетная инвалидация предков для нескольких изменённых файлов:
        все уникальные каталоги-предки обновляются одним executemany/commit."""
        anc = set()
        for path in paths:
            p = os.path.dirname(path.rstrip("/"))
            while p:
                anc.add(p)
                nxt = os.path.dirname(p)
                if nxt == p:
                    break
                p = nxt
        if not anc:
            return
        with self._lock:
            self._conn.executemany(
                "UPDATE dirs SET hash = NULL, hash_mb = NULL, "
                "hash_scheme = NULL, dsig = NULL, nsig = NULL WHERE path = ?",
                [(p,) for p in anc])
            self._mut += 1
            self._conn.commit()

    def _rebuild_dir_sig(self, d):
        """H5: восстановление dsig/nsig каталога d из меты индекса
        (снизу вверх по поддереву). Подписи хранятся только хэшами,
        поэтому строки восстанавливаются из meta всех каталогов
        поддерева. Вызывается под _lock (refresh_agg_chain)."""
        def lines(cur, nsig):
            row = self._conn.execute(
                "SELECT meta FROM dirs WHERE path = ?", (cur,)).fetchone()
            if row is None or not row[0]:
                return []
            out = []
            for name, kind, size, m in json.loads(row[0]):
                pl = "%s\t%s\t%d" % (name, kind, size if nsig else m)
                out.append("%d\t%s" % (len(pl.encode("utf-8")), pl))
                if kind == "d":
                    for ln in lines(os.path.join(cur, name), nsig):
                        dl = name + "/" + ln
                        out.append("%d\t%s" % (len(dl.encode("utf-8")), dl))
            out.sort()
            return out

        epoch = self._dir_cache_epoch_locked()
        for nsig in (False, True):
            h = hashlib.sha256(
                "\n".join(lines(d, nsig)).encode("utf-8")).hexdigest()
            self._conn.execute(
                "UPDATE dirs SET %s = ?, sig_epoch = ? WHERE path = ?"
                % ("nsig" if nsig else "dsig"),
                (h, epoch, d))

    def refresh_agg_chain(self, dirpath):
        """Пересчитать size/count предков dirpath по индексу (M10):
        точечная правка не проходит через post-order обход. H5: предки,
        у которых точечная правка сбросила dsig/nsig в NULL, получают
        подписи обратно — иначе поиск с датой/игнорированием имён не
        находил бы их до полного обхода."""
        with self._lock:
            p = os.path.dirname(dirpath.rstrip("/"))
            while p:
                if not self._conn.execute(
                        "SELECT 1 FROM dirs WHERE path = ?", (p,)).fetchone():
                    break  # предка нет в индексе — выше цепочки ничего нет
                r = self._conn.execute(
                    "SELECT COALESCE(SUM(size), 0), COUNT(*) FROM files "
                    "WHERE parent_path = ?", (p,)).fetchone()
                s, c = r
                r = self._conn.execute(
                    "SELECT COALESCE(SUM(size), 0), COALESCE(SUM(count), 0) "
                    "FROM dirs WHERE parent_path = ?", (p,)).fetchone()
                s += r[0]
                c += r[1]
                self._conn.execute(
                    "UPDATE dirs SET size = ?, count = ? WHERE path = ?", (s, c, p))
                if self._conn.execute(
                        "SELECT dsig IS NULL OR nsig IS NULL OR sig_epoch != ? "
                        "FROM dirs WHERE path = ?",
                        (self._dir_cache_epoch_locked(), p)).fetchone()[0]:
                    self._rebuild_dir_sig(p)
                nxt = os.path.dirname(p)
                if nxt == p:
                    break
                p = nxt
            self._mut += 1
            self._conn.commit()

    def set_dir_agg(self, path, size, count):
        with self._lock:
            self._conn.execute(
                "UPDATE dirs SET size = ?, count = ? WHERE path = ?", (size, count, path))
            self._mut += 1
            self._conn.commit()

    def set_dir_hash(self, path, h, mb, now):
        """Запись/обновление кэша хэша неизменённого каталога (P1-10):
        состав индекса не меняется, версию не увеличиваем."""
        with self._lock:
            epoch = self._dir_cache_epoch_locked()
            self._conn.execute(
                "UPDATE dirs SET hash = ?, hash_mb = ?, hash_scheme = ?, "
                "hash_epoch = ?, updated = ? WHERE path = ?",
                (h, mb, HASH_SCHEME, epoch, now, path))
            self._conn.commit()

    def get_dir(self, path):
        with self._lock:
            r = self._conn.execute(
                "SELECT name, size, count, mtime, meta, hash, hash_mb, read_ok, "
                "hash_scheme, hash_epoch FROM dirs WHERE path = ?",
                (path,)).fetchone()
            if not r:
                return None
            hash_ok = r[9] == self._dir_cache_epoch_locked()
            return {"name": r[0], "size": r[1], "count": r[2], "mtime": r[3],
                    "meta": json.loads(r[4]) if r[4] else [],
                    "hash": r[5] if hash_ok else None,
                    "hash_mb": r[6] if hash_ok else None,
                    "read_ok": r[7],
                    "hash_scheme": r[8] if hash_ok else None}

    def set_dir_read_ok(self, path, ok):
        """C1: полнота чтения поддерева (1 — полностью, 0 — есть
        непрочитанное). Обход выставляет при post-order: предок получает 0,
        если хоть один потомок не прочитан."""
        with self._lock:
            self._conn.execute("UPDATE dirs SET read_ok = ? WHERE path = ?",
                               (ok, path))
            self._mut += 1
            self._conn.commit()

    def set_dir_agg_sig(self, path, size, count, dsig, nsig, read_ok):
        """B: один UPDATE + один commit на каталог вместо четырёх
        (agg/dsig/nsig/read_ok) — post-order обход на миллионах каталогов
        делал 4 commit'а на каталог (~6 млн на дерево)."""
        with self._lock:
            self._conn.execute(
                "UPDATE dirs SET size = ?, count = ?, dsig = ?, nsig = ?, "
                "read_ok = ?, sig_epoch = ? WHERE path = ?",
                (size, count, dsig, nsig, read_ok,
                 self._dir_cache_epoch_locked(), path))
            self._mut += 1
            self._conn.commit()

    def get_dir_agg(self, path):
        """B: лёгкий запрос (size, count) без разбора meta — для агрегации
        предка по детям (meta детей для строк подписи не нужна)."""
        with self._lock:
            r = self._conn.execute(
                "SELECT size, count FROM dirs WHERE path = ?", (path,)).fetchone()
            return (r[0], r[1]) if r else None

    def _drop_subtree_locked(self, root):
        """H9: удалить из индекса запись каталога root и всё её содержимое
        по индексирующему ключу parent_path (вместо префиксного сканирования
        всего индекса путей на каждый уровень). Вызывать под _lock."""
        stack = [root]
        while stack:
            cur = stack.pop()
            self._conn.execute("DELETE FROM files WHERE parent_path = ?", (cur,))
            kids = [r[0] for r in self._conn.execute(
                "SELECT path FROM dirs WHERE parent_path = ?", (cur,)).fetchall()]
            stack.extend(kids)
            self._conn.execute("DELETE FROM dirs WHERE path = ?", (cur,))

    def drop_path(self, path):
        """Удалить запись и всё содержимое (рекурсивно) из индекса."""
        with self._lock:
            self._drop_subtree_locked(path)
            self._mut += 1
            self._conn.commit()

    def sweep_dir(self, dirpath, seen_files, seen_dirs, cancel=None):
        """Удалить из индекса записи о непосредственных детях каталога,
        которые в текущем обходе не встретились (только для успешно
        прочитанных каталогов). Удалённые подкаталоги чистятся вместе
        со всем своим содержимым.

        Непосредственный ребёнок: parent_path равен каталогу (H9 —
        индексный ключ, без префиксного сканирования всего индекса
        путей). Инвариант: строка файла существует только под
        проиндексированным родителем (sync_parent в сверке доиндексирует
        родителя), поэтому равенства на каждом уровне достаточно.

        M6: дети выбираются и сравниваются в Python — без «NOT IN (?,…)?»
        из десятков тысяч параметров (лимит SQLite 32766); drop_subtree
        итеративен (глубокая вложенность не переполняет стек).
        Для больших каталогов выборка читается под замком, а сравнение —
        без удержания замка БД; мире set-ы строятся только если в индексе
        уже есть дети; поддерживается отмена."""
        with self._lock:
            rows_f = [r[0] for r in self._conn.execute(
                "SELECT path FROM files WHERE parent_path = ?",
                (dirpath,)).fetchall()]
            rows_d = [r[0] for r in self._conn.execute(
                "SELECT path FROM dirs WHERE parent_path = ?",
                (dirpath,)).fetchall()]
        gone = []
        if rows_f:
            keep_f = set(seen_files)
            for i, p in enumerate(rows_f):
                if cancel is not None and (i & 1023) == 0 and cancel.is_set():
                    raise Cancelled()
                if p not in keep_f:
                    gone.append((p,))
        drop_dirs = []
        if rows_d:
            keep_d = set(seen_dirs)
            for i, gp in enumerate(rows_d):
                if cancel is not None and (i & 1023) == 0 and cancel.is_set():
                    raise Cancelled()
                if gp not in keep_d:
                    drop_dirs.append(gp)
        if not gone and not drop_dirs:
            return 0
        with self._lock:
            if gone:
                self._conn.executemany("DELETE FROM files WHERE path = ?", gone)
            for i, gp in enumerate(drop_dirs):
                if cancel is not None and cancel.is_set():
                    # уже выполненные удаления фиксируем и прерываемся;
                    # индекс помечается неполным, следующий обход достроит
                    self._mut += 1
                    self._conn.commit()
                    raise Cancelled()
                self._drop_subtree_locked(gp)
            self._mut += 1
            self._conn.commit()
            return len(gone)

    def clear_index(self):
        """Очистка индекса в базе батчами: не одна гигантская транзакция,
        WAL ограничен checkpoint'ами; триггеры счётчиков отрабатывают,
        затем source_counts сбрасывается. Файлы на диске не трогаются."""
        with self._lock:
            g = self._gen_locked() + 1
        for table in ("files", "dirs"):
            batches = 0
            while True:
                with self._lock:
                    cur = self._conn.execute(
                        "DELETE FROM %s WHERE path IN (SELECT path FROM %s "
                        "LIMIT 5000)" % (table, table))
                    n = cur.rowcount
                    self._conn.commit()
                    if n == 0:
                        break
                    self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    self._conn.commit()
                batches += 1
                if batches % 20 == 0:
                    log("очистка индекса в базе: %s — удалено ~%d записей"
                        % (table, batches * 5000))
        with self._lock:
            self._conn.execute("DELETE FROM paused_jobs")
            self._conn.execute("DELETE FROM source_counts")
            self._conn.execute(
                "INSERT OR IGNORE INTO source_counts(path, files, dirs, known) "
                "SELECT path, 0, 0, 1 FROM sources")
            self._conn.execute("DELETE FROM index_meta")
            self._gen = g
            self._dir_epoch = None
            self._conn.execute(
                "INSERT OR REPLACE INTO index_meta (key, value) VALUES (?,?)",
                ("index_generation", str(g)))
            self._mut += 1
            self._conn.commit()
            self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            self._conn.commit()

    def _dir_cache_epoch_locked(self):
        if self._dir_epoch is None:
            r = self._conn.execute(
                "SELECT value FROM index_meta WHERE key = 'dir_cache_epoch'"
            ).fetchone()
            try:
                self._dir_epoch = int(r[0]) if r else 0
            except (TypeError, ValueError, OverflowError):
                self._dir_epoch = 0
        return self._dir_epoch

    def dir_cache_epoch(self):
        with self._lock:
            return self._dir_cache_epoch_locked()

    def clear_dir_hashes(self):
        """M5: список исключений изменился — кэши хэшей и подписей каталогов
        могли быть посчитаны с другим набором исключений. Вместо UPDATE всей
        таблицы dirs (на большом индексе блокировал сервер на минуты)
        увеличиваем эпоху кэша O(1); строки со старой эпохой не используются
        в поиске/кэше хэшей до пересчёта."""
        with self._lock:
            g = self._dir_cache_epoch_locked() + 1
            self._dir_epoch = g
            self._conn.execute(
                "INSERT OR REPLACE INTO index_meta (key, value) VALUES (?,?)",
                ("dir_cache_epoch", str(g)))
            self._mut += 1
            self._conn.commit()

    # ---- история перемещений (зеркало !DEDUP-LOG.txt) ----

    def history_add(self, ev):
        with self._lock:
            self._conn.execute(
                "INSERT INTO move_history (ts, batch_id, status, item_type, "
                "source_path, dest_path, originals, warnings, reason, source_root, "
                "export_id, row_id, log_written) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (ev.get("ts"), ev.get("batch_id"), ev.get("status"),
                 ev.get("item_type"), ev.get("source_path"), ev.get("dest_path"),
                 json.dumps(ev.get("originals") or [], ensure_ascii=False),
                 json.dumps(ev.get("warnings") or [], ensure_ascii=False),
                 ev.get("reason"), ev.get("source_root"), ev.get("export_id"),
                 ev.get("row_id"), 1 if ev.get("log_written") else 0))
            self._conn.commit()

    def history_list(self, limit=2000):
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, ts, batch_id, status, item_type, source_path, "
                "dest_path, originals, warnings, reason, source_root, export_id, "
                "row_id, log_written FROM move_history "
                "ORDER BY id DESC LIMIT ?", (int(limit),)).fetchall()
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

    # ---- журнал запусков перемещения (P1-02: восстановление после сбоя) ----

    def move_run_start(self, run_id, batch_id, plan):
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO move_runs "
                "(id, ts, batch_id, plan, state, finished) "
                "VALUES (?,?,?,?,?,NULL)",
                (run_id, time.time(), batch_id,
                 json.dumps(plan, ensure_ascii=False), "running"))
            self._conn.commit()

    def move_run_finish(self, run_id, state="finished"):
        """Завершить партию и освободить тяжёлый план (P2-06): служебные
        поля state/finished остаются, JSON плана больше не нужен."""
        with self._lock:
            self._conn.execute(
                "UPDATE move_runs SET state = ?, finished = ?, plan = '{}' "
                "WHERE id = ?", (state, time.time(), run_id))
            self._conn.commit()

    def cleanup_finished_move_plans(self):
        """Очистить plan у уже завершённых партий (старые версии/после
        обновления); записи истории и незавершённые running не трогаются."""
        with self._lock:
            self._conn.execute(
                "UPDATE move_runs SET plan = '{}' "
                "WHERE state != 'running' AND plan IS NOT NULL AND plan != '{}'")
            self._conn.commit()

    def open_move_runs(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, ts, batch_id, plan FROM move_runs "
                "WHERE state = 'running' ORDER BY ts").fetchall()
        out = []
        for rid, ts, batch_id, plan in rows:
            try:
                plan_d = json.loads(plan) if plan else {}
            except (TypeError, ValueError):
                plan_d = {}
            if not isinstance(plan_d, dict):
                plan_d = {}
            out.append({"id": rid, "ts": ts, "batch_id": batch_id,
                        "plan": plan_d})
        return out

    def history_has_moved(self, batch_id, source_path):
        with self._lock:
            r = self._conn.execute(
                "SELECT 1 FROM move_history WHERE batch_id = ? AND source_path = ? "
                "AND status = 'moved' LIMIT 1", (batch_id, source_path)).fetchone()
            return bool(r)

    def set_meta(self, key, value):
        self._exec("INSERT OR REPLACE INTO index_meta (key, value) VALUES (?,?)",
                   (key, json.dumps(value)))

    def get_meta(self, key):
        with self._lock:
            r = self._conn.execute(
                "SELECT value FROM index_meta WHERE key = ?", (key,)).fetchone()
            return json.loads(r[0]) if r else None

    def _gen_locked(self):
        if self._gen is None:
            r = self._conn.execute(
                "SELECT value FROM index_meta WHERE key = 'index_generation'"
            ).fetchone()
            try:
                self._gen = int(r[0]) if r else 0
            except (TypeError, ValueError, OverflowError):
                self._gen = 0
        return self._gen

    def index_generation(self):
        """P1-03: единая версия индекса. Любое изменение индекса
        увеличивает её; результаты поиска запоминают версию и становятся
        устаревшими, если версия разошлась."""
        with self._lock:
            return self._gen_locked()

    def bump_index_generation(self):
        with self._lock:
            g = self._gen_locked() + 1
            self._gen = g
            self._conn.execute(
                "INSERT OR REPLACE INTO index_meta (key, value) VALUES (?,?)",
                ("index_generation", str(g)))
            self._conn.commit()
            return g

    def index_mutation_seq(self):
        with self._lock:
            return self._mut

    def apply_removed_paths(self, items, now=None):
        """P2-02: убрать перемещённые объекты из индекса и точечно
        обновить родителей (meta/mtime/размеры/подписи) по индексу, без
        повторного рекурсивного обхода диска. items — [(path, kind)]."""
        now = now or time.time()
        with self._lock:
            parents = {}
            for path, kind in items:
                p = str(path).rstrip("/")
                if kind == "dir":
                    self._drop_subtree_locked(p)
                else:
                    self._conn.execute("DELETE FROM files WHERE path = ?", (p,))
                parent = _parent_of(p)
                if parent:
                    parents.setdefault(parent, set()).add(os.path.basename(p))
            affected = set()
            for parent, names in parents.items():
                row = self._conn.execute(
                    "SELECT meta, mtime FROM dirs WHERE path = ?",
                    (parent,)).fetchone()
                if row is None:
                    continue
                try:
                    meta = json.loads(row[0]) if row[0] else []
                except (TypeError, ValueError):
                    meta = []
                newmeta = [e for e in meta
                           if not (isinstance(e, list) and e and e[0] in names)]
                try:
                    pm = int(os.stat(parent).st_mtime)
                except OSError:
                    pm = row[1]
                if newmeta != meta or pm != row[1]:
                    self._conn.execute(
                        "UPDATE dirs SET meta = ?, mtime = ?, updated = ? "
                        "WHERE path = ?",
                        (json.dumps(newmeta, ensure_ascii=False), pm, now, parent))
                    # mtime изменившегося каталога в meta его родителя
                    gp = _parent_of(parent)
                    if gp:
                        grow = self._conn.execute(
                            "SELECT meta FROM dirs WHERE path = ?", (gp,)).fetchone()
                        if grow is not None:
                            try:
                                gmeta = json.loads(grow[0]) if grow[0] else []
                            except (TypeError, ValueError):
                                gmeta = []
                            gname = os.path.basename(parent)
                            changed_g = False
                            for e in gmeta:
                                if (isinstance(e, list) and len(e) >= 4
                                        and e[0] == gname and e[1] == "d"
                                        and e[3] != pm):
                                    e[3] = pm
                                    changed_g = True
                            if changed_g:
                                self._conn.execute(
                                    "UPDATE dirs SET meta = ?, updated = ? "
                                    "WHERE path = ?",
                                    (json.dumps(gmeta, ensure_ascii=False),
                                     now, gp))
                cur = parent
                while cur:
                    if self._conn.execute(
                            "SELECT 1 FROM dirs WHERE path = ?", (cur,)).fetchone():
                        affected.add(cur)
                    nxt = _parent_of(cur)
                    if not nxt:
                        break
                    cur = nxt
            if affected:
                order = sorted(affected,
                               key=lambda x: x.count("/"), reverse=True)
                for d in order:
                    r = self._conn.execute(
                        "SELECT COALESCE(SUM(size),0), COUNT(*) FROM files "
                        "WHERE parent_path = ?", (d,)).fetchone()
                    sz, cnt = r[0], r[1]
                    r = self._conn.execute(
                        "SELECT COALESCE(SUM(size),0), COALESCE(SUM(count),0) "
                        "FROM dirs WHERE parent_path = ?", (d,)).fetchone()
                    sz += r[0]
                    cnt += r[1]
                    self._conn.execute(
                        "UPDATE dirs SET size = ?, count = ?, updated = ?, "
                        "hash = NULL, hash_mb = NULL, hash_scheme = NULL, "
                        "dsig = NULL, nsig = NULL WHERE path = ?",
                        (sz, cnt, now, d))
                for d in order:
                    self._rebuild_dir_sig(d)
            if items:
                self._mut += 1
            self._conn.commit()

    def _stats_from_rows(self, sources, count_rows):
        roots = disjoint_sources(sources)
        by = {r[0]: r for r in count_rows}
        nf = nd = 0
        known = True
        for root in roots:
            r = by.get(root)
            if not r or not r[3]:
                known = False
                continue
            nf += int(r[1] or 0)
            nd += int(r[2] or 0)
        return {"files": nf, "dirs": nd}, known

    def index_stats(self):
        """Счётчики активной области из инкрементальной таблицы
        source_counts — без COUNT(*) по большому индексу."""
        with self._lock:
            sources = [r[0] for r in self._conn.execute(
                "SELECT path FROM sources ORDER BY id")]
            rows = self._conn.execute(
                "SELECT path, files, dirs, known FROM source_counts").fetchall()
        stats, _known = self._stats_from_rows(sources, rows)
        return stats

    def index_stats_known(self):
        with self._lock:
            sources = [r[0] for r in self._conn.execute(
                "SELECT path FROM sources ORDER BY id")]
            rows = self._conn.execute(
                "SELECT path, files, dirs, known FROM source_counts").fetchall()
        _stats, known = self._stats_from_rows(sources, rows)
        return known

    @staticmethod
    def _json_or(raw, default):
        try:
            return json.loads(raw) if raw is not None else default
        except (TypeError, ValueError):
            return default

    def _read_state_conn(self, conn):
        sources = [r[0] for r in conn.execute(
            "SELECT path FROM sources ORDER BY id")]
        excludes = [r[0] for r in conn.execute(
            "SELECT path FROM excludes ORDER BY id")]
        settings = {}
        for k, v in conn.execute("SELECT key, value FROM settings"):
            try:
                settings[k] = json.loads(v)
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
            done_n = len(ck.get("done", {})) if isinstance(ck, dict) else 0
            drafts[tab] = {"kind": kind, "params": p,
                           "created": created, "done": done_n}
        meta = {}
        for k, v in conn.execute(
                "SELECT key, value FROM index_meta WHERE key IN "
                "('last_walk', 'walk_incomplete', 'index_generation')"):
            meta[k] = v
        last_walk = self._json_or(meta.get("last_walk"), None)
        walk_inc = bool(self._json_or(meta.get("walk_incomplete"), 0))
        try:
            gen = int(meta.get("index_generation") or 0)
        except (TypeError, ValueError):
            gen = 0
        count_rows = conn.execute(
            "SELECT path, files, dirs, known FROM source_counts").fetchall()
        stats, stats_known = self._stats_from_rows(sources, count_rows)
        return {"sources": sources, "excludes": excludes,
                "settings": settings, "drafts": drafts, "stats": stats,
                "stats_known": stats_known, "stats_pending": False,
                "last_walk": last_walk, "walk_incomplete": walk_inc,
                "generation": gen}

    def state_bundle(self):
        """Быстрое чтение состояния для /api/state через короткое read-only
        соединение (не ждёт длинных SQL писателя)."""
        if self._ro_conn is not None:
            try:
                with self._ro_lock:
                    return self._read_state_conn(self._ro_conn)
            except sqlite3.Error as e:
                log("ВНИМАНИЕ: read-only state недоступен (%s) — fallback" % e)
        with self._lock:
            return self._read_state_conn(self._conn)

    def set_source_counts(self, counts):
        """Установить счётчики источников после полного обхода:
        counts: {source_path: (files, dirs) | None}; None = unknown."""
        with self._lock:
            for path, val in counts.items():
                if val is None:
                    self._conn.execute(
                        "INSERT OR IGNORE INTO source_counts(path, files, dirs, known) "
                        "VALUES (?, 0, 0, 0)", (path,))
                    self._conn.execute(
                        "UPDATE source_counts SET known = 0 WHERE path = ?",
                        (path,))
                else:
                    self._conn.execute(
                        "INSERT INTO source_counts(path, files, dirs, known) "
                        "VALUES (?, ?, ?, 1) ON CONFLICT(path) DO UPDATE SET "
                        "files=excluded.files, dirs=excluded.dirs, known=1",
                        (path, int(val[0]), int(val[1])))
            self._conn.commit()

    def refresh_stats(self, sources=None, cancel=None):
        """Явный пересчёт счётчиков активных источников (обслуживание/тест):
        COUNT выполняется только здесь по запросу, не в /api/state и не
        фоново. Обновляет source_counts для непересекающихся корней."""
        srcs = self.list("sources") if sources is None else list(sources)
        roots = disjoint_sources(srcs)
        with self._lock:
            if cancel is not None:
                self._conn.set_progress_handler(
                    lambda: 1 if cancel.is_set() else 0, 10000)
            try:
                for root in roots:
                    if cancel is not None and cancel.is_set():
                        raise Cancelled()
                    clause, sargs = scope_sql([root])
                    nf = self._conn.execute(
                        "SELECT COUNT(*) FROM files WHERE " + clause,
                        sargs).fetchone()[0]
                    nd = self._conn.execute(
                        "SELECT COUNT(*) FROM dirs WHERE " + clause,
                        sargs).fetchone()[0]
                    self._conn.execute(
                        "INSERT INTO source_counts(path, files, dirs, known) "
                        "VALUES (?, ?, ?, 1) ON CONFLICT(path) DO UPDATE SET "
                        "files=excluded.files, dirs=excluded.dirs, known=1",
                        (root, nf, nd))
                self._conn.commit()
            except sqlite3.OperationalError:
                if cancel is not None and cancel.is_set():
                    raise Cancelled()
                raise
            finally:
                if cancel is not None:
                    self._conn.set_progress_handler(None, 0)

    def stats_pending(self):
        # фонового пересчёта статистики больше нет
        return False

    def zero_stats(self):
        """«Очистить индекс в базе»: обнулить счётчики источников."""
        with self._lock:
            self._conn.execute(
                "UPDATE source_counts SET files = 0, dirs = 0, known = 1")
            self._conn.commit()

    @staticmethod
    def _search_indexes_status_conn(conn):
        try:
            names = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'")}
        except sqlite3.Error:
            names = set()
        present = [n for n, _t, _c in SEARCH_INDEXES if n in names]
        missing = [n for n, _t, _c in SEARCH_INDEXES if n not in names]
        return {"ready": not missing, "present": present,
                "missing": missing, "total": len(SEARCH_INDEXES)}

    def search_indexes_status(self):
        """Статус поисковых SQL-индексов; читается через RO-соединение,
        чтобы не ждать писателя во время долгой операции."""
        if self._ro_conn is not None:
            try:
                with self._ro_lock:
                    return self._search_indexes_status_conn(self._ro_conn)
            except sqlite3.Error:
                pass
        with self._lock:
            return self._search_indexes_status_conn(self._conn)

    def build_search_indexes(self, progress=None, cancel=None):
        """Разовая явная операция: достроить отсутствующие поисковые
        индексы. Каждый индекс создаётся отдельно и коммитится; после него
        WAL сбрасывается (PASSIVE, при большом WAL — TRUNCATE). Отмена
        прерывает текущий CREATE INDEX (SQLite откатит его), ранее
        построенные индексы остаются."""
        with self._lock:
            present = {r[0] for r in self._conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'")}
        todo = [spec for spec in SEARCH_INDEXES if spec[0] not in present]
        total = len(todo)
        if progress:
            progress(0, total,
                     "все индексы поиска уже построены" if not todo
                     else "подготовка к построению индексов…")
        created = []
        for i, (name, table, cols) in enumerate(todo):
            if cancel is not None and cancel.is_set():
                raise Cancelled()
            if progress:
                progress(i, total,
                         "строю индекс %d из %d: %s (может занять время)"
                         % (i + 1, total, name))
            with self._lock:
                if cancel is not None:
                    self._conn.set_progress_handler(
                        lambda: 1 if cancel.is_set() else 0, 10000)
                try:
                    self._conn.execute(
                        "CREATE INDEX IF NOT EXISTS %s ON %s (%s)"
                        % (name, table, cols))
                    self._conn.commit()
                except sqlite3.OperationalError:
                    try:
                        self._conn.rollback()
                    except sqlite3.Error:
                        pass
                    if cancel is not None and cancel.is_set():
                        raise Cancelled()
                    raise
                finally:
                    if cancel is not None:
                        self._conn.set_progress_handler(None, 0)
                try:
                    self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    if self.wal_size() > WAL_SOFT_LIMIT:
                        self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    self._conn.commit()
                except sqlite3.Error as e:
                    log("ВНИМАНИЕ: checkpoint после индекса %s: %s" % (name, e))
            created.append(name)
            log("построен индекс поиска: %s" % name)
            if progress:
                progress(i + 1, total,
                         "построен индекс %d из %d: %s"
                         % (i + 1, total, name))
        status = self.search_indexes_status()
        return {"created": created, "remaining": status["missing"],
                "indexes": status}

    def wal_size(self):
        if not self._path:
            return 0
        try:
            return os.path.getsize(self._path + "-wal")
        except OSError:
            return 0

    def db_size(self):
        if not self._path:
            return 0
        try:
            return os.path.getsize(self._path)
        except OSError:
            return 0

    def wal_checkpoint(self, mode="PASSIVE"):
        mode = str(mode).upper()
        if mode not in ("PASSIVE", "TRUNCATE"):
            raise ValueError("недопустимый режим checkpoint")
        with self._lock:
            row = self._conn.execute(
                "PRAGMA wal_checkpoint(%s)" % mode).fetchone()
            self._conn.commit()
        return {"busy": int(row[0]) if row else 0,
                "log": int(row[1]) if row else 0,
                "checkpointed": int(row[2]) if row else 0,
                "wal_bytes": self.wal_size()}

    def integrity_check(self, cancel=None):
        """Явная проверка целостности (PRAGMA quick_check) на основном
        соединении; запускается только как foreground-обслуживание."""
        with self._lock:
            if cancel is not None:
                self._conn.set_progress_handler(
                    lambda: 1 if cancel.is_set() else 0, 10000)
            try:
                rows = self._conn.execute("PRAGMA quick_check").fetchall()
            except sqlite3.OperationalError:
                if cancel is not None and cancel.is_set():
                    raise Cancelled()
                raise
            finally:
                if cancel is not None:
                    self._conn.set_progress_handler(None, 0)
        bad = [str(r[0]) for r in rows if r and str(r[0]).lower() != "ok"]
        if bad:
            return {"status": "corrupt", "detail": "; ".join(bad[:5])}
        return {"status": "ok"}

    # ---- целостность и аккуратное завершение ----

    def close(self):
        """Закрытие соединений; вызывается в best-effort потоке с
        таймаутом при остановке (WAL при необходимости восстановится)."""
        try:
            if self._ro_conn is not None:
                with self._ro_lock:
                    self._ro_conn.close()
                self._ro_conn = None
        except sqlite3.Error:
            pass
        acquired = self._lock.acquire(timeout=10)
        try:
            self._conn.close()
        except sqlite3.Error as e:
            log("ВНИМАНИЕ: не удалось закрыть базу аккуратно: %s" % e)
        finally:
            if acquired:
                self._lock.release()

    def startup_db_check(self):
        """Проверка целостности после нечистого завершения: если рядом с БД
        остался ненулевой -wal (процесс убит, питание пропало), фоновым
        потоком гоняем PRAGMA quick_check. Полный integrity_check на гигабайтах
        идёт минутами — тот же класс боли, что и висевший COUNT; quick_check
        проверяет структуру страниц без полного обхода содержимого. Результат
        в _db_check:
        None (проверка не нужна) / {"status": "pending"} / ok / corrupt —
        читает /api/state, UI показывает плашку. Соединение отдельное от
        рабочего (WAL: чтение не блокирует запись и наоборот)."""
        if not self.persistent or not self._path:
            return
        wal = self._path + "-wal"
        try:
            if not os.path.exists(wal) or os.path.getsize(wal) == 0:
                return  # чистое завершение — проверять нечего
        except OSError:
            return
        self._db_check = {"status": "pending"}
        try:
            conn = sqlite3.connect(self._path, timeout=60)
            try:
                rows = conn.execute("PRAGMA quick_check").fetchall()
            finally:
                conn.close()
            bad = [str(r[0]) for r in rows if r and str(r[0]).lower() != "ok"]
            if bad:
                self._db_check = {"status": "corrupt", "detail": "; ".join(bad[:5])}
            else:
                self._db_check = {"status": "ok"}
        except (OSError, sqlite3.Error) as e:
            self._db_check = {"status": "corrupt", "detail": str(e)[:300]}
        log("Проверка целостности после нечистого завершения: %s"
            % self._db_check["status"])

    @property
    def db_check(self):
        """Копия результата проверки для /api/state (None — не требуется)."""
        return dict(self._db_check) if self._db_check else None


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
        if move_engine.is_service_path(path):
            return True
        for e in ex:
            base = e if e.endswith("/") else e + "/"
            if path == e or path.startswith(base):
                return True
        return False

    return excluded


def make_cover(sources):
    """H4: предикат «путь лежит в объединении активных источников» —
    область индекса равна союзу источников; запросы и сверка не должны
    трогать пути за её пределами (в т.ч. resurrected точечной сверкой)."""
    srcs = [s.rstrip("/") for s in sources]

    def covered(path):
        for s in srcs:
            if path == s or path.startswith(s + "/"):
                return True
        return False

    return covered


def fast_file_hash(path, prefix=ONE_MB, check=None):
    """Выборочный SHA-256 sample3-v1: не более prefix байт из начала,
    середины и конца файла (файл короче/равен prefix — целиком).
    check — колбэк перед каждым блоком чтения (отмена/пауза)."""
    return move_engine.sample3_hash(path, prefix, check)


# ---------------------------------------------------------------------------
# индекс: обход (метаданные), запросы групп, хэши по требованию
# ---------------------------------------------------------------------------

def walk_index(sources, excludes, st, cancel, local=False, count_sources=None):
    """Обход индекса + P1-03: любое изменение индекса увеличивает его
    глобальную версию — результаты обеих вкладок становятся устаревшими.
    count_sources — если задано, это полный обход перечисленных источников:
    в конце source_counts для них заменяются точными счётчиками обхода
    (без COUNT(*) по индексу)."""
    try:
        return _walk_index(sources, excludes, st, cancel, local=local,
                           count_sources=count_sources)
    finally:
        STORE.bump_index_generation()


def _wal_checkpoint_step(st, force=False):
    """Inline-обслуживание WAL внутри писательской операции (без фоновых
    потоков): PASSIVE checkpoint по интервалу, TRUNCATE при росте выше
    мягкого порога; при превышении жёсткого порога — остановка обхода."""
    if not STORE.persistent or not STORE._path:
        return
    now = time.time()
    last = st.get("_wal_last_ckpt", 0.0)
    wal = STORE.wal_size()
    if not force and (now - last) < WAL_CHECK_INTERVAL \
            and wal < WAL_SOFT_LIMIT:
        return
    res = STORE.wal_checkpoint("PASSIVE")
    st["_wal_last_ckpt"] = now
    wal = res.get("wal_bytes", STORE.wal_size())
    bad = bool(res["busy"] or (res["log"] > 0
                               and res["checkpointed"] < res["log"]))
    if bad:
        log("ВНИМАНИЕ: WAL PASSIVE checkpoint не завершён: busy=%s "
            "log=%s checkpointed=%s, WAL %.1f МБ"
            % (res["busy"], res["log"], res["checkpointed"], wal / ONE_MB))
    if wal > WAL_SOFT_LIMIT:
        if not st.get("_wal_soft_warned"):
            st["_wal_soft_warned"] = True
            log("ВНИМАНИЕ: WAL достиг %.1f МБ — выполняю TRUNCATE checkpoint"
                % (wal / ONE_MB))
        res2 = STORE.wal_checkpoint("TRUNCATE")
        wal = res2.get("wal_bytes", STORE.wal_size())
        if res2["busy"]:
            log("ВНИМАНИЕ: WAL TRUNCATE checkpoint вернул busy=%s, WAL %.1f МБ"
                % (res2["busy"], wal / ONE_MB))
        if wal > WAL_HARD_LIMIT:
            raise RuntimeError(
                "WAL не сбрасывается (%.0f МБ, предел %.0f МБ): проверьте, "
                "не открыт ли файл базы другим процессом и свободное место; "
                "обход остановлен, индекс в базе помечен неполным"
                % (wal / ONE_MB, WAL_HARD_LIMIT / ONE_MB))


def _walk_index(sources, excludes, st, cancel, local=False, count_sources=None):
    """Метаданные-обход источников: обновляет индекс файлов и каталогов.
    Хэши НЕ считаются — только размер/время/состав каталогов, датовая
    подпись dsig (C1) и безымянная подпись nsig (имена+размеры вложенных,
    без дат — для режима игнорирования имён). Зачистка «не увиденного»
    выполняется только для успешно прочитанных каталогов, чтобы
    примонтированный позже том не стёр чужую часть индекса.
    local=True — точечный обход поддерева (сверка, H3): глобальные
    метаданные обхода (indexed_sources/last_walk) не трогаются, глобальные
    исключения применяются."""
    if local:
        excludes = sorted(set(excludes) | set(STORE.list("excludes")))
    excluded = make_excluder(excludes)
    inaccessible = []
    now = time.time()
    entered = set()
    stack = [(s, False) for s in reversed([x for x in sources if not excluded(x)])]
    postorder = []
    children = {}
    own = {}
    dread = {}    # path -> каталог успешно прочитан
    # B: прогоны подписей — отсортированные строки как ОДИН bytes-блоб на
    # каталог (не список Python-строк): ~5× меньше памяти на строку. Прогон
    # потребляется родителем (pop) и освобождается — пик без удвоения
    # (старый код держал и список родителя, и прогоны детей → 2T).
    drun = {}     # path -> bytes: отсортированный прогон dsig (поддерево)
    nrun = {}     # path -> bytes: отсортированный прогон nsig (поддерево)
    dagg = {}     # path -> (size, count): агрегат поддерева (для предка)
    dok = {}      # path -> 0/1: полнота чтения поддерева (для предка)
    log("обход: старт%s, источников=%d" % (" (local)" if local else "", len(sources)))
    if count_sources is None and isinstance(st, dict):
        count_sources = st.get("_count_sources")
    last_hb = time.time()
    last_prog_emit = 0.0

    def emit_walk_progress(force=False):
        nonlocal last_prog_emit
        if (not isinstance(st, dict) or st.get("_prog") is None
                or st.get("phase") != "walk"):
            return
        now_m = time.monotonic()
        if not force and (now_m - last_prog_emit) < 0.2:
            return
        last_prog_emit = now_m
        progress_mod.update(
            st, phase="walk", unit="objects",
            done=st.get("dirs_seen", 0) + st.get("files_seen", 0),
            total=st.get("_walk_total"),
            files_done=st.get("files_seen", 0),
            dirs_done=st.get("dirs_seen", 0),
            message=st.get("message") or "")

    src_count = None
    if count_sources is not None:
        STORE.set_source_counts({s: None for s in count_sources})
        src_count = {s: [0, 0] for s in count_sources}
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
        if src_count is not None:
            for _s in src_count:
                if _path_in_root(d, _s):
                    src_count[_s][1] += 1
        st["message"] = d
        emit_walk_progress()
        if (st["dirs_seen"] & 65535) == 0:
            log("обход: раскрытие %d каталогов, %d записей, RSS %s МБ"
                % (st["dirs_seen"], st["files_seen"], rss_mb()))
        # Хартбит: тишина дольше HB_INTERVAL — сама по себе сигнал зависания;
        # рядом с точкой смерти в журнале всегда есть свежий контекст
        if time.time() - last_hb >= HB_INTERVAL:
            last_hb = time.time()
            log("хартбит: раскрытие — %d каталогов, %d записей, RSS %s МБ"
                % (st["dirs_seen"], st["files_seen"], rss_mb()))
        kids = []
        meta = []
        read_ok = True
        own_sum = 0
        own_count = 0
        batch = []
        entries_seen = 0
        # потоковый обход каталога: не держим в памяти одновременно список
        # DirEntry и список файлов; файлы пишутся пакетами в индекс
        try:
            with os.scandir(d) as it:
                for ent in it:
                    entries_seen += 1
                    if (entries_seen % WALK_CHECK_EVERY) == 0:
                        if cancel.is_set():
                            raise Cancelled()
                        _wal_checkpoint_step(st)
                        st["message"] = ("%s — обработано записей: %d"
                                         % (d, entries_seen))
                        emit_walk_progress()
                        if time.time() - last_hb >= HB_INTERVAL:
                            last_hb = time.time()
                            log("хартбит: раскрытие — %d каталогов, %d записей, "
                                "в каталоге %s обработано %d, RSS %s МБ"
                                % (st["dirs_seen"], st["files_seen"], d,
                                   entries_seen, rss_mb()))
                    try:
                        if ent.is_symlink():
                            continue
                        # Служебные имена (!DEDUP.txt, !DEDUP-LOG.txt, корзина)
                        # не индексируются и не участвуют в подписях каталогов.
                        if move_engine.is_service_name(ent.name):
                            continue
                        if ent.is_dir(follow_symlinks=False):
                            if not excluded(ent.path):
                                kids.append(ent.path)
                                try:
                                    cmt = int(os.stat(ent.path).st_mtime)
                                except OSError:
                                    cmt = 0
                                meta.append([ent.name, "d", 0, cmt])
                        elif ent.is_file(follow_symlinks=False):
                            info = ent.stat(follow_symlinks=False)
                            size = info.st_size
                            mtime = int(info.st_mtime)
                            own_sum += size
                            own_count += 1
                            meta.append([ent.name, "f", size, mtime])
                            st["files_seen"] += 1
                            if src_count is not None:
                                for _s in src_count:
                                    if _path_in_root(ent.path, _s):
                                        src_count[_s][0] += 1
                            batch.append((ent.path, ent.name, size, mtime,
                                          info.st_mtime_ns, info.st_ctime_ns,
                                          info.st_ino, info.st_dev))
                            if len(batch) >= WALK_FILE_BATCH:
                                changed = STORE.upsert_files_batch(batch, now)
                                if changed:
                                    STORE.invalidate_ancestors_batch(changed)
                                batch = []
                    except OSError:
                        continue
        except Cancelled:
            raise
        except OSError as e:
            inaccessible.append({"path": d, "error": str(e)})
            read_ok = False
            meta = []
            kids = []
            own_sum = 0
            own_count = 0
            batch = []
        if read_ok and batch:
            changed = STORE.upsert_files_batch(batch, now)
            if changed:
                STORE.invalidate_ancestors_batch(changed)
        meta.sort(key=lambda e: (e[0], e[1]))
        children[d] = kids
        own[d] = (own_sum, own_count)
        dread[d] = read_ok
        try:
            dmtime = int(os.stat(d).st_mtime)
        except OSError:
            dmtime = 0
        if read_ok:
            # H4: недоступный каталог не перезаписывает запись индекса —
            # прежняя строка (и её хэш) сохраняются до успешного чтения
            changed = STORE.upsert_dir(d, os.path.basename(d.rstrip("/")) or d,
                                       dmtime,
                                       json.dumps(meta, ensure_ascii=False),
                                       now)
            if changed:
                STORE.invalidate_ancestors(d)
            # sweep_dir получает поток имён файлов (set строится только
            # если в индексе уже есть дети этого каталога)
            STORE.sweep_dir(
                d, (os.path.join(d, e[0]) for e in meta if e[1] == "f"),
                kids, cancel=cancel)
            _wal_checkpoint_step(st)
            # раскрываем детей только после успешного чтения каталога
            for k in kids:
                stack.append((k, False))
    emit_walk_progress(force=True)
    log("обход: раскрытие завершено — %d каталогов, %d записей; начинается "
        "агрегация подписей" % (len(postorder), st["files_seen"]))
    n_post = len(postorder)
    if (isinstance(st, dict) and st.get("_prog") is not None
            and st.get("phase") == "walk"):
        progress_mod.start(
            st, "aggregate", "dirs", total=n_post, source="exact",
            message="агрегация подписей: 0 из %d каталогов" % n_post,
            done=0, legacy_phase="walk")
    run_live = 0  # живые байты прогонов в RAM (для журнала памяти, P3)
    for i, d in enumerate(postorder):  # дети раньше родителей (postorder правильный)
        if cancel.is_set():
            raise Cancelled()
        if (i & 1023) == 0:
            _wal_checkpoint_step(st)
            st["message"] = "агрегация подписей: %d из %d каталогов" % (i, n_post)
            if (isinstance(st, dict) and st.get("_prog") is not None
                    and st.get("phase") == "walk"):
                progress_mod.update(
                    st, phase="aggregate", unit="dirs", done=i,
                    total=n_post, message=st["message"], legacy_phase="walk")
        kids = children[d]
        if not dread[d]:
            # H4: запись и агрегаты недоступного каталога не трогаем;
            # C1: помечаем поддерево неполным (предки унаследуют отметку)
            STORE.set_dir_read_ok(d, 0)
            dok[d] = 0
            continue
        # B: агрегат предка = свой + агрегаты детей. Для прочитанных детей
        # агрегат уже накоплен (dagg) — без SELECT; для непрочитанных
        # (dagg нет) берём прежний из БД лёгким запросом (сохраняет
        # поведение: старое поддерево входит в агрегат предка).
        s, c = own[d]
        ok = 1
        for k in kids:
            ka = dagg.get(k)
            if ka is not None:
                s += ka[0]
                c += ka[1]
            else:
                kd = STORE.get_dir_agg(k)
                if kd:
                    s += kd[0] or 0
                    c += kd[1] or 0
            if not dok.get(k, 0):
                ok = 0
        kmap = {os.path.basename(k): k for k in kids}
        # meta своего каталога читаем из индекса (уже записана обходом)
        dm = STORE.get_dir(d)
        dlines = []
        nls = []
        for mi, (name, kind, size, m) in enumerate(dm["meta"] if dm else []):
            if (mi & 4095) == 0 and cancel.is_set():
                raise Cancelled()
            # ревью (аналог M12): префикс длины делает строку
            # неоднозначной только при равных кортежах — \t и \n в
            # именах не склеивают разные поддерева в одну подпись
            pl = "%s\t%s\t%d" % (name, kind, m)
            dlines.append(("%d\t%s" % (len(pl.encode("utf-8")), pl)).encode("utf-8"))
            npl = "%s\t%s\t%d" % (name, kind, size)
            nls.append(("%d\t%s" % (len(npl.encode("utf-8")), npl)).encode("utf-8"))
            if kind == "d":
                kp = kmap.get(name)
                if kp is not None:
                    # B: прогон ребёнка поглощается сразу (pop) — пик без
                    # удвоения; байтовый порядок UTF-8 == порядок кодовых
                    # точек, поэтому подпись побайтово эквивалентна коду до B
                    nb = name.encode("utf-8") + b"/"
                    kr = drun.pop(kp, None)
                    if kr:
                        run_live -= len(kr)
                        for ln in kr.split(b"\n"):
                            dl = nb + ln
                            dlines.append(("%d\t" % len(dl)).encode("ascii") + dl)
                    kn = nrun.pop(kp, None)
                    if kn:
                        run_live -= len(kn)
                        for ln in kn.split(b"\n"):
                            dl = nb + ln
                            nls.append(("%d\t" % len(dl)).encode("ascii") + dl)
        dlines.sort()
        nls.sort()
        dblob = b"\n".join(dlines)
        nblob = b"\n".join(nls)
        # B: один UPDATE+commit на каталог (agg+dsig+nsig+read_ok)
        STORE.set_dir_agg_sig(d, s, c, hashlib.sha256(dblob).hexdigest(),
                              hashlib.sha256(nblob).hexdigest(), ok)
        drun[d] = dblob
        nrun[d] = nblob
        dagg[d] = (s, c)
        dok[d] = ok
        run_live += len(dblob) + len(nblob)
        if (i & 16383) == 0:
            log("обход: агрегация %d/%d каталогов, прогоны в RAM %.1f МБ, "
                "RSS %s" % (i, n_post, run_live / 1048576.0, rss_mb()))
        if time.time() - last_hb >= HB_INTERVAL:
            last_hb = time.time()
            log("хартбит: агрегация %d/%d каталогов, прогоны в RAM %.1f МБ, "
                "RSS %s МБ" % (i, n_post, run_live / 1048576.0, rss_mb()))
    if not local:
        STORE.set_meta("indexed_sources", sorted(sources))
        STORE.set_meta("last_walk", now)
        # обход завершён целиком — индекс снова полон
        STORE.set_meta("walk_incomplete", 0)
    if src_count is not None:
        STORE.set_source_counts({s: (v[0], v[1]) for s, v in src_count.items()})
    if not local or count_sources is not None:
        _wal_checkpoint_step(st, force=True)
    if (isinstance(st, dict) and st.get("_prog") is not None
            and st.get("phase") == "walk"):
        progress_mod.update(
            st, phase="aggregate", unit="dirs", done=n_post, total=n_post,
            message="агрегация подписей завершена", legacy_phase="walk")
    log("обход: готов — %d каталогов, %d записей, непрочитано %d, RSS %s МБ"
        % (len(postorder), st["files_seen"], len(inaccessible), rss_mb()))
    return inaccessible


def query_file_groups(min_bytes, use_date, excludes=(), sources=None, cancel=None):
    """Кандидаты на дубликаты из индекса: (gkey, [(path, size, mtime,
    hash, hash_mb, ino, dev)]). Исключения фильтруются и на уже
    проиндексированных путях; sources — область поиска (H4): запрос
    ограничен активными источниками на уровне SQL (старые строки вне
    источников не читаются). ino/dev — идентичность для M3 (жёсткие
    ссылки: одно физическое содержимое под разными именами).
    P2-03: участники всех подходящих групп выбираются одним
    упорядоченным JOIN-запросом (вместо N+1 по группе), группировка —
    последовательно в Python."""
    excluded = make_excluder(excludes)
    covered = make_cover(sources) if sources is not None else None
    if sources is not None:
        scope, sargs = scope_sql(sources)
        scope_f, sargs_f = scope_sql(sources, "f.path")
    else:
        scope, sargs = "1=1", []
        scope_f, sargs_f = "1=1", []

    def q(sql, args=()):
        if cancel is not None:
            return STORE.q_cancel(sql, args, cancel)
        return STORE.q(sql, args)

    # Группировка идёт по индексу ix_files_search (size, name, mtime, path):
    # ведущий size даёт range по порогу, path покрывает фильтр источников,
    # порядок (size, name[, mtime]) избавляет от TEMP B-TREE для GROUP BY.
    if use_date:
        inner = ("SELECT size, name, mtime FROM files WHERE size > ? AND "
                 + scope + " GROUP BY size, name, mtime HAVING COUNT(*) >= 2")
        cond = "f.name = g.name AND f.size = g.size AND f.mtime = g.mtime"
        order = "f.name, f.size, f.mtime, f.path"
    else:
        inner = ("SELECT size, name FROM files WHERE size > ? AND "
                 + scope + " GROUP BY size, name HAVING COUNT(*) >= 2")
        cond = "f.name = g.name AND f.size = g.size"
        order = "f.name, f.size, f.path"
    # CROSS JOIN фиксирует порядок: сначала маленький набор групп g, затем
    # поиск участников f по индексу (иначе планировщик может сканировать f).
    rows = q(
        "SELECT f.name, f.size, f.mtime, f.path, f.hash, f.hash_mb, "
        "f.ino, f.dev FROM (" + inner + ") g CROSS JOIN files f ON " + cond +
        " WHERE " + scope_f + " ORDER BY " + order,
        (min_bytes,) + tuple(sargs) + tuple(sargs_f))
    groups = {}
    for i, (name, size, mtime, path, h, hmb, ino, dev) in enumerate(rows):
        if cancel is not None and (i & 1023) == 0 and cancel.is_set():
            raise Cancelled()
        if excluded(path):
            continue
        if covered is not None and not covered(path):
            continue
        key = (name, size, mtime if use_date else None)
        groups.setdefault(key, []).append((path, size, mtime, h, hmb, ino, dev))
    cands = []
    for key, members in groups.items():
        if cancel is not None and cancel.is_set():
            raise Cancelled()
        if len(members) >= 2:
            cands.append((key, members))
    return cands


def _nested_under(path, prefixes):
    """True, если path строго вложен под один из путей prefixes."""
    i = path.find("/")
    while i != -1:
        if path[:i] in prefixes:
            return True
        i = path.find("/", i + 1)
    return False


def query_dir_groups(min_bytes, use_date, excludes=(), hash_mode=False,
                     ignore_names=False, sources=None, cancel=None):
    """Кандидаты из индекса каталогов.
    use_date — группировка по датовой подписи dsig: mtime ВСЕХ вложенных
    элементов, а не только верхнего каталога (C1); строки со старым
    индексом (dsig IS NULL или устаревшая эпоха кэша) не участвуют до
    полного переобхода.
    ignore_names — имя корня НЕ входит в ключ («Игнорировать имена папок»):
    группировка по размеру и подписи вложенных элементов (dsig при use_date,
    nsig — имена+размеры без дат — иначе); строки с NULL-подписью или
    устаревшей эпохой кэша не участвуют. Быстрый режим остаётся генератором КАНДИДАТОВ; равенство
    содержимого доказывает хэш-путь (hash_mode).
    hash_mode=True — containment на стадии кандидатов НЕ применяется (C2):
    вложенные члены отбрасываются после хэширования по подтверждённым
    корзинам; в быстром режиме схлопывание выполняется здесь. В обоих
    режимах вложенность схлопывается между любыми группами (ревью C2:
    эталон — «показывать только верхний дубликат»).
    sources — область поиска (H4): каталоги вне активных источников не
    предлагаются. P2-03: один JOIN-запрос вместо N+1 по группам."""
    excluded = make_excluder(excludes)
    covered = make_cover(sources) if sources is not None else None
    if sources is not None:
        scope, sargs = scope_sql(sources)
        scope_d, sargs_d = scope_sql(sources, "d.path")
    else:
        scope, sargs = "1=1", []
        scope_d, sargs_d = "1=1", []
    epoch = STORE.dir_cache_epoch()

    def q(sql, args=()):
        if cancel is not None:
            return STORE.q_cancel(sql, args, cancel)
        return STORE.q(sql, args)

    cands = []
    if ignore_names:
        sig = "dsig" if use_date else "nsig"
        # ix_dirs_search_{n,d}sig (sig_epoch, size, nsig/dsig, path):
        # равенство по эпохе + range по size + порядок (size, sig) без
        # TEMP B-TREE; path в индексе покрывает фильтр источников.
        inner = ("SELECT size, %s FROM dirs WHERE size > ? AND %s IS NOT NULL "
                 "AND sig_epoch = ? AND %s GROUP BY size, %s HAVING COUNT(*) >= 2"
                 % (sig, sig, scope, sig))
        rows = q(
            "SELECT d.path, d.size, d.count, d.mtime, g.%s FROM ("
            % sig + inner + ") g CROSS JOIN dirs d ON d.size = g.size "
            "AND d.%s = g.%s AND d.sig_epoch = ? WHERE %s "
            "ORDER BY d.size, g.%s, d.path" % (sig, sig, scope_d, sig),
            (min_bytes, epoch) + tuple(sargs) + (epoch,) + tuple(sargs_d))
        groups = {}
        for i, (path, size, count, mtime, s) in enumerate(rows):
            if cancel is not None and (i & 1023) == 0 and cancel.is_set():
                raise Cancelled()
            if excluded(path):
                continue
            if covered is not None and not covered(path):
                continue
            groups.setdefault((size, s), []).append((path, size, count, mtime))
        for (size, _s), members in groups.items():
            if cancel is not None and cancel.is_set():
                raise Cancelled()
            if len(members) >= 2:
                # имя группы — имя первого члена (сортировка по пути
                # детерминирована); сами пути видны в составе группы
                cands.append(((os.path.basename(members[0][0]), size, None),
                              members))
    elif use_date:
        # ix_dirs_search_name_date (sig_epoch, size, name, dsig, path)
        inner = ("SELECT size, name, dsig FROM dirs WHERE size > ? "
                 "AND dsig IS NOT NULL AND sig_epoch = ? AND " + scope +
                 " GROUP BY size, name, dsig HAVING COUNT(*) >= 2")
        rows = q(
            "SELECT d.name, d.size, d.path, d.count, d.mtime, g.dsig "
            "FROM (" + inner + ") g CROSS JOIN dirs d ON d.name = g.name "
            "AND d.size = g.size AND d.dsig = g.dsig AND d.sig_epoch = ? "
            "WHERE " + scope_d +
            " ORDER BY d.name, d.size, g.dsig, d.path",
            (min_bytes, epoch) + tuple(sargs) + (epoch,) + tuple(sargs_d))
        groups = {}
        for i, (name, size, path, count, mtime, dsig) in enumerate(rows):
            if cancel is not None and (i & 1023) == 0 and cancel.is_set():
                raise Cancelled()
            if excluded(path):
                continue
            if covered is not None and not covered(path):
                continue
            groups.setdefault((name, size, dsig),
                              []).append((path, size, count, mtime))
        for (name, size, _dsig), members in groups.items():
            if cancel is not None and cancel.is_set():
                raise Cancelled()
            if len(members) >= 2:
                cands.append(((name, size, None), members))
    else:
        # ix_dirs_search_name (size, name, path)
        inner = ("SELECT size, name FROM dirs WHERE size > ? AND " + scope +
                 " GROUP BY size, name HAVING COUNT(*) >= 2")
        rows = q(
            "SELECT d.name, d.size, d.path, d.count, d.mtime FROM ("
            + inner + ") g CROSS JOIN dirs d ON d.name = g.name "
            "AND d.size = g.size WHERE " + scope_d +
            " ORDER BY d.name, d.size, d.path",
            (min_bytes,) + tuple(sargs) + tuple(sargs_d))
        groups = {}
        for i, (name, size, path, count, mtime) in enumerate(rows):
            if cancel is not None and (i & 1023) == 0 and cancel.is_set():
                raise Cancelled()
            if excluded(path):
                continue
            if covered is not None and not covered(path):
                continue
            groups.setdefault((name, size), []).append((path, size, count, mtime))
        for (name, size), members in groups.items():
            if cancel is not None and cancel.is_set():
                raise Cancelled()
            if len(members) >= 2:
                cands.append(((name, size, None), members))
    if hash_mode:
        return [(gk, ms) for gk, ms in cands if len(ms) >= 2]
    # быстрый режим: схлопывание вложенности между группами (ревью C2) —
    # член отбрасывается, если вложен под членом любой группы из ≥2
    confirmed = set(m[0] for _gk, ms in cands if len(ms) >= 2 for m in ms)
    out = []
    for gk, members in cands:
        if len(members) < 2:
            continue
        kept = [m for m in members if not _nested_under(m[0], confirmed)]
        if len(kept) >= 2:
            out.append((gk, kept))
    return out


def _fp_of_stat(info):
    """H2: отпечаток состояния файла — размер, время (с наносекундами),
    ctime и идентичность (ino, dev). Замена содержимого с сохранёнными
    датой и размером видна по ctime; перезапись новым inode — по ino."""
    return (info.st_size, int(info.st_mtime), info.st_mtime_ns,
            info.st_ctime_ns, info.st_ino, info.st_dev)


def _row_fp(row):
    return (row["size"], row["mtime"], row["mtime_ns"], row["ctime_ns"],
            row["ino"], row["dev"])


def _stat_error(path, e):
    """M5: классификация OSError stat/чтения — исчезновение, отказ доступа
    и прочие сбои ввода-вывода дают разные сообщения для списка ошибок."""
    if e.errno == errno.ENOENT:
        return OSError("файл исчез: " + path)
    if e.errno in (errno.EACCES, errno.EPERM):
        return OSError("нет доступа к файлу: " + path)
    return OSError("ошибка ввода-вывода файла (%s): %s" % (e.errno, path))


def ensure_file_hash(path, mb, st, cancel):
    """Хэш первых mb МБ из индекса; пересчёт только если хэш отсутствует
    или посчитан при другом N (сравнивать хэши с разным N нельзя).
    H1/H2: кэшированный хэш доверяется только если отпечаток файла
    (размер, mtime/ms, ctime, ino, dev) совпадает с записью индекса;
    при расхождении запись обновляется, а кандидат помечается устаревшим
    (ошибкой — нужен повторный поиск: он был сформирован из старого
    состояния). Устаревшая запись без идентичности (старая БД) —
    отпечаток дописывается, хэш пересчитывается.
    H6: stat до чтения и после — файл изменился в процессе хэширования,
    хэш не записывается (он соответствовал бы смешанному состоянию)."""
    row = STORE.get_file(path)
    if row is None:
        raise OSError("файл отсутствует в индексе: " + path)
    try:
        before = os.stat(path, follow_symlinks=False)
    except OSError as e:
        raise _stat_error(path, e)
    known = (row["ctime_ns"] is not None and row["ino"] is not None
             and row["dev"] is not None)
    fp_before = _fp_of_stat(before)
    # P1-09: актуальность метаданных проверяется ВСЕГДА до решения о
    # повторном использовании или расчёте хэша — независимо от того,
    # есть ли уже хэш в кэше. Иначе новый хэш изменившегося файла мог бы
    # записаться к старой записи индекса (старые размер/дата/отпечаток).
    if known and _row_fp(row) != fp_before:
        if STORE.upsert_file(path, row["name"], fp_before[0], fp_before[1],
                             fp_before[2], time.time(), fp_before[3],
                             fp_before[4], fp_before[5]):
            STORE.invalidate_ancestors(path)
        STORE.bump_index_generation()
        raise OSError("файл изменился с момента индексации "
                      "(запись обновлена): " + path)
    if row["hash"] and row["hash_mb"] == mb and row.get("hash_scheme") == HASH_SCHEME:
        if known:
            return row["hash"]
        STORE.fill_identity(path, before.st_ctime_ns, before.st_ino,
                            before.st_dev)
    st["files_seen"] += 1
    st["message"] = path

    # M4: отмена между блоками чтения — «Остановить» не ждёт досчёта
    # большого файла при N в сотни МБ. Пауза сохраняет контракт:
    # текущий файл досчитывается до конца, затем черновик
    def _midfile_check():
        if cancel.is_set():
            raise Cancelled()

    h = fast_file_hash(path, mb * ONE_MB, check=_midfile_check)
    after = os.stat(path, follow_symlinks=False)
    if _fp_of_stat(after) != fp_before:
        raise OSError("файл изменён во время хэширования: " + path)
    if not known:
        STORE.fill_identity(path, before.st_ctime_ns, before.st_ino,
                            before.st_dev)
    STORE.set_file_hash(path, h, mb, time.time())
    return h


def ensure_dir_hash(path, mb, st, cancel, excluded=None):
    """Хэш структуры каталога из индекса (рекурсивно по хэшам файлов).
    excluded (M5) — функция предиката: добавленные после индексации
    исключения не попадают в хэш без переобхода."""
    d = STORE.get_dir(path)
    if d is None:
        raise OSError("каталог отсутствует в индексе: " + path)
    if d["hash"] and d["hash_mb"] == mb and d.get("hash_scheme") == HASH_SCHEME:
        return d["hash"]
    base = path.rstrip("/")
    lines = []
    stack = [path]
    while stack:
        if cancel.is_set():
            raise Cancelled()
        cur = stack.pop()
        st["dirs_seen"] += 1
        cd = STORE.get_dir(cur)
        if cd is None:
            continue
        for name, kind, size, _mtime in cd["meta"]:
            full = cur + "/" + name
            if excluded is not None and excluded(full):
                continue
            if kind == "d":
                stack.append(full)
            else:
                # M4: пауза и отмена — на каждый вложенный файл: каталог с
                # тысячами файлов не должен хэшироваться до конца после
                # «Остановить хэширование». Накопленные хэши файлов уже
                # долговечны (files.hash) — при возобновлении подпись
                # каталога достраивается из кэша без перечитывания.
                if cancel.is_set():
                    raise Cancelled()
                if st.get("pause") is not None and st["pause"].is_set():
                    raise Paused(None)  # payload поднимет hash_groups
                rel = full[len(base) + 1:]
                # M12: длина имени в начале строки — представление
                # однозначно даже при \t и \n в именах
                lines.append("%d\t%s\t%d\t%s" % (
                    len(rel), rel, size, ensure_file_hash(full, mb, st, cancel)))
    lines.sort()
    h = hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()
    STORE.set_dir_hash(path, h, mb, time.time())
    return h


def _clean_ckpt_map(raw):
    """Чекпоунт прошлых версий мог иметь другой формат (вложенные словари,
    списки) — берём только пары «путь → строка», остальное игнорируем:
    безопаснее дихэшировать заново, чем упасть при продолжении."""
    out = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            if isinstance(k, str) and isinstance(v, str):
                out[k] = v
    return out


def _dir_state_stamp(path):
    """Штамп состояния каталога для чекпоинта паузы (H1): дайджест сигнатуры
    всего поддерева из индекса. Изменился метаданный состав любого вложенного
    элемента — штамп меняется, хэш будет пересчитан."""
    sig = _subtree_sig_index(path)
    if sig is None:
        return None
    return hashlib.sha256(repr(sig).encode("utf-8")).hexdigest()


def _ckpt_stamp(kind, path):
    """Состояние пути на момент хэширования — для чекпоинта (H1).
    Файл: полный отпечаток (размер, mtime_ns, ctime_ns, ino, dev) — H2:
    замена содержимого с сохранёнными датой и размером меняет ctime,
    чекпоинт старой формы ([size, mtime_ns]) при этом тоже отбрасывается,
    пока отпечаток не сойдётся."""
    if kind == "file":
        row = STORE.get_file(path)
        if row is None:
            return None
        return [row["size"], row["mtime_ns"], row["ctime_ns"],
                row["ino"], row["dev"]]
    return _dir_state_stamp(path)


def _clean_ckpt_done(raw, kind):
    """H1: валидация чекпоинта хэшей. Запись — пара «путь → [hash, stamp]»;
    штамп — состояние файла на момент хэширования (размер, mtime_ns) или
    дайджест сигнатуры поддерева каталога. Записи старого формата (голые
    строки) и записи, чьё состояние разошлось с текущим индексом,
    отбрасываются — безопаснее дихэшировать, чем использовать старый хэш."""
    out = {}
    if not isinstance(raw, dict):
        return out
    for k, v in raw.items():
        if not isinstance(k, str) or not isinstance(v, list) \
                or len(v) not in (2, 5):
            continue
        h, stamp = v[0], v[1]
        if not isinstance(h, str):
            continue
        if kind == "file":
            if not isinstance(stamp, list):
                continue
            row = STORE.get_file(k)
            if row is None:
                continue
            full = [row["size"], row["mtime_ns"], row["ctime_ns"],
                    row["ino"], row["dev"]]
            if len(stamp) == 5:
                if stamp != full:
                    continue
            elif [row["size"], row["mtime_ns"]] != stamp:
                continue  # штамп старого формата: размер+mtime_ns
        elif _dir_state_stamp(k) != stamp:
            continue
        out[k] = v
    return out


def hash_groups(kind, cands, mb, st, cancel, resume=None, excluded=None):
    """Фаза хэширования кандидатов с поддержкой паузы/продолжения.
    Чекпоунт ключуется по пути файла и хранит состояние пути на момент
    хэширования (H1): при продолжении записи, чьё состояние в индексе
    изменилось, отбрасываются и хэшируются заново.
    Возвращает ([(gkey, hash, bucket, gerr)], errors): errors — полный
    список ошибок хэширования «путь → сообщение», независимый от корзин
    (H7: ошибки видны и когда подтверждённых групп нет)."""
    st["phase"] = "hash"
    st["total"] = sum(len(ms) for _gk, ms in cands)
    all_paths = {m[0] for _gk, ms in cands for m in ms}
    scheme_ok = isinstance(resume, dict) and resume.get("scheme") == HASH_SCHEME
    done = _clean_ckpt_done(resume.get("done"), kind) if scheme_ok else {}
    errors = _clean_ckpt_map(resume.get("errors")) if scheme_ok else {}
    st["hashed"] = sum(1 for p in done if p in all_paths)
    track = isinstance(st, dict) and st.get("_prog") is not None
    if track:
        progress_mod.start(st, "hash", "files", total=st["total"],
                           source="exact", message="хэширование…",
                           done=st["hashed"], legacy_phase="hash")
    if kind == "file":
        ensure = ensure_file_hash
    else:
        ensure = lambda p, mb_, st_, c_: ensure_dir_hash(p, mb_, st_, c_, excluded)
    out = []
    for gkey, members in cands:
        gerr = []
        by_hash = {}
        for m in members:
            if cancel.is_set():
                raise Cancelled()
            if st.get("pause") is not None and st["pause"].is_set():
                raise Paused({"done": done, "errors": errors,
                              "scheme": HASH_SCHEME})
            path = m[0]
            h = done.get(path)
            if h is None:
                try:
                    h = ensure(path, mb, st, cancel)
                except Paused:
                    # M4: пауза из глубины хэширования каталога —
                    # поднимаем с текущим полным чекпоинтом
                    raise Paused({"done": done, "errors": errors,
                                  "scheme": HASH_SCHEME})
                except OSError as e:
                    errors[path] = str(e)
                    continue
                done[path] = [h, _ckpt_stamp(kind, path)]
                errors.pop(path, None)
                if path in all_paths:
                    st["hashed"] += 1
                    if track:
                        progress_mod.update(
                            st, done=st["hashed"], total=st.get("total"),
                            message=path)
            else:
                h = h[0]
                if track:
                    progress_mod.update(st, done=st["hashed"],
                                        total=st.get("total"), message=path)
            by_hash.setdefault(h, []).append(m)
        gerr = [{"path": p, "error": errors[p]}
                for p in (m[0] for m in members) if p in errors]
        first = True
        for h, bucket in sorted(by_hash.items()):
            if len(bucket) < 2:
                continue
            # L6: ошибки группы прикрепляются один раз — к первой корзине
            # (члены с ошибками не попадают ни в одну корзину; дублировать
            # их на все корзины — лишний объём и ложная привязка)
            out.append((gkey, h, bucket, gerr if first else []))
            first = False
    return out, errors


def _file_freed(members, size):
    """M3: оценка физически освобождаемого объёма группы файлов.
    Имена одного inode (dev, ino) — жёсткие ссылки: удаление всех, кроме
    одного, освобождает 0. Члены без идентичности (строки до миграции H2)
    считаются отдельными копиями — оценка, а не обещание (identity_known)."""
    ids = set()
    unknown = 0
    for m in members:
        ino, dev = m[5], m[6]
        if ino is None or dev is None:
            unknown += 1
        else:
            ids.add((dev, ino))
    return size * max(0, len(ids) + unknown - 1)


def build_result(kind, cands, hashed, hash_mb, inaccessible, indexed, errors=None):
    """Сборка результата вкладки из кандидатов (hashed=None — быстрый режим).
    errors — полный список ошибок хэширования «путь → сообщение»,
    независимый от групп (H7: виден и при пустом списке групп)."""
    use_date = any(gk[2] is not None for gk, _ms in cands)
    groups = []
    if hashed is None:
        for gkey, members in cands:
            if kind == "file":
                files = [{"path": m[0], "size": m[1], "mtime": m[2]} for m in members]
                groups.append({"name": gkey[0], "size": gkey[1], "date": gkey[2],
                               "count": len(files), "files": files[:MAX_GROUP_FILES],
                               "all_files": files,
                               "truncated": len(files) > MAX_GROUP_FILES,
                               "freed_bytes": _file_freed(members, gkey[1])})
            else:
                members_l = [{"path": m[0], "size": m[1], "files": m[2], "mtime": m[3]}
                             for m in members]
                groups.append({"name": gkey[0], "size": gkey[1], "date": gkey[2],
                               "count": len(members_l), "members": members_l})
    else:
        for gkey, h, bucket, gerr in hashed:
            if kind == "file":
                files = [{"path": m[0], "size": m[1], "mtime": m[2]} for m in bucket]
                groups.append({"name": gkey[0], "size": gkey[1], "date": gkey[2],
                               "count": len(files), "files": files[:MAX_GROUP_FILES],
                               "all_files": files,
                               "truncated": len(files) > MAX_GROUP_FILES,
                               "hash": h, "errors": gerr,
                               "freed_bytes": _file_freed(bucket, gkey[1])})
            else:
                members_l = [{"path": m[0], "size": m[1], "files": m[2], "mtime": m[3]}
                             for m in bucket]
                groups.append({"name": gkey[0], "size": gkey[1], "date": gkey[2],
                               "count": len(members_l), "members": members_l,
                               "hash": h, "errors": gerr})
    if kind == "file":
        groups.sort(key=lambda g: (-(g["size"] * (g["count"] - 1)), g["name"]))
        res = {"kind": "file", "groups": groups, "group_count": len(groups),
               "files_total": sum(g["count"] for g in groups),
               "wasted_bytes": sum(g["size"] * (g["count"] - 1) for g in groups),
               "freed_bytes": sum(g["freed_bytes"] for g in groups)}
    else:
        groups.sort(key=lambda g: (-g["size"], g["name"]))
        res = {"kind": "dir", "groups": groups, "group_count": len(groups),
               "dirs_total": sum(g["count"] for g in groups)}
    res["hash_mode"] = hashed is not None
    if hashed is not None:
        res["prefix_mb"] = hash_mb
    res["inaccessible"] = inaccessible
    res["indexed"] = indexed
    res["errors"] = errors or {}
    res["incomplete_groups"] = []  # заполняет _mark_incomplete (C1)
    return res


def _member_incomplete(path, sources):
    """C1: член находится в неполно прочитанном поддереве? Предок-каталог
    без записи или с read_ok != 1 (NULL = неизвестно) делает подтверждение
    невозможным — в поддереве могут быть ещё члены. Подъём останавливается
    на корне источника: каталоги выше него вне области индексации."""
    d = os.path.dirname(path.rstrip("/")) or "/"
    seen = set()
    while d and d not in seen:
        seen.add(d)
        row = STORE.get_dir(d)
        if d in sources:
            # корень источника: выше — вне области индексации
            return row is None or row["read_ok"] != 1
        if row is None or row["read_ok"] != 1:
            return True
        if d == "/":
            return False
        nxt = os.path.dirname(d.rstrip("/")) or "/"
        if nxt == d:
            return False
        d = nxt
    return True


def _mark_incomplete(kind, res, hash_mode, cancel=None):
    """C1: группа с членом из неполно прочитанного поддерева не считается
    подтверждённым дубликатом. В хэш-режиме такие группы переносятся в
    incomplete_groups (не учитываются в итогах); в быстром режиме —
    помечаются меткой incomplete (кандидаты, не подтверждение)."""
    sources = set(STORE.list("sources"))
    keep = []
    inc = []
    for gi, g in enumerate(res.get("groups", [])):
        if cancel is not None and (gi & 1023) == 0 and cancel.is_set():
            raise Cancelled()
        if kind == "file":
            paths = [f["path"] for f in (g.get("all_files") or g["files"])]
        else:
            paths = [m["path"] for m in g.get("members", [])]
        bad = any(_member_incomplete(p, sources) for p in paths)
        g["incomplete"] = bad
        if bad and hash_mode:
            inc.append(g)
        else:
            keep.append(g)
    res["groups"] = keep
    res["group_count"] = len(keep)
    if kind == "file":
        res["files_total"] = sum(g["count"] for g in keep)
        res["wasted_bytes"] = sum(g["size"] * (g["count"] - 1) for g in keep)
        # M3: оценка физически освобождаемого объёма — по оставшимся
        # группам (неполные перенесены в incomplete_groups)
        res["freed_bytes"] = sum(g.get("freed_bytes", 0) for g in keep)
    else:
        res["dirs_total"] = sum(g["count"] for g in keep)
    res["incomplete_groups"] = inc


def _dir_post_containment(hashed):
    """C2: containment после хэширования — из подтверждённых корзин
    отбрасываются вложенные члены; корзина из <2 членов пропадает.
    Ревью: вложенность проверяется по всем подтверждённым членам, а не
    только внутри своей корзины (эталон — «показывать только верхний»);
    корзина из <2 членов своих членов не подтверждает."""
    full = list(hashed)
    confirmed = set(m[0] for _gk, _h, bucket, _e in full
                    if len(bucket) >= 2 for m in bucket)
    out = []
    for gkey, h, bucket, gerr in full:
        if len(bucket) < 2:
            continue
        kept = [m for m in bucket if not _nested_under(m[0], confirmed)]
        if len(kept) >= 2:
            out.append((gkey, h, kept, gerr))
    return out


def _walk_meta():
    """Накопленные сведения об обойдённых источниках. Удаление источника
    из активного списка их не стирает — повторное подключение переиспользует
    индекс. Возвращает (set(путей), {путь: отсортированные исключения})."""
    raw = STORE.get_meta("indexed_sources")
    known = [s for s in raw if isinstance(s, str)] if isinstance(raw, list) else []
    per_raw = STORE.get_meta("source_walked_excludes")
    old_ex = STORE.get_meta("walked_excludes")
    old_ex = sorted(old_ex) if isinstance(old_ex, list) else []
    if isinstance(per_raw, dict):
        per = {}
        for k, v in per_raw.items():
            if isinstance(k, str):
                per[k] = sorted(v) if isinstance(v, list) else []
    else:
        per = {s: list(old_ex) for s in known}
    return set(known), per


def _walk_sources_for_scan(sources, excludes, explicit=False):
    """Какие активные источники нужно обойти. Уже проиндексированные
    (в т.ч. ранее отключённые и снова подключённые) не переобходятся;
    новый источник или изменившиеся исключения — только их."""
    known, per = _walk_meta()
    stats = STORE.index_stats()
    last_walk = STORE.get_meta("last_walk")
    ex_sig = sorted(excludes)
    if explicit or bool(STORE.get_meta("walk_incomplete")) or not last_walk \
            or (stats["files"] == 0 and stats["dirs"] == 0) or not known:
        return list(sources)
    return [s for s in sources
            if s not in known or per.get(s) != ex_sig]


def _is_v4():
    return bool(getattr(STORE, "is_v4", False))


def _v4_index_task(t):
    job_kind = t.get("job_kind")

    def progress(info):
        phase = info.get("phase", "walk")
        files_seen = info.get("files_seen", 0)
        dirs_seen = info.get("dirs_seen", 0)
        msg = info.get("message", "")
        t["files_seen"] = files_seen
        t["dirs_seen"] = dirs_seen
        if phase in ("probe", "walk"):
            unit = info.get("unit") or ("dirs" if phase == "probe" else "objects")
            done = info.get("done")
            if done is None:
                done = (dirs_seen if phase == "probe"
                        else files_seen + dirs_seen)
            total = info.get("total")
            est = info.get("estimated")
            src = info.get("estimate_source")
            if total is not None:
                if est is None:
                    est = src in ("prev_index", "sample")
                t["total"] = total
            if t.get("_prog", {}).get("phase") != phase:
                progress_mod.start(
                    t, phase, unit, total=total, estimated=est, source=src,
                    message=msg, done=done, files_done=files_seen,
                    dirs_done=dirs_seen,
                    phase_index=info.get("phase_index"),
                    phase_count=info.get("phase_count"))
            else:
                progress_mod.update(
                    t, phase=phase, unit=unit, done=done, total=total,
                    estimated=est if est is not None else progress_mod._UNSET,
                    source=src if total is not None else progress_mod._UNSET,
                    message=msg, files_done=files_seen, dirs_done=dirs_seen,
                    phase_index=info.get("phase_index", progress_mod._UNSET),
                    phase_count=info.get("phase_count", progress_mod._UNSET))
        else:
            progress_mod.update(
                t, phase="finalize", unit="objects",
                done=info.get("done", files_seen + dirs_seen),
                total=None, estimated=False, source=None,
                message=msg, files_done=files_seen, dirs_done=dirs_seen)

    opts = {
        "kind": job_kind,
        "source_id": t.get("source_id"),
        "path": t.get("path"),
        "progress": progress,
        "cancel": lambda: bool(t["cancel"].is_set()),
    }
    if job_kind == "UPDATE_ALL":
        opts.pop("source_id", None)
        opts.pop("path", None)
    elif job_kind == "UPDATE_SOURCE":
        opts.pop("path", None)
    elif job_kind == "UPDATE_SUBTREE":
        opts.pop("source_id", None)
    progress_mod.start(t, "prepare", "items",
                       message="подготовка обновления индекса…")
    res = STORE.run_index_job(**opts)
    if res.get("state") == "cancelled":
        raise Cancelled()
    progress_mod.finish(t)
    return res


def _v4_groups_task(t):
    def progress(info):
        total = info.get("total") or 0
        done = info.get("done", 0)
        msg = info.get("message", "")
        t["total"] = total
        t["hashed"] = done
        progress_mod.update(
            t, phase="groups", unit="modes", done=done, total=total,
            estimated=False, source="exact", message=msg)
    progress_mod.start(t, "groups", "modes", total=None, source=None,
                       message="построение групп дубликатов…")
    try:
        res = STORE.build_search_groups(progress=progress,
                                        cancel=lambda: bool(t["cancel"].is_set()))
    except Exception as e:
        if type(e).__name__ == "IndexCancelled":
            raise Cancelled()
        raise
    if t["cancel"].is_set():
        raise Cancelled()
    progress_mod.finish(t)
    return res


def _v4_verify_search_task(t):
    """Потоковая сверка всего search_id: страницы и участники читаются
    порциями, подтверждённые/отчётные группы сразу пишутся в SQLite, без
    накопления полного результата в памяти."""
    t_verify = time.perf_counter()
    sid = t["search_id"]
    s = STORE.get_search(sid)
    if not s:
        raise RuntimeError("поиск не найден")
    tab = s["kind"]
    params = s["params"]
    mb = int(params.get("hash_mb", 1))
    use_date = bool(params.get("use_date"))
    STORE.verified_clear(sid)
    report_seq = 0
    result_seq = 0
    result_groups_count = 0
    files_total = 0
    dirs_total = 0
    wasted = 0
    freed = 0
    cursor = None
    chunk = []
    paths_done = 0
    groups_done = 0
    progress_mod.start(t, "verify", "objects", total=None, source=None,
                       message="сверка результата поиска…")

    def on_item(path):
        nonlocal paths_done
        paths_done += 1
        progress_mod.update(
            t, phase="verify", unit="objects", done=paths_done,
            files_done=paths_done if tab == "file" else 0,
            dirs_done=paths_done if tab == "dir" else 0,
            message=path)

    def group_paths(g):
        arr = (g.get("all_files") if tab == "file" and g.get("all_files")
               is not None else (g.get("files") if tab == "file"
                                 else g.get("members")))
        paths = [x["path"] for x in (arr or [])]
        if g.get("has_more_members"):
            cur = str(len(paths))
            while True:
                if t["cancel"].is_set():
                    raise Cancelled()
                try:
                    mp = STORE.get_group_members(
                        sid, g["group_id"], cursor=cur, limit=200,
                        cancel=lambda: bool(t["cancel"].is_set()))
                except Exception as e:
                    if type(e).__name__ == "IndexCancelled":
                        raise Cancelled()
                    raise
                paths.extend(x["path"] for x in mp.get("members") or [])
                if not mp.get("has_more"):
                    break
                cur = mp.get("next_cursor")
        return paths

    def flush():
        nonlocal report_seq, result_seq, result_groups_count
        nonlocal files_total, dirs_total, wasted, freed, groups_done
        if not chunk:
            return
        n_chunk = len(chunk)
        sub_task = {"cancel": t["cancel"], "phase": "verify",
                    "total": 0, "hashed": 0, "files_seen": 0,
                    "dirs_seen": 0, "message": ""}
        sub_task["_on_item"] = on_item
        rep = verify_index(tab, list(chunk), mb, use_date=use_date,
                           task=sub_task)
        groups_done += n_chunk
        progress_mod.update(
            t, phase="verify", unit="objects", done=paths_done,
            message="проверено групп: %d, объектов: %d"
                    % (groups_done, paths_done))
        chunk.clear()
        for rg in rep.get("groups") or []:
            STORE.verified_append(sid, "report", report_seq, rg)
            report_seq += 1
        upd = rep.get("updated_result") or {}
        for ug in upd.get("groups") or []:
            ug = dict(ug)
            ug["group_id"] = "v%d" % result_seq
            STORE.verified_append(sid, "result", result_seq, ug)
            result_seq += 1
            result_groups_count += 1
            if tab == "file":
                c = int(ug.get("count") or 0)
                files_total += c
                wasted += int(ug.get("size") or 0) * max(0, c - 1)
                freed += int(ug.get("freed_bytes") or 0)
            else:
                dirs_total += int(ug.get("count") or 0)
        with STORE._lock:
            STORE._commit()

    while True:
        if t["cancel"].is_set():
            raise Cancelled()
        try:
            page = STORE.search_page(
                sid, cursor=cursor, limit=20, allow_stale=True,
                full_members=False,
                cancel=lambda: bool(t["cancel"].is_set()))
        except Exception as e:
            if type(e).__name__ == "IndexCancelled":
                raise Cancelled()
            raise
        for g in page["groups"]:
            if t["cancel"].is_set():
                raise Cancelled()
            chunk.append({"name": g.get("name"), "size": g.get("size"),
                          "date": g.get("date"), "hash": g.get("hash"),
                          "paths": group_paths(g)})
            if len(chunk) >= 10:
                flush()
                if t["cancel"].is_set():
                    raise Cancelled()
        if not page["has_more"]:
            break
        cursor = page["next_cursor"]
    flush()
    if tab == "file":
        updated = {"kind": "file", "group_count": result_groups_count,
                   "files_total": files_total, "wasted_bytes": wasted,
                   "freed_bytes": freed}
    else:
        updated = {"kind": "dir", "group_count": result_groups_count,
                   "dirs_total": dirs_total}
    updated.update({
        "hash_mode": True, "prefix_mb": mb, "inaccessible": [],
        "errors": {}, "incomplete_groups": [], "verified": True,
        "verified_at": time.time(), "verified_hash_mb": mb,
        "verified_hash_scheme": HASH_SCHEME,
        "search_id": sid,
        "index_generation": STORE.index_generation(),
    })
    STORE.verified_finish(sid, updated, result_seq)
    rep = {"tab": tab, "groups": [], "groups_count": report_seq,
           "checked_at": time.time(), "hash_mb": mb,
           "use_date": use_date, "updated_result": updated,
           "index_changed": True,
           "index_generation": STORE.index_generation()}
    _store_verify_result(tab, rep)
    V4_VERIFIED[sid] = rep
    try:
        STORE.counters["time_verify"] += time.perf_counter() - t_verify
        STORE.counters["verify_count"] += 1
    except Exception:
        pass
    progress_mod.update(t, done=paths_done,
                        message="сверка завершена: групп %d, объектов %d"
                                % (groups_done, paths_done))
    progress_mod.finish(t)
    return rep


def _v4_scan_task(t):
    kind = t["kind"].split("_", 1)[1]
    params = t.get("params") or {}
    min_bytes = int(Decimal(str(params.get("min_size_mb", 0))) * ONE_MB)
    use_date = bool(params.get("use_date"))
    use_hash = bool(params.get("use_hash"))
    ignore_names = bool(params.get("ignore_names"))
    hash_mb = int(params.get("hash_mb", 1))
    progress_mod.start(t, "query", "groups", total=None, source=None,
                       message="группировка дубликатов…")
    if kind == "file":
        cands = STORE.search_file_groups(min_bytes, use_date,
                                         cancel=t["cancel"])
    else:
        cands = STORE.search_dir_groups(min_bytes, use_date,
                                        ignore_names=ignore_names,
                                        cancel=t["cancel"])
    if t["cancel"].is_set():
        raise Cancelled()
    indexed = STORE.index_stats()
    if use_hash:
        excluded = make_excluder(STORE.list("excludes"))
        hashed, errors = hash_groups(kind, cands, hash_mb, t, t["cancel"],
                                     resume=t.get("resume"),
                                     excluded=excluded)
        if kind == "dir":
            hashed = _dir_post_containment(hashed)
        res = build_result(kind, cands, hashed, hash_mb, [], indexed,
                           errors=errors)
    else:
        res = build_result(kind, cands, None, hash_mb, [], indexed)
    if t["cancel"].is_set():
        raise Cancelled()
    _mark_incomplete(kind, res, use_hash, cancel=t["cancel"])
    res["index_generation"] = STORE.index_generation()
    progress_mod.finish(t)
    return res


def scan_task(t):
    """Задача вкладки: обход индекса (если нужно) → запрос групп → хэш (если нужно)."""
    kind = t["kind"].split("_", 1)[1]
    params = t.get("params") or {}
    # L9: Decimal — float не смещает точный порог на лишний байт
    min_bytes = int(Decimal(str(params.get("min_size_mb", 0))) * ONE_MB)
    use_date = bool(params.get("use_date"))
    use_hash = bool(params.get("use_hash"))
    ignore_names = bool(params.get("ignore_names"))  # только для вкладки dir
    hash_mb = int(params.get("hash_mb", 1))
    sources = STORE.list("sources")
    excludes = STORE.list("excludes")
    indexed = STORE.index_stats()
    if params.get("walk"):
        ws = params.get("walk_sources") or sources
        midpoint = None
        try:
            if STORE.index_stats_known() and (indexed["files"] + indexed["dirs"]) > 0:
                midpoint = indexed["files"] + indexed["dirs"]
        except Exception:
            midpoint = None
        t["_walk_total"] = midpoint
        progress_mod.start(
            t, "walk", "objects", total=midpoint,
            source="prev_index" if midpoint else None,
            estimated=bool(midpoint),
            message="обход источников…", files_done=0, dirs_done=0,
            legacy_phase="walk")
        # H3: признак незавершённого обхода коммитится ДО его начала —
        # при гибели процесса посреди обхода индекс будет считаться
        # неполным при следующем запуске (снимается после успеха)
        STORE.set_meta("walk_incomplete", 1)
        # local=True: обход не перезаписывает глобальные метаданные сам —
        # ниже объединяем накопленный список обойдённых источников.
        t["_count_sources"] = ws
        try:
            inaccessible = walk_index(ws, excludes, t, t["cancel"], local=True)
        finally:
            t.pop("_count_sources", None)
        if t["cancel"].is_set():
            raise Cancelled()
        known, per = _walk_meta()
        for s in ws:
            known.add(s)
            per[s] = sorted(excludes)
        now = time.time()
        STORE.set_meta("indexed_sources", sorted(known))
        STORE.set_meta("source_walked_excludes", per)
        STORE.set_meta("walked_excludes", sorted(excludes))
        STORE.set_meta("last_walk", now)
        STORE.set_meta("walk_incomplete", 0)
        progress_mod.update(t, phase="query", unit="groups", total=None,
                            source=None, estimated=False,
                            message="подсчёт активного индекса…",
                            legacy_phase="query")
        if t["cancel"].is_set():
            raise Cancelled()
        indexed = STORE.index_stats()
    else:
        inaccessible = []
    if t["cancel"].is_set():
        raise Cancelled()
    progress_mod.start(t, "query", "groups", total=None, source=None,
                       message="группировка дубликатов…",
                       legacy_phase="query")
    if kind == "file":
        cands = query_file_groups(min_bytes, use_date, excludes,
                                  sources=sources, cancel=t["cancel"])
    else:
        cands = query_dir_groups(min_bytes, use_date, excludes, hash_mode=use_hash,
                                 ignore_names=ignore_names, sources=sources,
                                 cancel=t["cancel"])
    if t["cancel"].is_set():
        raise Cancelled()
    if use_hash:
        hashed, errors = hash_groups(kind, cands, hash_mb, t, t["cancel"],
                                     resume=t.get("resume"),
                                     excluded=make_excluder(excludes))
        if kind == "dir":
            hashed = _dir_post_containment(hashed)
        res = build_result(kind, cands, hashed, hash_mb, inaccessible, indexed,
                           errors=errors)
    else:
        res = build_result(kind, cands, None, hash_mb, inaccessible, indexed)
    if t["cancel"].is_set():
        raise Cancelled()
    _mark_incomplete(kind, res, use_hash, cancel=t["cancel"])
    res["index_generation"] = STORE.index_generation()
    progress_mod.finish(t)
    return res


def _subtree_sig_disk(path, excluded, strict=False):
    """H2: сигнатура всего поддерева с диска — отсортированный список
    кортежей (относительный путь, "d"/"f", размер, время): у файлов —
    размер и mtime_ns, у каталогов — 0 и mtime в секундах (те же величины,
    что в индексе). Исключённые папки и симлинки пропускаются — как в обходе.
    strict=True (проверка перед перемещением): любая ошибка чтения/stat
    делает поддерево непроверенным (unreadable), а не пропускается.
    Возвращает (sig, err): err — None (успех), "gone" (каталога нет),
    "unreadable" (не читается: корень или вложенный каталог)."""
    base = path.rstrip("/")
    try:
        with os.scandir(path) as it:
            entries = list(it)
    except OSError as e:
        return None, ("gone" if e.errno == errno.ENOENT else "unreadable")
    out = []
    queue = list(entries)
    while queue:
        ent = queue.pop()
        try:
            if ent.is_symlink():
                continue
            if move_engine.is_service_name(ent.name):
                continue
            rel = ent.path[len(base) + 1:]
            if ent.is_dir(follow_symlinks=False):
                if excluded(ent.path):
                    continue
                try:
                    with os.scandir(ent.path) as it:
                        queue.extend(it)
                except OSError as e:
                    if e.errno == errno.ENOENT and not strict:
                        continue  # вложенный каталог исчез между уровнями
                    return None, "unreadable"
                try:
                    cmt = int(os.stat(ent.path).st_mtime)
                except OSError:
                    if strict:
                        return None, "unreadable"
                    cmt = 0
                out.append((rel, "d", 0, cmt, 0))
            elif ent.is_file(follow_symlinks=False):
                info = ent.stat(follow_symlinks=False)
                out.append((rel, "f", info.st_size, info.st_mtime_ns,
                            info.st_ctime_ns))
        except OSError:
            if strict:
                return None, "unreadable"
            continue
    out.sort()
    return out, None


def _subtree_sig_index(path):
    """H2: сигнатура всего поддерева из индекса — тот же формат, что у
    _subtree_sig_disk. H9: обход по индексирующему ключу parent_path
    (вместо префиксного сканирования всего индекса). None — записи
    каталога нет в индексе."""
    if _is_v4():
        return STORE.subtree_sig_index(path)
    if STORE.get_dir(path) is None:
        return None
    base = path.rstrip("/")
    out = []
    stack = [path]
    while stack:
        cur = stack.pop()
        for (pth, mtime) in STORE.q(
                "SELECT path, mtime FROM dirs WHERE parent_path = ?", (cur,)):
            out.append((pth[len(base) + 1:], "d", 0, mtime, 0))
            stack.append(pth)
        for (pth, size, mtime_ns, ctime_ns) in STORE.q(
                "SELECT path, size, mtime_ns, ctime_ns FROM files "
                "WHERE parent_path = ?", (cur,)):
            out.append((pth[len(base) + 1:], "f", size, mtime_ns or 0,
                        ctime_ns or 0))
    out.sort()
    return out


def _current_hash(p, tab, mb, st, cancel, excluded):
    """Текущий подтверждённый хэш N МБ (None — недостоим: нет записи или
    чтение не удалось). При отсутствии хэша или хэше при другом N —
    принудительный пересчёт: хэши с разным N сравнивать нельзя (C2)."""
    row = STORE.get_file(p) if tab == "file" else STORE.get_dir(p)
    if row is None:
        return None
    if row["hash"] and row["hash_mb"] == mb and row.get("hash_scheme") == HASH_SCHEME:
        return row["hash"]
    try:
        if tab == "file":
            return ensure_file_hash(p, mb, st, cancel)
        return ensure_dir_hash(p, mb, st, cancel, excluded)
    except OSError:
        return None


def _scan_summary(res):
    """Краткая сводка результата для отчёта об обновлении после сверки."""
    if not isinstance(res, dict):
        return None
    return {
        "group_count": res.get("group_count", 0),
        "files_total": res.get("files_total"),
        "dirs_total": res.get("dirs_total"),
        "wasted_bytes": res.get("wasted_bytes"),
        "freed_bytes": res.get("freed_bytes"),
    }


def build_verified_result(tab, rep, mb):
    """Собрать новый канонический результат поиска по итогам сверки:
    только подтверждённые хэшем бакеты >=2 (каждый бакет — отдельная
    группа), без выбывших/ошибочных/одиночных путей. Формат совпадает
    с результатом поиска, поэтому обновлённый список сразу используется
    для отображения и экспорта."""
    hashed = []
    errors = {}
    for g in rep.get("groups") or []:
        for s in g.get("statuses") or []:
            if s.get("error"):
                errors[s.get("path")] = s.get("error")
        for b in g.get("buckets") or []:
            paths = b.get("paths") or []
            if len(paths) < 2:
                continue
            bucket = []
            for p in paths:
                if tab == "file":
                    row = STORE.get_file(p)
                    if not row:
                        continue
                    bucket.append((p, row["size"], row["mtime"],
                                   row.get("hash"), row.get("hash_mb"),
                                   row.get("ino"), row.get("dev")))
                else:
                    row = STORE.get_dir(p)
                    if not row:
                        continue
                    bucket.append((p, row["size"], row["count"], row["mtime"]))
            if len(bucket) >= 2:
                size = g.get("size")
                if size is None:
                    size = bucket[0][1]
                if size is None:
                    continue
                gkey_use = (g.get("name"), int(size), g.get("date"))
                hashed.append((gkey_use, b.get("hash"), bucket, []))
    indexed = STORE.index_stats()
    res = build_result(tab, [], hashed, mb, [], indexed, errors=errors)
    res["index_generation"] = STORE.index_generation()
    res["verified"] = True
    res["verified_at"] = time.time()
    res["verified_hash_mb"] = mb
    res["verified_hash_scheme"] = HASH_SCHEME
    res["incomplete_groups"] = []
    return res


def verify_index(tab, groups, mb, use_date=False, task=None):
    """Сверка с диском + P1-03: изменения индекса увеличивают его версию;
    к отчёту добавляется updated_result — новый список только
    подтверждённых хэшем дубликатов. task — явная задача с прогрессом/отменой."""
    gen0 = STORE.index_generation()
    seq0 = STORE.index_mutation_seq()
    try:
        rep = _verify_index(tab, groups, mb, use_date=use_date, task=task)
    finally:
        # метаданные могли измениться внутри (upsert/drop) без явного bump;
        # если ensure_file_hash уже поднял версию — второй раз не увеличиваем
        if STORE.index_mutation_seq() != seq0 and \
                STORE.index_generation() == gen0:
            STORE.bump_index_generation()
    rep["index_changed"] = STORE.index_generation() != gen0
    rep["index_generation"] = STORE.index_generation()
    rep["updated_result"] = build_verified_result(tab, rep, mb)
    return rep


def _verify_index(tab, groups, mb, use_date=False, task=None):
    """Точечная сверка найденных групп с диском и переоценка членства (C2):
    после обновления статусов каждый член получает текущий хэш при N МБ
    (пересчёт принудителен — хэши при разном N и устаревшие хэши
    недопустимы) и переукладывается в корзины по хэшу. Вердикт группы:
    still_duplicate — true (≥2 членов с одинаковым хэшем), false (≥2
    члена, хэши попарно различны), null (<2 подтверждённых — неизвестно);
    left — члены, вышедшие из группы (для true — не попавшие в выигравшую
    корзину; для false — все; для null — неподтверждённые).
    Статусы членов (M5): ok / changed / new / deleted (ENOENT — запись
    удаляется), inaccessible (EACCES/EPERM — запись НЕ удаляется: файл
    существует, починит следующий полный обход), error (прочие сбои
    ввода-вывода), changed_type (файл стал каталогом/симлинком и наоборот
    — запись удаляется).
    Каталоги сверяются рекурсивно по всему поддереву (H2): changed/ok
    определяется сравнением сигнатур всех вложенных элементов; в ok-ветке
    кэшу хэша доверяем, потому что совпадение сигнатур гарантирует его
    актуальность. use_date: член с иной датой изменения выходит из группы.
    Точечная правка файла синхронизирует родителя локальным обходом и
    цепочку агрегатов предков (M10); хэши предков инвалидируются обходом
    и заменой строки файла (C3, H6). Локальный обход не трогает глобальные
    метаданные (H3)."""
    if task is not None:
        st = task
        cancel = task["cancel"]
        task["phase"] = "verify"
        task["total"] = sum(len(g.get("paths") or []) for g in groups)
        task["hashed"] = 0
        if task.get("_prog") is not None:
            progress_mod.start(task, "verify", "files", total=task["total"],
                               source="exact",
                               message="сверка актуальности…")
    else:
        st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        cancel = threading.Event()
    now = time.time()
    excluded = make_excluder(STORE.list("excludes"))
    covered = make_cover(STORE.list("sources"))  # H4: область сверки
    out = []

    def sync_parent(p):
        """Локальный обход родителя файла + агрегаты предков. Инвариант H9:
        строка файла существует только под проиндексированным родителем —
        если родителя в индексе нет, обход его создаёт (иначе равенственные
        удаления по parent_path файл пропустили бы). Корень "/" не обходим:
        такие пути вне пользовательских источников."""
        parent = os.path.dirname(p)
        if parent and parent != "/":
            if _is_v4():
                STORE.refresh_path_parent(p)
            else:
                walk_index([parent], [], st, cancel, local=True)
                STORE.refresh_agg_chain(parent)

    for g in groups:
        if cancel.is_set():
            raise Cancelled()
        ohash = g.get("hash")
        gdate = g.get("date")
        statuses = []
        confirm = {}  # path → подтверждённый хэш при mb
        for p in g.get("paths", []):
            if cancel.is_set():
                raise Cancelled()
            if task is not None:
                task["message"] = p
                task["hashed"] = task.get("hashed", 0) + 1
                if task.get("_prog") is not None:
                    progress_mod.update(
                        task, phase="verify", unit="files",
                        done=task["hashed"], total=task.get("total"),
                        message=p)
            if task is not None and callable(task.get("_on_item")):
                task["_on_item"](p)
            entry = {"path": p}
            if not covered(p):
                # индекс хранит строки и отключённых источников, но сверка
                # работает только в активной области и не трогает их
                entry["status"] = "out_of_scope"
                statuses.append(entry)
                continue
            if tab == "file":
                row = STORE.get_file(p)
                try:
                    info = os.stat(p, follow_symlinks=False)
                except OSError as e:
                    if e.errno == errno.ENOENT:
                        STORE.delete_file(p)
                        sync_parent(p)
                        entry["status"] = "deleted"
                    elif e.errno in (errno.EACCES, errno.EPERM):
                        # M5: файл существует, но не читается — запись не
                        # удаляем (иначе следующий обход потерял бы члена)
                        entry["status"] = "inaccessible"
                    else:
                        entry["status"] = "error"
                        entry["error"] = str(_stat_error(p, e))
                    statuses.append(entry)
                    continue
                if not stat.S_ISREG(info.st_mode):
                    # был файлом — стал каталогом/симлинком/устройством
                    STORE.delete_file(p)
                    sync_parent(p)
                    entry["status"] = "changed_type"
                    statuses.append(entry)
                    continue
                fp = _fp_of_stat(info)
                if row is None:
                    if not covered(p):
                        # H4: сверка не воскрешает пути вне текущей
                        # области источников (старые группы могли
                        # содержать их)
                        entry["status"] = "out_of_scope"
                        statuses.append(entry)
                        continue
                    STORE.upsert_file(p, os.path.basename(p), fp[0], fp[1],
                                      fp[2], now, fp[3], fp[4], fp[5])
                    sync_parent(p)
                    entry["status"] = "new"
                elif _row_fp(row) != fp:
                    if STORE.upsert_file(p, row["name"], fp[0], fp[1], fp[2],
                                         now, fp[3], fp[4], fp[5]):
                        STORE.invalidate_ancestors(p)
                    sync_parent(p)
                    entry["status"] = "changed"
                else:
                    entry["status"] = "ok"
                if entry["status"] == "ok":
                    h = _current_hash(p, tab, mb, st, cancel, excluded)
                    if h:
                        entry["hash"] = h
                        confirm[p] = h
                    else:
                        entry["error"] = "хэш недоступен"
                else:
                    try:
                        h = ensure_file_hash(p, mb, st, cancel)
                        entry["hash"] = h
                        entry["rehashed"] = True
                        confirm[p] = h
                    except OSError as e:
                        entry["error"] = str(e)
                statuses.append(entry)
            else:
                d = STORE.get_dir(p)
                if os.path.lexists(p) and not os.path.isdir(p):
                    # был каталогом — стал файлом/симлинком
                    STORE.drop_path(p)
                    sync_parent(p)
                    entry["status"] = "changed_type"
                    statuses.append(entry)
                    continue
                disk_sig, serr = _subtree_sig_disk(p, excluded)
                if serr == "gone":
                    if d:
                        STORE.drop_path(p)
                    sync_parent(p)
                    entry["status"] = "deleted"
                    statuses.append(entry)
                    continue
                if serr == "unreadable":
                    # M5: поддерево существует, но не читается — запись не
                    # удаляем и не трогаем (полный обход починит позже)
                    entry["status"] = "inaccessible"
                    statuses.append(entry)
                    continue
                idx_sig = _subtree_sig_index(p)
                if d is None or idx_sig != disk_sig:
                    # новый или изменившийся — переобход поддерева и хэш
                    if _is_v4():
                        STORE.update_subtree(p)
                    else:
                        walk_index([p], [], st, cancel, local=True)
                        STORE.refresh_agg_chain(p)
                    entry["status"] = "new" if d is None else "changed"
                    try:
                        h = ensure_dir_hash(p, mb, st, cancel, excluded)
                        entry["hash"] = h
                        entry["rehashed"] = True
                        confirm[p] = h
                    except OSError as e:
                        entry["error"] = str(e)
                    statuses.append(entry)
                    continue
                entry["status"] = "ok"
                h = _current_hash(p, tab, mb, st, cancel, excluded)
                if h:
                    entry["hash"] = h
                    confirm[p] = h
                else:
                    entry["error"] = "хэш недоступен"
                statuses.append(entry)
        # use_date: член с иной датой изменения вышел из группы (C2)
        if use_date and gdate is not None:
            for p in list(confirm):
                try:
                    if int(os.stat(p).st_mtime) != gdate:
                        del confirm[p]
                except OSError:
                    del confirm[p]
        buckets = {}
        for p, h in confirm.items():
            buckets.setdefault(h, []).append(p)
        # при равенстве корзин приоритет — корзине исходного хэша
        ordered = sorted(buckets.items(),
                         key=lambda kv: (-len(kv[1]), kv[0] != ohash))
        win = ordered[0][1] if ordered else []
        if len(win) >= 2:
            still = True
        elif len(confirm) >= 2:
            still = False
        else:
            still = None
        paths = g.get("paths", [])
        if still is True:
            left = [p for p in paths if p not in win]
        elif still is False:
            left = list(paths)
        else:
            left = [p for p in paths if p not in confirm]
        # новые подтверждённые группы (бакеты >=2) и пути, выбывшие из
        # списка дубликатов — для обновления результата и отчёта
        confirmed_buckets = [
            {"hash": h, "paths": list(ps)}
            for h, ps in ordered if len(ps) >= 2]
        kept_set = {p for b in confirmed_buckets for p in b["paths"]}
        dropped = [p for p in paths if p not in kept_set]
        out.append({"name": g.get("name"), "size": g.get("size"),
                    "date": g.get("date"), "statuses": statuses,
                    "still_duplicate": still, "left": left,
                    "buckets": confirmed_buckets, "dropped": dropped})
    return {"tab": tab, "groups": out, "checked_at": now,
            "hash_mb": mb, "use_date": bool(use_date)}

# задачи (фоновые потоки)
# ---------------------------------------------------------------------------

TASKS = {}
_TASKS_LOCK = threading.Lock()
_SYNC_ACTIVE = 0
_task_seq = 0

# последние результаты по каждому виду (для экспорта):
#   {"file"|"dir": {"scan": результат|None, "verify": результат|None,
#                   "params": dict|None, "stale": bool}}
#   stale=True — после refresh_only: результат прежнего поиска, индекс уже
#   другой (M6/M7)
LAST_RESULTS = {"file": {"scan": None, "verify": None, "params": None,
                         "stale": False, "generation": None},
                "dir":  {"scan": None, "verify": None, "params": None,
                         "stale": False, "generation": None}}
_LAST_LOCK = threading.Lock()


def _slot_stale(slot, cur_gen=None):
    """P1-03: результат устарел, если индекс изменился после его
    построения (глобальная версия) или выставлена явная пометка."""
    if not slot.get("scan"):
        return False
    if slot.get("stale"):
        return True
    if cur_gen is None:
        cur_gen = STORE.index_generation()
    gen = slot.get("generation")
    return gen is not None and gen != cur_gen

# L1: дефолты общих настроек (используются и при выдаче /api/state,
# и сервером при отсутствии сохранённых значений)
DEFAULT_SHARED = {"use_date": True, "use_hash": False, "hash_mb": 1}

# Состояние вкладки «Удаление»: один загруженный XLSX и один проверенный
# план. Хранится в памяти процесса (после перезапуска файл загружается заново).
MOVE_STATE = {"upload": None, "checked": None}
_MOVE_LOCK = threading.Lock()
V4_VERIFIED = {}  # search_id -> отчёт последней сверки всего результата


def _current_hash_mb():
    shared = STORE.get_setting("shared")
    shared = shared if isinstance(shared, dict) else {}
    try:
        mb = int(shared.get("hash_mb", DEFAULT_SHARED["hash_mb"]))
    except (TypeError, ValueError, OverflowError):
        mb = DEFAULT_SHARED["hash_mb"]
    return mb if mb >= 1 else DEFAULT_SHARED["hash_mb"]


def _move_check_task(t):
    """Задача «Проверить файл»: читает XLSX и диск, ничего не меняет."""
    try:
        report, plan = move_engine.check_move(
            t, STORE, t["upload"], t["hash_mb"], t["sources"], t["excludes"],
            make_excluder(t["excludes"]),
            lambda p, ex: _subtree_sig_disk(p, ex, strict=True))
    except move_engine.MoveCancelled:
        raise Cancelled()
    if report.get("can_move"):
        with _MOVE_LOCK:
            # проверка действительна только для текущего загруженного файла
            up = MOVE_STATE.get("upload")
            if up and up.get("upload_id") == report.get("upload_id"):
                MOVE_STATE["checked"] = {
                    "check_id": report["check_id"],
                    "upload_id": up["upload_id"],
                    "upload_sha256": up["sha256"],
                    "hash_mb": t["hash_mb"],
                    "sources": list(t["sources"]),
                    "excludes": list(t["excludes"]),
                    "plan": plan,
                    "report": report,
                    "checked_at": time.time(),
                }
    return report


def _refresh_index_after_moves(moved):
    """P2-02: убрать перемещённые пути из индекса и точечно обновить
    родителей/предков без повторного обхода диска. Возвращает True только
    при успешном обновлении: при ошибке версия индекса НЕ меняется, а
    партия должна остаться незавершённой (running) для восстановления."""
    if not moved:
        return True
    items = [(m["path"], m.get("kind") or "file") for m in moved]
    try:
        STORE.apply_removed_paths(items)
    except Exception as e:
        log("ВНИМАНИЕ: не удалось обновить индекс после перемещения: %s" % e)
        return False
    STORE.bump_index_generation()
    with _LAST_LOCK:
        for k in LAST_RESULTS:
            if LAST_RESULTS[k].get("scan"):
                LAST_RESULTS[k]["stale"] = True
    return True


def _recovery_target_state(src, dest, target):
    """Состояние цели партии при восстановлении после сбоя.
    Возвращает 'moved' | 'not_moved' | 'unknown'. Использует сохранённые в
    плане dev/ino: новый файл с тем же именем на исходном месте не должен
    маскировать уже перемещённый старый объект, а неясные случаи не
    закрываются автоматически."""
    src_exists = os.path.lexists(src)
    dest_exists = os.path.lexists(dest)
    t_dev, t_ino = target.get("dev"), target.get("ino")
    have_id = t_dev is not None and t_ino is not None

    def matches(path):
        try:
            st = os.lstat(path)
        except OSError:
            return False
        return (st.st_dev, st.st_ino) == (t_dev, t_ino)

    if not src_exists and dest_exists:
        if not have_id:
            return "moved"  # план старого формата без отпечатка
        return "moved" if matches(dest) else "unknown"
    if src_exists and not dest_exists:
        if not have_id:
            return "not_moved"
        return "not_moved" if matches(src) else "unknown"
    if src_exists and dest_exists:
        if not have_id:
            return "unknown"
        # Исходный путь занят новым объектом, а в корзине — старый
        # перемещённый: это не «не перемещался», а состоявшийся перенос.
        if matches(dest) and not matches(src):
            return "moved"
        return "unknown"
    return "unknown"  # нет ни исходника, ни объекта в корзине


def recover_move_runs(store=None, log_fn=None):
    """Завершение незавершённых партий перемещения после сбоя.
    Партия закрывается автоматически только если все источники доступны,
    а состояние каждой цели достоверно определено по паре
    «исходник/корзина» и сохранённым dev/ino. Неясные состояния и
    недоступные источники оставляют запись running для следующей попытки.
    После записи истории/заметок индекс обновляется ДО закрытия партии;
    ошибка индекса также оставляет партию незавершённой."""
    store = store or STORE
    log_fn = log_fn or log
    recovered = []
    try:
        runs = store.open_move_runs()
    except Exception as e:
        log_fn("ВНИМАНИЕ: не удалось проверить незавершённые партии: %s" % e)
        return recovered
    for run in runs:
        batch_id = run.get("batch_id")
        plan = run.get("plan") if isinstance(run.get("plan"), dict) else {}
        targets = plan.get("targets") if isinstance(plan.get("targets"), list) else []
        try:
            plan_sources = plan.get("sources")
            if not isinstance(plan_sources, list) or not plan_sources:
                plan_sources = sorted({
                    t.get("source") for t in targets
                    if isinstance(t, dict) and isinstance(t.get("source"), str)})
            unavailable = [s for s in plan_sources
                           if not isinstance(s, str) or not os.path.isdir(s)]
            if unavailable:
                log_fn("ВНИМАНИЕ: восстановление партии %s отложено — "
                       "источник недоступен: %s"
                       % (batch_id, ", ".join(str(x) for x in unavailable)))
                continue

            moved_specs = []
            unknown = []
            for t in targets:
                if not isinstance(t, dict):
                    unknown.append({"path": None,
                                    "reason": "повреждённая запись плана"})
                    continue
                src = t.get("path")
                source = t.get("source")
                kind = t.get("kind") or "file"
                if not isinstance(src, str) or not isinstance(source, str):
                    unknown.append({"path": src,
                                    "reason": "некорректный путь в плане"})
                    continue
                if not os.path.isdir(source):
                    unknown.append({"path": src,
                                    "reason": "источник недоступен: %s" % source})
                    continue
                rel = os.path.relpath(src, source)
                if rel.startswith("..") or os.path.isabs(rel):
                    unknown.append({"path": src,
                                    "reason": "путь вне источника"})
                    continue
                binp = os.path.join(source.rstrip("/"), move_engine.SERVICE_BIN)
                dest = os.path.join(binp, batch_id, rel)
                state = _recovery_target_state(src, dest, t)
                if state == "not_moved":
                    continue
                if state == "unknown":
                    unknown.append({
                        "path": src,
                        "reason": "состояние объекта не определено "
                                  "(исходник/корзина не совпадают с отпечатком)"})
                    continue
                moved_specs.append((t, src, source, kind, binp, dest))
            if unknown:
                sample = "; ".join(
                    "%s: %s" % (u.get("path") or "—", u.get("reason"))
                    for u in unknown[:5])
                log_fn("ВНИМАНИЕ: партия %s не закрыта автоматически: %s%s"
                       % (batch_id, sample,
                          " (и ещё %d)" % (len(unknown) - 5)
                          if len(unknown) > 5 else ""))
                continue

            moved = []
            notes = {}
            for t, src, source, kind, binp, dest in moved_specs:
                originals = list(t.get("originals") or [])
                warnings = list(t.get("warnings") or [])
                if not store.history_has_moved(batch_id, src):
                    ts = time.time()
                    ev = {"ts": ts, "batch_id": batch_id, "status": "moved",
                          "item_type": kind, "source_path": src,
                          "dest_path": dest, "originals": originals,
                          "warnings": warnings, "reason": None,
                          "source_root": source,
                          "export_id": plan.get("export_id"),
                          "row_id": t.get("row_id")}
                    line = move_engine._log_line(
                        ts, batch_id, "ПЕРЕМЕЩЁН", kind, src, dest,
                        originals=originals, warnings=warnings)
                    try:
                        if os.path.isdir(binp):
                            move_engine._append_log_file(binp, line)
                            ev["log_written"] = True
                        else:
                            ev["log_written"] = False
                    except OSError as e:
                        ev["log_written"] = False
                        ev["log_error"] = str(e)
                    try:
                        store.history_add(ev)
                    except Exception as e:
                        log_fn("ВНИМАНИЕ: история при восстановлении: %s" % e)
                moved.append({"path": src, "dest": dest, "kind": kind,
                              "originals": originals, "warnings": warnings})
                note_dir = os.path.dirname(src)
                notes.setdefault(note_dir, []).append({
                    "name": os.path.basename(src),
                    "type": "ПАПКА" if kind == "dir" else "ФАЙЛ",
                    "dest": dest, "originals": originals})
            if moved:
                for nd, entries in notes.items():
                    if not os.path.isdir(nd) or move_engine.is_service_path(nd):
                        continue
                    try:
                        move_engine.update_dedup_note(nd, entries, time.time(),
                                                      log_fn)
                    except OSError as e:
                        log_fn("ВНИМАНИЕ: не удалось обновить !DEDUP.txt в %s: %s"
                               % (nd, e))
                if not _refresh_index_after_moves(moved):
                    log_fn("ВНИМАНИЕ: партия %s: индекс не обновлён — "
                           "запись оставлена незавершённой" % batch_id)
                    continue
            store.move_run_finish(run["id"], "recovered")
            if moved:
                log_fn("восстановлена партия %s после сбоя: перемещено %d"
                       % (batch_id, len(moved)))
            recovered.append({"id": run["id"], "batch_id": batch_id,
                              "moved": moved})
        except Exception as e:
            log_fn("ВНИМАНИЕ: восстановление партии %s не удалось: %s"
                   % (batch_id, e))
    return recovered


def _move_exec_task(t):
    """Задача «Переместить в корзину»: выполняет замороженный план.
    Окончательный статус партии (finished/cancelled) фиксируется только
    ПОСЛЕ успешного обновления индекса; иначе запись остаётся running и
    будет дозавершена recover_move_runs()."""
    plan = t["plan"]
    excluded = make_excluder(plan.get("excludes") or [])
    try:
        result = move_engine.execute_moves(
            t, STORE, plan, log_fn=log, excluded=excluded,
            sig_disk_fn=lambda p, ex: _subtree_sig_disk(p, ex, strict=True))
    except move_engine.MoveCancelled:
        raise Cancelled()
    moved = result.get("moved") or []
    progress_mod.start(t, "finalize", "steps", total=None, source=None,
                       message="обновление индекса после перемещения…",
                       legacy_phase="move")
    if not _refresh_index_after_moves(moved):
        result["index_refresh_error"] = (
            "не удалось обновить индекс после перемещения; партия оставлена "
            "незавершённой и будет восстановлена при следующем запуске")
        progress_mod.finish(t)
        return result
    if result.get("plan_saved"):
        try:
            STORE.move_run_finish(
                result.get("run_id"),
                "cancelled" if result.get("cancelled") else "finished")
        except Exception as e:
            log("ВНИМАНИЕ: не удалось сохранить состояние партии: %s" % e)
            result["run_finish_error"] = str(e)
    progress_mod.finish(t)
    return result


def _bench_hash_task(t):
    """Диагностика скорости полного SHA-256: читает выбранный файл
    последовательно блоками BENCH_CHUNK, ничего не изменяя на диске."""
    path = t["path"]
    try:
        st0 = os.lstat(path)
    except OSError as e:
        raise RuntimeError("нет доступа к файлу: %s" % e)
    if not stat.S_ISREG(st0.st_mode):
        raise RuntimeError("выбранный путь не является обычным файлом")
    total = st0.st_size
    t["size_bytes"] = total
    t["total_bytes"] = total
    t["done_bytes"] = 0
    t["elapsed_sec"] = 0.0
    t["speed_mbps"] = 0.0
    t["phase"] = "bench"
    t["message"] = os.path.basename(path)
    progress_mod.start(t, "read", "bytes", total=total, source="exact",
                       message=os.path.basename(path))
    started = time.monotonic()
    h = hashlib.sha256()
    read = 0
    try:
        with open(path, "rb") as f:
            while True:
                if t["cancel"].is_set():
                    raise Cancelled()
                chunk = f.read(BENCH_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                read += len(chunk)
                elapsed = max(time.monotonic() - started, 1e-6)
                t["done_bytes"] = read
                t["elapsed_sec"] = elapsed
                t["speed_mbps"] = read / elapsed / ONE_MB
                progress_mod.update(t, phase="read", unit="bytes",
                                    done=read, total=total,
                                    message=os.path.basename(path))
    except Cancelled:
        raise
    except OSError as e:
        raise RuntimeError("ошибка чтения файла: %s" % e)
    elapsed = max(time.monotonic() - started, 1e-9)
    changed = False
    try:
        st1 = os.lstat(path)
        changed = (st1.st_size != st0.st_size or
                   st1.st_mtime_ns != st0.st_mtime_ns or
                   st1.st_ino != st0.st_ino)
    except OSError:
        changed = True
    speed = read / elapsed / ONE_MB if elapsed > 0 else 0.0
    result = {
        "path": path, "file_size": total, "size_bytes": read,
        "elapsed_sec": elapsed, "speed_mbps": speed,
        "sha256": h.hexdigest(), "changed": changed,
        "chunk_bytes": BENCH_CHUNK,
    }
    log("диагностика SHA-256: %s, %d байт, %.3f с, %.2f МиБ/с%s"
        % (path, read, elapsed, speed,
           " (файл изменился во время чтения)" if changed else ""))
    progress_mod.update(t, phase="read", unit="bytes", done=read,
                        total=total, message=os.path.basename(path))
    progress_mod.finish(t)
    return result


def _draft_scope_ok(payload):
    """H6: область черновика (источники+исключения на момент паузы)
    совпадает с текущей? Нет — продолжение возможно только с обходом."""
    scope = payload.get("scope") if isinstance(payload, dict) else None
    if not isinstance(scope, dict):
        return False
    return (sorted(scope.get("sources") or []) == sorted(STORE.list("sources"))
            and sorted(scope.get("excludes") or []) == sorted(STORE.list("excludes")))


def _create_task_locked(kind, verify_of=None):
    """Создать задачу; вызывать под _TASKS_LOCK (H8: проверка «есть ли
    выполняющаяся задача» и создание — одно атомарное действие)."""
    global _task_seq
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


def create_task(kind, verify_of=None):
    with _TASKS_LOCK:
        return _create_task_locked(kind, verify_of)


def public_task(t):
    out = {k: v for k, v in t.items()
           if k not in ("cancel", "pause", "fn", "resume", "upload", "plan",
                        "sources", "excludes")
           and not str(k).startswith("_")}
    out["progress"] = progress_mod.snapshot(t, t.get("state"))
    return out


def _busy_without_update_locked():
    return (_SYNC_ACTIVE > 0
            or any(t["state"] == "running" for t in TASKS.values()))


def _any_running_locked():
    return _busy_without_update_locked() or _UPDATE_LOCK.locked()


def _any_running():
    """Единый writer-gate: активная задача, синхронная операция
    (сверка/обслуживание/изменение источников) или обновление кода."""
    with _TASKS_LOCK:
        return _any_running_locked()


class BusyError(Exception):
    pass


@contextmanager
def _sync_operation():
    """Эксклюзивная короткая/явная операция без фонового процесса:
    блокирует задачи и другие изменения на время выполнения."""
    global _SYNC_ACTIVE
    with _TASKS_LOCK:
        if _any_running_locked():
            raise BusyError("индекс в базе занят: выполняется задача или обновление")
        _SYNC_ACTIVE += 1
    try:
        yield
    finally:
        with _TASKS_LOCK:
            _SYNC_ACTIVE -= 1


def _worker(fn, task):
    try:
        task["result"] = fn(task)
        task["state"] = "done"
        kind_name = task["kind"]
        is_scan = kind_name.startswith("scan_") and "_" in kind_name
        base = kind_name.split("_", 1)[1] if "_" in kind_name else kind_name
        # M8 (частично): история задач для клиента — метаданные (poll только
        # активной задачи, /api/state — метаданные). Полные результаты
        # завершённых задач истории освобождаем: в памяти остаются последний
        # результат вкладки (LAST_RESULTS) и текущая задача. Полная схема M8
        # (пагинация, виртуализация, стриминг) — отдельная работа.
        with _TASKS_LOCK:
            for tid, t in TASKS.items():
                if tid != task["id"] and t["kind"] == task["kind"] \
                        and t.get("result") is not None:
                    t["result"] = None
        if is_scan and not task.get("refresh_only"):
            # M6: служебное обновление индекса не затирает последний результат
            gen = STORE.index_generation()
            with _LAST_LOCK:
                LAST_RESULTS[base]["scan"] = task["result"]
                LAST_RESULTS[base]["params"] = task.get("params")
                LAST_RESULTS[base]["stale"] = False
                LAST_RESULTS[base]["generation"] = gen
            STORE.delete_paused(base)
        elif is_scan:
            # M6/M7: refresh_only только обновил индекс — прежний результат
            # остаётся, но помечается устаревшим (данные могли измениться)
            with _LAST_LOCK:
                if LAST_RESULTS[base].get("scan"):
                    LAST_RESULTS[base]["stale"] = True
    except Paused as p:
        base = task["kind"].split("_", 1)[1] if "_" in task["kind"] else task["kind"]
        STORE.save_paused(base, task["kind"], task.get("params") or {},
                          {"ckpt": p.ckpt,
                           # H6: черновик привязан к области поиска —
                           # при её изменении продолжение требует обхода
                           "scope": {"sources": STORE.list("sources"),
                                     "excludes": STORE.list("excludes")}})
        task["state"] = "paused"
    except Cancelled:
        if task["phase"] == "walk":
            # прерванный обход оставляет индекс неполным — следующий скан
            # обходит заново (см. _scan_start), а UI показывает пометку
            STORE.set_meta("walk_incomplete", 1)
        task["state"] = "cancelled"
    except Exception as e:
        if task["phase"] == "walk":
            STORE.set_meta("walk_incomplete", 1)
        task["state"] = "error"
        task["error"] = "%s: %s" % (type(e).__name__, e)
        # P3: полный контекст смерти — фаза, счётчики, RSS. Следующая
        # ошибка сама объясняет себя, без скриншотов и гаданий по фазе
        log("ошибка задачи %s (фаза=%s, просмотрено %d записей / %d каталогов, "
            "RSS %s МБ):\n%s" % (task["id"], task.get("phase"),
                                 task.get("files_seen", 0), task.get("dirs_seen", 0),
                                 rss_mb(), traceback.format_exc()))
    finally:
        progress_mod.finish(task)
        task["finished"] = time.time()
        # P2-01: тяжёлые входные данные задачи (XLSX, план, группы сверки)
        # не удерживаем в истории завершённых задач — после fn() они не нужны.
        for _key in ("upload", "plan", "groups", "resume"):
            task.pop(_key, None)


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


def _store_verify_result(tab, rep):
    """Обновить LAST_RESULTS вкладки после сверки (общая часть sync/async)."""
    new_scan = rep.get("updated_result")
    with _LAST_LOCK:
        old = LAST_RESULTS.get(tab) or {}
        old_scan = old.get("scan")
        rep["summary_before"] = _scan_summary(old_scan)
        if new_scan is not None and old_scan is not None:
            params = dict(old.get("params") or {})
            params["use_hash"] = True
            params["hash_mb"] = rep.get("hash_mb")
            rep["summary_after"] = _scan_summary(new_scan)
            LAST_RESULTS[tab] = {
                "scan": new_scan, "verify": rep, "params": params,
                "stale": False,
                "generation": STORE.index_generation(),
            }
        else:
            old["verify"] = rep
            LAST_RESULTS[tab] = old


def _verify_task(t):
    try:
        rep = verify_index(t["tab"], t["groups"], t["hash_mb"],
                           use_date=t.get("use_date", False), task=t)
    except Cancelled:
        raise
    _store_verify_result(t["tab"], rep)
    return rep


def _build_indexes_task(t):
    """Явная задача построения поисковых SQL-индексов (кнопка в
    обслуживании). Прогресс — по числу индексов; отмена прерывает текущий
    CREATE INDEX, уже построенные индексы остаются."""
    started = {"v": False}

    def progress(done, total, msg):
        t["phase"] = "indexes"
        t["hashed"] = done
        t["total"] = total
        if msg:
            t["message"] = msg
        if not started["v"]:
            started["v"] = True
            progress_mod.start(t, "indexes", "steps", total=total,
                               source="exact", message=msg or "",
                               done=done)
        else:
            progress_mod.update(t, phase="indexes", unit="steps", done=done,
                                total=total, message=msg or "")
    res = STORE.build_search_indexes(progress=progress, cancel=t["cancel"])
    progress_mod.finish(t)
    return res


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
            obj = json.loads(self.rfile.read(n).decode("utf-8"))
        except Exception:
            return None
        # M7: тело API — всегда объект; список/строка/число → 400 у вызывающих
        return obj if isinstance(obj, dict) else None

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

    # L3: прочие методы — единый JSON 405 (вместо HTML 501 от базового класса)
    def _drain_body(self):
        """Ревью: непрочитанное тело портит следующий запрос на том же
        keep-alive-соединении (protocol_version = HTTP/1.1)."""
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        if n > 0:
            try:
                self.rfile.read(n)
            except Exception:
                pass

    def do_PUT(self):
        self._drain_body()
        self._err(405, "метод не поддерживается")

    def do_PATCH(self):
        self._drain_body()
        self._err(405, "метод не поддерживается")

    def do_OPTIONS(self):
        self._drain_body()
        self._err(405, "метод не поддерживается")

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

    def _origin_allowed(self):
        """Минимальная CSRF-защита для доверенной LAN: если браузер прислал
        Origin/Referer, их хост должен совпадать с Host запроса. Запросы без
        этих заголовков (curl, скрипты, внутренние вызовы) не блокируются."""
        if self.command in ("GET", "HEAD"):
            return True
        host = (self.headers.get("Host") or "").strip().lower()
        origin = self.headers.get("Origin")
        if origin is not None:
            if origin.strip().lower() == "null":
                return False
            op = urlparse(origin)
            return bool(op.netloc) and op.netloc.lower() == host
        ref = self.headers.get("Referer")
        if ref:
            rp = urlparse(ref)
            return bool(rp.netloc) and rp.netloc.lower() == host
        return True

    def _dispatch(self, method):
        u = urlparse(self.path)
        p = u.path
        qs = parse_qs(u.query)

        if method not in ("GET", "HEAD") and p.startswith("/api/") \
                and not self._origin_allowed():
            return self._err(403, "запрос с другого Origin запрещён")

        # --- статика ---
        if p in ("/", "/index.html"):
            return self._static("index.html")
        if p in ("/app.js", "/style.css"):
            return self._static(p.lstrip("/"))

        # --- API ---
        if p == "/api/health":
            return self._json(200, {"ok": True, "version": VERSION,
                                    "boot_id": BOOT_ID,
                                    "uid": os.getuid(), "gid": os.getgid(),
                                    "db_persistent": STORE.persistent})

        if p == "/api/diagnostics" and method == "GET":
            diag_fn = getattr(STORE, "diagnostics", None)
            if diag_fn is None:
                return self._err(404, "диагностика v4 недоступна")
            exact = qs.get("exact", ["0"])[0] in ("1", "true", "yes")
            try:
                info = diag_fn(exact=exact)
            except Exception as e:
                return self._err(500, "ошибка диагностики: %s" % e)
            info["version"] = VERSION
            info["boot_id"] = BOOT_ID
            info["process_rss_mb"] = rss_mb()
            return self._json(200, info)

        if p == "/api/state":
            return self._json(200, self._state())

        if p == "/api/logs":
            # P3: журнал для терминальной панели — строки с seq > since
            try:
                since = int(qs.get("since", ["0"])[0])
            except (TypeError, ValueError):
                since = 0
            lines, seq = logs_since(since)
            return self._json(200, {"lines": lines, "seq": seq})

        if p == "/api/update" and method == "POST":
            # v2: обновление кода из UI. Пока идёт задача — отказ: своп
            # кода под пишущим обходом недопустим. Параллельные обновления
            # не допускаются: второй запрос получает 409.
            if not _UPDATE_LOCK.acquire(False):
                return self._err(409, "обновление уже выполняется — дождитесь завершения")
            with _TASKS_LOCK:
                busy = _busy_without_update_locked()
            if busy:
                _release_update_lock()
                return self._err(409, "идёт задача или операция — дождитесь завершения")
            try:
                path = do_update()
            except Exception as e:
                _release_update_lock()
                log("update: ошибка: %s: %s" % (type(e).__name__, e))
                return self._err(500, "обновление: %s: %s"
                                 % (type(e).__name__, e))
            # блокировка остаётся до замены процесса; restart_into снимет её,
            # если execv не удался/вернулся (например, в тестовом окружении)
            try:
                restart_into(path, on_fail=_release_update_lock)
            except Exception as e:
                _release_update_lock()
                log("update: ошибка запуска перезапуска: %s: %s"
                    % (type(e).__name__, e))
                return self._err(500, "обновление: ошибка перезапуска: %s: %s"
                                 % (type(e).__name__, e))
            return self._json(200, {"ok": True, "restarting": True})

        if p == "/api/browse":
            return self._browse(qs.get("path", [None])[0])

        if p == "/api/bench/browse":
            if method != "GET":
                return self._err(405, "метод не поддерживается")
            return self._bench_browse(qs.get("path", [None])[0])

        if p == "/api/bench/hash":
            if method != "POST":
                return self._err(405, "метод не поддерживается")
            return self._bench_hash_start()

        if p == "/api/export":
            if method == "GET":
                if _is_v4() and qs.get("search_id"):
                    return self._export_v4_search(qs.get("search_id")[0])
                return self._export(qs.get("kind", [None])[0])
            return self._err(405, "метод не поддерживается")

        if p == "/api/move/upload":
            if method != "POST":
                return self._err(405, "метод не поддерживается")
            return self._move_upload(qs)

        if p == "/api/move/check":
            if method != "POST":
                return self._err(405, "метод не поддерживается")
            return self._move_check()

        if p == "/api/move/execute":
            if method != "POST":
                return self._err(405, "метод не поддерживается")
            return self._move_execute()

        if p == "/api/history":
            if method != "GET":
                return self._err(405, "метод не поддерживается")
            try:
                limit = int(qs.get("limit", ["2000"])[0])
            except (TypeError, ValueError):
                limit = 2000
            limit = max(1, min(limit, 10000))
            try:
                events = STORE.history_list(limit)
            except sqlite3.Error as e:
                return self._err(500, "не удалось прочитать историю: %s" % e)
            return self._json(200, {"events": events, "count": len(events)})

        if p == "/api/testdata/generate":
            if method != "POST":
                return self._err(405, "метод не поддерживается")
            return self._testdata_generate()

        if p == "/api/testdata/checklist":
            if method != "GET":
                return self._err(405, "метод не поддерживается")
            try:
                with open(os.path.join(APP_DIR, "acceptance_checklist.md"),
                          "r", encoding="utf-8") as f:
                    body = f.read()
            except OSError as e:
                return self._err(404, "чек-лист недоступен: %s" % e)
            self.send_response(200)
            data = body.encode("utf-8")
            self.send_header("Content-Type", "text/markdown; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)
            return

        if p in ("/api/sources", "/api/excludes") and _is_v4():
            return self._v4_sources_excludes(method, p, qs)

        if p == "/api/index/refresh" and method == "POST":
            return self._v4_index_start()

        if p == "/api/groups/build" and method == "POST":
            if not _is_v4():
                return self._err(404, "недоступно")
            with _TASKS_LOCK:
                if _any_running_locked():
                    return self._err(409, "индекс в базе занят: выполняется другая операция")
                task = _create_task_locked("groups_build")
                task["fn"] = _v4_groups_task
                task["phase"] = "groups"
                task["message"] = "построение групп дубликатов…"
            log("v4: запуск построения подготовленных групп")
            start_thread(_v4_groups_task, task)
            return self._json(200, {"id": task["id"]})

        if p == "/api/search" and method == "POST" and _is_v4():
            body = self._read_json()
            if body is None:
                return self._err(400, "некорректный JSON")
            kind = body.get("kind")
            if kind not in ("file", "dir"):
                return self._err(400, "kind должен быть file или dir")
            params = {"min_size_mb": body.get("min_size_mb", 0),
                      "use_date": bool(body.get("use_date")),
                      "use_hash": bool(body.get("use_hash")),
                      "hash_mb": int(body.get("hash_mb", 1) or 1),
                      "ignore_names": bool(body.get("ignore_names"))}
            try:
                res = STORE.create_search(kind, params)
            except Exception as e:
                return self._err(400, str(e))
            return self._json(200, res)

        m = re.fullmatch(r"/api/search/([\w-]+)/groups/([^/]+)/members", p)
        if m and method == "GET" and _is_v4():
            sid, gid_raw = m.group(1), m.group(2)
            try:
                limit = int(qs.get("limit", ["100"])[0])
            except (TypeError, ValueError):
                limit = 100
            cursor = qs.get("cursor", [None])[0]
            try:
                res = STORE.get_group_members(sid, gid_raw,
                                              cursor=cursor, limit=limit)
            except Exception as e:
                return self._err(404 if "не найден" in str(e) else 400,
                                 str(e))
            return self._json(200, {"search_id": sid, "group_id": gid_raw,
                                    **res})

        m = re.fullmatch(r"/api/search/([\w-]+)/verify", p)
        if m and method == "POST" and _is_v4():
            sid = m.group(1)
            if not STORE.get_search(sid):
                return self._err(404, "поиск не найден")
            with _TASKS_LOCK:
                if _any_running_locked():
                    return self._err(409, "индекс в базе занят: выполняется другая операция")
                task = _create_task_locked("verify_search")
                task["search_id"] = sid
                task["phase"] = "verify"
                task["message"] = "сверка всего результата поиска…"
                task["fn"] = _v4_verify_search_task
            log("v4: запуск сверки всего search_id %s" % sid)
            start_thread(_v4_verify_search_task, task)
            return self._json(200, {"id": task["id"]})

        m = re.fullmatch(r"/api/search/([\w-]+)(/totals)?", p)
        if m and method == "GET" and _is_v4():
            sid = m.group(1)
            if m.group(2):  # totals (кэшируются в searches.totals)
                try:
                    out = STORE.search_totals(sid)
                    return self._json(200, {"search_id": sid,
                                            "totals_state": "done",
                                            "totals": out})
                except Exception as e:
                    msg = str(e)
                    return self._err(409 if "устарел" in msg else 400, msg)
            try:
                limit = int(qs.get("limit", ["50"])[0])
            except (TypeError, ValueError):
                limit = 50
            cursor = qs.get("cursor", [None])[0]
            try:
                page = STORE.search_page(sid, cursor=cursor, limit=limit)
            except Exception as e:
                return self._err(409, str(e))
            return self._json(200, {"search_id": sid, **page})

        if p == "/api/scan" and method == "POST":
            if _is_v4():
                return self._v4_scan_start()

        if p == "/api/index/delete" and method == "POST" and _is_v4():
            try:
                with _sync_operation():
                    STORE.clear_index()
                    STORE.db_check = None
                    with _TASKS_LOCK:
                        TASKS.clear()
                    with _LAST_LOCK:
                        for k in LAST_RESULTS:
                            LAST_RESULTS[k] = {"scan": None, "verify": None,
                                               "params": None, "stale": False,
                                               "generation": None}
                    log("индекс в базе очищен (файлы на Synology не менялись)")
            except BusyError as e:
                return self._err(409, str(e))
            return self._json(200, {"ok": True})

        if p in ("/api/sources", "/api/excludes"):
            try:
                with _sync_operation():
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
                        if table == "sources":
                            if move_engine.is_service_path(norm):
                                return self._err(400, "служебный каталог/корзина не может быть источником: %s" % norm)
                            # M8: перекрытие через симлинки — один реальный каталог
                            # не должен индексироваться дважды (lexically вложенные
                            # источники допустимы: обход защищает полем entered)
                            real = os.path.realpath(norm)
                            try:
                                nst = os.stat(norm)
                            except OSError as e:
                                return self._err(400, "нет доступа к папке: %s" % e)
                            for s in STORE.list("sources"):
                                rs = os.path.realpath(s)
                                if real == rs:
                                    return self._err(400,
                                                     "тот же каталог уже добавлен как источник: %s" % s)
                                # P0-01: разные точки монтирования (bind mount)
                                # одного физического каталога имеют разный realpath,
                                # но одинаковые dev/ino корня — это не независимый
                                # источник.
                                try:
                                    sst = os.stat(s)
                                except OSError:
                                    sst = None
                                if sst is not None and (nst.st_dev, nst.st_ino) == \
                                        (sst.st_dev, sst.st_ino):
                                    return self._err(
                                        400,
                                        "тот же физический каталог уже добавлен "
                                        "как источник (через монтирование/ссылку): %s" % s)
                                if (real.startswith(rs + "/") or rs.startswith(real + "/")) \
                                        and not norm.startswith(s.rstrip("/") + "/") \
                                        and not s.startswith(norm.rstrip("/") + "/"):
                                    return self._err(400,
                                                     "пересекается с источником %s (вложенность через симлинк)" % s)
                        if table == "excludes":
                            STORE.add(table, norm)
                            STORE.clear_dir_hashes()
                            STORE.bump_index_generation()
                            return self._json(200, {"ok": True, "path": norm})
                        added = STORE.add(table, norm)
                        if added:
                            STORE.bump_index_generation()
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
                        if table == "sources" and removed:
                            # Строки индекса и source_counts сохраняются для
                            # повторного подключения источника; активные счётчики
                            # считаются по сумме активных корней сразу.
                            pass
                        if table == "excludes" and removed:
                            STORE.clear_dir_hashes()  # M5
                        if removed:
                            STORE.bump_index_generation()
                        return self._json(200, {"ok": True, "removed": removed})
                    return self._err(405, "метод не поддерживается")

            except BusyError as e:
                return self._err(409, str(e))

        if p == "/api/scan" and method == "POST":
            return self._scan_start()

        if p == "/api/index/verify" and method == "POST":
            return self._index_verify()

        if p == "/api/db/info" and method == "GET":
            return self._db_info()

        if p == "/api/db/build-indexes" and method == "POST":
            return self._db_build_indexes()

        if p == "/api/db/check" and method == "POST":
            return self._db_check()

        if p == "/api/db/checkpoint" and method == "POST":
            return self._db_checkpoint()

        if p == "/api/db/recount" and method == "POST":
            return self._db_recount()

        if p == "/api/index/delete" and method == "POST":
            try:
                with _sync_operation():
                    log("очистка индекса в базе: начинаю")
                    STORE.set_meta("walk_incomplete", 1)
                    try:
                        STORE.clear_index()
                    except sqlite3.Error as e:
                        log("ВНИМАНИЕ: индекс в базе не очищен (%s) — "
                            "деградация в память" % e)
                        STORE._fallback_memory()
                    STORE.zero_stats()
                    STORE._db_check = None
                    STORE.set_meta("walk_incomplete", 0)
                    with _TASKS_LOCK:
                        TASKS.clear()
                    with _LAST_LOCK:
                        for k in LAST_RESULTS:
                            LAST_RESULTS[k] = {"scan": None, "verify": None,
                                               "params": None, "stale": False,
                                               "generation": None}
                    log("индекс в базе очищен (файлы на Synology не менялись)")
            except BusyError as e:
                return self._err(409, str(e))
            return self._json(200, {"ok": True})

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
            with _TASKS_LOCK:
                # H8: единый writer-guard — resume меняет индекс, поэтому
                # запрещён при ЛЮБОЙ выполняющейся задаче или обновлении
                if _any_running_locked():
                    return self._err(409, "индекс в базе занят: выполняется поиск или обновление")
            rec = STORE.get_paused(base)
            if rec is None:
                return self._err(409, "черновик задачи утрачен — запустите заново")
            # ревью: форма записи проверяется — повреждённые params/payload
            # не должны давать 500; ckpt не-словарь = хэшировать заново
            if not isinstance(rec["params"], dict):
                return self._err(409, "черновик повреждён — запустите заново")
            payload = rec["payload"] if isinstance(rec["payload"], dict) else {}
            ck = payload.get("ckpt")
            t["resume"] = ck if isinstance(ck, dict) else None
            # H6: область изменилась — продолжение с обходом только тех
            # активных источников, которые ещё не обойдены/устарели
            params = dict(rec["params"])
            if not _draft_scope_ok(payload):
                ws = _walk_sources_for_scan(STORE.list("sources"),
                                            STORE.list("excludes"))
                params["walk"] = bool(ws)
                params["walk_sources"] = ws
            else:
                params["walk"] = False
                params["walk_sources"] = []
            t["params"] = params
            t["cancel"].clear()  # L5: отменённая задача не продолжается отменённой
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
            # ревью: те же стражи формы записи, что и в /api/state
            if not isinstance(rec["params"], dict):
                return self._err(409, "черновик повреждён — запустите заново")
            params = rec["params"]
            payload = rec["payload"] if isinstance(rec["payload"], dict) else {}
            sources = STORE.list("sources")
            if not sources:
                return self._err(400, "источники поиска пусты — удалите черновик")
            missing = [s for s in sources if not os.path.isdir(s)]
            if missing:
                return self._err(400, "источники недоступны: " + ", ".join(missing))
            if not kind.startswith("scan_"):
                return self._err(400, "черновик повреждён")
            with _TASKS_LOCK:
                # H8: единый writer-guard — проверка и создание атомарны
                if _any_running_locked():
                    return self._err(409, "индекс в базе занят: выполняется поиск или обновление")
                t = _create_task_locked(kind)
            ck = payload.get("ckpt")
            ck = ck if isinstance(ck, dict) else None  # ревью: ckpt не-словарь → заново
            # H6: область черновика устарела — продолжаем с обходом только
            # недостающих/устаревших активных источников; чекпоинт хэшей
            # переиспользуется при совпадении состояния с индексом
            rparams = dict(params)
            if not _draft_scope_ok(payload):
                ws = _walk_sources_for_scan(STORE.list("sources"),
                                            STORE.list("excludes"))
                rparams["walk"] = bool(ws)
                rparams["walk_sources"] = ws
            else:
                rparams["walk"] = False
                rparams["walk_sources"] = []
            t["params"] = rparams
            t["resume"] = ck
            t["fn"] = scan_task
            # ревью (гонка): удаляем ДО запуска — иначе задача, успевшая
            # снова встать на паузу, потеряла бы свежий чекпоинт
            STORE.delete_paused(tab)
            try:
                start_thread(scan_task, t)
            except Exception:
                STORE.save_paused(tab, kind, params, payload)
                raise
            return self._json(200, {"id": t["id"]})

        if p == "/api/scan" and method == "GET":  # L3: эндпоинт только для POST
            return self._err(405, "метод не поддерживается")

        return self._err(404, "не найдено")

    # ---- обработчики API ----

    def _state(self):
        tasks = {}
        active_task = None
        active_best = None
        with _TASKS_LOCK:
            for tid, t in TASKS.items():
                kind = t["kind"]
                if kind.startswith("verify_"):
                    key = kind
                else:
                    key = kind.split("_", 1)[1] if "_" in kind else kind
                cur = tasks.get(key)
                if cur is None or t["created"] > cur["created"]:
                    tasks[key] = {"id": tid, "state": t["state"],
                                  "kind": kind, "created": t["created"]}
                    if t["state"] == "running":
                        tasks[key].update({
                            "phase": t.get("phase", ""),
                            "message": t.get("message", ""),
                            "files_seen": t.get("files_seen", 0),
                            "dirs_seen": t.get("dirs_seen", 0),
                            "total": t.get("total", 0),
                            "hashed": t.get("hashed", 0),
                            "full_total_bytes": t.get("full_total_bytes"),
                            "full_done_bytes": t.get("full_done_bytes"),
                            "progress": progress_mod.snapshot(t, "running")})
                if t["state"] == "running":
                    created = t.get("created") or 0
                    if active_best is None or created >= active_best[0]:
                        active_best = (created, tid, t, kind)
            if active_best is not None:
                _created, _tid, _t, _kind = active_best
                active_task = {
                    "id": _tid, "kind": _kind, "state": "running",
                    "created": _created,
                    "files_seen": _t.get("files_seen", 0),
                    "dirs_seen": _t.get("dirs_seen", 0),
                    "message": _t.get("message", ""),
                    "progress": progress_mod.snapshot(_t, "running"),
                }
        # короткое read-only чтение состояния (не ждёт тяжёлых SQL писателя)
        bundle = STORE.state_bundle()
        stats = bundle["stats"]
        stored_settings = bundle["settings"]
        shared = dict(DEFAULT_SHARED)
        stored = stored_settings.get("shared")
        if not isinstance(stored, dict):
            old = stored_settings.get("file")  # БД до перехода: берём из "file"
            old = old if isinstance(old, dict) else {}
            for k in DEFAULT_SHARED:
                if old.get(k) is not None:
                    shared[k] = old[k]
        else:
            for k in DEFAULT_SHARED:
                if stored.get(k) is not None:
                    shared[k] = stored[k]
        settings = {"shared": shared}
        for k in ("file", "dir"):
            sset = stored_settings.get(k)
            sset = sset if isinstance(sset, dict) else {}
            st = {"min_size_mb": sset.get("min_size_mb", 0)}
            if k == "dir":
                st["ignore_names"] = bool(sset.get("ignore_names"))
            settings[k] = st
        out = {"sources": bundle["sources"],
               "excludes": bundle["excludes"],
               "db_persistent": STORE.persistent,
               "db_check": STORE.db_check,
               "version": VERSION,
               "boot_id": BOOT_ID,
               "code_path": os.path.join(APP_DIR, "server.py"),
               "code_mtime": APP_MTIME,
               "settings": settings,
               "exports_dir": move_engine.exports_dir(STORE),
               "tasks": tasks, "active_task": active_task,
               "drafts": bundle["drafts"],
               "index": {"files": stats["files"], "dirs": stats["dirs"],
                         "last_walk": bundle["last_walk"],
                         "walk_incomplete": bundle["walk_incomplete"],
                         "generation": bundle["generation"],
                         "stats_known": bundle["stats_known"],
                         "stats_pending": False}}
        if _is_v4():
            out["v4"] = STORE.state()
        return out

    def _index_verify(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        tab = body.get("tab")
        if tab not in ("file", "dir"):
            return self._err(400, "tab должен быть file или dir")
        groups = body.get("groups")
        if not isinstance(groups, list):
            return self._err(400, "groups должен быть списком")
        try:
            mb = int(body.get("hash_mb", 1))
        except (TypeError, ValueError, OverflowError):
            return self._err(400, "размер выборочной проверки (N МБ) должен быть целым числом")
        if mb < 1:
            return self._err(400, "размер выборочной проверки (N МБ) должен быть ≥ 1 МБ")
        use_date = bool(body.get("use_date"))
        if body.get("async"):
            with _TASKS_LOCK:
                if _any_running_locked():
                    return self._err(409, "индекс в базе занят: выполняется другая операция")
                task = _create_task_locked("verify_" + tab)
                task["tab"] = tab
                task["groups"] = groups
                task["hash_mb"] = mb
                task["use_date"] = use_date
                task["phase"] = "verify"
                task["total"] = sum(len(g.get("paths") or []) for g in groups)
                task["hashed"] = 0
                task["message"] = "подготовка…"
                task["fn"] = _verify_task
            log("запуск сверки актуальности (%s): групп=%d, N=%d МБ"
                % (tab, len(groups), mb))
            start_thread(_verify_task, task)
            return self._json(200, {"id": task["id"]})
        try:
            with _sync_operation():
                rep = verify_index(tab, groups, mb, use_date=use_date)
                _store_verify_result(tab, rep)
                return self._json(200, rep)
        except BusyError as e:
            return self._err(409, str(e))

    # ---- обслуживание базы данных (явные foreground-операции) ----

    def _db_info(self):
        bundle = STORE.state_bundle()
        return self._json(200, {
            "db_bytes": STORE.db_size(),
            "wal_bytes": STORE.wal_size(),
            "db_check": STORE.db_check,
            "stats_known": bundle["stats_known"],
            "stats": bundle["stats"],
            "indexes": STORE.search_indexes_status(),
        })

    def _db_build_indexes(self):
        if _UPDATE_LOCK.locked():
            return self._err(409, "идёт обновление кода — дождитесь завершения")
        with _TASKS_LOCK:
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется другая операция")
            task = _create_task_locked("build_indexes")
            task["phase"] = "indexes"
            task["message"] = "подготовка к построению индексов…"
            task["total"] = 0
            task["hashed"] = 0
            task["fn"] = _build_indexes_task
        log("запуск построения поисковых индексов")
        start_thread(_build_indexes_task, task)
        return self._json(200, {"id": task["id"]})

    def _db_check(self):
        if _UPDATE_LOCK.locked():
            return self._err(409, "идёт обновление кода — дождитесь завершения")
        try:
            with _sync_operation():
                res = STORE.integrity_check()
                STORE._db_check = res
                log("проверка целостности базы вручную: %s" % res["status"])
                return self._json(200, {"ok": res["status"] == "ok", **res})
        except BusyError as e:
            return self._err(409, str(e))

    def _db_checkpoint(self):
        if _UPDATE_LOCK.locked():
            return self._err(409, "идёт обновление кода — дождитесь завершения")
        try:
            with _sync_operation():
                before = STORE.wal_size()
                res = STORE.wal_checkpoint("TRUNCATE")
                after = STORE.wal_size()
                log("checkpoint WAL вручную: busy=%s, было %.1f МБ, стало %.1f МБ"
                    % (res["busy"], before / ONE_MB, after / ONE_MB))
                return self._json(200, {
                    "ok": res["busy"] == 0, **res,
                    "wal_bytes_before": before, "wal_bytes_after": after,
                })
        except BusyError as e:
            return self._err(409, str(e))

    def _db_recount(self):
        if _UPDATE_LOCK.locked():
            return self._err(409, "идёт обновление кода — дождитесь завершения")
        try:
            with _sync_operation():
                STORE.refresh_stats()
                return self._json(200, {"ok": True,
                                        "stats": STORE.index_stats()})
        except BusyError as e:
            return self._err(409, str(e))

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

    def _bench_browse(self, raw):
        """Пикер файла для диагностики SHA-256: каталоги и обычные файлы
        (симлинки не показываются/не выбираются)."""
        try:
            p = normalize_path(raw or "/")
        except ValueError as e:
            return self._err(400, str(e))
        try:
            st = os.lstat(p)
        except OSError:
            return self._err(404, "путь не существует: %s" % p)
        parent = None if p == "/" else (os.path.dirname(p.rstrip("/")) or "/")
        if stat.S_ISLNK(st.st_mode):
            return self._err(400, "симлинк нельзя выбрать для замера")
        if stat.S_ISREG(st.st_mode):
            return self._json(200, {
                "path": p, "parent": parent, "is_file": True,
                "file": {"path": p, "name": os.path.basename(p),
                         "size": st.st_size}})
        if not stat.S_ISDIR(st.st_mode):
            return self._err(400, "это не обычный файл и не каталог")
        dirs = []
        files = []
        try:
            with os.scandir(p) as it:
                for ent in it:
                    try:
                        if ent.is_symlink():
                            continue
                        if ent.is_dir(follow_symlinks=False):
                            dirs.append(ent.name)
                        elif ent.is_file(follow_symlinks=False):
                            fst = ent.stat(follow_symlinks=False)
                            files.append({"name": ent.name,
                                          "size": fst.st_size,
                                          "path": os.path.join(p, ent.name)})
                    except OSError:
                        continue
        except OSError as e:
            return self._err(403, "нет доступа: %s" % e)
        dirs.sort(key=str.lower)
        files.sort(key=lambda x: x["name"].lower())
        truncated = (len(dirs) + len(files)) > BROWSE_LIMIT
        dir_paths = [os.path.join(p, n) for n in dirs[:BROWSE_LIMIT]]
        remain = max(0, BROWSE_LIMIT - len(dir_paths))
        return self._json(200, {
            "path": p, "parent": parent, "is_file": False,
            "dirs": dir_paths, "files": files[:remain],
            "truncated": truncated})

    def _bench_hash_start(self):
        if _UPDATE_LOCK.locked():
            return self._err(409, "идёт обновление кода — дождитесь завершения")
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        try:
            path = normalize_path(body.get("path"))
        except ValueError as e:
            return self._err(400, str(e))
        if path.startswith(("/proc/", "/sys/", "/dev/")):
            return self._err(400, "служебные файловые системы не поддерживаются")
        try:
            st = os.lstat(path)
        except OSError:
            return self._err(404, "файл не существует: %s" % path)
        if stat.S_ISLNK(st.st_mode):
            return self._err(400, "симлинк нельзя выбрать для замера")
        if not stat.S_ISREG(st.st_mode):
            return self._err(400, "выбранный путь не является обычным файлом")
        with _TASKS_LOCK:
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется задача — дождитесь завершения")
            task = _create_task_locked("bench_hash")
            task["path"] = path
            task["size_bytes"] = st.st_size
            task["fn"] = _bench_hash_task
        log("запуск диагностики SHA-256: %s (%d байт)" % (path, st.st_size))
        start_thread(_bench_hash_task, task)
        return self._json(200, {"id": task["id"], "path": path,
                                "size_bytes": st.st_size})

    # ---- экспорт результатов (XLSX для разметки) ----

    def _export_v4_search(self, search_id):
        t_export = time.perf_counter()
        s = STORE.get_search(search_id)
        if not s:
            return self._err(404, "поиск не найден")
        kind = s["kind"]
        params = s["params"]
        cur_gen = STORE.index_generation()
        ts = time.strftime("%Y%m%d-%H%M%S")
        exported_at = time.strftime("%Y-%m-%dT%H:%M:%S")
        export_id = "%s-%s" % (ts, secrets.token_hex(3))
        stale = (s["data_generation"] != STORE.data_generation() or
                 s["scope_generation"] != STORE.scope_generation())
        stale_note = ("Результат поиска устарел (индекс/область изменены после поиска)."
                      if stale else "")
        # заголовки определяем после первой страницы (нужен признак ошибок)
        exp_dir = move_engine.exports_dir(STORE)
        try:
            os.makedirs(exp_dir, exist_ok=True)
        except OSError as e:
            return self._err(500, "не удалось создать папку снимков %s: %s"
                             % (exp_dir, e))
        meta = {"version": 1, "format": "v4", "export_id": export_id,
                "created_at": time.time(), "exported_at": exported_at,
                "kind": kind, "params": params, "stale": stale,
                "index_generation": cur_gen}
        tmp_xlsx = os.path.join(exp_dir, ".export-%s-%s.xlsx"
                                % (export_id, secrets.token_hex(3)))
        snap = None
        wb = None
        row_idx = 0
        group_idx = 0
        dir_sig_cache = {}
        try:
            # заголовок «Примечание» — только когда есть сообщение
            # (устаревший результат); обычный свежий экспорт без лишней
            # колонки, как и в legacy-пути
            include_note = bool(stale_note)
            headers = move_engine.export_headers(kind, include_note)
            widths = [20, 52, 10, 30, 12]
            if kind == "dir":
                widths.append(9)
            if include_note:
                widths.append(44)
            widths.append(26)
            snap = move_engine.SnapshotStream(STORE, export_id, meta)
            wb = xlsx_io.WorkbookStream(
                tmp_xlsx, headers,
                sheet_name="Файлы" if kind == "file" else "Каталоги",
                col_widths=widths, hidden_cols=[len(headers)])
            cursor = None
            while True:
                page = STORE.search_page(search_id, cursor=cursor, limit=100,
                                         allow_stale=True, full_members=True)
                for g in page["groups"]:
                    gi = group_idx
                    group_idx += 1
                    gid = "%s-%d" % (kind, gi)
                    glabel = "%d — %s" % (gi + 1, g.get("name", ""))
                    if kind == "file":
                        entries = [(f["path"], f.get("size"), "", f.get("mtime"))
                                   for f in (g.get("all_files") or g.get("files") or [])]
                        ident_map = STORE.file_identities([e[0] for e in entries])
                    else:
                        entries = []
                        for m in (g.get("members") or []):
                            sig = None
                            path = m["path"]
                            if path not in dir_sig_cache:
                                try:
                                    si = _subtree_sig_index(path)
                                    sig = move_engine.sig_digest(si) if si is not None else None
                                except Exception:
                                    sig = None
                                dir_sig_cache[path] = sig
                            entries.append((path, m.get("size"), m.get("files"),
                                            m.get("mtime"), dir_sig_cache[path]))
                        ident_map = {}
                    for ent in entries:
                        if kind == "file":
                            path, size, cnt, mtime = ent
                            dsig = None
                        else:
                            path, size, cnt, mtime, dsig = ent
                        row_idx += 1
                        rid = "%s:r%06d" % (export_id, row_idx)
                        srow = {"row_id": rid, "kind": kind, "group_id": gid,
                                "group_label": glabel, "path": path,
                                "size": int(size) if size is not None else None,
                                "files_count": cnt if cnt not in (None, "") else None,
                                "mtime": int(mtime) if mtime is not None else None,
                                "note": stale_note, "is_error": False,
                                "dir_sig": dsig}
                        ident = ident_map.get(path)
                        if ident:
                            srow.update(ident)
                        snap.add_row(srow)
                        r = ["", path, "Файл" if kind == "file" else "Каталог",
                             glabel,
                             move_engine.human_size(size) if size is not None else ""]
                        if kind == "dir":
                            r.append(str(cnt) if cnt not in (None, "") else "")
                        if include_note:
                            r.append(stale_note)
                        r.append(rid)
                        wb.add_row(r)
                if not page["has_more"]:
                    break
                cursor = page["next_cursor"]
            wb.finish(); wb = None
            snap.finish(); snap = None
        except (xlsx_io.XlsxError, OSError, Exception) as e:
            if wb is not None:
                wb.abort()
            if snap is not None:
                snap.abort()
            try:
                os.unlink(tmp_xlsx)
            except OSError:
                pass
            if isinstance(e, xlsx_io.XlsxError):
                return self._err(400, str(e))
            if isinstance(e, OSError):
                log("ошибка экспорта v4: %s" % e)
                return self._err(500, "не удалось сохранить экспорт: %s" % e)
            raise
        fname = "dedup-scan-%s-%s.xlsx" % (kind, ts)
        try:
            size = os.path.getsize(tmp_xlsx)
            self.send_response(200)
            self.send_header("Content-Type",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition",
                             'attachment; filename="%s"' % fname)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if self.command != "HEAD":
                with open(tmp_xlsx, "rb") as f:
                    while True:
                        chunk = f.read(256 * 1024)
                        if not chunk:
                            break
                        self.wfile.write(chunk)
            try:
                STORE.counters["time_export"] += time.perf_counter() - t_export
                STORE.counters["exports_count"] += 1
            except Exception:
                pass
            log("v4: экспорт search_id %s: %d строк" % (search_id, row_idx))
        finally:
            try:
                os.unlink(tmp_xlsx)
            except OSError:
                pass

    def _export(self, kind):
        if kind not in ("file", "dir"):
            return self._err(400, "kind должен быть file или dir")
        cur_gen = STORE.index_generation()
        with _LAST_LOCK:
            slot = LAST_RESULTS.get(kind) or {}
            scan = slot.get("scan")
            params = dict(slot.get("params") or {})
            stale = _slot_stale(slot, cur_gen)
        if not scan:
            return self._err(400, "нет результата сканирования этой вкладки — сначала выполните поиск")
        ts = time.strftime("%Y%m%d-%H%M%S")
        exported_at = time.strftime("%Y-%m-%dT%H:%M:%S")
        export_id = "%s-%s" % (ts, secrets.token_hex(3))
        stale_note = "Результат сканирования устарел (индекс обновлён после поиска)." if stale else ""
        groups = scan.get("groups", [])
        include_note = bool(stale_note) or any(bool(g.get("errors"))
                                               for g in groups)
        headers = move_engine.export_headers(kind, include_note)
        widths = [20, 52, 10, 30, 12]
        if kind == "dir":
            widths.append(9)
        if include_note:
            widths.append(44)
        widths.append(26)
        exp_dir = move_engine.exports_dir(STORE)
        try:
            os.makedirs(exp_dir, exist_ok=True)
        except OSError as e:
            return self._err(500, "не удалось создать папку снимков %s: %s"
                             % (exp_dir, e))
        meta = {
            "version": 1, "export_id": export_id, "created_at": time.time(),
            "exported_at": exported_at, "kind": kind, "params": params,
            "stale": stale, "index_generation": cur_gen,
        }
        if _is_v4():
            meta["format"] = "v4"
        tmp_xlsx = os.path.join(exp_dir, ".export-%s-%s.xlsx"
                                % (export_id, secrets.token_hex(3)))
        snap = None
        wb = None
        row_idx = 0
        dir_sig_cache = {}
        try:
            snap = move_engine.SnapshotStream(STORE, export_id, meta)
            wb = xlsx_io.WorkbookStream(
                tmp_xlsx, headers,
                sheet_name="Файлы" if kind == "file" else "Каталоги",
                col_widths=widths,
                hidden_cols=[len(headers)])
            for gi, g in enumerate(groups):
                gid = "%s-%d" % (kind, gi)
                glabel = "%d — %s" % (gi + 1, g.get("name", ""))
                if kind == "file":
                    entries = [(f["path"], f.get("size"), "", f.get("mtime"))
                               for f in (g.get("all_files") or g.get("files") or [])]
                    ident_map = STORE.file_identities([e[0] for e in entries])
                else:
                    entries = [(m["path"], m.get("size"), m.get("files"),
                                m.get("mtime"))
                               for m in (g.get("members") or [])]
                    ident_map = {}
                for path, size, cnt, mtime in entries:
                    row_idx += 1
                    rid = "%s:r%06d" % (export_id, row_idx)
                    dsig = None
                    if kind == "dir":
                        if path not in dir_sig_cache:
                            try:
                                sig = _subtree_sig_index(path)
                                dir_sig_cache[path] = (
                                    move_engine.sig_digest(sig)
                                    if sig is not None else None)
                            except Exception:
                                dir_sig_cache[path] = None
                        dsig = dir_sig_cache[path]
                    srow = {
                        "row_id": rid, "kind": kind, "group_id": gid,
                        "group_label": glabel, "path": path,
                        "size": int(size) if size is not None else None,
                        "files_count": cnt if cnt not in (None, "") else None,
                        "mtime": int(mtime) if mtime is not None else None,
                        "note": stale_note, "is_error": False, "dir_sig": dsig,
                    }
                    ident = ident_map.get(path)
                    if ident:
                        srow.update(ident)
                    snap.add_row(srow)
                    r = ["", path, "Файл" if kind == "file" else "Каталог",
                         glabel,
                         move_engine.human_size(size) if size is not None else ""]
                    if kind == "dir":
                        r.append(str(cnt) if cnt not in (None, "") else "")
                    if include_note:
                        r.append(stale_note)
                    r.append(rid)
                    wb.add_row(r)
                for e in g.get("errors", []) or []:
                    row_idx += 1
                    rid = "%s:r%06d" % (export_id, row_idx)
                    path = e.get("path", "")
                    note = ("ошибка: " + str(e.get("error", "")))
                    if stale_note:
                        note = stale_note + " " + note
                    srow = {
                        "row_id": rid, "kind": kind, "group_id": gid,
                        "group_label": glabel, "path": path,
                        "size": None, "files_count": None, "mtime": None,
                        "mtime_ns": None, "ctime_ns": None, "ino": None,
                        "dev": None,
                        "note": note, "is_error": True, "dir_sig": None,
                    }
                    snap.add_row(srow)
                    r = ["", path, "Файл" if kind == "file" else "Каталог",
                         glabel, ""]
                    if kind == "dir":
                        r.append("")
                    if include_note:
                        r.append(note)
                    r.append(rid)
                    wb.add_row(r)
            wb.finish()
            wb = None
            snap.finish()
            snap = None
        except xlsx_io.XlsxError as e:
            if wb is not None:
                wb.abort()
            if snap is not None:
                snap.abort()
            try:
                os.unlink(tmp_xlsx)
            except OSError:
                pass
            return self._err(400, str(e))
        except OSError as e:
            if wb is not None:
                wb.abort()
            if snap is not None:
                snap.abort()
            try:
                os.unlink(tmp_xlsx)
            except OSError:
                pass
            log("ошибка экспорта XLSX/снимка: %s" % e)
            return self._err(500, "не удалось сохранить экспорт в %s: %s"
                             % (exp_dir, e))
        except Exception as e:
            if wb is not None:
                wb.abort()
            if snap is not None:
                snap.abort()
            try:
                os.unlink(tmp_xlsx)
            except OSError:
                pass
            raise e
        fname = "dedup-scan-%s-%s.xlsx" % (kind, ts)
        try:
            size = os.path.getsize(tmp_xlsx)
            self.send_response(200)
            self.send_header(
                "Content-Type",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition",
                             'attachment; filename="%s"' % fname)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if self.command != "HEAD":
                with open(tmp_xlsx, "rb") as f:
                    while True:
                        chunk = f.read(256 * 1024)
                        if not chunk:
                            break
                        self.wfile.write(chunk)
            log("экспорт сканирования %s: %d строк, %s"
                % (kind, row_idx, export_id))
        finally:
            try:
                os.unlink(tmp_xlsx)
            except OSError:
                pass

    # ---- удаление/перемещение: загрузка, проверка, выполнение ----

    def _move_upload(self, qs):
        if _any_running():
            return self._err(409, "индекс в базе занят: выполняется задача")
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            n = 0
        if n <= 0:
            return self._err(400, "пустой файл")
        if n > MAX_UPLOAD_BYTES:
            return self._err(413, "файл слишком большой (максимум %d МБ)"
                             % (MAX_UPLOAD_BYTES // ONE_MB))
        try:
            data = self.rfile.read(n)
        except Exception as e:
            return self._err(400, "не удалось прочитать файл: %s" % e)
        if len(data) != n:
            return self._err(400, "файл загружен не полностью")
        filename = (qs.get("filename", [""])[0] or "upload.xlsx").replace("\\", "/")
        filename = os.path.basename(filename)[:255] or "upload.xlsx"
        if not filename.lower().endswith(".xlsx"):
            return self._err(400, "принимается только файл .xlsx")
        upload_id = secrets.token_hex(8)
        up = {"upload_id": upload_id, "filename": filename, "bytes": data,
              "size": len(data), "sha256": hashlib.sha256(data).hexdigest(),
              "uploaded_at": time.time()}
        with _MOVE_LOCK:
            MOVE_STATE["upload"] = up
            MOVE_STATE["checked"] = None
        log("загружен файл разметки: %s (%d байт)" % (filename, len(data)))
        return self._json(200, {"ok": True, "upload_id": upload_id,
                                "filename": filename, "size": len(data),
                                "sha256": up["sha256"]})

    def _move_check(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        upload_id = body.get("upload_id")
        with _MOVE_LOCK:
            up = MOVE_STATE.get("upload")
            if not up or up.get("upload_id") != upload_id:
                return self._err(404, "загруженный файл не найден — загрузите XLSX заново")
            up = dict(up)
            MOVE_STATE["checked"] = None
        mb = _current_hash_mb()
        if body.get("hash_mb") is not None:
            try:
                mb = int(body.get("hash_mb"))
            except (TypeError, ValueError, OverflowError):
                return self._err(400, "размер выборочной проверки (N МБ) должен быть целым числом")
            if mb < 1:
                return self._err(400, "размер выборочной проверки (N МБ) должен быть ≥ 1 МБ")
            # текущая настройка N МБ сохраняется — проверка и последующее
            # перемещение используют одно и то же значение
            shared = STORE.get_setting("shared")
            shared = dict(shared) if isinstance(shared, dict) else dict(DEFAULT_SHARED)
            shared["hash_mb"] = mb
            STORE.save_setting("shared", shared)
        sources = STORE.list("sources")
        excludes = STORE.list("excludes")
        with _TASKS_LOCK:
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется задача или обновление — дождитесь завершения")
            task = _create_task_locked("move_check")
            task["upload"] = up
            task["hash_mb"] = mb
            task["sources"] = sources
            task["excludes"] = excludes
            task["fn"] = _move_check_task
        log("проверка файла разметки: %s, N=%d МБ" % (up["filename"], mb))
        start_thread(_move_check_task, task)
        return self._json(200, {"id": task["id"]})

    def _move_execute(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        check_id = body.get("check_id")
        with _MOVE_LOCK:
            checked = MOVE_STATE.get("checked")
            if not checked or checked.get("check_id") != check_id:
                return self._err(409, "проверка устарела или не найдена — проверьте файл заново")
            if checked.get("hash_mb") != _current_hash_mb():
                return self._err(409, "настройка N МБ изменилась — проверьте файл заново")
            cur_sources = sorted(STORE.list("sources"))
            cur_excludes = sorted(STORE.list("excludes"))
            plan = checked["plan"]
            if sorted(plan.get("sources") or []) != cur_sources \
                    or sorted(plan.get("excludes") or []) != cur_excludes:
                return self._err(409, "источники или исключения изменились — проверьте файл заново")
            up = MOVE_STATE.get("upload")
            if not up or up.get("upload_id") != checked.get("upload_id"):
                return self._err(409, "загруженный файл изменился — проверьте файл заново")
            with _TASKS_LOCK:
                if _any_running_locked():
                    return self._err(409, "индекс в базе занят: выполняется задача или обновление — дождитесь завершения")
                task = _create_task_locked("move_exec")
                task["plan"] = plan
                task["fn"] = _move_exec_task
            MOVE_STATE["checked"] = None
        n = len(plan.get("targets") or [])
        log("запуск перемещения в корзину: объектов=%d, партия будет создана при выполнении" % n)
        start_thread(_move_exec_task, task)
        return self._json(200, {"id": task["id"]})

    def _testdata_generate(self):
        if _any_running():
            return self._err(409, "индекс в базе занят: выполняется задача")
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        try:
            target = normalize_path(body.get("path"))
        except ValueError as e:
            return self._err(400, str(e))
        if not os.path.isdir(target):
            return self._err(400, "папка не существует: %s" % target)
        if move_engine.is_service_path(target):
            return self._err(400, "нельзя генерировать данные в служебной папке")
        try:
            res = testdata.generate(target)
        except testdata.TestDataError as e:
            return self._err(409, str(e))
        except OSError as e:
            return self._err(500, "не удалось создать тестовые данные: %s" % e)
        log("создан тестовый набор для приёмки: %s" % target)
        return self._json(200, {"ok": True, "path": target, **res})

    def _v4_spawn_index(self, job_kind, root_id=None, source_id=None,
                        path=None):
        with _TASKS_LOCK:
            if _any_running_locked():
                return None
            task = _create_task_locked("index_refresh")
            task["job_kind"] = job_kind
            task["source_id"] = root_id if job_kind == "INIT" else source_id
            task["path"] = path
            task["fn"] = _v4_index_task
        log("v4: запуск задания %s (%s)" % (job_kind, path or source_id or ""))
        start_thread(_v4_index_task, task)
        return task["id"]

    def _v4_sources_excludes(self, method, p, qs):
        if p == "/api/sources":
            if method == "POST":
                body = self._read_json()
                if body is None:
                    return self._err(400, "некорректный JSON")
                try:
                    norm = normalize_path(body.get("path"))
                except ValueError as e:
                    return self._err(400, str(e))
                try:
                    res = STORE.add_source(norm)
                except Exception as e:
                    return self._err(400, str(e))
                task_id = None
                if res.get("need_index"):
                    task_id = self._v4_spawn_index("INIT", root_id=res["root_id"])
                return self._json(200, {"ok": True, "path": norm,
                                        "root_id": res["root_id"],
                                        "task_id": task_id})
            if method == "DELETE":
                raw = qs.get("path", [None])[0]
                if raw is None:
                    return self._err(400, "не передан path")
                try:
                    norm = normalize_path(raw)
                except ValueError as e:
                    return self._err(400, str(e))
                try:
                    STORE.deactivate_source(norm)
                except Exception as e:
                    return self._err(404, str(e))
                return self._json(200, {"ok": True, "removed": True})
            return self._err(405, "метод не поддерживается")
        # /api/excludes
        if method == "POST":
            body = self._read_json()
            if body is None:
                return self._err(400, "некорректный JSON")
            try:
                norm = normalize_path(body.get("path"))
                STORE.add_exclusion(norm)
            except Exception as e:
                return self._err(400, str(e))
            return self._json(200, {"ok": True, "path": norm})
        if method == "DELETE":
            raw = qs.get("path", [None])[0]
            if raw is None:
                return self._err(400, "не передан path")
            try:
                norm = normalize_path(raw)
                STORE.remove_exclusion(norm)
            except Exception as e:
                return self._err(400, str(e))
            return self._json(200, {"ok": True, "removed": True})
        return self._err(405, "метод не поддерживается")

    def _v4_index_start(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        scope = body.get("scope")
        if scope not in ("all", "source", "subtree"):
            return self._err(400, "scope должен быть all, source или subtree")
        job_kind = {"all": "UPDATE_ALL", "source": "UPDATE_SOURCE",
                    "subtree": "UPDATE_SUBTREE"}[scope]
        source_id = body.get("source_id")
        path = body.get("path")
        if scope == "source":
            if source_id is None:
                return self._err(400, "не передан source_id")
            try:
                source_id = int(source_id)
            except (TypeError, ValueError):
                return self._err(400, "некорректный source_id")
        elif scope == "subtree":
            if not path:
                return self._err(400, "не передан path")
            try:
                path = normalize_path(path)
            except ValueError as e:
                return self._err(400, str(e))
        with _TASKS_LOCK:
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется другая операция")
            task = _create_task_locked("index_refresh")
            task["job_kind"] = job_kind
            task["source_id"] = source_id if scope == "source" else None
            task["path"] = path if scope == "subtree" else None
            task["fn"] = _v4_index_task
        log("v4: запуск обновления индекса (%s)" % scope)
        start_thread(_v4_index_task, task)
        return self._json(200, {"id": task["id"]})

    def _v4_scan_start(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        kind = body.get("kind")
        if kind not in ("file", "dir"):
            return self._err(400, "kind должен быть file или dir")
        with _TASKS_LOCK:
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется поиск или обновление — дождитесь завершения")
        sources = STORE.list("sources")
        if not sources:
            return self._err(400, "добавьте хотя бы один источник (папку для поиска)")
        try:
            min_mb = float(body.get("min_size_mb", 0))
        except (TypeError, ValueError):
            return self._err(400, "минимальный размер должен быть числом")
        if not math.isfinite(min_mb) or min_mb < 0:
            return self._err(400, "минимальный размер должен быть числом ≥ 0")
        use_date = bool(body.get("use_date"))
        use_hash = bool(body.get("use_hash"))
        ignore_names = bool(body.get("ignore_names"))
        refresh_only = bool(body.get("refresh_only"))
        try:
            hash_mb = int(body.get("hash_mb", 1))
        except (TypeError, ValueError, OverflowError):
            return self._err(400, "размер выборочной проверки (N МБ) должен быть целым числом")
        if hash_mb < 1:
            return self._err(400, "размер выборочной проверки (N МБ) должен быть ≥ 1 МБ")
        # старое «Обновить индекс в базе» из UI = явное обновление всего
        # (или все активные источники); поиск сам никогда не обходит NAS
        if refresh_only or body.get("walk"):
            return self._v4_index_start_from_body({"scope": "all"})
        params = {"min_size_mb": min_mb, "use_date": use_date,
                  "use_hash": use_hash, "hash_mb": hash_mb,
                  "ignore_names": ignore_names}
        with _LAST_LOCK:
            if not refresh_only:
                LAST_RESULTS[kind] = {"scan": None, "verify": None,
                                      "params": params, "stale": False,
                                      "generation": None}
        if not refresh_only:
            tab_settings = {"min_size_mb": min_mb}
            if kind == "dir":
                tab_settings["ignore_names"] = ignore_names
            STORE.save_setting(kind, tab_settings)
            STORE.save_setting("shared", {"use_date": use_date,
                                          "use_hash": use_hash,
                                          "hash_mb": hash_mb})
            STORE.delete_paused(kind)
        with _TASKS_LOCK:
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется поиск или обновление — дождитесь завершения")
            task = _create_task_locked("scan_" + kind)
        task["params"] = params
        task["refresh_only"] = refresh_only
        task["fn"] = _v4_scan_task
        start_thread(_v4_scan_task, task)
        log("v4: запуск %s-поиска по индексу (без обхода NAS)" % kind)
        return self._json(200, {"id": task["id"]})

    def _v4_index_start_from_body(self, body):
        # helper для refresh_only из старого UI
        scope = body.get("scope", "all")
        job_kind = {"all": "UPDATE_ALL", "source": "UPDATE_SOURCE",
                    "subtree": "UPDATE_SUBTREE"}[scope]
        with _TASKS_LOCK:
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется другая операция")
            task = _create_task_locked("index_refresh")
            task["job_kind"] = job_kind
            task["source_id"] = body.get("source_id")
            task["path"] = body.get("path")
            task["fn"] = _v4_index_task
        log("v4: запуск обновления индекса (%s)" % scope)
        start_thread(_v4_index_task, task)
        return self._json(200, {"id": task["id"]})

    def _scan_start(self):
        body = self._read_json()
        if body is None:
            return self._err(400, "некорректный JSON")
        kind = body.get("kind")
        if kind not in ("file", "dir"):
            return self._err(400, "kind должен быть file или dir")
        with _TASKS_LOCK:
            # H8: единый writer-guard — пока идёт ЛЮБАЯ задача (любой
            # вкладки) или обновление кода, индекс изменять нельзя
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется поиск или обновление — дождитесь завершения")
        sources = STORE.list("sources")
        excludes = STORE.list("excludes")
        if not sources:
            return self._err(400, "добавьте хотя бы один источник (папку для поиска)")
        missing = [s for s in sources if not os.path.isdir(s)]
        if missing:
            return self._err(400, "источники недоступны: " + ", ".join(missing))
        try:
            min_mb = float(body.get("min_size_mb", 0))
        except (TypeError, ValueError):
            return self._err(400, "минимальный размер должен быть числом")
        if not math.isfinite(min_mb) or min_mb < 0:  # M7: NaN и inf — не числа
            return self._err(400, "минимальный размер должен быть числом ≥ 0")
        use_date = bool(body.get("use_date"))
        use_hash = bool(body.get("use_hash"))
        # «Игнорировать имена папок» — галочка вкладки dir; для file игнорируется
        ignore_names = bool(body.get("ignore_names"))
        # M6: «Обновить индекс в базе» — служебный обход: не сохраняет настройки
        # пользователя и не затирает последний результат
        refresh_only = bool(body.get("refresh_only"))
        try:
            hash_mb = int(body.get("hash_mb", 1))
        except (TypeError, ValueError, OverflowError):
            return self._err(400, "размер выборочной проверки (N МБ) должен быть целым числом")
        if hash_mb < 1:
            return self._err(400, "размер выборочной проверки (N МБ) должен быть ≥ 1 МБ")

        params = {"min_size_mb": min_mb, "use_date": use_date,
                  "use_hash": use_hash, "hash_mb": hash_mb,
                  "ignore_names": ignore_names}
        # «Обновить индекс в базе» принудительно обходит активные источники; иначе
        # обходятся только новые источники и источники с изменившимися
        # исключениями. Отключённые источники остаются в индексе — их
        # повторное подключение не требует обхода. Прерванный обход
        # достраивается по активным источникам.
        walk_sources = _walk_sources_for_scan(
            sources, excludes, explicit=bool(body.get("walk")))
        params["walk"] = bool(walk_sources)
        params["walk_sources"] = walk_sources
        with _LAST_LOCK:
            # M6: служебное обновление индекса не затирает последний
            # результат — он остаётся и помечается устаревшим на клиенте
            if not refresh_only:
                LAST_RESULTS[kind] = {"scan": None, "verify": None,
                                      "params": params, "stale": False,
                                      "generation": None}
        # M2: глобальные настройки — общий ключ, порог — по вкладке;
        # «Игнорировать имена папок» хранится только в настройке вкладки dir
        # M6: служебное обновление не сохраняет настройки пользователя
        if not refresh_only:
            tab_settings = {"min_size_mb": min_mb}
            if kind == "dir":
                tab_settings["ignore_names"] = ignore_names
            STORE.save_setting(kind, tab_settings)
            STORE.save_setting("shared", {"use_date": use_date,
                                          "use_hash": use_hash,
                                          "hash_mb": hash_mb})
            STORE.delete_paused(kind)  # новый поиск сбрасывает черновик этой вкладки

        with _TASKS_LOCK:
            # H8: повторная проверка под той же блокировкой, что и создание
            if _any_running_locked():
                return self._err(409, "индекс в базе занят: выполняется поиск или обновление — дождитесь завершения")
            task = _create_task_locked("scan_" + kind)
        task["params"] = params
        task["refresh_only"] = refresh_only
        task["fn"] = scan_task
        start_thread(scan_task, task)
        log("запуск %s-скана: источников=%d, порог=%.3f МБ, дата=%s, хэш=%s (%d МБ), обход=%s"
            % (kind, len(sources), min_mb, use_date, use_hash, hash_mb, params["walk"]))
        return self._json(200, {"id": task["id"]})



# ---------------------------------------------------------------------------
# точка входа
# ---------------------------------------------------------------------------

def _open_prod_store(db_path):
    """Открыть v4; старую базу 3.4.0 один раз мигрировать с резервной
    копией. При любой ошибке миграции остаётся работоспособная 3.4.0."""
    try:
        from v4_store import V4Store
        from v4_migrate import migrate_v3_to_v4
    except Exception as e:
        log("ВНИМАНИЕ: модули v4 недоступны (%s) — запуск 3.4.0" % e)
        return Store(db_path)
    if not os.path.exists(db_path):
        log("v4: создаю чистую базу %s" % db_path)
        return V4Store(db_path, log_fn=log)
    try:
        c = sqlite3.connect(db_path, timeout=30)
        try:
            has_meta = bool(c.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND "
                "name='schema_meta'").fetchone())
            ver = None
            if has_meta:
                r = c.execute(
                    "SELECT value FROM schema_meta WHERE key='schema_version'"
                ).fetchone()
                ver = r[0] if r else None
        finally:
            c.close()
        if has_meta and ver:
            log("v4: открываю существующую базу %s" % db_path)
            return V4Store(db_path, log_fn=log)
        # старая база 3.4.0 -> backup + чистая v4
        tmp = "%s.v4-new-%d" % (db_path, os.getpid())
        backup = "%s.v3-backup-%s" % (db_path, time.strftime("%Y%m%d-%H%M%S"))
        summary = migrate_v3_to_v4(db_path, tmp, backup_path=backup, log_fn=log)
        os.replace(tmp, db_path)
        for suf in ("-wal", "-shm"):
            try:
                os.unlink(db_path + suf)
            except OSError:
                pass
        log("v4: миграция завершена; резервная копия 3.4.0: %s; "
            "источников=%d, истории=%d"
            % (summary["backup"], summary["sources"], summary["history"]))
        return V4Store(db_path, log_fn=log)
    except Exception as e:
        log("ВНИМАНИЕ: переход на v4 не выполнен (%s) — запуск 3.4.0" % e)
        return Store(db_path)


def main():
    global STORE
    drop_privileges()
    db_path = os.environ.get("DB_PATH") or "/config/dedup.db"
    # P3: журнал-файл рядом с БД (2×5 МБ); LOG_PATH может быть задан явно
    global LOG_PATH
    LOG_PATH = os.environ.get("LOG_PATH") or \
        os.path.join(os.path.dirname(db_path) or ".", "dedup.log")
    STORE = _open_prod_store(db_path)
    try:
        recover_move_runs()
    except Exception as e:
        log("ВНИМАНИЕ: восстановление незавершённых партий не удалось: %s" % e)
    port = int(os.environ.get("PORT") or 9000)
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    httpd.daemon_threads = True
    actual = httpd.server_address[1]
    log("слушаем 0.0.0.0:%d; БД: %s (%s); uid=%s gid=%s"
        % (actual, db_path, "постоянная" if STORE.persistent else "в памяти",
           os.getuid(), os.getgid()))

    def _shutdown(signum, frame):
        # аккуратное завершение с ограничением по времени: checkpoint WAL
        # может зависнуть на большом индексе; тогда выходим без него —
        # SQLite восстановит WAL при следующем старте (проверка целостности
        # запустится сама). os._exit — поток с обходом может держать лок,
        # а нам нужно завершиться до SIGKILL от docker.
        log("остановка: закрываю БД…")
        try:
            _close_store_best_effort(SHUTDOWN_CLOSE_TIMEOUT)
        except Exception:
            pass
        os._exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
