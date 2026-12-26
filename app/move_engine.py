# -*- coding: utf-8 -*-
"""Проверка XLSX-разметки и безопасное перемещение дубликатов в корзину.

Модуль не импортирует server.py: все операции с индексом/BД идут через
переданный store; проверка на диск читает файлы заново.
"""

import bisect
import errno
import gzip
import hashlib
import json
import os
import re
import secrets
import stat
import time

import progress as progress_mod
import xlsx_io

SERVICE_BIN = "!DEDUP-RECYCLE-BIN"
SERVICE_NOTE = "!DEDUP.txt"
SERVICE_LOG = "!DEDUP-LOG.txt"
_SERVICE_CASEFOLD = {SERVICE_BIN.casefold(), SERVICE_NOTE.casefold(),
                     SERVICE_LOG.casefold()}
_SERVICE_PREFIXES = ("!dedup.txt.tmp-", "!dedup-log.txt.tmp-")
ONE_MB = 1024 * 1024

MARK_HEADER = "Удалить (1 — да; 0 или пусто — нет)"


def export_headers(kind, include_note):
    """Заголовки XLSX для конкретного экспорта: «Файлов» — только для
    каталогов, «Примечание» — только если есть хотя бы одно сообщение.
    ID строки всегда последняя (скрытая) колонка."""
    cols = [MARK_HEADER, "Путь", "Тип", "Группа", "Размер"]
    if kind == "dir":
        cols.append("Файлов")
    if include_note:
        cols.append("Примечание")
    cols.append("ID строки")
    return cols


class MoveCancelled(Exception):
    pass


class SnapshotError(Exception):
    pass


# ---------------------------------------------------------------------------
# служебные имена и пути
# ---------------------------------------------------------------------------

def is_service_name(name):
    n = str(name).casefold()
    return n in _SERVICE_CASEFOLD or n.startswith(_SERVICE_PREFIXES)


def is_service_path(path):
    """True, если в пути есть служебный компонент (файл/каталог)."""
    for part in str(path).replace("\\", "/").split("/"):
        if is_service_name(part):
            return True
    return False


def _service_tree_issue(ent):
    """Проверка служебного имени ВНУТРИ перемещаемого/сравниваемого дерева.
    Обычный !DEDUP.txt (созданная приложением заметка) допустимо игнорировать;
    вложенная корзина !DEDUP-RECYCLE-BIN, журнал и служебные имена
    неожиданного типа (каталог/симлинк вместо файла) — блокирующие.
    Возвращает описание проблемы или None (обычный служебный файл)."""
    name = str(ent.name).casefold()
    try:
        is_link = ent.is_symlink()
        is_dir = (not is_link) and ent.is_dir(follow_symlinks=False)
        is_file = (not is_link) and ent.is_file(follow_symlinks=False)
    except OSError as e:
        return "ошибка чтения служебного объекта %s: %s" % (ent.path, e)
    if name == SERVICE_BIN.casefold():
        return "вложенная служебная корзина внутри каталога: %s" % ent.path
    if name == SERVICE_LOG.casefold():
        return "служебный журнал внутри каталога: %s" % ent.path
    if name == SERVICE_NOTE.casefold() or name.startswith(_SERVICE_PREFIXES):
        if is_file:
            return None  # обычная заметка/временный файл — игнорируем
        return "служебное имя не является обычным файлом: %s" % ent.path
    if is_dir or is_link or not is_file:
        return "служебный объект неожиданного типа: %s" % ent.path
    return None


def source_write_error(source):
    """Проверка возможности записи в корень источника и корзину без
    создания файлов (check ничего не меняет на диске)."""
    try:
        stv = os.statvfs(source)
        ro = getattr(os, "ST_RDONLY", 1)
        if getattr(stv, "f_flag", 0) & ro:
            return "источник смонтирован только для чтения (ro)"
    except OSError as e:
        return "нет доступа к источнику: %s" % e
    if not os.access(source, os.W_OK | os.X_OK):
        return "нет прав на запись в корень источника"
    binp = os.path.join(source.rstrip("/"), SERVICE_BIN)
    if os.path.lexists(binp):
        if os.path.islink(binp) or not os.path.isdir(binp):
            return "путь корзины существует, но не является каталогом: %s" % binp
        if not os.access(binp, os.W_OK | os.X_OK):
            return "нет прав на запись в корзину %s" % binp
    return None


def source_of(path, sources):
    """Самый длинный корень источника, в который строго вложен path."""
    best = None
    for s in sources:
        sr = s.rstrip("/")
        if path != sr and path.startswith(sr + "/"):
            if best is None or len(sr) > len(best.rstrip("/")):
                best = s
    return best


# ---------------------------------------------------------------------------
# снимки экспорта
# ---------------------------------------------------------------------------

def exports_dir(store):
    base = os.path.dirname(getattr(store, "_path", None) or "") or "/config"
    return os.path.join(base, "exports")


def snapshot_path(store, export_id):
    return os.path.join(exports_dir(store), "%s.json.gz" % export_id)


def save_snapshot(store, snapshot):
    d = exports_dir(store)
    os.makedirs(d, exist_ok=True)
    eid = snapshot["export_id"]
    path = snapshot_path(store, eid)
    tmp = path + ".tmp-" + secrets.token_hex(4)
    try:
        # P2-04: потоковая запись JSON в gzip без полной строки/байтов в RAM
        with gzip.open(tmp, "wt", encoding="utf-8", newline="") as f:
            json.dump(snapshot, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return path


class SnapshotStream:
    """Потоковая запись снимка экспорта в gzip: строки добавляются по
    одной, без сборки всего JSON в памяти."""

    def __init__(self, store, export_id, meta):
        self.path = snapshot_path(store, export_id)
        self.tmp = self.path + ".tmp-" + secrets.token_hex(4)
        self._f = gzip.open(self.tmp, "wt", encoding="utf-8", newline="")
        self._first = True
        self._closed = False
        self._f.write("{")
        for k, v in meta.items():
            self._f.write(json.dumps(k, ensure_ascii=False) + ":" +
                          json.dumps(v, ensure_ascii=False,
                                     separators=(",", ":")) + ",")
        self._f.write('"rows":[')

    def add_row(self, row):
        if not self._first:
            self._f.write(",")
        json.dump(row, self._f, ensure_ascii=False, separators=(",", ":"))
        self._first = False

    def finish(self):
        self._f.write("]}")
        self._f.close()
        self._closed = True
        os.replace(self.tmp, self.path)
        return self.path

    def abort(self):
        if not self._closed:
            try:
                self._f.close()
            except Exception:
                pass
            self._closed = True
        try:
            os.unlink(self.tmp)
        except OSError:
            pass


def load_snapshot(store, export_id):
    path = snapshot_path(store, export_id)
    if not os.path.isfile(path):
        raise SnapshotError("снимок экспорта не найден: %s — выполните экспорт заново" % path)
    try:
        with gzip.open(path, "rb") as f:
            data = json.loads(f.read().decode("utf-8"))
    except (OSError, ValueError, EOFError) as e:
        raise SnapshotError("снимок экспорта повреждён (%s): %s" % (path, e))
    if not isinstance(data, dict) or data.get("export_id") != export_id \
            or not isinstance(data.get("rows"), list):
        raise SnapshotError("снимок экспорта повреждён: %s" % path)
    return data


def sig_digest(sig):
    raw = json.dumps(sig, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def human_size(n):
    try:
        n = int(n or 0)
    except (TypeError, ValueError):
        return ""
    if n >= 1024 ** 3:
        return "%.2f ГБ" % (n / 1024.0 ** 3)
    if n >= 1024 ** 2:
        return "%.2f МБ" % (n / 1024.0 ** 2)
    if n >= 1024:
        return "%.1f КБ" % (n / 1024.0)
    return "%d Б" % n


# ---------------------------------------------------------------------------
# свежее хэширование с диска
# ---------------------------------------------------------------------------

def _check_cancel(cancel_check):
    if cancel_check is not None and cancel_check():
        raise MoveCancelled()


SAMPLE3_SCHEME = "sample3-v1"


def sample3_ranges(size, budget):
    """Диапазоны (offset, length) для выборочного хэша sample3-v1:
    файл <= budget — целиком; иначе три непересекающихся окна
    начало/середина/конец с суммарным объёмом budget."""
    size = int(size)
    budget = int(budget)
    if budget <= 0:
        return []
    if size <= budget:
        return [(0, max(0, size))]
    if budget >= 3:
        s1 = budget // 3
        sm = budget // 3
        s3 = budget - s1 - sm
        mid = max(s1, (size - sm) // 2)
        end = size - s3
        if mid + sm > end:
            mid = max(s1, end - sm)
        return [(0, s1), (mid, sm), (end, s3)]
    if budget == 2:
        return [(0, 1), (size - 1, 1)]
    return [(0, 1)]


def sample3_hash(path, budget, cancel_check=None, progress_cb=None):
    """Выборочный SHA-256 sample3-v1: начало/середина/конец файла,
    суммарно не более budget байт. Для файлов <= budget — весь файл."""
    size = os.stat(path).st_size
    h = hashlib.sha256()
    whole = size <= int(budget)
    ranges = sample3_ranges(size, budget)
    with open(path, "rb") as f:
        if whole:
            left = size
            while left > 0:
                _check_cancel(cancel_check)
                chunk = f.read(min(ONE_MB, left))
                if not chunk:
                    break
                h.update(chunk)
                left -= len(chunk)
                if progress_cb is not None:
                    progress_cb(len(chunk), path)
        else:
            for off, ln in ranges:
                if ln <= 0:
                    continue
                h.update(("sample3-v1:%d:%d:" % (off, ln)).encode("ascii"))
                f.seek(off)
                left = ln
                while left > 0:
                    _check_cancel(cancel_check)
                    chunk = f.read(min(ONE_MB, left))
                    if not chunk:
                        break
                    h.update(chunk)
                    left -= len(chunk)
                    if progress_cb is not None:
                        progress_cb(len(chunk), path)
    return h.hexdigest()


def fresh_file_hash(path, prefix_bytes, cancel_check=None):
    return sample3_hash(path, prefix_bytes, cancel_check)


FULL_CHUNK = 4 * ONE_MB


def full_file_hash(path, cancel_check=None, progress_cb=None):
    """Полный SHA-256 файла (всё содержимое), с проверкой отмены и
    обнаружением изменения файла во время чтения."""
    try:
        st0 = os.lstat(path)
    except OSError as e:
        raise OSError("нет доступа к файлу %s: %s" % (path, e))
    if stat.S_ISLNK(st0.st_mode) or not stat.S_ISREG(st0.st_mode):
        raise OSError("не обычный файл: %s" % path)
    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            while True:
                _check_cancel(cancel_check)
                chunk = f.read(FULL_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                if progress_cb is not None:
                    progress_cb(len(chunk), path)
    except OSError:
        raise
    try:
        st1 = os.lstat(path)
    except OSError as e:
        raise OSError("файл исчез во время хэширования %s: %s" % (path, e))
    if (st1.st_ino != st0.st_ino or st1.st_dev != st0.st_dev or
            st1.st_size != st0.st_size or st1.st_mtime_ns != st0.st_mtime_ns or
            st1.st_ctime_ns != st0.st_ctime_ns):
        raise OSError("файл изменён во время полного хэширования: %s" % path)
    return h.hexdigest()


def full_dir_hash(path, cancel_check=None, excluded=None, progress_cb=None):
    """Полный рекурсивный SHA-256 каталога: для каждого вложенного файла
    его относительный путь, размер и полный SHA-256 содержимого; для
    каждого вложенного каталога (включая пустые) — его относительный путь.
    Благодаря строкам каталогов два дерева, отличающиеся только пустой
    подпапкой, не считаются полными копиями."""
    base = path.rstrip("/")
    lines = []
    stack = [path]
    while stack:
        _check_cancel(cancel_check)
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = list(it)
        except OSError:
            raise
        for ent in entries:
            _check_cancel(cancel_check)
            if is_service_name(ent.name):
                continue
            try:
                if ent.is_symlink():
                    continue
                if excluded is not None and excluded(ent.path):
                    continue
                if ent.is_dir(follow_symlinks=False):
                    rel = ent.path[len(base) + 1:].replace(os.sep, "/")
                    lines.append("d\t%d\t%s" % (len(rel), rel))
                    stack.append(ent.path)
                elif ent.is_file(follow_symlinks=False):
                    info = ent.stat(follow_symlinks=False)
                    rel = ent.path[len(base) + 1:].replace(os.sep, "/")
                    fh = full_file_hash(ent.path, cancel_check, progress_cb)
                    lines.append("f\t%d\t%s\t%d\t%s"
                                 % (len(rel), rel, info.st_size, fh))
            except OSError:
                raise
    lines.sort()
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def fresh_dir_hash(path, prefix_bytes, cancel_check=None, excluded=None):
    """Рекурсивный SHA-256 структуры каталога: для каждого вложенного файла
    относительный путь, размер и SHA-256 первых N МБ. Служебные файлы,
    корзина, исключения и симлинки пропускаются. Имя корня не входит."""
    base = path.rstrip("/")
    lines = []
    stack = [path]
    while stack:
        _check_cancel(cancel_check)
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = list(it)
        except OSError:
            raise
        for ent in entries:
            _check_cancel(cancel_check)
            if is_service_name(ent.name):
                continue
            try:
                if ent.is_symlink():
                    continue
                if excluded is not None and excluded(ent.path):
                    continue
                if ent.is_dir(follow_symlinks=False):
                    stack.append(ent.path)
                elif ent.is_file(follow_symlinks=False):
                    info = ent.stat(follow_symlinks=False)
                    rel = ent.path[len(base) + 1:].replace(os.sep, "/")
                    fh = fresh_file_hash(ent.path, prefix_bytes, cancel_check)
                    lines.append("%d\t%s\t%d\t%s" % (len(rel), rel,
                                                      info.st_size, fh))
            except OSError:
                raise
    lines.sort()
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# проверка разметки
# ---------------------------------------------------------------------------

def _err(errors, code, message, row_id=None, path=None, row=None):
    errors.append({"code": code, "message": message,
                   "row_id": row_id, "path": path, "row": row})


def _warn(warnings, code, message, row_id=None, path=None, row=None,
          group_id=None):
    warnings.append({"code": code, "message": message,
                     "row_id": row_id, "path": path, "row": row,
                     "group_id": group_id})


def _has_symlink_component(path, source):
    """Проверить симлинки в компонентах от корня источника до path."""
    rel = os.path.relpath(path, source)
    if rel == ".":
        return False
    cur = source.rstrip("/")
    for part in rel.split(os.sep):
        cur = cur + "/" + part
        try:
            st = os.lstat(cur)
        except OSError:
            return False
        if stat.S_ISLNK(st.st_mode):
            return True
    return False


def _static_path_error(path, sources, excluded):
    """Проверки пути без обращения к цели: источник, исключения, служебные
    имена, симлинки в компонентах, realpath-граница. Возвращает (source, err)."""
    if not isinstance(path, str) or not path or "\x00" in path:
        return None, "некорректный путь"
    if os.path.normpath(path) != path:
        return None, "путь не нормализован: %s" % path
    if is_service_path(path):
        return None, "служебный файл или корзина не может быть целью: %s" % path
    pnorm = path.rstrip("/") or "/"
    for s in sources:
        sroot = str(s).rstrip("/") or "/"
        if pnorm == sroot:
            return None, "нельзя перемещать корень источника: %s" % path
        if sroot != "/" and sroot.startswith(pnorm + "/"):
            return None, "нельзя перемещать каталог, содержащий другой источник: %s (внутри %s)" % (path, s)
    src = source_of(path, sources)
    if src is None:
        return None, "путь вне разрешённых источников: %s" % path
    if excluded is not None and excluded(path):
        return None, "путь находится в исключениях: %s" % path
    if _has_symlink_component(path, src):
        return None, "в пути есть симлинк: %s" % path
    try:
        rpath = os.path.realpath(path)
        rsrc = os.path.realpath(src)
    except OSError:
        return None, "не удалось определить реальный путь: %s" % path
    if not (rpath.startswith(rsrc.rstrip("/") + os.sep)):
        return None, "путь выходит за пределы источника: %s" % path
    return src, None


def _excluded_inside(path, excludes):
    """Исключённый путь, лежащий строго внутри каталога path (или None)."""
    base = path.rstrip("/") + "/"
    for e in (excludes or []):
        er = str(e).rstrip("/")
        if er and er.startswith(base):
            return er
    return None


def _unsupported_in_tree(root, excluded=None):
    """Найти внутри дерева root неподдерживаемый объект (симлинк, особый
    файл, точку монтирования) или ошибку чтения. Возвращает (problem, err):
    problem — путь/problem-описание, err — True если это ошибка чтения."""
    stack = [root]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = list(it)
        except OSError as e:
            return ("не удалось прочитать каталог %s: %s" % (cur, e), True)
        for ent in entries:
            try:
                if is_service_name(ent.name):
                    sissue = _service_tree_issue(ent)
                    if sissue:
                        return (sissue, False)
                    continue
                if excluded is not None and excluded(ent.path):
                    continue
                if ent.is_symlink():
                    return ("симлинк внутри каталога: %s" % ent.path, False)
                if ent.is_dir(follow_symlinks=False):
                    try:
                        if os.path.ismount(ent.path):
                            return ("точка монтирования внутри каталога: %s" % ent.path, False)
                    except OSError:
                        pass
                    stack.append(ent.path)
                elif ent.is_file(follow_symlinks=False):
                    continue
                else:
                    return ("неподдерживаемый объект файловой системы: %s" % ent.path, False)
            except OSError as e:
                return ("ошибка чтения объекта %s: %s" % (ent.path, e), True)
    return None


def _path_conflicts_with_set(path, sorted_paths, path_set, allow_equal=True):
    """Найти путь из множества, равный/предок/потомок path (O(глубина+logN))."""
    p = path.rstrip("/") or "/"
    if p == "/":
        if allow_equal and "/" in path_set:
            return path
        if sorted_paths:
            return sorted_paths[0]
        return None
    parts = p.split("/")
    # предки и равенство
    for i in range(1, len(parts) + 1):
        pref = "/".join(parts[:i]) or "/"
        if (allow_equal or i < len(parts)) and pref in path_set:
            return pref
    # потомки
    prefix = p + "/"
    i = bisect.bisect_left(sorted_paths, prefix)
    if i < len(sorted_paths) and sorted_paths[i].startswith(prefix):
        return sorted_paths[i]
    return None


def _lstat_checked(path, kind, label):
    """lstat с проверкой типа и симлинка. Возвращает (st, err)."""
    try:
        st = os.lstat(path)
    except OSError as e:
        return None, ("missing" if e.errno == errno.ENOENT
                      else "нет доступа к %s: %s" % (label, path))
    if stat.S_ISLNK(st.st_mode):
        return None, "%s является симлинком: %s" % (label, path)
    if kind == "dir":
        if not stat.S_ISDIR(st.st_mode):
            return None, "%s больше не каталог: %s" % (label, path)
    else:
        if not stat.S_ISREG(st.st_mode):
            return None, "%s больше не обычный файл: %s" % (label, path)
    return st, None


def _physical_key(path, st=None):
    """Ключ физической идентичности объекта: inode (dev, ino) и запись
    каталога (dev, ino родителя, имя). Нужен для обнаружения одного
    физического объекта по разным путям/монтированиям (bind mount) и
    жёстких ссылок: realpath такие случаи не различает."""
    if st is None:
        st = os.lstat(path)
    p = path.rstrip("/") or "/"
    parent = os.path.dirname(p) or "/"
    try:
        pst = os.stat(parent)
        pdev, pino = pst.st_dev, pst.st_ino
    except OSError:
        pdev = pino = None
    return (st.st_dev, st.st_ino, pdev, pino, os.path.basename(p))


def _same_physical_object(k1, k2):
    """Один и тот же inode или одна и та же запись каталога (родитель+имя)."""
    if not k1 or not k2:
        return False
    if k1[0] == k2[0] and k1[1] == k2[1]:
        return True
    return (k1[2] is not None and k1[3] is not None and
            k1[2] == k2[2] and k1[3] == k2[3] and k1[4] == k2[4])


def check_move(task, store, upload, hash_mb, sources, excludes, excluded,
               sig_disk_fn, now=None):
    """Полная проверка загруженного XLSX.

    Возвращает (report, plan). plan — только при отсутствии блокирующих
    ошибок; report — то, что показывается в UI.
    """
    now = now or time.time()
    errors = []
    warnings = []
    all_marked = []
    report = {
        "check_id": secrets.token_hex(8),
        "upload_id": upload.get("upload_id"),
        "filename": upload.get("filename"),
        "export_id": None, "kind": None, "checked_at": now,
        "hash_mb": hash_mb, "stale": False,
        "blocking": False, "can_move": False,
        "marked_count": 0, "planned_count": 0,
        "errors": errors, "warnings": warnings,
        "all_marked": all_marked,
        "planned": [], "bins": [],
        "summary": "",
    }
    plan = {"targets": [], "export_id": None, "kind": None,
            "hash_mb": hash_mb, "sources": list(sources),
            "excludes": list(excludes), "created": now}

    def finish(blocking, can_move=None, summary=None):
        report["blocking"] = bool(blocking)
        if can_move is None:
            can_move = (not errors) and bool(plan["targets"])
        report["can_move"] = bool(can_move)
        report["planned_count"] = len(plan["targets"])
        report["planned"] = [
            {"row_id": t["row_id"], "path": t["path"], "kind": t["kind"],
             "source": t["source"], "originals": list(t["originals"]),
             "warnings": list(t["warnings"])} for t in plan["targets"]
        ]
        report["bins"] = sorted({os.path.join(t["source"], SERVICE_BIN)
                                 for t in plan["targets"]})
        if summary:
            report["summary"] = summary
        elif report["blocking"]:
            report["summary"] = "Проверка не пройдена: есть блокирующие ошибки."
        elif not plan["targets"]:
            report["summary"] = ("Проверка пройдена, но перемещать нечего: "
                                 "помеченные объекты отсутствуют или исключены.")
        elif warnings:
            report["summary"] = ("Проверка пройдена с предупреждениями: "
                                 "можно переместить после подтверждения.")
        else:
            report["summary"] = "Проверка выполнена корректно."
        progress_mod.finish(task)
        return report, plan

    progress_mod.start(task, "prepare", "steps", total=None, source=None,
                       message="разбор XLSX и снимка экспорта…")

    # ---- разбор XLSX ----
    parsed = xlsx_io.extract_marks(upload.get("bytes") or b"")
    if parsed.get("error"):
        _err(errors, "xlsx", parsed["error"])
        return finish(True)
    rows_in = parsed["rows"]
    if not rows_in:
        _err(errors, "empty", "в файле нет строк с данными (кроме шапки)")
        return finish(True)

    export_ids = set()
    bad_id_rows = []
    seen_ids = {}
    parsed_marks = {}
    for r in rows_in:
        rid = r["row_id"]
        if not rid:
            bad_id_rows.append(r["row"])
            continue
        m = re.match(r"^([0-9]{8}-[0-9]{6}-[0-9a-f]{6}):r[0-9]+$", rid)
        if not m:
            bad_id_rows.append(r["row"])
            continue
        export_ids.add(m.group(1))
        if rid in seen_ids:
            _err(errors, "duplicate_row_id",
                 "ID строки %s встречается несколько раз (строки %d и %d)"
                 % (rid, seen_ids[rid], r["row"]), row_id=rid, row=r["row"])
        else:
            seen_ids[rid] = r["row"]
        parsed_marks[rid] = r
    if bad_id_rows:
        _err(errors, "bad_row_id",
             "некорректный ID строки в строках: %s (файл нужно экспортировать заново)"
             % ", ".join(str(x) for x in bad_id_rows[:20]))
    if len(export_ids) > 1:
        _err(errors, "mixed_exports",
             "в файле строки из разных экспортов: %s" % ", ".join(sorted(export_ids)))
    elif not export_ids:
        _err(errors, "no_export", "не удалось определить экспорт по ID строк")
    if errors:
        return finish(True)

    export_id = next(iter(export_ids))
    report["export_id"] = export_id
    plan["export_id"] = export_id
    try:
        snap = load_snapshot(store, export_id)
    except SnapshotError as e:
        _err(errors, "snapshot", str(e))
        return finish(True)
    kind = snap.get("kind")
    if kind not in ("file", "dir"):
        _err(errors, "snapshot", "снимок экспорта повреждён: неверный режим")
        return finish(True)
    report["kind"] = kind
    plan["kind"] = kind
    report["stale"] = bool(snap.get("stale"))
    # v4: старые снимки/XLSX 3.4.0 не имеют совместимого маркера формата;
    # без полной совместимой проверки перемещение блокируется
    if getattr(store, "is_v4", False) and snap.get("format") != "v4":
        _err(errors, "incompatible_snapshot",
             "файл разметки создан старой версией (нет совместимого формата "
             "v4) — выполните экспорт сканирования заново в v4")
        return finish(True)
    # P1-03: снимок помнит глобальную версию индекса; если индекс
    # изменился после экспорта, результат устарел
    snap_gen = snap.get("index_generation")
    try:
        cur_gen = store.index_generation()
    except Exception:
        cur_gen = None
    if not report["stale"] and snap_gen is not None \
            and cur_gen is not None and snap_gen != cur_gen:
        report["stale"] = True
    if report["stale"]:
        _warn(warnings, "stale",
              "результат сканирования был устаревшим (индекс обновлён после поиска)")
    # 7.3: предупреждаем, если проверка идёт с меньшим N МБ, чем исходный
    # поиск с хэшем (полный SHA-256 всё равно проверяется, кроме all-marked
    # групп, где действует предупреждение all_marked)
    snap_params = snap.get("params") if isinstance(snap.get("params"), dict) else {}
    if snap_params.get("use_hash") is not False:
        try:
            search_mb = int(snap_params.get("hash_mb"))
        except (TypeError, ValueError, OverflowError):
            search_mb = None
        if search_mb is not None and int(hash_mb) < search_mb:
            report["search_hash_mb"] = search_mb
            _warn(warnings, "hash_mb_reduced",
                  "выборочная проверка кандидатов выполняется с N=%d МБ, "
                  "а поиск выполнялся с N=%d МБ: предварительный отбор менее "
                  "строгий. Для обычных групп с сохраняемой копией итоговая "
                  "проверка полным SHA-256 не ослабляется; для полной "
                  "строгости можно вернуть N=%d МБ и проверить файл заново"
                  % (int(hash_mb), search_mb, search_mb))
    rows_snap = {}
    snap_kinds = set()
    for row in snap["rows"]:
        if not isinstance(row, dict) or not row.get("row_id"):
            continue
        rows_snap[row["row_id"]] = row
        if not row.get("is_error"):
            snap_kinds.add(row.get("kind"))
    if len(snap_kinds) > 1:
        _err(errors, "mixed_kinds",
             "в экспорте смешаны файлы и каталоги — это запрещено")
        return finish(True)

    # ---- метки и соответствие строкам снимка ----
    for rid, r in parsed_marks.items():
        srow = rows_snap.get(rid)
        if srow is None:
            _err(errors, "unknown_row_id",
                 "строка %d: ID %s отсутствует в снимке экспорта %s"
                 % (r["row"], rid, export_id), row_id=rid, row=r["row"])
            continue
        if r["path"] != srow.get("path", ""):
            _err(errors, "path_changed",
                 "строка %d: путь в Excel не совпадает с экспортом: «%s» вместо «%s»"
                 % (r["row"], r["path"], srow.get("path", "")),
                 row_id=rid, path=srow.get("path"), row=r["row"])
        mark = r["mark"]
        if mark not in ("", "0", "1"):
            _err(errors, "bad_mark",
                 "строка %d (%s): недопустимое значение колонки «Удалить»: «%s» "
                 "(допустимо только 1, 0 или пусто)"
                 % (r["row"], srow.get("path", ""), mark),
                 row_id=rid, path=srow.get("path"), row=r["row"])
            continue
        if mark == "1":
            if srow.get("is_error"):
                _err(errors, "error_row_marked",
                     "строка %d: помечена строка с ошибкой чтения (%s) — её нельзя переместить"
                     % (r["row"], srow.get("note") or "ошибка"),
                     row_id=rid, path=srow.get("path"), row=r["row"])
            else:
                parsed_marks[rid] = dict(r, mark="1")
        else:
            parsed_marks[rid] = dict(r, mark="0")

    # удалённые из XLSX строки = «оставить»; порядок помеченных строк
    # сохраняем как в Excel (set — только для проверок принадлежности)
    marked_rids = [rid for rid, r in parsed_marks.items()
                   if r.get("mark") == "1"]
    marked_ids = set(marked_rids)
    report["marked_count"] = len(marked_ids)

    # группы снимка (без ошибочных строк)
    groups = {}
    group_label = {}
    for rid, row in rows_snap.items():
        if row.get("is_error"):
            continue
        gid = row.get("group_id")
        groups.setdefault(gid, []).append(row)
        group_label[gid] = row.get("group_label") or ("Группа %s" % gid)
    affected = sorted({rows_snap[rid].get("group_id") for rid in marked_ids
                       if rid in rows_snap and not rows_snap[rid].get("is_error")})

    if errors:
        return finish(True)

    marked_rows = [rows_snap[rid] for rid in marked_rids
                   if rid in rows_snap]
    marked_paths = [r["path"] for r in marked_rows]
    if len(set(marked_paths)) != len(marked_paths):
        _err(errors, "duplicate_target", "один и тот же путь помечен несколько раз")
        return finish(True)

    # ---- проверки путей и диска ----
    target_infos = []
    kept_by_group = {gid: [r for r in groups[gid]
                           if r["row_id"] not in marked_ids] for gid in affected}
    original_fps = {gid: {} for gid in affected}
    disk_total = sum(len(kept_by_group[gid]) for gid in affected) + len(marked_rows)
    disk_done = 0
    progress_mod.start(task, "disk_check", "objects", total=disk_total,
                       source="exact",
                       message="проверка путей и состава на диске…")
    for gid in affected:
        for row in kept_by_group[gid]:
            p = row["path"]
            disk_done += 1
            progress_mod.update(task, phase="disk_check", unit="objects",
                                done=disk_done, total=disk_total, message=p)
            src, perr = _static_path_error(p, sources, excluded)
            if perr:
                _err(errors, "original_path", "непомеченный оригинал: " + perr,
                     path=p)
                continue
            st, lerr = _lstat_checked(p, kind, "непомеченный оригинал")
            if lerr == "missing":
                _err(errors, "original_missing",
                     "пропал непомеченный оригинал: %s — перемещение запрещено"
                     % p, path=p)
            elif lerr:
                _err(errors, "original_type", lerr, path=p)
            else:
                fp = {
                    "path": p, "kind": kind, "dev": st.st_dev, "ino": st.st_ino,
                    "size": st.st_size, "mtime_ns": st.st_mtime_ns,
                    "ctime_ns": st.st_ctime_ns,
                    "phys": _physical_key(p, st),
                }
                if kind == "dir":
                    issue = _unsupported_in_tree(p, excluded)
                    if issue:
                        _err(errors, "original_unsupported",
                             "непомеченный оригинал: %s" % issue[0], path=p)
                        continue
                    try:
                        sig, serr = sig_disk_fn(p, excluded)
                    except OSError:
                        sig, serr = None, "unreadable"
                    if serr is not None or sig is None:
                        _err(errors, "original_dir_unreadable",
                             "не удалось прочитать состав оригинала: %s" % p,
                             path=p)
                        continue
                    fp["dir_sig"] = sig_digest(sig)
                original_fps[gid][p] = fp

    # P0-01: один физический объект (bind mount / жёсткая ссылка) не может
    # быть одновременно перемещаемой целью и «независимым» оригиналом.
    orig_phys = []
    for gid in affected:
        for op, ofp in original_fps[gid].items():
            orig_phys.append((op, ofp.get("phys")))
    target_phys = []
    for row in marked_rows:
        p = row["path"]
        disk_done += 1
        progress_mod.update(task, phase="disk_check", unit="objects",
                            done=disk_done, total=disk_total, message=p)
        src, perr = _static_path_error(p, sources, excluded)
        if perr:
            _err(errors, "target_path", perr, row_id=row["row_id"], path=p)
            continue
        if kind == "dir":
            ex_inside = _excluded_inside(p, excludes)
            if ex_inside:
                _err(errors, "excluded_inside",
                     "нельзя перемещать каталог %s: внутри него исключённый путь %s"
                     % (p, ex_inside), row_id=row["row_id"], path=p)
                continue
        st, lerr = _lstat_checked(p, kind, "помеченный объект")
        if lerr == "missing":
            _warn(warnings, "missing_marked",
                  "помеченный объект не найден и исключён из плана: %s" % p,
                  row_id=row["row_id"], path=p, group_id=row.get("group_id"))
            continue
        if lerr:
            _err(errors, "target_type", lerr, row_id=row["row_id"], path=p)
            continue
        tkey = _physical_key(p, st)
        dup = None
        for tp, tk in target_phys:
            if _same_physical_object(tkey, tk):
                dup = tp
                break
        if dup is not None:
            _err(errors, "same_physical_target",
                 "два помеченных пути %s и %s — один и тот же физический объект; "
                 "перемещение запрещено" % (dup, p),
                 row_id=row["row_id"], path=p)
            continue
        same_orig = None
        for op, ok in orig_phys:
            if _same_physical_object(tkey, ok):
                same_orig = op
                break
        if same_orig is not None:
            _err(errors, "same_physical_object",
                 "помеченный объект %s и сохраняемый оригинал %s — один и тот же "
                 "физический объект (совпадение inode или каталога+имени; "
                 "возможны bind mount или жёсткая ссылка); перемещение запрещено"
                 % (p, same_orig),
                 row_id=row["row_id"], path=p)
            continue
        target_phys.append((p, tkey))
        dir_sig_now = None
        if kind == "file":
            changed = False
            if row.get("size") is not None and st.st_size != int(row["size"]):
                changed = True
            if row.get("mtime") is not None and int(st.st_mtime) != int(row["mtime"]):
                changed = True
            for field, cur in (("mtime_ns", st.st_mtime_ns),
                               ("ctime_ns", st.st_ctime_ns),
                               ("ino", st.st_ino), ("dev", st.st_dev)):
                if row.get(field) is not None and cur != row.get(field):
                    changed = True
            if changed:
                _warn(warnings, "changed_file",
                      "помеченный файл изменился или заменён с момента экспорта: %s" % p,
                      row_id=row["row_id"], path=p, group_id=row.get("group_id"))
        else:
            try:
                if os.path.ismount(p):
                    _err(errors, "mountpoint",
                         "помеченный каталог является точкой монтирования: %s" % p,
                         row_id=row["row_id"], path=p)
                    continue
            except OSError:
                pass
            issue = _unsupported_in_tree(p, excluded)
            if issue:
                _err(errors, "unsupported_inside",
                     "нельзя перемещать каталог %s: %s" % (p, issue[0]),
                     row_id=row["row_id"], path=p)
                continue
            expect = row.get("dir_sig")
            if not expect:
                _err(errors, "dir_sig_missing",
                     "в снимке экспорта нет данных о составе каталога: %s" % p,
                     row_id=row["row_id"], path=p)
                continue
            try:
                sig, serr = sig_disk_fn(p, excluded)
            except OSError:
                sig, serr = None, "unreadable"
            if serr is not None or sig is None:
                _err(errors, "dir_unreadable",
                     "не удалось прочитать состав каталога: %s" % p,
                     row_id=row["row_id"], path=p)
                continue
            dir_sig_now = sig_digest(sig)
            if dir_sig_now != expect:
                _err(errors, "dir_changed",
                     "состав помеченного каталога изменился с момента экспорта: %s" % p,
                     row_id=row["row_id"], path=p)
                continue
        target_infos.append({
            "row": row, "path": p, "source": src,
            "dev": st.st_dev, "ino": st.st_ino,
            "size": st.st_size, "mtime_ns": st.st_mtime_ns,
            "ctime_ns": st.st_ctime_ns, "dir_sig": dir_sig_now,
            "kind": kind,
        })

    # доступность записи в корни источников/корзины (check не мутирует диск)
    for src_root in sorted({t["source"] for t in target_infos}):
        werr = source_write_error(src_root)
        if werr:
            _err(errors, "source_not_writable",
                 "перемещение невозможно: %s — %s" % (werr, src_root),
                 path=src_root)

    # пересечения путей в режиме каталогов (O((N+M) log(N+M)), с отменой)
    if kind == "dir" and not errors:
        cancel_evt = task.get("cancel")
        all_dir_rows = [r for r in rows_snap.values()
                        if not r.get("is_error") and r.get("kind") == "dir"]
        unmarked_paths = sorted({r["path"] for r in all_dir_rows
                                 if r.get("row_id") not in marked_ids})
        unmarked_set = set(unmarked_paths)
        plan_paths = [(t["path"], t["row"]) for t in target_infos]
        marked_paths = sorted({p for p, _r in plan_paths})
        marked_set = set(marked_paths)
        for idx, (tpath, trow) in enumerate(plan_paths):
            if cancel_evt is not None and (idx & 255) == 0 and cancel_evt.is_set():
                raise MoveCancelled()
            conflict = _path_conflicts_with_set(
                tpath, unmarked_paths, unmarked_set, allow_equal=True)
            if conflict is not None:
                _err(errors, "path_intersection",
                     "пересечение путей: помеченный каталог %s и непомеченный %s"
                     % (tpath, conflict), row_id=trow.get("row_id"), path=tpath)
                continue
            conflict = _path_conflicts_with_set(
                tpath, marked_paths, marked_set, allow_equal=False)
            if conflict is not None:
                _err(errors, "marked_intersection",
                     "пересечение помеченных каталогов: %s и %s" % (tpath, conflict),
                     row_id=trow.get("row_id"), path=tpath)

    # помечены все участники группы
    all_marked_groups = []
    for gid in affected:
        members = groups.get(gid, [])
        if members and all(r["row_id"] in marked_ids for r in members):
            paths = [r["path"] for r in members]
            all_marked_groups.append({"group_id": gid,
                                      "label": group_label.get(gid, str(gid)),
                                      "paths": paths})
            _warn(warnings, "all_marked",
                  "ПОМЕЧЕНЫ ВСЕ УЧАСТНИКИ ГРУППЫ «%s»: %s"
                  % (group_label.get(gid, gid), ", ".join(paths)),
                  group_id=gid)
    report["all_marked"] = all_marked_groups

    if errors:
        # есть блокирующие ошибки — хэши не считаем, файл блокируется целиком
        return finish(True)

    # ---- свежая проверка хэшей всех участников затронутых групп ----
    raw_target_by_path = {t["path"]: t for t in target_infos}
    participants = []
    for gid in affected:
        for row in groups.get(gid, []):
            p = row["path"]
            if p in raw_target_by_path:
                participants.append((gid, row, p, raw_target_by_path[p]))
            elif row["row_id"] in marked_ids:
                # пропавший помеченный объект уже исключён из плана
                continue
            else:
                # непомеченный оригинал (существование уже проверено)
                participants.append((gid, row, p, None))
    task["phase"] = "hash"
    task["total"] = len(participants)
    task["hashed"] = 0
    task["files_seen"] = 0
    task["dirs_seen"] = 0
    progress_mod.start(task, "hash", "objects", total=len(participants),
                       source="exact", done=0,
                       message="проверка выборочных хэшей…",
                       legacy_phase="hash")
    hash_by_group = {}

    def cancel_check():
        return bool(task.get("cancel") and task["cancel"].is_set())

    prefix = int(hash_mb) * ONE_MB
    for gid, row, p, tinfo in participants:
        if cancel_check():
            raise MoveCancelled()
        task["message"] = p
        progress_mod.update(task, phase="hash", unit="objects",
                            done=task["hashed"], total=task["total"],
                            message=p, legacy_phase="hash")
        try:
            if kind == "file":
                h = fresh_file_hash(p, prefix, cancel_check)
            else:
                h = fresh_dir_hash(p, prefix, cancel_check, excluded)
        except MoveCancelled:
            raise
        except OSError as e:
            _err(errors, "hash_error",
                 "не удалось посчитать контрольную сумму %s: %s" % (p, e),
                 row_id=row.get("row_id"), path=p)
            h = None
        if h is not None:
            hash_by_group.setdefault(gid, []).append((p, h))
        task["hashed"] += 1
        if kind == "file":
            task["files_seen"] += 1
        else:
            task["dirs_seen"] += 1
        progress_mod.update(task, phase="hash", unit="objects",
                            done=task["hashed"], total=task["total"],
                            message=p, legacy_phase="hash")

    if errors:
        return finish(True)

    # ---- полный SHA-256 перед перемещением (P0-04) ----
    # Группа, где помечены все участники, сохраняемых копий не имеет:
    # действует прежнее предупреждение all_marked, полный хэш не считаем.
    all_marked_ids = {g["group_id"] for g in all_marked_groups}
    targets_by_gid = {}
    for tinfo in target_infos:
        targets_by_gid.setdefault(tinfo["row"].get("group_id"), []).append(tinfo)
    rows_by_path = {r["path"]: r for r in rows_snap.values()
                    if not r.get("is_error")}
    full_work = set()
    for gid, tinfos in targets_by_gid.items():
        if gid in all_marked_ids:
            continue
        kept = kept_by_group.get(gid, [])
        pref = {p: h for p, h in hash_by_group.get(gid, [])}
        for tinfo in tinfos:
            p = tinfo["path"]
            ph = pref.get(p)
            cand = [r for r in kept if ph is not None
                    and pref.get(r["path"]) == ph]
            if not cand:
                continue
            full_work.add(p)
            for r in cand:
                full_work.add(r["path"])
    task["full_total_bytes"] = sum(
        int((rows_by_path.get(p) or {}).get("size") or 0) for p in full_work)
    task["full_done_bytes"] = 0
    task["phase"] = "hash"
    full_total = task["full_total_bytes"]
    progress_mod.start(task, "full_hash", "bytes", total=full_total,
                       source="exact", done=0,
                       message="полный SHA-256 помеченных и сохраняемых копий…",
                       legacy_phase="hash")
    full_cache = {}

    def progress_full(delta, path):
        task["full_done_bytes"] = task.get("full_done_bytes", 0) + delta
        task["message"] = path
        progress_mod.update(task, phase="full_hash", unit="bytes",
                            done=task["full_done_bytes"], total=full_total,
                            message=path, legacy_phase="hash")

    def get_full_hash(p):
        if p in full_cache:
            return full_cache[p]
        if cancel_check():
            raise MoveCancelled()
        task["message"] = p
        progress_mod.update(task, phase="full_hash", unit="bytes",
                            done=task.get("full_done_bytes", 0),
                            total=full_total, message=p, legacy_phase="hash")
        if kind == "file":
            h = full_file_hash(p, cancel_check, progress_full)
        else:
            h = full_dir_hash(p, cancel_check, excluded, progress_full)
        full_cache[p] = h
        return h

    originals_for_target = {}
    for gid, tinfos in targets_by_gid.items():
        if gid in all_marked_ids:
            for tinfo in tinfos:
                originals_for_target[tinfo["path"]] = []
            continue
        kept = kept_by_group.get(gid, [])
        pref = {p: h for p, h in hash_by_group.get(gid, [])}
        for tinfo in tinfos:
            if cancel_check():
                raise MoveCancelled()
            p = tinfo["path"]
            row = tinfo["row"]
            ph = pref.get(p)
            cand = [r for r in kept if ph is not None
                    and pref.get(r["path"]) == ph]
            if not cand:
                _err(errors, "full_hash_mismatch",
                     "полный SHA-256 не подтверждён: у помеченного объекта %s "
                     "нет сохраняемой копии с совпадающим выборочным хэшем" % p,
                     row_id=row.get("row_id"), path=p)
                continue
            try:
                th = get_full_hash(p)
            except MoveCancelled:
                raise
            except OSError as e:
                _err(errors, "full_hash_error",
                     "не удалось посчитать полный SHA-256 %s: %s" % (p, e),
                     row_id=row.get("row_id"), path=p)
                continue
            matched = []
            for crow in cand:
                cp = crow["path"]
                try:
                    ch = get_full_hash(cp)
                except MoveCancelled:
                    raise
                except OSError as e:
                    _err(errors, "full_hash_error",
                         "не удалось посчитать полный SHA-256 %s: %s" % (cp, e),
                         row_id=crow.get("row_id"), path=cp)
                    continue
                if ch == th:
                    matched.append(cp)
            if not matched:
                _err(errors, "full_hash_mismatch",
                     "полный SHA-256 не совпал ни с одной сохраняемой копией: %s"
                     % p, row_id=row.get("row_id"), path=p)
                continue
            originals_for_target[p] = matched

    if errors:
        return finish(True)

    # ---- сборка плана ----
    progress_mod.start(task, "plan", "steps", total=None, source=None,
                       message="сборка плана перемещения…")
    for tinfo in target_infos:
        row = tinfo["row"]
        gid = row.get("group_id")
        originals = originals_for_target.get(tinfo["path"], [])
        tw = []
        if report["stale"]:
            tw.append("результат сканирования устарел")
        if gid in all_marked_ids:
            tw.append("помечены все участники группы")
        if any(w["code"] == "changed_file" and w.get("path") == tinfo["path"]
               for w in warnings):
            tw.append("файл изменён с момента экспорта")
        if any(w["code"] == "hash_mb_reduced" for w in warnings):
            tw.append("выборочная проверка кандидатов: N=%d МБ меньше N поиска "
                      "(%d МБ); полный SHA-256 для пар с оригиналом не ослаблен"
                      % (int(hash_mb), int(report.get("search_hash_mb") or 0)))
        plan["targets"].append({
            "row_id": row["row_id"], "path": tinfo["path"],
            "kind": kind, "source": tinfo["source"],
            "dev": tinfo["dev"], "ino": tinfo["ino"],
            "size": tinfo["size"], "mtime_ns": tinfo["mtime_ns"],
            "ctime_ns": tinfo["ctime_ns"], "dir_sig": tinfo.get("dir_sig"),
            "group_id": gid,
            "originals": originals,
            "original_checks": [
                original_fps[gid][op] for op in originals
                if op in original_fps[gid]
            ],
            "warnings": tw,
        })
    return finish(False)


# ---------------------------------------------------------------------------
# !DEDUP.txt — файл текущего состояния папки
# ---------------------------------------------------------------------------

_NOTE_REC = re.compile(r"^(ФАЙЛ|ПАПКА): (.*)$")
_NOTE_MOVED = re.compile(r"^\s+(Перемещён|Перемещена): (.*)$")
_NOTE_DEST = re.compile(r"^\s+Куда: (.*)$")
_NOTE_ORIG = re.compile(r"^\s+Оригинал оставлен: (.*)$")


def parse_dedup_note(text):
    """Разобрать !DEDUP.txt. Возвращает (records_by_name, unknown_lines)."""
    records = {}
    unknown = []
    cur = None
    for raw in text.splitlines():
        line = raw.rstrip("\r\n")
        m = _NOTE_REC.match(line)
        if m:
            cur = {"type": m.group(1), "name": m.group(2),
                   "moved_at": "", "dest": "", "originals": []}
            records[cur["name"]] = cur
            continue
        m = _NOTE_MOVED.match(line)
        if m and cur is not None:
            cur["moved_at"] = m.group(2)
            continue
        m = _NOTE_DEST.match(line)
        if m and cur is not None:
            cur["dest"] = m.group(1)
            continue
        m = _NOTE_ORIG.match(line)
        if m and cur is not None:
            cur["originals"].append(m.group(1))
            continue
        if (not line or line.startswith("!DEDUP.txt") or
                line.startswith("Обновлено:") or
                line.startswith("Примечания")):
            continue
        unknown.append(raw)
    return records, unknown


def _fmt_dt(ts):
    return time.strftime("%d.%m.%Y %H:%M", time.localtime(ts))


def render_dedup_note(records, unknown, now):
    lines = ["!DEDUP.txt — что перемещено из этой папки",
             "Обновлено: %s" % _fmt_dt(now), ""]
    for name in sorted(records):
        rec = records[name]
        label = "ФАЙЛ" if rec["type"] == "ФАЙЛ" else "ПАПКА"
        lines.append("%s: %s" % (label, name))
        act = "Перемещён" if label == "ФАЙЛ" else "Перемещена"
        lines.append("  %s: %s" % (act, rec.get("moved_at", "")))
        lines.append("  Куда: %s" % rec.get("dest", ""))
        for orig in rec.get("originals", []):
            lines.append("  Оригинал оставлен: %s" % orig)
        lines.append("")
    if unknown:
        lines.append("Примечания (сохранено из файла):")
        lines.extend(unknown)
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def update_dedup_note(note_dir, entries, now, log_fn=None):
    """Прочитать существующий !DEDUP.txt, объединить записи (по имени
    относительного пути), атомарно перезаписать. entries — список dict:
    {"name","type":"ФАЙЛ"|"ПАПКА","dest","originals":[...]}.
    Возвращает путь файла; OSError при невозможности записать."""
    note_path = os.path.join(note_dir, SERVICE_NOTE)
    records = {}
    unknown = []
    if os.path.lexists(note_path):
        st = os.lstat(note_path)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise OSError("!DEDUP.txt не является обычным файлом: %s" % note_path)
        try:
            with open(note_path, "rb") as f:
                raw = f.read()
            try:
                text = raw.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = raw.decode("cp1251", "replace")
            records, unknown = parse_dedup_note(text)
        except OSError as e:
            raise OSError("не удалось прочитать %s: %s" % (note_path, e))
    for e in entries:
        records[e["name"]] = {
            "type": e["type"], "name": e["name"],
            "moved_at": _fmt_dt(now), "dest": e["dest"],
            "originals": list(e.get("originals") or []),
        }
    text = render_dedup_note(records, unknown, now)
    body = b"\xef\xbb\xbf" + text.replace("\n", "\r\n").encode("utf-8")
    tmp = os.path.join(note_dir, "!DEDUP.txt.tmp-%d-%s" % (
        os.getpid(), secrets.token_hex(4)))
    try:
        with open(tmp, "wb") as f:
            f.write(body)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        try:
            if os.path.exists(note_path):
                shutil_mode = stat.S_IMODE(os.stat(note_path).st_mode)
                os.chmod(tmp, shutil_mode)
        except OSError:
            pass
        os.replace(tmp, note_path)
        try:
            dfd = os.open(note_dir, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    if log_fn:
        log_fn("обновлён %s" % note_path)
    return note_path


# ---------------------------------------------------------------------------
# корзина, журнал и перемещение
# ---------------------------------------------------------------------------

def _make_batch_parents(parent, batch_dir, uid, gid):
    """Создать промежуточные папки внутри партии с владельцем источника
    (чтобы корзина была доступна пользователю NAS)."""
    rel = os.path.relpath(parent, batch_dir)
    if rel in (".", ""):
        return
    cur = batch_dir
    for part in rel.split(os.sep):
        cur = os.path.join(cur, part)
        if os.path.isdir(cur):
            continue
        os.mkdir(cur, 0o775)
        try:
            os.chmod(cur, 0o775)
        except OSError:
            pass
        if uid is not None and os.geteuid() == 0:
            try:
                os.chown(cur, uid, gid)
            except OSError:
                pass


def _ensure_bin(source, log_fn=None):
    binp = os.path.join(source.rstrip("/"), SERVICE_BIN)
    if os.path.isdir(binp) and not os.path.islink(binp):
        return binp
    try:
        st_root = os.stat(source)
    except OSError:
        st_root = None
    if os.path.lexists(binp):
        raise OSError("путь корзины существует, но не является каталогом: %s" % binp)
    os.makedirs(binp, mode=0o775, exist_ok=True)
    try:
        os.chmod(binp, 0o775)
    except OSError:
        pass
    if st_root is not None and os.geteuid() == 0:
        try:
            os.chown(binp, st_root.st_uid, st_root.st_gid)
        except OSError:
            pass
    if log_fn:
        log_fn("создана корзина %s" % binp)
    return binp


def _fmt_log_ts(ts):
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def _append_log_file(bin_root, line):
    path = os.path.join(bin_root, SERVICE_LOG)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        try:
            size = os.fstat(fd).st_size
        except OSError:
            size = 1
        data = (line + "\r\n").encode("utf-8")
        if size == 0:
            data = b"\xef\xbb\xbf" + data
        view = memoryview(data)
        while view:
            n = os.write(fd, view)
            if n <= 0:
                raise OSError("не удалось записать строку в %s" % path)
            view = view[n:]
        try:
            os.fsync(fd)
        except OSError:
            pass
    finally:
        os.close(fd)


def _log_line(ts, batch_id, status, item_type=None, source_path=None,
              dest_path=None, originals=None, warnings=None, reason=None):
    parts = [_fmt_log_ts(ts), "партия %s" % batch_id, status]
    if item_type:
        parts.append("файл" if item_type == "file" else "каталог")
    if source_path is not None:
        parts.append(source_path)
    if dest_path is not None:
        parts.append(dest_path)
    if reason:
        parts.append("причина: %s" % reason)
    for o in originals or []:
        parts.append("оригинал: %s" % o)
    if warnings is not None:
        parts.append("предупреждения: %s" % ("; ".join(warnings) if warnings else "нет"))
    return " | ".join(parts)


def _history_event(store, ev, log_fn=None):
    try:
        store.history_add(ev)
    except Exception as e:
        if log_fn:
            log_fn("ошибка записи истории в БД: %s" % e)


def _log_event(bin_root, store, ev, line, log_fn=None):
    if bin_root:
        try:
            _append_log_file(bin_root, line)
            ev["log_written"] = True
        except OSError as e:
            ev["log_written"] = False
            ev["log_error"] = str(e)
            if log_fn:
                log_fn("ошибка записи %s: %s" % (SERVICE_LOG, e))
    _history_event(store, ev, log_fn)


def execute_moves(task, store, plan, log_fn=None, now=None,
                  sig_disk_fn=None, excluded=None):
    """Выполнить проверенный план: только rename в корзину; ничего не удалять.
    Непосредственно перед каждым rename повторно проверяются цель (включая
    ctime и состав каталога) и все непомеченные оригиналы группы: если
    оригинал исчез/изменился — этот объект не перемещается, ошибка пишется
    в историю, остальные продолжаются."""
    now = now or time.time()
    if log_fn is None:
        log_fn = lambda _m: None

    def cancel_check():
        return bool(task.get("cancel") and task["cancel"].is_set())

    targets = list(plan.get("targets") or [])
    sources = sorted({t["source"] for t in targets})
    # уникальный batch_id, свободный во всех задействованных корзинах
    base_batch = time.strftime("%Y-%m-%d_%H%M%S", time.localtime(now))
    batch_id = base_batch
    n = 1
    while any(os.path.exists(os.path.join(s.rstrip("/"), SERVICE_BIN,
                                          batch_id)) for s in sources):
        n += 1
        batch_id = "%s-%d" % (base_batch, n)

    run_id = "run-%d-%s" % (int(time.time()), secrets.token_hex(4))
    result = {"batch_id": batch_id, "run_id": run_id, "moved": [],
              "failed": [], "batch_errors": [], "log_errors": [],
              "started": now, "finished": None, "cancelled": False,
              "plan_saved": False}
    progress_mod.start(task, "prepare", "steps", total=None, source=None,
                       message="подготовка корзины и партии…",
                       legacy_phase="move")
    # План и batch_id должны быть долговечны ДО первого rename — иначе после
    # сбоя нечего восстанавливать. Ошибка сохранения — блокирующая: ничего
    # не перемещаем и не создаём корзину/партию.
    try:
        store.move_run_start(run_id, batch_id, plan)
    except Exception as e:
        reason = "не удалось сохранить план перемещения: %s" % e
        log_fn("ОШИБКА: %s — перемещение не начато" % reason)
        result["batch_errors"].append({"source": "План партии",
                                       "reason": reason})
        result["finished"] = time.time()
        return result
    result["plan_saved"] = True
    source_info = {}  # source -> {"bin":..., "batch":..., "ok":bool}
    for s in sources:
        try:
            binp = _ensure_bin(s, log_fn)
            bdir = os.path.join(binp, batch_id)
            if os.path.lexists(bdir):
                raise OSError("папка партии уже существует: %s" % bdir)
            os.makedirs(bdir, mode=0o775, exist_ok=False)
            uid = gid = None
            try:
                st_root = os.stat(s)
                uid, gid = st_root.st_uid, st_root.st_gid
                if os.geteuid() == 0:
                    os.chown(bdir, uid, gid)
            except OSError:
                pass
            source_info[s] = {"bin": binp, "batch": bdir, "ok": True,
                              "uid": uid, "gid": gid}
        except OSError as e:
            reason = "не удалось подготовить корзину/партию: %s" % e
            result["batch_errors"].append({"source": s, "reason": reason})
            ev = {"ts": now, "batch_id": batch_id, "status": "batch_error",
                  "item_type": None, "source_path": s, "dest_path": None,
                  "originals": [], "warnings": [], "reason": reason,
                  "source_root": s, "export_id": plan.get("export_id"),
                  "row_id": None}
            line = _log_line(now, batch_id, "ОШИБКА ПАРТИИ", reason=reason,
                             source_path=s, warnings=None)
            binp = os.path.join(s.rstrip("/"), SERVICE_BIN)
            log_ok = os.path.isdir(binp)
            try:
                if log_ok:
                    _append_log_file(binp, line)
                    ev["log_written"] = True
                else:
                    ev["log_written"] = False
            except OSError as le:
                ev["log_written"] = False
                ev["log_error"] = str(le)
                result["log_errors"].append({"source": s, "error": str(le)})
            _history_event(store, ev, log_fn)
            source_info[s] = {"bin": binp, "batch": None, "ok": False}
            log_fn("ошибка партии %s: %s" % (s, reason))

    notes = {}
    cancelled = False
    move_total = len(targets)
    progress_mod.start(task, "move", "objects", total=move_total,
                       source="exact", done=0,
                       message="перемещение в корзину…", legacy_phase="move")
    # Состав каждого сохраняемого оригинала-каталога перепроверяется перед
    # КАЖДЫМ перемещением: файл внутри оригинала мог измениться между
    # переносами, не меняя mtime корня каталога. Кэшировать это нельзя.
    last_move_idx = 0
    for idx, t in enumerate(targets):
        last_move_idx = idx
        if cancel_check():
            # P1-02: отмена прекращает новые перемещения; уже выполненные
            # фиксируются в !DEDUP.txt, журнале/истории и индексе
            cancelled = True
            result["cancelled"] = True
            break
        src = t["path"]
        kind = t["kind"]
        progress_mod.update(task, phase="move", unit="objects", done=idx,
                            total=move_total, message=src,
                            legacy_phase="move")
        info = source_info.get(t["source"]) or {}
        if not info.get("ok"):
            # по источнику была общая ошибка партии — отдельные попытки не пишем
            continue
        originals = list(t.get("originals") or [])
        warnings = list(t.get("warnings") or [])
        reason = None
        try:
            st = os.lstat(src)
        except OSError as e:
            reason = ("объект исчез после проверки" if e.errno == errno.ENOENT
                      else "нет доступа к объекту: %s" % e)
            st = None
        if st is not None:
            if stat.S_ISLNK(st.st_mode):
                reason = "объект стал симлинком после проверки"
            elif (kind == "dir" and not stat.S_ISDIR(st.st_mode)) or \
                    (kind == "file" and not stat.S_ISREG(st.st_mode)):
                reason = "тип объекта изменился после проверки"
            elif (st.st_dev != t.get("dev") or st.st_ino != t.get("ino")
                  or st.st_size != t.get("size")
                  or st.st_mtime_ns != t.get("mtime_ns")
                  or (t.get("ctime_ns") is not None
                      and st.st_ctime_ns != t.get("ctime_ns"))):
                reason = "объект изменился после проверки"
        # непомеченные оригиналы группы должны остаться на месте и не измениться
        if reason is None:
            for oc in t.get("original_checks") or []:
                op = oc["path"]
                try:
                    ost = os.lstat(op)
                except OSError as e:
                    if e.errno == errno.ENOENT:
                        reason = "оригинал исчез после проверки: %s" % op
                    else:
                        reason = "нет доступа к оригиналу после проверки: %s" % op
                    break
                if stat.S_ISLNK(ost.st_mode) or \
                        (oc.get("kind") == "dir" and not stat.S_ISDIR(ost.st_mode)) or \
                        (oc.get("kind") == "file" and not stat.S_ISREG(ost.st_mode)):
                    reason = "тип оригинала изменился после проверки: %s" % op
                    break
                if (ost.st_dev != oc.get("dev") or ost.st_ino != oc.get("ino")
                        or ost.st_size != oc.get("size")
                        or ost.st_mtime_ns != oc.get("mtime_ns")
                        or (oc.get("ctime_ns") is not None
                            and ost.st_ctime_ns != oc.get("ctime_ns"))):
                    reason = "оригинал изменился после проверки: %s" % op
                    break
                if oc.get("kind") == "dir" and oc.get("dir_sig"):
                    issue = _unsupported_in_tree(op, excluded)
                    if issue:
                        reason = "оригинал содержит неподдерживаемый объект после проверки: %s" % issue[0]
                        break
                    if sig_disk_fn is None:
                        reason = "нет функции проверки состава оригинала: %s" % op
                        break
                    try:
                        osig, oserr = sig_disk_fn(op, excluded)
                    except OSError:
                        osig, oserr = None, "unreadable"
                    if oserr is not None or osig is None:
                        reason = "не удалось перечитать состав оригинала: %s" % op
                        break
                    if sig_digest(osig) != oc["dir_sig"]:
                        reason = "состав оригинала изменился после проверки: %s" % op
                        break
        # для каталога заново сверяем состав всего поддерева
        if reason is None and kind == "dir":
            ex_inside = _excluded_inside(src, plan.get("excludes") or [])
            if ex_inside:
                reason = "внутри каталога есть исключённый путь после проверки: %s" % ex_inside
            else:
                issue = _unsupported_in_tree(src, excluded)
                if issue:
                    reason = "внутри каталога неподдерживаемый объект после проверки: %s" % issue[0]
            expected_sig = t.get("dir_sig")
            if reason is None and expected_sig:
                if sig_disk_fn is None:
                    reason = "нет функции повторной проверки состава каталога"
                else:
                    try:
                        sig, serr = sig_disk_fn(src, excluded)
                    except OSError:
                        sig, serr = None, "unreadable"
                    if serr is not None or sig is None:
                        reason = "не удалось перечитать состав каталога после проверки"
                    elif sig_digest(sig) != expected_sig:
                        reason = "состав каталога изменился после проверки"
        # P2-08: финальная проверка цели максимально близко к rename —
        # между первой проверкой и перемещением могли пройти проверки
        # оригиналов и обход большого каталога
        if reason is None:
            try:
                st2 = os.lstat(src)
            except OSError as e:
                reason = ("объект исчез после проверки"
                          if e.errno == errno.ENOENT
                          else "нет доступа к объекту: %s" % e)
            else:
                if stat.S_ISLNK(st2.st_mode):
                    reason = "объект стал симлинком после проверки"
                elif (kind == "dir" and not stat.S_ISDIR(st2.st_mode)) or \
                        (kind == "file" and not stat.S_ISREG(st2.st_mode)):
                    reason = "тип объекта изменился после проверки"
                elif (st2.st_dev != t.get("dev") or st2.st_ino != t.get("ino")
                      or st2.st_size != t.get("size")
                      or st2.st_mtime_ns != t.get("mtime_ns")
                      or (t.get("ctime_ns") is not None
                          and st2.st_ctime_ns != t.get("ctime_ns"))):
                    reason = "объект изменился после проверки"
        if reason is None and cancel_check():
            cancelled = True
            result["cancelled"] = True
            break
        if reason is None:
            rel = os.path.relpath(src, t["source"])
            if rel.startswith(".."):
                reason = "путь вне источника"
            else:
                dest = os.path.join(info["batch"], rel)
                try:
                    parent = os.path.dirname(dest)
                    if parent:
                        _make_batch_parents(parent, info["batch"],
                                            info.get("uid"), info.get("gid"))
                    if os.path.lexists(dest):
                        raise OSError("назначение уже существует: %s" % dest)
                    # отмена могла прийти во время длительной проверки/
                    # подготовки — последняя точка перед физическим rename
                    if cancel_check():
                        cancelled = True
                        result["cancelled"] = True
                        break
                    os.rename(src, dest)
                except OSError as e:
                    if e.errno == errno.EXDEV:
                        reason = "разные файловые системы (EXDEV) — копирование запрещено"
                    else:
                        reason = "ошибка перемещения: %s" % e
        if reason is not None:
            ev = {"ts": time.time(), "batch_id": batch_id, "status": "error",
                  "item_type": kind, "source_path": src, "dest_path": None,
                  "originals": originals, "warnings": warnings,
                  "reason": reason, "source_root": t["source"],
                  "export_id": plan.get("export_id"), "row_id": t.get("row_id")}
            line = _log_line(ev["ts"], batch_id, "ОШИБКА", kind, src,
                             originals=originals, reason=reason)
            _log_event(info["bin"], store, ev, line, log_fn)
            if not ev.get("log_written"):
                result["log_errors"].append({"path": src,
                                             "error": ev.get("log_error", "log")})
            result["failed"].append({"path": src, "kind": kind,
                                     "originals": originals, "reason": reason})
            continue
        # успешное перемещение
        ts = time.time()
        ev = {"ts": ts, "batch_id": batch_id, "status": "moved",
              "item_type": kind, "source_path": src, "dest_path": dest,
              "originals": originals, "warnings": warnings, "reason": None,
              "source_root": t["source"], "export_id": plan.get("export_id"),
              "row_id": t.get("row_id")}
        line = _log_line(ts, batch_id, "ПЕРЕМЕЩЁН", kind, src, dest,
                         originals=originals, warnings=warnings)
        _log_event(info["bin"], store, ev, line, log_fn)
        if not ev.get("log_written"):
            result["log_errors"].append({"path": src,
                                         "error": ev.get("log_error", "log")})
        note_dir = os.path.dirname(src)
        note_key = note_dir
        notes.setdefault(note_key, []).append({
            "name": os.path.basename(src), "type": "ПАПКА" if kind == "dir" else "ФАЙЛ",
            "dest": dest, "originals": originals,
        })
        result["moved"].append({"path": src, "dest": dest, "kind": kind,
                                "originals": originals, "warnings": warnings})

    progress_mod.update(
        task, phase="move", unit="objects",
        done=last_move_idx if cancelled else move_total,
        total=move_total,
        message=("перемещение остановлено" if cancelled
                 else "обновление служебных заметок…"),
        legacy_phase="move")
    # обновить !DEDUP.txt в каждой затронутой папке
    for note_dir, entries in notes.items():
        try:
            update_dedup_note(note_dir, entries, time.time(), log_fn)
        except OSError as e:
            msg = "не удалось обновить !DEDUP.txt в %s: %s" % (note_dir, e)
            result["log_errors"].append({"path": note_dir, "error": msg})
            log_fn(msg)
    result["finished"] = time.time()
    # Окончательный статус партии (finished/cancelled) выставляется только
    # после успешного обновления индекса — см. server._move_exec_task и
    # recover_move_runs(). Здесь запись move_runs намеренно остаётся running.
    return result
