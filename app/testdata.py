# -*- coding: utf-8 -*-
"""Детерминированный генератор приёмочного набора тестовых данных.

Создаёт в выбранной папке два независимых дерева:
  acceptance-files/ — сценарии для вкладки «Дубликаты файлов»
  acceptance-dirs/  — сценарии для вкладки «Дубликаты каталогов»
Только стандартная библиотека Python.
"""

import json
import os
import secrets
import shutil
import time

ONE_MB = 1024 * 1024
T0 = 1768478400          # фиксированное mtime: 2026-01-15 12:00:00 UTC
_BLOCK = 64 * 1024
_cache = {}

FILES_DIR = "acceptance-files"
DIRS_DIR = "acceptance-dirs"
MARKER = ".dedup-testdata.json"


class TestDataError(Exception):
    pass


def _block(seed):
    b = _cache.get(seed)
    if b is None:
        # детерминированный псевдослучайный блок, легко сжимается архиватором
        b = bytes(((i * 37 + seed * 101 + (i >> 8) * 13) & 0xFF)
                  for i in range(_BLOCK))
        _cache[seed] = b
    return b


def _write_stream(path, parts):
    """parts — [(size_bytes, seed), ...]."""
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    with open(path, "wb") as f:
        for size, seed in parts:
            blk = _block(seed)
            left = size
            while left > 0:
                n = min(left, len(blk))
                f.write(blk[:n])
                left -= n
    os.utime(path, (T0, T0))


def _write_file(path, size, seed):
    _write_stream(path, [(size, seed)])


def _fix_dir_mtimes(root):
    for cur, dirs, _files in os.walk(root, topdown=False):
        try:
            os.utime(cur, (T0, T0))
        except OSError:
            pass


def _mk_files(root):
    # 01: обычная пара дубликатов > 1 МБ
    for sub in ("a", "b"):
        _write_file(os.path.join(root, "01-normal", sub, "photo.jpg"),
                    1280 * 1024, 11)
    # 02: три копии — несколько оригиналов
    for sub in ("a", "b", "c"):
        _write_file(os.path.join(root, "02-three", sub, "scan.pdf"),
                    1120 * 1024, 12)
    # 03-prefix: одинаковые первые 1 МБ, разные хвосты; при N=1 хэш
    # префикса совпадает (это не побайтовая проверка), при N=2 — разный
    for sub in ("a", "b"):
        tail = 14 if sub == "a" else 15
        _write_stream(os.path.join(root, "03-prefix", sub, "clip.bin"),
                      [(ONE_MB, 13), (256 * 1024, tail)])
    # 03-mismatch: одинаковые имя/размер/дата, но разное содержимое в
    # пределах первых N МБ — предупреждение о несовпадении хэша при N=1
    for sub, seed in (("a", 130), ("b", 131)):
        _write_file(os.path.join(root, "03-mismatch", sub, "diff.bin"),
                    1150 * 1024, seed)
    # 04: короче N=1 МБ — проверка «хэшируется весь файл»; нужен порог 0
    for sub in ("a", "b"):
        _write_file(os.path.join(root, "04-short", sub, "note.txt"),
                    200 * 1024, 16)
    # 05: сценарий «помечены все»
    for sub in ("a", "b"):
        _write_file(os.path.join(root, "05-all-marked", sub, "dup.bin"),
                    1130 * 1024, 17)
    # 06: пропавший помеченный объект (удалить a после экспорта)
    for sub in ("a", "b"):
        _write_file(os.path.join(root, "06-missing-marked", sub, "miss.bin"),
                    1140 * 1024, 18)
    # 07: пропавший непомеченный оригинал (пометить a, удалить b)
    for sub in ("a", "b"):
        _write_file(os.path.join(root, "07-missing-original", sub, "orig.bin"),
                    1150 * 1024, 19)
    # 08: изменившийся помеченный файл (пометить a, изменить a)
    for sub in ("a", "b"):
        _write_file(os.path.join(root, "08-changed-file", sub, "chg.bin"),
                    1160 * 1024, 20)
    # 09: специальные имена, в том числе русские (дубликаты с одинаковыми
    # именами в разных папках). Имя файла с UTF-8 должно укладываться в
    # 255 байт (ограничение Linux/ext4/btrfs): 110 кириллических букв +
    # расширение = 224 байта.
    special = [
        ("имя, с запятой.txt", 21),
        ("=формула.txt", 22),
        ('имя с "кавычками" и пробелами.txt', 23),
        ("Д" * 110 + ".txt", 24),
        ("Отчёт за 2026 год.txt", 50),
        ("фото — весна.jpg", 51),
        ("данные (копия).csv", 52),
    ]
    for name, seed in special:
        raw = name.encode("utf-8")
        if len(raw) > 255:
            raise TestDataError("имя файла длиннее 255 байт: %r" % name)
        for sub in ("a", "b"):
            _write_file(os.path.join(root, "09-special", sub, name),
                        1060 * 1024, seed)
    # 10: два разных файла в одной папке src для проверки объединения
    #     записей в одном !DEDUP.txt (плюс существующий файл с заметкой)
    _write_file(os.path.join(root, "10-two-in-folder", "src", "alpha.bin"),
                1070 * 1024, 25)
    _write_file(os.path.join(root, "10-two-in-folder", "other1", "alpha.bin"),
                1070 * 1024, 25)
    _write_file(os.path.join(root, "10-two-in-folder", "src", "beta.bin"),
                1080 * 1024, 26)
    _write_file(os.path.join(root, "10-two-in-folder", "other2", "beta.bin"),
                1080 * 1024, 26)
    old_note = (
        "!DEDUP.txt — что перемещено из этой папки\r\n"
        "Обновлено: 01.01.2026 10:00\r\n\r\n"
        "ФАЙЛ: old.txt\r\n"
        "  Перемещён: 01.01.2026 10:00\r\n"
        "  Куда: /data/test/!DEDUP-RECYCLE-BIN/2026-01-01_100000/file/old.txt\r\n"
        "  Оригинал оставлен: /data/test/keep/old.txt\r\n\r\n"
        "Ручная заметка пользователя\r\n"
    )
    with open(os.path.join(root, "10-two-in-folder", "src", "!DEDUP.txt"),
              "wb") as f:
        f.write(b"\xef\xbb\xbf" + old_note.encode("utf-8"))
    # 11: служебный файл в одном из каталогов не мешает сравнению
    for sub in ("a", "b"):
        _write_file(os.path.join(root, "11-service", sub, "svc.bin"),
                    1090 * 1024, 27)
    with open(os.path.join(root, "11-service", "a", "!DEDUP.txt"), "wb") as f:
        f.write(b"\xef\xbb\xbf" + (
            "!DEDUP.txt — что перемещено из этой папки\r\n"
            "Обновлено: 01.01.2026 10:00\r\n").encode("utf-8"))
    try:
        os.utime(os.path.join(root, "11-service", "a", "!DEDUP.txt"), (T0, T0))
    except OSError:
        pass


def _mk_dir_tree(path, seed, big_size=1180 * 1024):
    _write_file(os.path.join(path, "cover.bin"), big_size, seed)
    _write_file(os.path.join(path, "sub", "info.txt"), 70 * 1024, seed + 1)


def _mk_dirs(root):
    # 01: обычная пара одинаковых каталогов
    for sub in ("a", "b"):
        _mk_dir_tree(os.path.join(root, "01-basic", sub, "Album"), 31)
    # 02: три копии
    for sub in ("a", "b", "c"):
        _mk_dir_tree(os.path.join(root, "02-three", sub, "Triple"), 32)
    # 03: разные имена корней — для «Игнорировать имена папок»
    for sub, name in (("a", "Париж 2026"),
                      ("b", "Путешествие 2026 в Париж")):
        _write_file(os.path.join(root, "03-ignore-names", sub, name,
                                 "photo.jpg"), 1220 * 1024, 33)
        _write_file(os.path.join(root, "03-ignore-names", sub, name,
                                 "details", "info.txt"), 60 * 1024, 34)
    # 04: вложенные группы (проверка пересечений путей; в текущем поиске
    #     вложенные члены могут схлопываться containment-фильтром)
    _write_file(os.path.join(root, "04-nested", "g1", "Album", "Sub",
                             "sub.bin"), 1110 * 1024, 35)
    _write_file(os.path.join(root, "04-nested", "g2", "Album", "Sub",
                             "sub.bin"), 1110 * 1024, 35)
    _write_file(os.path.join(root, "04-nested", "g3", "Sub",
                             "sub.bin"), 1110 * 1024, 35)
    # 05: сценарий «помечены все»
    for sub in ("a", "b"):
        _mk_dir_tree(os.path.join(root, "05-all-marked", sub, "Copy"), 36)
    # 06: изменившийся состав помеченного каталога
    for sub in ("a", "b"):
        _mk_dir_tree(os.path.join(root, "06-changed-dir", sub, "ChangeMe"), 37)
    # 07: пропавший непомеченный оригинал
    for sub in ("a", "b"):
        _mk_dir_tree(os.path.join(root, "07-missing-original", sub, "KeepMe"), 38)
    # 08: пропавший помеченный каталог
    for sub in ("a", "b"):
        _mk_dir_tree(os.path.join(root, "08-missing-marked", sub, "Gone"), 39)
    # 09: служебный !DEDUP.txt внутри одного каталога игнорируется
    for sub in ("a", "b"):
        _mk_dir_tree(os.path.join(root, "09-service", sub, "WithService"), 40)
    with open(os.path.join(root, "09-service", "a", "WithService",
                           "!DEDUP.txt"), "wb") as f:
        f.write(b"\xef\xbb\xbf" + (
            "!DEDUP.txt — что перемещено из этой папки\r\n"
            "Обновлено: 01.01.2026 10:00\r\n").encode("utf-8"))
    # 10: русские имена каталогов и вложенных файлов (обычная пара дубликатов)
    for sub in ("a", "b"):
        d = os.path.join(root, "10-russian-names", sub, "Отпуск 2026")
        _write_file(os.path.join(d, "Фото 1.jpg"), 1160 * 1024, 44)
        _write_file(os.path.join(d, "Заметка к поездке.txt"),
                    70 * 1024, 45)
        _fix_dir_mtimes(d)


def generate(base_dir, overwrite=False):
    """Создать тестовый набор в base_dir. Возвращает словарь путей.
    Генерация идёт во временные папки и подменяет итоговые только после
    успеха — при ошибке (например, ENAMETOOLONG) не остаётся полунабора."""
    base = os.path.abspath(base_dir)
    if not os.path.isdir(base):
        raise TestDataError("папка не существует: %s" % base)
    fdir = os.path.join(base, FILES_DIR)
    ddir = os.path.join(base, DIRS_DIR)
    marker = os.path.join(base, MARKER)
    existing = [p for p in (fdir, ddir) if os.path.lexists(p)]
    if existing:
        if not overwrite:
            raise TestDataError(
                "тестовый набор уже существует в %s (acceptance-files/ "
                "acceptance-dirs/); подтвердите перезапись" % base)
        for p in existing:
            if os.path.islink(p):
                raise TestDataError("нельзя перезаписать симлинк: %s" % p)
            if not os.path.isdir(p):
                raise TestDataError(
                    "существующий путь не является каталогом: %s" % p)
    token = "%d-%s" % (os.getpid(), secrets.token_hex(4))
    tfdir = os.path.join(base, ".dedup-testdata-tmp-files-" + token)
    tddir = os.path.join(base, ".dedup-testdata-tmp-dirs-" + token)
    try:
        os.makedirs(tfdir, exist_ok=False)
        os.makedirs(tddir, exist_ok=False)
        _mk_files(tfdir)
        _mk_dirs(tddir)
        _fix_dir_mtimes(tfdir)
        _fix_dir_mtimes(tddir)
        if existing:
            for p in existing:
                shutil.rmtree(p)
        os.rename(tfdir, fdir)
        os.rename(tddir, ddir)
        meta = {
            "version": 1, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "files_dir": FILES_DIR, "dirs_dir": DIRS_DIR,
            "note": "Тестовые данные для приёмки dedup2; можно удалить вручную",
        }
        with open(marker, "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)
    except BaseException:
        for p in (tfdir, tddir):
            if os.path.isdir(p) and not os.path.islink(p):
                shutil.rmtree(p, ignore_errors=True)
        raise
    nf = sum(len(fs) for _r, _d, fs in os.walk(fdir))
    nd = sum(len(ds) for _r, ds, _f in os.walk(ddir))
    return {"files_dir": fdir, "dirs_dir": ddir, "marker": marker,
            "files_count": nf, "dirs_count": nd}
