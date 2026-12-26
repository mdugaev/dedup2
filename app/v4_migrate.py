# -*- coding: utf-8 -*-
"""Миграция пользовательских данных dedup2 3.4.0 -> v4 (этап 1).

Индекс 3.4.0 не импортируется: v4 создаёт чистый физический индекс.
Переносятся настройки, источники, исключения, история, завершённые
move_runs и ссылки на снимки экспорта (файлы /config/exports остаются на
месте). Незавершённые move_runs должны быть обработаны до перехода.
"""

import os
import shutil
import sqlite3
import time

from v4_store import V4Error, V4Store, normalize_path


class MigrationError(V4Error):
    pass


def _table_exists(conn, name):
    return bool(conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (name,)).fetchone())


def backup_database(old_db, backup_path):
    """Согласованная резервная копия SQLite (включая WAL-состояние)."""
    if os.path.exists(backup_path):
        raise MigrationError("резервная копия уже существует: %s" % backup_path)
    d = os.path.dirname(backup_path)
    if d:
        os.makedirs(d, exist_ok=True)
    src = sqlite3.connect(old_db, timeout=30)
    dst = sqlite3.connect(backup_path)
    try:
        src.backup(dst)
        dst.commit()
    finally:
        dst.close()
        src.close()
    return backup_path


def preflight_v3(old_db):
    """Проверить отсутствие незавершённых перемещений в старой базе."""
    if not os.path.isfile(old_db):
        raise MigrationError("старая база не найдена: %s" % old_db)
    conn = sqlite3.connect(old_db, timeout=30)
    try:
        if _table_exists(conn, "move_runs"):
            rows = conn.execute(
                "SELECT id, batch_id FROM move_runs WHERE state='running'"
            ).fetchall()
            if rows:
                raise MigrationError(
                    "в базе 3.4.0 есть незавершённые перемещения (%d): %s — "
                    "сначала завершите восстановление/перемещение"
                    % (len(rows), ", ".join("%s/%s" % (r[0], r[1])
                                            for r in rows[:5])))
    finally:
        conn.close()


def migrate_v3_to_v4(old_db, new_db, backup_path=None, log_fn=None):
    """Создать чистую v4-базу и перенести пользовательские данные.

    old_db не изменяется. Индекс 3.4.0 не копируется.
    """
    old_db = os.path.abspath(old_db)
    new_db = os.path.abspath(new_db)
    if old_db == new_db:
        raise MigrationError("новая база должна быть отдельным файлом")
    if os.path.exists(new_db):
        raise MigrationError("новая база уже существует: %s" % new_db)
    preflight_v3(old_db)
    if backup_path is None:
        backup_path = "%s.v3-backup-%s" % (
            old_db, time.strftime("%Y%m%d-%H%M%S"))
    backup_database(old_db, backup_path)
    log = log_fn or (lambda _m: None)

    old = sqlite3.connect(old_db, timeout=30)
    old.row_factory = sqlite3.Row
    st = None
    try:
        st = V4Store(new_db)
        # settings
        if _table_exists(old, "settings"):
            for row in old.execute("SELECT key, value FROM settings"):
                st.conn.execute(
                    "INSERT INTO settings(key, value) VALUES (?,?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (row["key"], row["value"]))
        # источники
        if _table_exists(old, "sources"):
            for row in old.execute("SELECT path FROM sources ORDER BY id"):
                raw = row["path"]
                try:
                    norm = normalize_path(raw)
                except V4Error:
                    continue
                if os.path.isdir(norm):
                    try:
                        st.add_source(norm)
                    except V4Error as e:
                        log("ВНИМАНИЕ: источник не перенесён (%s): %s" % (raw, e))
                else:
                    # недоступный источник сохраняем как UNAVAILABLE-корень
                    now = time.time()
                    cur = st._exec_count(
                        "INSERT INTO roots(path, state, created_at, updated_at) "
                        "VALUES (?, 'UNAVAILABLE', ?, ?)", (norm, now, now))
                    st._exec_count(
                        "INSERT INTO sources(path, root_id, active, created_at, "
                        "updated_at) VALUES (?,?,1,?,?)",
                        (norm, cur.lastrowid, now, now))
        # исключения
        if _table_exists(old, "excludes"):
            for row in old.execute("SELECT path FROM excludes ORDER BY id"):
                try:
                    st.add_exclusion(row["path"])
                except V4Error as e:
                    log("ВНИМАНИЕ: исключение не перенесено (%s): %s"
                        % (row["path"], e))
        # история
        if _table_exists(old, "move_history"):
            cols = ("ts", "batch_id", "status", "item_type", "source_path",
                    "dest_path", "originals", "warnings", "reason",
                    "source_root", "export_id", "row_id", "log_written")
            for row in old.execute(
                    "SELECT %s FROM move_history ORDER BY id" % ",".join(cols)):
                st.conn.execute(
                    "INSERT INTO move_history(%s) VALUES (%s)"
                    % (",".join(cols), ",".join("?" * len(cols))),
                    tuple(row[c] for c in cols))
        # завершённые move_runs: тяжёлый план очищается (P2-06)
        if _table_exists(old, "move_runs"):
            for row in old.execute(
                    "SELECT id, ts, batch_id, state, finished FROM move_runs "
                    "WHERE state != 'running' ORDER BY ts"):
                st.conn.execute(
                    "INSERT INTO move_runs(id, ts, batch_id, plan, state, "
                    "finished) VALUES (?,?,?,?,?,?)",
                    (row["id"], row["ts"], row["batch_id"], "{}",
                     row["state"], row["finished"]))
        st._bump_scope_generation()
        st._commit()
        summary = {
            "new_db": new_db,
            "backup": backup_path,
            "sources": len(st.list_sources(active_only=False)),
            "exclusions": len(st.list_exclusions()),
            "history": st.conn.execute(
                "SELECT COUNT(*) FROM move_history").fetchone()[0],
            "roots": len(st.list_roots()),
        }
        st.close()
        st = None
        return summary
    except Exception:
        if st is not None:
            try:
                st.close()
            except Exception:
                pass
        try:
            if os.path.exists(new_db):
                os.unlink(new_db)
            for suf in ("-wal", "-shm"):
                if os.path.exists(new_db + suf):
                    os.unlink(new_db + suf)
        except OSError:
            pass
        raise
    finally:
        old.close()
