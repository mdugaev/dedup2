#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Сравнительный прототип поиска на реалистичной синтетической схеме v4.

Сравниваются:
  * streaming  — прямой потоковый поиск по покрывающим индексам
                 (search_groups/search_members не строятся);
  * prepared   — прежний путь: полное построение search_groups/search_members
                 по готовому индексу, затем выдача из подготовленных групп;
  * incremental — прототип поддержания групп во время обхода (существующий
                 incremental-hook при groups_ready=1) на реальном дереве ФС.

Дополнительно измеряются отсутствие совпадений (схема без дубликатов),
крупные исключения, WAL/размер БД и RSS. Пишет только в --workdir.
"""

import argparse
import json
import os
import shutil
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))
sys.path.insert(0, os.path.join(ROOT, "tools"))

import stage3_bench  # noqa: E402
import v4_store  # noqa: E402

MASK64 = (1 << 64) - 1
T = 1700000000

MODES = (
    ("file", "F1", {"min_size_mb": 0, "use_date": False,
                    "use_hash": False, "hash_mb": 1,
                    "ignore_names": False}),
    ("file", "F2", {"min_size_mb": 0, "use_date": True,
                    "use_hash": False, "hash_mb": 1,
                    "ignore_names": False}),
    ("dir", "D1", {"min_size_mb": 0, "use_date": False,
                   "use_hash": False, "hash_mb": 1,
                   "ignore_names": False}),
    ("dir", "D2", {"min_size_mb": 0, "use_date": True,
                   "use_hash": False, "hash_mb": 1,
                   "ignore_names": False}),
    ("dir", "D3", {"min_size_mb": 0, "use_date": False,
                   "use_hash": False, "hash_mb": 1,
                   "ignore_names": True}),
    ("dir", "D4", {"min_size_mb": 0, "use_date": True,
                   "use_hash": False, "hash_mb": 1,
                   "ignore_names": True}),
)


def _diag(st):
    d = st.diagnostics(exact=False)
    return {
        "db_bytes": d["db_bytes"],
        "wal_bytes": d["wal_bytes"],
        "rss_mb": d["rss_mb"],
        "peak_rss_mb": d["peak_rss_mb"],
        "rows_inserted": int(st.counters.get("rows_inserted", 0)),
        "rows_updated": int(st.counters.get("rows_updated", 0)),
        "rows_deleted": int(st.counters.get("rows_deleted", 0)),
        "rows_read": int(st.counters.get("rows_read", 0)),
        "groups_built": int(st.counters.get("groups_built", 0)),
    }


def _measure_streaming(db_path, label="streaming"):
    st = v4_store.V4Store(db_path)
    try:
        before = _diag(st)
        st.reset_counters()
        modes = []
        for kind, name, params in MODES:
            s = st.create_search(kind, params)
            t0 = time.perf_counter()
            page = st.search_page(s["search_id"], limit=50)
            sec = time.perf_counter() - t0
            modes.append({
                "mode": name,
                "first_page_seconds": round(sec, 4),
                "groups_on_page": len(page.get("groups") or []),
                "has_more": bool(page.get("has_more")),
            })
        after = _diag(st)
        return {
            "label": label,
            "modes": modes,
            "first_page_seconds_by_mode": {
                m["mode"]: m["first_page_seconds"] for m in modes},
            "rows_inserted_by_search": after["rows_inserted"] -
            before["rows_inserted"],
            "rows_updated_by_search": after["rows_updated"] -
            before["rows_updated"],
            "rows_deleted_by_search": after["rows_deleted"] -
            before["rows_deleted"],
            "wal_delta_bytes": after["wal_bytes"] - before["wal_bytes"],
            "db_bytes": after["db_bytes"],
            "rss_mb": after["rss_mb"],
            "peak_rss_mb": after["peak_rss_mb"],
            "groups_built": after["groups_built"] - before["groups_built"],
        }
    finally:
        st.close()


def _measure_prepared(db_path):
    st = v4_store.V4Store(db_path)
    try:
        before = _diag(st)
        st.reset_counters()
        t0 = time.perf_counter()
        res = st.build_search_groups()
        build_sec = time.perf_counter() - t0
        after_build = _diag(st)
        modes = []
        for kind, name, params in MODES:
            t0 = time.perf_counter()
            page = st._page_prepared(kind, params, None, 50)
            groups = [st._slice_group(g, kind, False)
                      for g in page.get("groups") or []]
            sec = time.perf_counter() - t0
            modes.append({
                "mode": name,
                "first_page_seconds": round(sec, 4),
                "groups_on_page": len(groups),
                "has_more": bool(page.get("has_more")),
            })
        after = _diag(st)
        return {
            "label": "prepared",
            "groups_built": res.get("groups"),
            "build_seconds": round(build_sec, 3),
            "modes": modes,
            "first_page_seconds_by_mode": {
                m["mode"]: m["first_page_seconds"] for m in modes},
            "rows_inserted_groups": after_build["rows_inserted"] -
            before["rows_inserted"],
            "rows_updated_groups": after_build["rows_updated"] -
            before["rows_updated"],
            "rows_deleted_groups": after_build["rows_deleted"] -
            before["rows_deleted"],
            "db_bytes_before": before["db_bytes"],
            "db_bytes_after": after["db_bytes"],
            "db_delta_bytes": after["db_bytes"] - before["db_bytes"],
            "wal_bytes_after": after["wal_bytes"],
            "rss_mb": after["rss_mb"],
            "peak_rss_mb": after["peak_rss_mb"],
        }
    finally:
        st.close()


def _make_fs_tree(src, n_dirs, per_dir, copies=2):
    os.makedirs(src, exist_ok=True)
    made = 0
    for d in range(n_dirs):
        dp = os.path.join(src, "d%04d" % d)
        os.makedirs(dp, exist_ok=True)
        for j in range(per_dir):
            name = "f%03d.bin" % (j % max(1, per_dir // max(1, copies)))
            p = os.path.join(dp, name)
            if os.path.exists(p):
                name = "f%03d_%d.bin" % (j, d)
                p = os.path.join(dp, name)
            with open(p, "wb") as f:
                f.write(b"x" * (100 + ((j % max(1, per_dir // max(1, copies)))
                                       * 37) % 300))
            os.utime(p, (T, T))
            made += 1
    return made


def _measure_incremental_fs(workdir, n_dirs=200, per_dir=20):
    """Прототип поддержания групп во время обхода.

    groups_ready=1 включает существующий incremental-hook: каждый файл и
    каталог обновляет search_groups/search_members во время обхода.
    Сравниваем с базовым обходом без групп и с повторным обновлением.
    """
    case = os.path.join(workdir, "fs_inc")
    src = os.path.join(case, "src")
    if os.path.exists(case):
        shutil.rmtree(case)
    files = _make_fs_tree(src, n_dirs, per_dir)
    out = {"files": files, "dirs": n_dirs + 1}
    for label, incremental in (("index_no_groups", False),
                               ("index_incremental_groups", True)):
        db = os.path.join(case, label + ".db")
        st = v4_store.V4Store(db, batch_rows=5000, batch_seconds=1.5)
        try:
            if incremental:
                st._set_meta("groups_ready", "1")
                st._commit()
            r = st.add_source(src)
            st.reset_counters()
            t0 = time.perf_counter()
            st.index_root(r["root_id"])
            idx_sec = time.perf_counter() - t0
            st.reset_counters()
            t0 = time.perf_counter()
            st.index_root(r["root_id"])
            upd_sec = time.perf_counter() - t0
            after = _diag(st)
            d = st.diagnostics(exact=True)
            out[label] = {
                "index_seconds": round(idx_sec, 3),
                "unchanged_update_seconds": round(upd_sec, 3),
                "groups": d["counts_exact"].get("search_groups"),
                "members": d["counts_exact"].get("search_members"),
                "db_bytes": after["db_bytes"],
                "wal_bytes": after["wal_bytes"],
                "rss_mb": after["rss_mb"],
                "peak_rss_mb": after["peak_rss_mb"],
                "rows_inserted": int(st.counters.get("rows_inserted", 0)),
                "rows_updated": int(st.counters.get("rows_updated", 0)),
                "rows_deleted": int(st.counters.get("rows_deleted", 0)),
            }
        finally:
            st.close()
    return out


def _measure_no_matches(workdir, n_files, n_dirs):
    case = os.path.join(workdir, "nomatch")
    if os.path.exists(case):
        shutil.rmtree(case)
    os.makedirs(case, exist_ok=True)
    # copies=1 => каждая группа содержит один объект, совпадений нет
    built = stage3_bench.bench_synthetic(
        case, n_files, n_dirs, 1, v4_store.BATCH_ROWS_DEFAULT,
        v4_store.BATCH_SECONDS_DEFAULT, duplicate_mod=0, run_search=False)
    db = os.path.join(case, "synth", "v4.db")
    stream = _measure_streaming(db, label="streaming_no_matches")
    st = v4_store.V4Store(db)
    try:
        st.reset_counters()
        t0 = time.perf_counter()
        res = st.build_search_groups()
        build_sec = time.perf_counter() - t0
        out = {
            "files": n_files, "dirs": n_dirs,
            "streaming_first_page_seconds": stream[
                "first_page_seconds_by_mode"],
            "streaming_groups_built": stream.get("groups_built", 0),
            "streaming_rows_inserted": stream.get("rows_inserted_by_search"),
            "prepared_build_seconds": round(build_sec, 3),
            "prepared_groups": res.get("groups"),
        }
        return out
    finally:
        st.close()


def _measure_rare_duplicates(db_path, rare=500):
    """Добавляет в схему без совпадений редкие копии файлов (rare групп) и
    измеряет первую страницу: это промежуточный случай между обычными
    дубликатами и полным отсутствием совпадений."""
    st = v4_store.V4Store(db_path)
    inserted = 0
    try:
        dirs = st.conn.execute(
            "SELECT id, root_id, path FROM dirs WHERE parent_id IS NOT NULL "
            "ORDER BY id").fetchall()
        total = int(st.conn.execute(
            "SELECT COUNT(*) FROM files").fetchone()[0] or 0)
        stride = max(1, total // max(1, int(rare)))
        rows = st.conn.execute(
            "SELECT root_id, parent_id, name, size, mtime_ns, mtime_sec, "
            "ctime_ns, dev, ino FROM files WHERE id % ? = 0 ORDER BY id "
            "LIMIT ?", (stride, int(rare))).fetchall()
        now = time.time()
        if dirs:
            for i, (root_id, parent_id, name, size, mtime_ns, mtime_sec,
                    ctime_ns, dev, ino) in enumerate(rows):
                dest = dirs[(i * 7919 + 17) % len(dirs)]
                did, drid, dpath = dest
                if did == parent_id:
                    dest = dirs[(i * 7919 + 18) % len(dirs)]
                    did, drid, dpath = dest
                path = os.path.join(dpath, name)
                if st.conn.execute("SELECT 1 FROM files WHERE path=?",
                                   (path,)).fetchone():
                    continue
                st.conn.execute(
                    "INSERT INTO files(root_id,parent_id,name,path,size,"
                    "mtime_ns,mtime_sec,ctime_ns,dev,ino,scan_generation,"
                    "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (drid, did, name, path, size, mtime_ns, mtime_sec,
                     ctime_ns, dev, ino, 1, now))
                inserted += 1
        st.conn.commit()
    finally:
        st.close()
    stream = _measure_streaming(db_path, label="streaming_rare_duplicates")
    return {
        "rare_groups_added": inserted,
        "first_page_seconds_by_mode": stream["first_page_seconds_by_mode"],
        "rows_inserted_by_search": stream["rows_inserted_by_search"],
        "groups_built": stream.get("groups_built", 0),
    }


def _measure_exclusions(db_path, count=5000):
    st = v4_store.V4Store(db_path)
    try:
        src = os.path.join(os.path.dirname(db_path), "src")
        t0 = time.perf_counter()
        for i in range(count):
            st.add_exclusion(os.path.join(
                src, "phantom%03d" % (i % 50), "r%05d" % i))
        add_sec = time.perf_counter() - t0
        st.reset_counters()
        s = st.create_search("dir", MODES[4][2])  # D3
        t0 = time.perf_counter()
        page = st.search_page(s["search_id"], limit=50)
        page_sec = time.perf_counter() - t0
        return {
            "exclusions": count,
            "add_seconds": round(add_sec, 3),
            "first_page_seconds": round(page_sec, 4),
            "groups_on_page": len(page.get("groups") or []),
            "fs_scandir": int(st.counters.get("fs_scandir", 0)),
            "fs_stat": int(st.counters.get("fs_stat", 0)),
            "rows_affected": int(st.counters.get("rows_affected", 0)),
        }
    finally:
        st.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--workdir", default=os.path.join(
        ROOT, ".runtime", "tmp", "search_compare"))
    ap.add_argument("--files", type=int, default=1000000)
    ap.add_argument("--dirs", type=int, default=200000)
    ap.add_argument("--copies", type=int, default=5)
    ap.add_argument("--duplicate-mod", type=int, default=5)
    ap.add_argument("--exclusions", type=int, default=5000)
    ap.add_argument("--no-match-files", type=int, default=100000)
    ap.add_argument("--no-match-dirs", type=int, default=20000)
    ap.add_argument("--rare-copies", type=int, default=500)
    ap.add_argument("--fs-dirs", type=int, default=200)
    ap.add_argument("--fs-per-dir", type=int, default=20)
    ap.add_argument("--skip-prepared", action="store_true")
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()
    wd = os.path.abspath(args.workdir)
    if os.path.exists(wd):
        shutil.rmtree(wd)
    os.makedirs(wd, exist_ok=True)
    try:
        print("создание синтетической схемы %d файлов / %d каталогов…"
              % (args.files, args.dirs), file=sys.stderr)
        built = stage3_bench.bench_synthetic(
            wd, args.files, args.dirs, args.copies,
            v4_store.BATCH_ROWS_DEFAULT, v4_store.BATCH_SECONDS_DEFAULT,
            args.duplicate_mod, run_search=False)
        db = os.path.join(wd, "synth", "v4.db")
        result = {
            "schema": {"files": args.files, "dirs": args.dirs,
                       "copies": args.copies,
                       "duplicate_mod": args.duplicate_mod,
                       "build_seconds": built["insert_seconds"]},
        }
        print("прямой потоковый поиск…", file=sys.stderr)
        result["streaming"] = _measure_streaming(db)
        print("отсутствие совпадений…", file=sys.stderr)
        result["no_matches"] = _measure_no_matches(
            wd, args.no_match_files, args.no_match_dirs)
        nm_db = os.path.join(wd, "nomatch", "synth", "v4.db")
        result["rare_duplicates"] = _measure_rare_duplicates(
            nm_db, args.rare_copies)
        print("прототип incremental-материализации на ФС…",
              file=sys.stderr)
        result["incremental_fs"] = _measure_incremental_fs(
            wd, args.fs_dirs, args.fs_per_dir)
        if not args.skip_prepared:
            print("прежний путь: полное построение групп…",
                  file=sys.stderr)
            result["prepared"] = _measure_prepared(db)
        print("крупные исключения…", file=sys.stderr)
        result["large_exclusions"] = _measure_exclusions(
            db, args.exclusions)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    finally:
        if not args.keep:
            shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    main()
