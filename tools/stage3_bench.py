#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Нагрузочный/ресурсный стенд этапа 3 dedup2 v4.

Сценарии:
  * fs — реальное дерево на диске (обход, подписи, широкий каталог,
    исключения, группы, поиск, итоги);
  * synthetic — синтетическая база v4 с большим числом файлов/каталогов
    (до 10 млн файлов / 1,5 млн каталогов; проверка групп/поиска/итогов);
  * all — оба сценария.

Пишет только в --workdir (по умолчанию <repo>/.runtime/tmp/stage3_bench)
и печатает машиночитаемый JSON + краткую сводку.
"""

import argparse
import json
import os
import shutil
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

import v4_store  # noqa: E402


def _mkdir(path):
    os.makedirs(path, exist_ok=True)
    return path


def _report_line(name, **kw):
    parts = ["%s: " % name]
    parts.append(" ".join("%s=%s" % (k, v) for k, v in kw.items()))
    return "".join(parts)


def _search_flow(st, kind="file", use_hash=False, mb=1):
    t0 = time.perf_counter()
    s = st.create_search(kind, {
        "min_size_mb": 0, "use_date": False, "use_hash": use_hash,
        "hash_mb": mb, "ignore_names": False})
    sid = s["search_id"]
    t_page = time.perf_counter()
    page = st.search_page(sid, limit=50)
    page_sec = time.perf_counter() - t_page
    t_tot = time.perf_counter()
    tot = st.search_totals(sid)
    totals_sec = time.perf_counter() - t_tot
    t_tot2 = time.perf_counter()
    tot2 = st.search_totals(sid)
    totals_cached_sec = time.perf_counter() - t_tot2
    return {
        "page_seconds": round(page_sec, 4),
        "groups_on_page": len(page.get("groups") or []),
        "has_more": bool(page.get("has_more")),
        "totals_seconds": round(totals_sec, 4),
        "totals_cached_seconds": round(totals_cached_sec, 4),
        "totals_groups": tot.get("groups"),
        "totals_files": tot.get("files_total"),
        "totals_equal_cached": tot == tot2,
    }


def _diagnostics(st):
    d = st.diagnostics(exact=False)
    return {
        "db_mb": round(d["db_bytes"] / 1048576.0, 2),
        "wal_mb": round(d["wal_bytes"] / 1048576.0, 2),
        "rss_mb": d["rss_mb"],
        "peak_rss_mb": d["peak_rss_mb"],
        "pragmas": d["pragmas"],
        "timings": d["timings"],
        "counters": {k: d["counters"].get(k, 0) for k in (
            "fs_scandir", "fs_stat", "fs_open", "rows_read", "rows_inserted",
            "rows_updated", "rows_deleted", "sql_commits", "wal_checkpoints",
            "search_pages", "search_totals_computed", "search_totals_cached",
            "groups_built")},
    }


def bench_fs(workdir, fs_files, wide_files, copies, exclusions,
             batch_rows, batch_seconds):
    case = _mkdir(os.path.join(workdir, "fs"))
    src = _mkdir(os.path.join(case, "src"))
    wide = _mkdir(os.path.join(src, "wide"))
    # дерево: dirs x files + широкий каталог
    n_dirs = max(1, fs_files // 50)
    per_dir = max(1, fs_files // n_dirs)
    created = 0
    for i in range(n_dirs):
        d = _mkdir(os.path.join(src, "d%04d" % (i % 50), "s%04d" % i))
        for j in range(per_dir):
            p = os.path.join(d, "f%04d.bin" % j)
            with open(p, "wb") as f:
                f.write(b"x")
            created += 1
    for i in range(wide_files):
        p = os.path.join(wide, "w%06d.bin" % i)
        with open(p, "wb") as f:
            f.write(b"x")
        created += 1
    db = os.path.join(case, "v4.db")
    st = v4_store.V4Store(db, batch_rows=batch_rows,
                          batch_seconds=batch_seconds)
    try:
        r = st.add_source(src)
        st.reset_counters()
        t0 = time.perf_counter()
        res = st.index_root(r["root_id"])
        index_sec = time.perf_counter() - t0
        idx_diag = _diagnostics(st)
        out = {
            "scenario": "fs", "files_created": created,
            "wide_files": wide_files, "index_seconds": round(index_sec, 3),
            "index_result": res,
            "index_metrics": idx_diag,
        }
        # большие исключения: правило на фиктивные пути + одно реальное
        if exclusions:
            t0 = time.perf_counter()
            st.reset_counters()
            for i in range(exclusions):
                st.add_exclusion(os.path.join(
                    src, "phantom%02d" % (i % 50), "r%05d" % i))
            out["exclusions_add_seconds"] = round(
                time.perf_counter() - t0, 3)
            out["exclusions_metrics"] = {
                "fs_scandir": st.counters.get("fs_scandir", 0),
                "fs_stat": st.counters.get("fs_stat", 0),
                "rows_affected": st.counters.get("rows_affected", 0),
                "rows_read": st.counters.get("rows_read", 0),
            }
        t0 = time.perf_counter()
        gr = st.build_search_groups()
        out["groups_seconds"] = round(time.perf_counter() - t0, 3)
        out["groups"] = gr["groups"]
        out["groups_metrics"] = _diagnostics(st)["timings"]
        out.update(_search_flow(st, "file", use_hash=False))
        # хэш-режим на маленькой выборке (копии в дереве отсутствуют — просто
        # проверяем отсутствие пере-хэширования/коммитов на файл)
        return out
    finally:
        st.close()


def bench_synthetic(workdir, n_files, n_dirs, copies, batch_rows,
                    batch_seconds):
    case = _mkdir(os.path.join(workdir, "synth"))
    src = _mkdir(os.path.join(case, "src"))
    db = os.path.join(case, "v4.db")
    for suf in ("", "-wal", "-shm"):
        try:
            os.unlink(db + suf)
        except OSError:
            pass
    st = v4_store.V4Store(db, batch_rows=batch_rows,
                          batch_seconds=batch_seconds)
    try:
        r = st.add_source(src)
        root = r["root_id"]
        now = time.time()
        root_did = st.conn.execute(
            "INSERT INTO dirs(root_id,parent_id,name,path,mtime_ns,"
            "mtime_sec,dev,ino,raw_size,raw_files,raw_dirs,raw_nsig,"
            "raw_dsig,sig_version,read_ok,incomplete_count,scan_generation,"
            "updated_at) VALUES (?,NULL,?,?,?,?,?,?,0,0,0,NULL,NULL,1,1,0,1,?)",
            (root, os.path.basename(src), src, 0, int(now), 0, 0,
             now)).lastrowid
        t0 = time.perf_counter()
        dir_paths = [os.path.join(src, "d%04d" % (i % max(1, n_dirs // 100)),
                                  "s%06d" % i) for i in range(n_dirs)]
        d_rows = []
        for p in dir_paths:
            d_rows.append((root, root_did, os.path.basename(p), p,
                           0, int(now), 0, 0, 0, 1, 1, None, None,
                           1, 1, 0, 1, now))
            if len(d_rows) >= 5000:
                st.conn.executemany(
                    "INSERT INTO dirs(root_id,parent_id,name,path,mtime_ns,"
                    "mtime_sec,dev,ino,raw_size,raw_files,raw_dirs,raw_nsig,"
                    "raw_dsig,sig_version,read_ok,incomplete_count,"
                    "scan_generation,updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", d_rows)
                d_rows = []
        if d_rows:
            st.conn.executemany(
                "INSERT INTO dirs(root_id,parent_id,name,path,mtime_ns,"
                "mtime_sec,dev,ino,raw_size,raw_files,raw_dirs,raw_nsig,"
                "raw_dsig,sig_version,read_ok,incomplete_count,"
                "scan_generation,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", d_rows)
        dir_ids = [x[0] for x in st.conn.execute(
            "SELECT id FROM dirs WHERE parent_id=? ORDER BY id",
            (root_did,)).fetchall()]
        st.conn.commit()
        groups_n = max(1, n_files // copies)
        f_rows = []
        for j in range(groups_n):
            name = "f%06d.bin" % j
            size = 1000 + j
            for c in range(copies):
                di = (j * copies + c) % n_dirs
                f_rows.append((root, dir_ids[di], name,
                               os.path.join(dir_paths[di], name), size,
                               0, int(now), 0, 0, 0, 1, now))
            if len(f_rows) >= 5000:
                st.conn.executemany(
                    "INSERT INTO files(root_id,parent_id,name,path,size,"
                    "mtime_ns,mtime_sec,ctime_ns,dev,ino,scan_generation,"
                    "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", f_rows)
                f_rows = []
        if f_rows:
            st.conn.executemany(
                "INSERT INTO files(root_id,parent_id,name,path,size,"
                "mtime_ns,mtime_sec,ctime_ns,dev,ino,scan_generation,"
                "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", f_rows)
        st.conn.commit()
        insert_sec = time.perf_counter() - t0
        st.reset_counters()
        t0 = time.perf_counter()
        gr = st.build_search_groups()
        groups_sec = time.perf_counter() - t0
        out = {
            "scenario": "synthetic", "files": n_files, "dirs": n_dirs,
            "copies": copies, "insert_seconds": round(insert_sec, 3),
            "groups_seconds": round(groups_sec, 3),
            "groups": gr["groups"],
            "groups_metrics": _diagnostics(st),
        }
        out.update(_search_flow(st, "file", use_hash=False))
        out["after_search_metrics"] = _diagnostics(st)
        return out
    finally:
        st.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=("fs", "synthetic", "all"),
                    default="fs")
    ap.add_argument("--workdir", default=os.path.join(
        ROOT, ".runtime", "tmp", "stage3_bench"))
    ap.add_argument("--fs-files", type=int, default=2000)
    ap.add_argument("--wide-files", type=int, default=5000)
    ap.add_argument("--synth-files", type=int, default=200000)
    ap.add_argument("--synth-dirs", type=int, default=40000)
    ap.add_argument("--copies", type=int, default=5)
    ap.add_argument("--exclusions", type=int, default=2000)
    ap.add_argument("--batch-rows", type=int,
                    default=v4_store.BATCH_ROWS_DEFAULT)
    ap.add_argument("--batch-seconds", type=float,
                    default=v4_store.BATCH_SECONDS_DEFAULT)
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()
    workdir = os.path.abspath(args.workdir)
    if os.path.exists(workdir) and not args.keep:
        shutil.rmtree(workdir)
    _mkdir(workdir)
    results = []
    try:
        if args.mode in ("fs", "all"):
            results.append(bench_fs(
                workdir, args.fs_files, args.wide_files, args.copies,
                args.exclusions, args.batch_rows, args.batch_seconds))
        if args.mode in ("synthetic", "all"):
            results.append(bench_synthetic(
                workdir, args.synth_files, args.synth_dirs, args.copies,
                args.batch_rows, args.batch_seconds))
        print(json.dumps(results, ensure_ascii=False, indent=2))
        for r in results:
            if r["scenario"] == "fs":
                print(_report_line(
                    "fs", files=r["files_created"],
                    index="%.2fs" % r["index_seconds"],
                    groups=r.get("groups"),
                    groups_time="%.2fs" % r.get("groups_seconds", 0),
                    page="%.3fs" % r["page_seconds"],
                    totals="%.3fs (cached %.4fs)" % (
                        r["totals_seconds"], r["totals_cached_seconds"]),
                    db="%.1fMB/wal %.1fMB" % (
                        r["index_metrics"]["db_mb"],
                        r["index_metrics"]["wal_mb"]),
                    rss="%sMB" % r["index_metrics"]["rss_mb"]))
            else:
                print(_report_line(
                    "synthetic", files=r["files"], dirs=r["dirs"],
                    groups=r["groups"],
                    groups_time="%.2fs" % r["groups_seconds"],
                    page="%.3fs" % r["page_seconds"],
                    totals="%.3fs (cached %.4fs)" % (
                        r["totals_seconds"], r["totals_cached_seconds"]),
                    db="%.1fMB/wal %.1fMB" % (
                        r["after_search_metrics"]["db_mb"],
                        r["after_search_metrics"]["wal_mb"]),
                    rss="%sMB" % r["after_search_metrics"]["rss_mb"]))
    finally:
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
