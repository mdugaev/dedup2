#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Нагрузочный/ресурсный стенд dedup2 v4.

Сценарии:
  * fs — реальное дерево на диске (обход, подписи, широкий каталог,
    исключения, поиск без построения групп, итоги);
  * synthetic — синтетическая база v4 с большим числом файлов/каталогов
    (до 10 млн файлов / 1,5 млн каталогов). У каталогов заполнены
    raw_size/raw_files/raw_dirs/raw_nsig/raw_dsig, а размеры и имена
    файлов распределены независимо (не растут вместе с именами), чтобы
    стенд воспроизводил нагрузку всех шести режимов поиска;
  * all — оба сценария.

Пишет только в --workdir (по умолчанию <repo>/.runtime/tmp/stage3_bench)
и печатает машиночитаемый JSON + краткую сводку.
"""

import argparse
import hashlib
import json
import os
import shutil
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

import v4_store  # noqa: E402

MASK64 = (1 << 64) - 1
SEED = 0xD3D0DED0
DIR_NAMES = ("Photos", "Documents", "Backup", "Data", "Album", "Video",
             "Projects", "Temp", "2024", "2025", "Music", "Archive")
FILE_NAMES = ("IMG_%06x.jpg", "DSC_%06x.NEF", "doc_%08x.pdf",
              "video_%06x.mp4", "backup_%08x.tar", "scan_%06x.png")


def _mix64(x):
    """Детерминированный splitmix64: псевдослучайные значения без
    последовательной корреляции с номером группы/именем."""
    x = (int(x) + 0x9E3779B97F4A7C15) & MASK64
    z = x
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    return (z ^ (z >> 31)) & MASK64


def _mkdir(path):
    os.makedirs(path, exist_ok=True)
    return path


def _report_line(name, **kw):
    parts = ["%s: " % name]
    parts.append(" ".join("%s=%s" % (k, v) for k, v in kw.items()))
    return "".join(parts)


def _search_page_once(st, kind, params, limit=50):
    t0 = time.perf_counter()
    s = st.create_search(kind, params)
    sid = s["search_id"]
    t_page = time.perf_counter()
    page = st.search_page(sid, limit=limit)
    page_sec = time.perf_counter() - t_page
    return sid, page, page_sec


def _search_modes(st):
    out = []
    modes = [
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
    ]
    for kind, name, params in modes:
        st.reset_counters()
        sid, page, sec = _search_page_once(st, kind, params)
        out.append({
            "mode": name, "kind": kind,
            "first_page_seconds": round(sec, 4),
            "groups_on_page": len(page.get("groups") or []),
            "has_more": bool(page.get("has_more")),
            "rows_read": int(st.counters.get("rows_read", 0)),
        })
    return out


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
        try:
            st.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            st.conn.commit()
        except Exception:
            pass
        idx_diag = _diagnostics(st)
        out = {
            "scenario": "fs", "files_created": created,
            "wide_files": wide_files, "index_seconds": round(index_sec, 3),
            "index_result": res,
            "index_metrics": idx_diag,
        }
        # повторное обновление неизменившегося источника
        st.reset_counters()
        t0 = time.perf_counter()
        st.index_root(r["root_id"])
        out["unchanged_update_seconds"] = round(time.perf_counter() - t0, 3)
        out["unchanged_update_metrics"] = _diagnostics(st)["counters"]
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
        # потоковый поиск без предварительного построения групп
        st.reset_counters()
        out.update(_search_flow(st, "file", use_hash=False))
        out["search_without_groups_fs_scandir"] = st.counters.get(
            "fs_scandir", 0)
        out["search_without_groups_fs_stat"] = st.counters.get(
            "fs_stat", 0)
        out["modes"] = _search_modes(st)
        return out
    finally:
        st.close()


def _synth_dir_row(root_id, parent_id, name, path, now, raw_size,
                   raw_files, raw_dirs, raw_nsig, raw_dsig):
    return (root_id, parent_id, name, path, 0, int(now), 0, 0,
            int(raw_size), int(raw_files), int(raw_dirs),
            raw_nsig, raw_dsig, 1, 1, 0, 1, now)


def bench_synthetic(workdir, n_files, n_dirs, copies, batch_rows,
                    batch_seconds, duplicate_mod=5, run_search=True):
    """Синтетика, воспроизводящая все режимы поиска.

    * каталоги получают ненулевые raw_size/raw_files/raw_dirs и 32-байтные
      raw_nsig/raw_dsig; часть групп имеет одинаковое имя (D1/D2), часть —
      разные имена (только D3/D4), датовая подпись разбивает часть копий
      на подгруппы, поэтому D2/D4 не вырождаются;
    * размеры/имена/даты файлов вычисляются хэшем от номера группы, а не
      растут последовательно вместе с именем; каждая duplicate_mod-я группа
      уникальна (реалистичная доля не-дубликатов);
    * insert идёт батчами, без хранения всех строк в памяти.
    """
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
        st.conn.commit()
        t0 = time.perf_counter()
        # Каталоги: id назначаются последовательно после root_did.
        dir_dir = os.path.join(src, "d%04d")
        d_rows = []
        d_total_size = d_total_files = 0
        n_copies = max(1, int(copies))
        for i in range(n_dirs):
            g = i // n_copies
            c = i % n_copies
            unique_group = (duplicate_mod > 0 and g % duplicate_mod == 0)
            if unique_group:
                # «одиночная» группа: имена/размеры/подписи различаются
                size = 1 + _mix64(g * 17 + c * 1009) % 5000000
                name = "%s_%04x" % (DIR_NAMES[_mix64(g + c * 31) %
                                                len(DIR_NAMES)],
                                    _mix64(g * 23 + c * 7919) & 0xFFFF)
                nsig = hashlib.sha256(
                    ("un-%d-%d" % (g, c)).encode()).digest()
                dsig = hashlib.sha256(
                    ("un-d-%d-%d" % (g, c)).encode()).digest()
            else:
                size = 1 + _mix64(g * 17) % 5000000
                base_name = DIR_NAMES[_mix64(g * 29) % len(DIR_NAMES)]
                # часть групп с одинаковым именем (D1/D2), часть — с
                # разными именами копий ( только D3/D4)
                if g % 3 == 0:
                    name = base_name
                else:
                    name = "%s_%d" % (base_name, _mix64(g) % 97)
                    name = "%s_%s" % (name, chr(97 + (c % 26)))
                nsig = hashlib.sha256(
                    ("n-%d" % g).encode()).digest()
                # датовая подпись совпадает у чётных/нечётных копий:
                # D2/D4 дают отдельные подгруппы, а не одну F4-группу
                dsig = hashlib.sha256(
                    ("d-%d-%d" % (g, c & 1)).encode()).digest()
            raw_files = 1 + _mix64(g * 41 + c * (0 if not unique_group else 7)) \
                % 60
            raw_dirs = _mix64(g * 53 + c) % 12
            path = os.path.join(dir_dir % (i % max(1, n_dirs // 100 or 1)),
                                "s%06d" % i)
            d_rows.append(_synth_dir_row(
                root, root_did, name, path, now, size, raw_files, raw_dirs,
                nsig, dsig))
            d_total_size += size
            d_total_files += raw_files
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
        # корневые агрегаты — ненулевые, как после реального обхода
        st.conn.execute(
            "UPDATE dirs SET raw_size=?, raw_files=?, raw_dirs=?, "
            "raw_nsig=?, raw_dsig=? WHERE id=?",
            (d_total_size, d_total_files, 1 + n_dirs,
             hashlib.sha256(("root-n-%d" % n_dirs).encode()).digest(),
             hashlib.sha256(("root-d-%d" % n_dirs).encode()).digest(),
             root_did))
        st.conn.commit()
        dir_ids = [root_did + 1 + i for i in range(n_dirs)]
        t_dirs = time.perf_counter() - t0
        # Файлы: группы с одинаковыми (name,size[,mtime]) у копий;
        # размер/имя/дата — псевдослучайные (не последовательные).
        t1 = time.perf_counter()
        f_rows = []
        n_groups = n_files // n_copies
        f_made = 0
        for g in range(n_groups):
            unique_group = (duplicate_mod > 0 and g % duplicate_mod == 0)
            if unique_group:
                base_size = 100 + _mix64(SEED ^ (g * 67)) % 50000000
                base_name = FILE_NAMES[_mix64(g * 73) % len(FILE_NAMES)] % (
                    _mix64(g * 79) & 0xFFFFFF)
                base_mtime = 1700000000 + int(
                    _mix64(g * 83) % 1000000) * 60
            else:
                base_size = 100 + _mix64(SEED ^ (g * 67)) % 50000000
                base_name = FILE_NAMES[_mix64(g * 73) % len(FILE_NAMES)] % (
                    _mix64(g * 79) & 0xFFFFFF)
                base_mtime = 1700000000 + int(
                    _mix64(g * 83) % 1000000) * 60
            for c in range(n_copies):
                if unique_group:
                    size = 100 + _mix64(
                        SEED ^ (g * 67 + c * 1000003)) % 50000000
                    name = "%s_%d" % (base_name, c)
                    mtime = base_mtime + c * 60
                else:
                    size = base_size
                    name = base_name
                    mtime = base_mtime
                if n_dirs:
                    base_di = int(_mix64(g * 97 + SEED) % n_dirs)
                    di = (base_di + c) % n_dirs
                    parent = dir_ids[di]
                    dpath = os.path.join(
                        dir_dir % (di % max(1, n_dirs // 100 or 1)),
                        "s%06d" % di)
                else:
                    parent = root_did
                    dpath = src
                    if c:
                        name = "%s_%d" % (name, c)
                f_rows.append((root, parent, name,
                               os.path.join(dpath, name), size,
                               0, int(mtime), 0, 0, 0, 1, now))
                f_made += 1
                if len(f_rows) >= 5000:
                    st.conn.executemany(
                        "INSERT INTO files(root_id,parent_id,name,path,size,"
                        "mtime_ns,mtime_sec,ctime_ns,dev,ino,scan_generation,"
                        "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", f_rows)
                    f_rows = []
        # остаток — уникальные файлы, не образующие дубликатов
        while f_made < n_files:
            g = 10 ** 9 + f_made
            name = "u_%08x.bin" % (_mix64(g) & 0xFFFFFFFF)
            size = 100 + _mix64(g * 67) % 50000000
            if n_dirs:
                di = int(_mix64(g * 97 + SEED) % n_dirs)
                parent = dir_ids[di]
                dpath = os.path.join(
                    dir_dir % (di % max(1, n_dirs // 100 or 1)),
                    "s%06d" % di)
            else:
                parent = root_did
                dpath = src
            f_rows.append((root, parent, name, os.path.join(dpath, name),
                           size, 0, 1700000000 + int(_mix64(g) % 1000000),
                           0, 0, 0, 1, now))
            f_made += 1
        if f_rows:
            st.conn.executemany(
                "INSERT INTO files(root_id,parent_id,name,path,size,"
                "mtime_ns,mtime_sec,ctime_ns,dev,ino,scan_generation,"
                "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", f_rows)
        st.conn.commit()
        insert_sec = time.perf_counter() - t1
        try:
            st.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            st.conn.commit()
        except Exception:
            pass
        st.reset_counters()
        out = {
            "scenario": "synthetic", "files": n_files, "dirs": n_dirs,
            "copies": copies, "duplicate_mod": duplicate_mod,
            "dirs_insert_seconds": round(t_dirs, 3),
            "files_insert_seconds": round(insert_sec, 3),
            "insert_seconds": round(t_dirs + insert_sec, 3),
        }
        # потоковый поиск напрямую по индексам, БЕЗ build_search_groups
        if run_search:
            out["modes"] = _search_modes(st)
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
    ap.add_argument("--duplicate-mod", type=int, default=5,
                    help="каждая N-я группа уникальна (0 — все группы дубли)")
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
                args.batch_rows, args.batch_seconds, args.duplicate_mod))
        print(json.dumps(results, ensure_ascii=False, indent=2))
        for r in results:
            if r["scenario"] == "fs":
                print(_report_line(
                    "fs", files=r["files_created"],
                    index="%.2fs" % r["index_seconds"],
                    unchanged="%.2fs" % r["unchanged_update_seconds"],
                    page="%.3fs" % r["page_seconds"],
                    totals="%.3fs (cached %.4fs)" % (
                        r["totals_seconds"], r["totals_cached_seconds"]),
                    modes=", ".join("%s=%.3fs" % (
                        m["mode"], m["first_page_seconds"])
                        for m in r.get("modes", [])),
                    db="%.1fMB/wal %.1fMB" % (
                        r["index_metrics"]["db_mb"],
                        r["index_metrics"]["wal_mb"]),
                    rss="%sMB" % r["index_metrics"]["rss_mb"]))
            else:
                print(_report_line(
                    "synthetic", files=r["files"], dirs=r["dirs"],
                    insert="%.2fs" % r["insert_seconds"],
                    page="%.3fs" % r["page_seconds"],
                    totals="%.3fs (cached %.4fs)" % (
                        r["totals_seconds"], r["totals_cached_seconds"]),
                    modes=", ".join("%s=%.3fs" % (
                        m["mode"], m["first_page_seconds"])
                        for m in r.get("modes", [])),
                    db="%.1fMB/wal %.1fMB" % (
                        r["after_search_metrics"]["db_mb"],
                        r["after_search_metrics"]["wal_mb"]),
                    rss="%sMB" % r["after_search_metrics"]["rss_mb"]))
    finally:
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
