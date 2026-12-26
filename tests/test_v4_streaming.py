# -*- coding: utf-8 -*-
"""v4.4: потоковый поиск по покрывающим индексам без обязательной
материализации search_groups/search_members, неблокирующий /api/state,
отмена/таймауты и реалистичный синтетический стенд."""

import json
import os
import shutil
import sqlite3
import sys
import threading
import time
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))
sys.path.insert(0, os.path.join(ROOT, "tools"))

import v4_store  # noqa: E402

FIX = os.path.join(ROOT, ".runtime", "tmp", "streamfix")
T = 1700000000


def mk(path, data=b"x", mtime=T):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    os.utime(path, (mtime, mtime))


class StreamBase(unittest.TestCase):
    def setUp(self):
        self.case = os.path.join(FIX, self._testMethodName)
        shutil.rmtree(self.case, ignore_errors=True)
        os.makedirs(self.case, exist_ok=True)
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        self.db = os.path.join(self.case, "v4.db")

    def tearDown(self):
        try:
            if getattr(self, "st", None):
                self.st.close()
        except Exception:
            pass
        shutil.rmtree(self.case, ignore_errors=True)

    def open_store(self):
        self.st = v4_store.V4Store(self.db, batch_rows=5000,
                                   batch_seconds=1.5)
        return self.st

    def index_src(self):
        r = self.st.add_source(self.src)
        self.st.index_root(r["root_id"])
        return r

    def make_tree(self):
        # файлы: одинаковые имя+размер в трёх каталогах, разные даты
        for i, d in enumerate(("a", "b", "c")):
            mk(os.path.join(self.src, d, "Album", "same.bin"),
               b"S" * 1000, T + i * 60)
            mk(os.path.join(self.src, d, "Album", "sub", "inner.bin"),
               b"I" * 20, T)
        mk(os.path.join(self.src, "a", "Album", "extra", "unique.bin"),
           b"U" * 500, T)
        # разные имена, но одинаковая структура/содержимое (D3/D4)
        for d in ("d1", "d2"):
            mk(os.path.join(self.src, d, "AlbumX", "same.bin"),
               b"S" * 1000, T)
        mk(os.path.join(self.src, "unique", "only.bin"), b"Z" * 7, T)

    def params(self, kind, use_date=False, ignore_names=False,
               use_hash=False):
        return {"min_size_mb": 0, "use_date": use_date,
                "use_hash": use_hash, "hash_mb": 1,
                "ignore_names": ignore_names}

    def all_groups(self, sid, limit=2):
        out = []
        cursor = None
        while True:
            page = self.st.search_page(sid, cursor=cursor, limit=limit)
            out.extend(page["groups"])
            if not page["has_more"]:
                break
            cursor = page["next_cursor"]
            self.assertIsNotNone(cursor)
        return out


class TestStreamingSearch(StreamBase):
    def test_search_without_groups_all_modes_and_no_writes(self):
        self.make_tree()
        self.open_store()
        self.index_src()
        self.assertFalse(self.st.groups_status()["ready"])
        for kind, use_date, ignore_names in (
                ("file", False, False), ("file", True, False),
                ("dir", False, False), ("dir", True, False),
                ("dir", False, True), ("dir", True, True)):
            s = self.st.create_search(
                kind, self.params(kind, use_date, ignore_names))
            sid = s["search_id"]
            self.st.reset_counters()
            page = self.st.search_page(sid, limit=50)
            self.assertTrue(page["groups"], (kind, use_date, ignore_names))
            c = self.st.snapshot_counters()
            self.assertEqual(c.get("groups_built", 0), 0)
            self.assertEqual(c.get("fs_scandir", 0), 0)
            self.assertEqual(c.get("fs_stat", 0), 0)
            self.assertEqual(c.get("fs_open", 0), 0)
            self.assertEqual(c.get("rows_inserted", 0), 0)
            self.assertEqual(c.get("rows_updated", 0), 0)
            self.assertEqual(c.get("rows_deleted", 0), 0)
            # полный проход страницами limit=1 согласован с первой страницей
            allg = self.all_groups(sid, limit=1)
            def sigs(gs):
                return {tuple(sorted(
                    x["path"] for x in (g["files"] if kind == "file"
                                        else g["members"])))
                    for g in gs}
            self.assertTrue(sigs(page["groups"]).issubset(sigs(allg)))
            self.assertGreaterEqual(len(allg), len(page["groups"]))
        self.assertFalse(self.st.groups_status()["ready"])

    def test_dir_search_without_hash_does_not_access_files_table(self):
        self.make_tree()
        self.open_store()
        self.index_src()
        # Если поиск каталогов без хэша не обращается к files, он должен
        # работать даже после переименования таблицы files.
        self.st.conn.execute("ALTER TABLE files RENAME TO files_hidden")
        self.st.conn.commit()
        s = self.st.create_search(
            "dir", self.params("dir", use_date=False, ignore_names=True))
        sid = s["search_id"]
        self.st.reset_counters()
        page = self.st.search_page(sid, limit=50)
        self.assertTrue(page["groups"])
        c = self.st.snapshot_counters()
        self.assertEqual(c.get("groups_built", 0), 0)
        self.assertEqual(c.get("rows_inserted", 0), 0)
        self.assertEqual(c.get("rows_updated", 0), 0)
        self.assertEqual(c.get("rows_deleted", 0), 0)
        self.assertEqual(c.get("fs_scandir", 0), 0)
        self.assertEqual(c.get("fs_stat", 0), 0)

    def test_streaming_equals_prepared_with_override_exclusion(self):
        self.make_tree()
        self.open_store()
        self.index_src()
        self.st.add_exclusion(
            os.path.join(self.src, "a", "Album", "extra"))
        # старый путь как эталон: строим группы и сравниваем состав групп
        self.st.build_search_groups()
        for kind, use_date, ignore_names in (
                ("file", False, False), ("file", True, False),
                ("dir", False, False), ("dir", True, False),
                ("dir", False, True), ("dir", True, True)):
            p = self.params(kind, use_date, ignore_names)
            s = self.st.create_search(kind, p)
            sid = s["search_id"]
            old = self.st._page_prepared(kind, p, None, 200)["groups"]
            if kind == "dir":
                # старый prepared-путь не делал containment; приводим его
                # к правилу «только верхний дубликат», как legacy/новая
                # потоковая выдача
                confirmed = {m["path"] for g in old
                             for m in (g.get("members") or [])
                             if int(g.get("count") or 0) >= 2}
                def nested(path):
                    cur = os.path.dirname(path.rstrip("/"))
                    while cur and cur != "/":
                        if cur in confirmed:
                            return True
                        nxt = os.path.dirname(cur)
                        if nxt == cur:
                            break
                        cur = nxt
                    return False
                old2 = []
                for g in old:
                    kept = [m for m in (g.get("members") or [])
                            if not nested(m["path"])]
                    if len(kept) >= 2:
                        g = dict(g)
                        g["members"] = kept
                        g["count"] = len(kept)
                        old2.append(g)
                old = old2
            new = self.all_groups(sid, limit=2)
            def sig(g):
                arr = g["files"] if kind == "file" else g["members"]
                return (frozenset(x["path"] for x in arr),
                        int(g["size"]), int(g["count"]))
            self.assertEqual({sig(g) for g in old}, {sig(g) for g in new},
                             (kind, use_date, ignore_names))
            self.assertEqual(self.st.search_totals(sid)["groups"], len(new))

    def test_lazy_members_do_not_materialize_all_in_first_page(self):
        for i in range(15):
            mk(os.path.join(self.src, "d%02d" % i, "Album", "same.bin"),
               b"L" * 1000)
        self.open_store()
        self.index_src()
        s = self.st.create_search(
            "file", self.params("file"))
        sid = s["search_id"]
        self.st.reset_counters()
        page = self.st.search_page(sid, limit=50)
        g = page["groups"][0]
        self.assertEqual(g["count"], 15)
        self.assertEqual(len(g["files"]), 10)
        self.assertTrue(g["has_more_members"])
        # быстрый путь не читает всех участников ради первых 10
        self.assertLess(self.st.snapshot_counters()["rows_read"], 80)
        mp = self.st.get_group_members(sid, g["group_id"],
                                       cursor="10", limit=100)
        self.assertEqual(len(mp["members"]), 5)
        self.assertFalse(mp["has_more"])
        self.assertEqual(mp["count"], 15)

    def test_query_plans_use_covering_indexes(self):
        self.open_store()
        expected = {
            v4_store.MODE_F1: "ix_files_size_name_mtime",
            v4_store.MODE_F2: "ix_files_size_name_mtime",
            v4_store.MODE_D1: "ix_dirs_raw_size_name_dsig",
            v4_store.MODE_D2: "ix_dirs_raw_size_name_dsig",
            v4_store.MODE_D3: "ix_dirs_nsig",
            v4_store.MODE_D4: "ix_dirs_dsig",
        }
        for mode, idx in expected.items():
            sql, args = self.st._stream_group_sql(mode, 0, None, 50)
            plan = " | ".join(r[3] for r in self.st.conn.execute(
                "EXPLAIN QUERY PLAN " + sql, args).fetchall())
            self.assertIn("USING COVERING INDEX " + idx, plan, plan)
            self.assertNotIn("TEMP B-TREE", plan, plan)
        names = {r[1] for r in self.st.conn.execute(
            "PRAGMA index_list(dirs)").fetchall()}
        self.assertIn("ix_dirs_raw_size_name_dsig", names)

    def test_cancel_build_search_groups_leaves_groups_not_ready(self):
        self.make_tree()
        self.open_store()
        self.index_src()
        with self.assertRaises(v4_store.IndexCancelled):
            self.st.build_search_groups(cancel=lambda: True)
        self.assertFalse(self.st.groups_status()["ready"])
        # после отмены потоковый поиск всё равно работает
        s = self.st.create_search("file", self.params("file"))
        self.assertTrue(self.st.search_page(s["search_id"], limit=10)["groups"])


class TestStateAndBench(StreamBase):
    def test_state_nonblocking_while_writer_lock_held(self):
        self.open_store()
        acquired = threading.Event()
        release = threading.Event()

        def hold():
            with self.st._lock:
                acquired.set()
                release.wait(5)
        th = threading.Thread(target=hold, daemon=True)
        th.start()
        self.assertTrue(acquired.wait(2))
        try:
            t0 = time.perf_counter()
            st = self.st.state()
            bundle = self.st.state_bundle()
            elapsed = time.perf_counter() - t0
        finally:
            release.set()
            th.join(2)
        self.assertLess(elapsed, 0.5)
        self.assertIn("groups", st)
        self.assertIn("stats", bundle)

    def test_stage3_bench_realistic_dirs_all_modes(self):
        import stage3_bench
        wd = os.path.join(self.case, "bench")
        res = stage3_bench.bench_synthetic(
            wd, 5000, 1000, 5, 5000, 1.5, duplicate_mod=5,
            run_search=True)
        modes = {m["mode"]: m for m in res["modes"]}
        for name in ("F1", "F2", "D1", "D2", "D3", "D4"):
            self.assertIn(name, modes)
            self.assertGreater(modes[name]["groups_on_page"], 0, name)
        db = os.path.join(wd, "synth", "v4.db")
        con = sqlite3.connect(db)
        try:
            zero, nullsig = con.execute(
                "SELECT SUM(CASE WHEN raw_size=0 THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN raw_nsig IS NULL OR raw_dsig IS NULL "
                "THEN 1 ELSE 0 END) FROM dirs").fetchone()
            self.assertEqual(zero, 0)
            self.assertEqual(nullsig, 0)
            sizes = [r[0] for r in con.execute(
                "SELECT size FROM files LIMIT 200").fetchall()]
            self.assertGreater(len(set(sizes)), 50)
        finally:
            con.close()
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
