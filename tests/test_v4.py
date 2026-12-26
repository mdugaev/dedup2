# -*- coding: utf-8 -*-
"""Тесты ядра v4: физический индекс, иерархические подписи, исключения,
источники и локальные обновления без обхода NAS."""

import os
import shutil
import sys
import threading
import time
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

import v4_store  # noqa: E402

FIX = os.path.join(ROOT, ".runtime", "tmp", "v4fix")
T = 1700000000


def mk(path, data=b"x", mtime=T):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    os.utime(path, (mtime, mtime))


class TestV4Core(unittest.TestCase):
    def setUp(self):
        self.case = os.path.join(FIX, self._testMethodName)
        shutil.rmtree(self.case, ignore_errors=True)
        os.makedirs(self.case, exist_ok=True)
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        self.st = v4_store.V4Store(":memory:", batch_rows=50,
                                   batch_seconds=0.01)

    def tearDown(self):
        try:
            self.st.close()
        except Exception:
            pass
        shutil.rmtree(self.case, ignore_errors=True)

    def add_and_index(self, path=None):
        path = path or self.src
        res = self.st.add_source(path)
        if res["need_index"]:
            self.st.index_root(res["root_id"])
        return res

    def dir_row(self, path):
        r = self.st.conn.execute(
            "SELECT id, raw_size, raw_files, raw_dirs, raw_nsig, raw_dsig, "
            "read_ok, incomplete_count FROM dirs WHERE path = ?",
            (path,)).fetchone()
        return r

    def effective(self, path):
        r = self.st.conn.execute(
            "SELECT d.raw_size, d.raw_files, d.raw_dirs, d.raw_nsig, d.raw_dsig, "
            "o.effective_size, o.effective_files, o.effective_dirs, "
            "o.effective_nsig, o.effective_dsig "
            "FROM dirs d LEFT JOIN dir_overrides o ON o.dir_id = d.id "
            "WHERE d.path = ?", (path,)).fetchone()
        if r[5] is not None:
            return (r[5], r[6], r[7], r[8], r[9])
        return (r[0], r[1], r[2], r[3], r[4])

    # ---- иерархические подписи и пакетная запись ----

    def test_hierarchical_signature_empty_dirs_and_counts(self):
        a = os.path.join(self.src, "a", "Album")
        b = os.path.join(self.src, "b", "Album")
        for d in (a, b):
            mk(os.path.join(d, "inner.bin"), b"data")
            mk(os.path.join(d, "sub", "doc.txt"), b"doc")
        # пустая подпапка меняет структурную подпись Album
        os.makedirs(os.path.join(a, "Empty"))
        os.makedirs(os.path.join(a, "Empty", "Nested"))
        self.add_and_index()
        ra = self.dir_row(a)
        rb = self.dir_row(b)
        self.assertNotEqual(ra[4], rb[4])  # nsig
        self.assertNotEqual(ra[5], rb[5])  # dsig
        self.assertEqual(ra[6], 1)
        self.assertEqual(ra[1], 7)  # 4 + 3 bytes файлов
        self.assertEqual(ra[2], 2)  # два файла
        # Album(1)+sub(1)+Empty(1)+Nested(1) = 4
        self.assertEqual(ra[3], 4)
        # одинаковые деревья имеют одинаковые подписи
        c = os.path.join(self.src, "c", "Album")
        for rel in ("inner.bin", "sub/doc.txt"):
            mk(os.path.join(c, rel), b"data" if rel == "inner.bin" else b"doc")
        self.st.update_subtree(self.src)
        rc = self.dir_row(c)
        self.assertEqual(rc[4], rb[4])
        self.assertEqual(rc[5], rb[5])

    def test_pack_batch_commits_far_less_than_objects(self):
        for i in range(120):
            d = os.path.join(self.src, "d%03d" % i)
            mk(os.path.join(d, "f.txt"), b"x")
        self.st.batch_rows = 100
        self.st.batch_seconds = 10.0
        self.add_and_index()
        c = self.st.snapshot_counters()
        self.assertGreaterEqual(c["fs_scandir"], 121)
        self.assertLess(c["sql_commits"], 30, c)

    # ---- исключения: ноль ФС, разреженные override, вложенность ----

    def test_exclusion_local_update_no_fs_no_mass_writes(self):
        keep = os.path.join(self.src, "keep")
        big = os.path.join(self.src, "excluded")
        mk(os.path.join(keep, "a.bin"), b"A" * 10)
        for i in range(30):
            mk(os.path.join(big, "d%02d" % (i % 5), "f%02d.bin" % i), b"B" * 100)
        other_root = os.path.join(self.case, "other")
        mk(os.path.join(other_root, "x.bin"), b"C" * 7)
        r1 = self.add_and_index()
        r2 = self.add_and_index(other_root)
        raw_before = self.dir_row(self.src)
        raw_other_before = self.dir_row(other_root)
        data_gen0 = self.st.data_generation()
        scope_gen0 = self.st.scope_generation()
        self.st.reset_counters()
        self.st.add_exclusion(big)
        c = self.st.snapshot_counters()
        self.assertEqual(c.get("fs_scandir", 0), 0)
        self.assertEqual(c.get("fs_stat", 0), 0)
        self.assertEqual(c.get("fs_open", 0), 0)
        # не массовые UPDATE/DELETE: меняются только override-строки и мета
        self.assertLess(c["rows_affected"], 20, c)
        raw_after = self.dir_row(self.src)
        self.assertEqual(raw_after[1:6], raw_before[1:6])
        self.assertEqual(self.dir_row(other_root)[1:6],
                         raw_other_before[1:6])
        eff = self.effective(self.src)
        self.assertEqual(eff[1], raw_before[2] - 30)  # файлы исключены
        self.assertEqual(eff[0], raw_before[1] - 30 * 100)
        self.assertIsNotNone(self.st.conn.execute(
            "SELECT 1 FROM dir_overrides WHERE dir_id = ?",
            (raw_after[0],)).fetchone())
        self.assertEqual(self.st.data_generation(), data_gen0)
        self.assertGreater(self.st.scope_generation(), scope_gen0)
        # снятие исключения возвращает исходное состояние, тоже без ФС
        self.st.reset_counters()
        self.st.remove_exclusion(big)
        c2 = self.st.snapshot_counters()
        self.assertEqual(c2.get("fs_scandir", 0), 0)
        self.assertEqual(c2.get("fs_stat", 0), 0)
        self.assertEqual(self.st.conn.execute(
            "SELECT COUNT(*) FROM dir_overrides").fetchone()[0], 0)
        self.assertEqual(self.effective(self.src)[:3], raw_before[1:4])

    def test_nested_exclusions_and_new_duplicate(self):
        a = os.path.join(self.src, "a", "Album")
        b = os.path.join(self.src, "b", "Album")
        mk(os.path.join(a, "same.bin"), b"S" * 20)
        mk(os.path.join(b, "same.bin"), b"S" * 20)
        mk(os.path.join(a, "extra", "unique.bin"), b"U" * 50)
        self.add_and_index()
        # без исключения размеры Album различаются
        self.assertFalse(self.st.search_dir_groups(min_bytes=0))
        self.st.reset_counters()
        self.st.add_exclusion(os.path.join(a, "extra"))
        self.assertEqual(self.st.snapshot_counters().get("fs_scandir", 0), 0)
        groups = self.st.search_dir_groups(min_bytes=0)
        self.assertEqual(len(groups), 1, groups)
        self.assertEqual(sorted(m[0] for m in groups[0][1]), sorted([a, b]))
        # вложенное исключение переживает снятие внешнего
        outer = os.path.join(a, "extra")
        inner = os.path.join(a, "extra", "unique.bin")
        self.st.add_exclusion(inner)
        self.assertEqual(sorted(self.st.list_exclusions()), [outer, inner])
        self.st.remove_exclusion(outer)
        self.assertEqual(self.st.list_exclusions(), [inner])
        # файл extra/unique.bin остаётся исключённым по внутреннему правилу;
        # структура Album отличается пустым каталогом extra
        self.assertFalse(self.st.search_dir_groups(min_bytes=0,
                                                   ignore_names=True))
        self.st.add_exclusion(outer)
        groups = self.st.search_dir_groups(min_bytes=0, ignore_names=True)
        album = [g for g in groups
                 if sorted(m[0] for m in g[1]) == sorted([a, b])]
        self.assertEqual(len(album), 1, groups)
        self.st.remove_exclusion(outer)
        self.assertEqual(self.st.list_exclusions(), [inner])
        self.st.remove_exclusion(inner)
        self.assertFalse(self.st.search_dir_groups(min_bytes=0,
                                                   ignore_names=True))

    # ---- источники ----

    def test_add_second_source_indexes_only_it_and_nested_reuses(self):
        d1 = os.path.join(self.src, "one")
        mk(os.path.join(d1, "f.bin"), b"1")
        r1 = self.add_and_index(self.src)
        other = os.path.join(self.case, "second")
        mk(os.path.join(other, "g.bin"), b"2")
        seen = []
        orig_scandir = v4_store.os.scandir

        def spy(path):
            seen.append(path)
            return orig_scandir(path)

        v4_store.os.scandir = spy
        try:
            r2 = self.add_and_index(other)
        finally:
            v4_store.os.scandir = orig_scandir
        self.assertTrue(r2["need_index"])
        self.assertTrue(seen)
        self.assertFalse(any(p.startswith(self.src + "/") or p == self.src
                             for p in seen), seen)
        # вложенный источник внутри готового корня не требует обхода
        nested = os.path.join(self.src, "one")
        before = self.st.snapshot_counters().get("fs_scandir", 0)
        rn = self.st.add_source(nested)
        self.assertFalse(rn["need_index"])
        self.assertEqual(rn["root_id"], r1["root_id"])
        self.assertEqual(self.st.snapshot_counters().get("fs_scandir", 0),
                         before)
        # отключение источника: без ФС, без удаления файлов/каталогов
        self.st.reset_counters()
        self.st.deactivate_source(nested)
        c = self.st.snapshot_counters()
        self.assertEqual(c.get("fs_scandir", 0), 0)
        self.assertLessEqual(c["rows_affected"], 5, c)
        self.assertEqual(self.st.conn.execute(
            "SELECT COUNT(*) FROM files").fetchone()[0], 2)
        # admin-очистка удаляет только корень без активных источников
        # пока исходный источник src активен, корень src не удаляется
        self.st.cleanup_disabled_sources()
        self.assertEqual(len(self.st.list_roots()), 2)
        self.st.deactivate_source(self.src)
        self.st.cleanup_disabled_sources()
        roots = self.st.list_roots()
        self.assertEqual([r["path"] for r in roots], [other])
        self.assertEqual(self.st.conn.execute(
            "SELECT COUNT(*) FROM files").fetchone()[0], 1)

    # ---- локальное обновление ----

    def test_update_subtree_touches_only_subtree_and_updates_ancestors(self):
        a = os.path.join(self.src, "a")
        b = os.path.join(self.src, "b")
        mk(os.path.join(a, "sub", "f.bin"), b"A" * 10)
        mk(os.path.join(b, "g.bin"), b"B" * 20)
        self.add_and_index()
        root_before = self.dir_row(self.src)
        b_before = self.dir_row(b)
        a_before = self.dir_row(a)
        data_gen0 = self.st.data_generation()
        # меняем содержимое поддерева и добавляем файл
        mk(os.path.join(a, "sub", "f.bin"), b"A" * 15)
        mk(os.path.join(a, "sub", "new.txt"), b"N" * 5)
        seen = []
        orig_scandir = v4_store.os.scandir

        def spy(path):
            seen.append(path)
            return orig_scandir(path)

        v4_store.os.scandir = spy
        try:
            self.st.update_subtree(a)
        finally:
            v4_store.os.scandir = orig_scandir
        self.assertTrue(seen)
        self.assertTrue(all(p == a or p.startswith(a + "/") for p in seen),
                        seen)
        a_after = self.dir_row(a)
        b_after = self.dir_row(b)
        root_after = self.dir_row(self.src)
        self.assertNotEqual(a_after[1], a_before[1])
        self.assertEqual(a_after[2], 2)
        self.assertEqual(b_after[4], b_before[4])
        self.assertEqual(b_after[5], b_before[5])
        self.assertNotEqual(root_after[4], root_before[4])
        self.assertEqual(root_after[2], root_before[2] + 1)
        self.assertGreater(self.st.data_generation(), data_gen0)
        # удаление файла внутри поддерева
        os.remove(os.path.join(a, "sub", "new.txt"))
        self.st.update_subtree(a)
        self.assertEqual(self.dir_row(a)[2], 1)
        self.assertEqual(self.st.conn.execute(
            "SELECT COUNT(*) FROM files WHERE path = ?",
            (os.path.join(a, "sub", "new.txt"),)).fetchone()[0], 0)

    def test_remove_subtree_updates_parent_and_root(self):
        a = os.path.join(self.src, "a")
        mk(os.path.join(a, "f.bin"), b"A" * 10)
        mk(os.path.join(self.src, "b", "g.bin"), b"B" * 20)
        self.add_and_index()
        before = self.dir_row(self.src)
        self.assertIsNotNone(self.dir_row(a))
        shutil.rmtree(a)
        res = self.st.update_subtree(a)
        self.assertTrue(res.get("removed"))
        self.assertIsNone(self.dir_row(a))
        after = self.dir_row(self.src)
        self.assertEqual(after[1], before[1] - 10)
        self.assertEqual(after[2], before[2] - 1)
        self.assertNotEqual(after[4], before[4])

    def test_update_source_and_update_all(self):
        s1 = os.path.join(self.src, "s1")
        s2 = os.path.join(self.src, "s2")
        mk(os.path.join(s1, "a.bin"), b"A")
        mk(os.path.join(s2, "b.bin"), b"B")
        self.add_and_index()
        mk(os.path.join(s2, "new.bin"), b"N")
        rec = self.st.run_index_job(
            "UPDATE_SOURCE",
            source_id=self.st.list_sources()[0]["id"])
        self.assertEqual(rec["state"], "done")
        self.assertEqual(self.st.conn.execute(
            "SELECT COUNT(*) FROM files WHERE path = ?",
            (os.path.join(s2, "new.bin"),)).fetchone()[0], 1)
        rec2 = self.st.run_index_job("UPDATE_ALL")
        self.assertEqual(rec2["state"], "done")
        self.assertEqual(rec2["result"]["data_generation"],
                         self.st.data_generation())
        # отмена задания
        block = threading.Event()
        block.set()
        rec3 = self.st.run_index_job("UPDATE_ALL", cancel=block.is_set)
        self.assertEqual(rec3["state"], "cancelled")

    # ---- поиск этапа 1 ----

    def test_search_files_dirs_exclusions_and_ignore_names(self):
        for d in ("a", "b", "c"):
            mk(os.path.join(self.src, d, "dup.bin"), b"D" * 100, T)
        mk(os.path.join(self.src, "d", "dup.bin"), b"D" * 100, T + 1)
        x = os.path.join(self.src, "x", "Album")
        y = os.path.join(self.src, "y", "Other")
        for p in (x, y):
            mk(os.path.join(p, "f.bin"), b"F" * 50)
            mk(os.path.join(p, "sub", "g.bin"), b"G" * 60)
        self.add_and_index()
        files_all = self.st.search_file_groups(0, use_date=False)
        by_name = {g[0][0]: g for g in files_all}
        self.assertEqual(len(by_name), 3)
        self.assertEqual(len(by_name["dup.bin"][1]), 4)
        self.assertEqual(len(by_name["f.bin"][1]), 2)
        files_date = self.st.search_file_groups(0, use_date=True)
        dup_date = [g for g in files_date if g[0][0] == "dup.bin"][0]
        self.assertEqual(len(dup_date[1]), 3)  # дата T у трёх
        dirs_d1 = self.st.search_dir_groups(0, use_date=False)
        names_d1 = {g[0][0] for g in dirs_d1}
        self.assertIn("sub", names_d1)
        self.assertNotIn("Album", names_d1)
        self.assertNotIn("Other", names_d1)
        # D3 ignore_names — находит и Album/Other, и их sub
        self.st.add_exclusion(os.path.join(self.src, "x"))
        files_excl = self.st.search_file_groups(0, use_date=False)
        self.assertFalse(any(g[0][0] in ("f.bin", "g.bin")
                             for g in files_excl), files_excl)
        dirs_excl = self.st.search_dir_groups(0, ignore_names=True)
        for _g, members in dirs_excl:
            for m in members:
                self.assertFalse(m[0].startswith(os.path.join(self.src, "x") + "/"))
        self.st.remove_exclusion(os.path.join(self.src, "x"))
        dirs_ignore = self.st.search_dir_groups(0, ignore_names=True)
        flat = sorted(sorted(m[0] for m in g[1]) for g in dirs_ignore)
        self.assertIn(sorted([os.path.join(x, "sub"), os.path.join(y, "sub")]),
                      flat)
        self.assertIn(sorted([x, y]), flat)


if __name__ == "__main__":
    unittest.main()


class TestV4Migration(unittest.TestCase):
    def setUp(self):
        import sqlite3
        import v4_migrate
        self.mod = v4_migrate
        self.case = os.path.join(FIX, "mig_" + self._testMethodName)
        shutil.rmtree(self.case, ignore_errors=True)
        os.makedirs(self.case, exist_ok=True)
        self.old = os.path.join(self.case, "dedup.db")
        self.new = os.path.join(self.case, "dedup-v4.db")
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        conn = sqlite3.connect(self.old)
        conn.executescript("""
        CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE sources (id INTEGER PRIMARY KEY, path TEXT UNIQUE);
        CREATE TABLE excludes (id INTEGER PRIMARY KEY, path TEXT UNIQUE);
        CREATE TABLE move_history (id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL,
          batch_id TEXT, status TEXT, item_type TEXT, source_path TEXT,
          dest_path TEXT, originals TEXT, warnings TEXT, reason TEXT,
          source_root TEXT, export_id TEXT, row_id TEXT, log_written INTEGER);
        CREATE TABLE move_runs (id TEXT PRIMARY KEY, ts REAL, batch_id TEXT,
          plan TEXT, state TEXT, finished REAL);
        """)
        import json
        conn.execute("INSERT INTO settings VALUES ('shared', ?)",
                     (json.dumps({"use_date": True, "hash_mb": 12}),))
        conn.execute("INSERT INTO sources(path) VALUES (?)", (self.src,))
        conn.execute("INSERT INTO excludes(path) VALUES (?)",
                     (os.path.join(self.src, "skip"),))
        conn.execute("INSERT INTO move_history(ts,batch_id,status,item_type,"
                     "source_path,originals,warnings,log_written) VALUES "
                     "(1,'b','moved','f','/src/a','[]','[]',1)")
        conn.execute("INSERT INTO move_runs VALUES "
                     "('r1',1,'b1','{\"targets\":[1]}','finished',2)")
        conn.commit()
        conn.close()

    def tearDown(self):
        shutil.rmtree(self.case, ignore_errors=True)

    def test_preflight_blocks_open_move_runs_and_migration_preserves_data(self):
        import sqlite3
        conn = sqlite3.connect(self.old)
        conn.execute("INSERT INTO move_runs VALUES "
                     "('r-open',2,'b2','{}','running',NULL)")
        conn.commit()
        conn.close()
        with self.assertRaises(self.mod.MigrationError):
            self.mod.migrate_v3_to_v4(self.old, self.new)
        self.assertFalse(os.path.exists(self.new))
        conn = sqlite3.connect(self.old)
        conn.execute("DELETE FROM move_runs WHERE id='r-open'")
        conn.commit()
        conn.close()
        summary = self.mod.migrate_v3_to_v4(self.old, self.new)
        self.assertTrue(os.path.isfile(summary["backup"]))
        st = v4_store.V4Store(self.new)
        try:
            self.assertEqual(st.get_setting("shared")["hash_mb"], 12)
            self.assertEqual([s["path"] for s in st.list_sources()],
                             [self.src])
            self.assertEqual(st.list_exclusions(),
                             [os.path.join(self.src, "skip")])
            self.assertEqual(len(st.history_list()), 1)
            self.assertEqual(st.conn.execute(
                "SELECT plan FROM move_runs WHERE id='r1'").fetchone()[0],
                "{}")
            roots = st.list_roots()
            self.assertEqual(roots[0]["state"], "NEW")
            self.assertEqual(roots[0]["path"], self.src)
        finally:
            st.close()


class TestV4App(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import server
        cls.server = server
        cls.httpd = server.ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        cls.base = "http://127.0.0.1:%d" % cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()

    def setUp(self):
        import json
        import urllib.request
        import urllib.error
        self.req = self._req
        self.case = os.path.join(FIX, "app_" + self._testMethodName)
        shutil.rmtree(self.case, ignore_errors=True)
        os.makedirs(self.case, exist_ok=True)
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        self.server.STORE = v4_store.V4Store(os.path.join(self.case, "v4.db"))
        with self.server._TASKS_LOCK:
            self.server.TASKS.clear()

    def tearDown(self):
        try:
            self.server.STORE.close()
        except Exception:
            pass
        shutil.rmtree(self.case, ignore_errors=True)

    def _req(self, method, path, body=None, raw=False):
        import json
        import urllib.request
        import urllib.error
        data = None if body is None else json.dumps(body).encode()
        r = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(r, timeout=60) as resp:
                b = resp.read()
                return resp.status, (b if raw else json.loads(b.decode()))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode())

    def wait_task(self, tid):
        end = time.time() + 20
        while time.time() < end:
            code, t = self.req("GET", "/api/task/" + tid)
            self.assertEqual(code, 200, t)
            if t["state"] != "running":
                return t
            time.sleep(0.02)
        self.fail("задача не завершилась")

    def add_source(self, path=None):
        code, r = self.req("POST", "/api/sources",
                           {"path": path or self.src})
        self.assertEqual(code, 200, r)
        if r.get("task_id"):
            t = self.wait_task(r["task_id"])
            self.assertEqual(t["state"], "done", t.get("error"))
        return r

    def start_scan(self, kind="file", **kw):
        body = {"kind": kind, "min_size_mb": kw.pop("min_size_mb", 0),
                "use_date": kw.pop("use_date", False),
                "use_hash": kw.pop("use_hash", False),
                "hash_mb": kw.pop("hash_mb", 1)}
        body.update(kw)
        code, r = self.req("POST", "/api/scan", body)
        self.assertEqual(code, 200, r)
        return self.wait_task(r["id"])

    def test_search_export_move_file_with_v4(self):
        import xlsx_io
        import move_engine
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "f.bin"), b"X" * 1000)
        self.add_source()
        task = self.start_scan("file", use_hash=True, hash_mb=1)
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 1)
        code, raw = self.req("GET", "/api/export?kind=file", raw=True)
        self.assertEqual(code, 200)
        marks = xlsx_io.extract_marks(raw)
        self.assertIsNone(marks.get("error"))
        target = [r["path"] for r in marks["rows"]
                  if r["path"].endswith("/b/f.bin")][0]
        rows = [["1" if r["path"] == target else "", r["path"], "", "", "",
                 r["row_id"]] for r in marks["rows"]]
        data = xlsx_io.write_workbook(move_engine.export_headers("file", False),
                                      rows)
        import urllib.request
        r = urllib.request.Request(
            self.base + "/api/move/upload?filename=marked.xlsx", data=data,
            method="POST", headers={"Content-Type": "application/octet-stream"})
        with urllib.request.urlopen(r, timeout=30) as resp:
            up = __import__("json").loads(resp.read().decode())
        code, t = self.req("POST", "/api/move/check",
                           {"upload_id": up["upload_id"]})
        self.assertEqual(code, 200, t)
        ck = self.wait_task(t["id"])
        self.assertEqual(ck["state"], "done", ck.get("error"))
        rep = ck["result"]
        self.assertTrue(rep["can_move"], rep)
        code, t2 = self.req("POST", "/api/move/execute",
                            {"check_id": rep["check_id"]})
        self.assertEqual(code, 200, t2)
        ex = self.wait_task(t2["id"])
        self.assertEqual(ex["state"], "done", ex.get("error"))
        self.assertEqual(len(ex["result"]["moved"]), 1)
        self.assertIsNone(self.server.STORE.get_file(target))
        self.assertFalse(os.path.exists(target))

    def test_dir_search_hash_export_and_refresh_operations(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "Album", "f.bin"), b"F" * 1000)
            mk(os.path.join(self.src, d, "Album", "sub", "g.bin"), b"G" * 300)
        self.add_source()
        task = self.start_scan("dir", use_hash=True, hash_mb=1,
                               ignore_names=True)
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 1)
        code, raw = self.req("GET", "/api/export?kind=dir", raw=True)
        self.assertEqual(code, 200)
        # добавить файл и обновить только папку
        extra = os.path.join(self.src, "a", "Album", "new.bin")
        mk(extra, b"N" * 10)
        code, r = self.req("POST", "/api/index/refresh",
                           {"scope": "subtree",
                            "path": os.path.join(self.src, "a", "Album")})
        self.assertEqual(code, 200, r)
        jt = self.wait_task(r["id"])
        self.assertEqual(jt["state"], "done", jt.get("error"))
        self.assertIsNotNone(self.server.STORE.get_file(extra))
        # обновить источник и всё
        for scope, extra_body in (("source", {"source_id": self.server.STORE.list_sources()[0]["id"]}),
                                  ("all", {})):
            body = {"scope": scope}
            body.update(extra_body)
            code, r = self.req("POST", "/api/index/refresh", body)
            self.assertEqual(code, 200, r)
            jt = self.wait_task(r["id"])
            self.assertEqual(jt["state"], "done", jt.get("error"))
        # источник/исключение через API v4
        code, r = self.req("POST", "/api/excludes",
                           {"path": os.path.join(self.src, "a", "Album", "new.bin")})
        self.assertEqual(code, 200, r)
        # поиск не запускает обход и учитывает исключение
        task = self.start_scan("file", min_size_mb=0)
        self.assertEqual(task["state"], "done", task.get("error"))


class TestV4Verify(TestV4App):
    def test_verify_files_and_dirs_v4(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "dup.bin"), b"V" * 1000)
            mk(os.path.join(self.src, d, "Album", "f.bin"), b"F" * 1000)
        self.add_source()
        # файлы
        t = self.start_scan("file", min_size_mb=0, use_hash=True, hash_mb=1)
        self.assertEqual(t["state"], "done", t.get("error"))
        groups = [{
            "name": g["name"], "size": g["size"], "date": g.get("date"),
            "hash": g.get("hash"),
            "paths": [f["path"] for f in (g.get("all_files") or g["files"])],
        } for g in t["result"]["groups"]]
        code, rep = self.req("POST", "/api/index/verify",
                             {"tab": "file", "groups": groups,
                              "hash_mb": 1, "use_date": False})
        self.assertEqual(code, 200, rep)
        upd = rep["updated_result"]
        self.assertEqual(upd["group_count"], 2, upd)
        self.assertEqual(upd["files_total"], 4)
        # каталоги
        t = self.start_scan("dir", min_size_mb=0, use_hash=True, hash_mb=1)
        self.assertEqual(t["state"], "done", t.get("error"))
        groups = [{
            "name": g["name"], "size": g["size"], "date": g.get("date"),
            "hash": g.get("hash"),
            "paths": [m["path"] for m in g.get("members", [])],
        } for g in t["result"]["groups"]]
        code, rep = self.req("POST", "/api/index/verify",
                             {"tab": "dir", "groups": groups,
                              "hash_mb": 1, "use_date": False})
        self.assertEqual(code, 200, rep)
        self.assertTrue(rep.get("groups"), rep)
        self.assertIn("updated_result", rep)


class TestV4SnapshotCompat(TestV4App):
    def test_old_snapshot_without_v4_format_blocked(self):
        import xlsx_io
        import move_engine
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "f.bin"), b"S" * 1000)
        self.add_source()
        t = self.start_scan("file", min_size_mb=0)
        self.assertEqual(t["state"], "done", t.get("error"))
        code, raw = self.req("GET", "/api/export?kind=file", raw=True)
        self.assertEqual(code, 200)
        marks = xlsx_io.extract_marks(raw)
        eid = marks["rows"][0]["row_id"].split(":")[0]
        snap = move_engine.load_snapshot(self.server.STORE, eid)
        self.assertEqual(snap.get("format"), "v4")
        snap.pop("format", None)
        move_engine.save_snapshot(self.server.STORE, snap)
        target = [r["path"] for r in marks["rows"]
                  if r["path"].endswith("/b/f.bin")][0]
        rows = [["1" if r["path"] == target else "", r["path"], "", "", "",
                 r["row_id"]] for r in marks["rows"]]
        data = xlsx_io.write_workbook(move_engine.export_headers("file", False),
                                      rows)
        import json
        import urllib.request
        r = urllib.request.Request(
            self.base + "/api/move/upload?filename=marked.xlsx", data=data,
            method="POST", headers={"Content-Type": "application/octet-stream"})
        with urllib.request.urlopen(r, timeout=30) as resp:
            up = json.loads(resp.read().decode())
        code, t = self.req("POST", "/api/move/check",
                           {"upload_id": up["upload_id"]})
        self.assertEqual(code, 200, t)
        ck = self.wait_task(t["id"])
        self.assertEqual(ck["state"], "done", ck.get("error"))
        rep = ck["result"]
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "incompatible_snapshot"
                            for e in rep["errors"]), rep["errors"])
        self.assertFalse(rep["can_move"])


class TestV4Groups(unittest.TestCase):
    def setUp(self):
        self.case = os.path.join(FIX, "grp_" + self._testMethodName)
        shutil.rmtree(self.case, ignore_errors=True)
        os.makedirs(self.case, exist_ok=True)
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        self.st = v4_store.V4Store(":memory:")

    def tearDown(self):
        try:
            self.st.close()
        except Exception:
            pass
        shutil.rmtree(self.case, ignore_errors=True)

    def test_groups_build_without_fs_and_incremental_update(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        cpath = os.path.join(self.src, "c", "f.bin")
        mk(a, b"X" * 100)
        mk(b, b"X" * 100)
        mk(cpath, b"X" * 100)
        r = self.st.add_source(self.src)
        self.st.index_root(r["root_id"])
        self.st.reset_counters()
        res = self.st.build_search_groups()
        self.assertGreaterEqual(res["groups"], 1)
        c = self.st.snapshot_counters()
        self.assertEqual(c.get("fs_scandir", 0), 0)
        self.assertEqual(c.get("fs_stat", 0), 0)
        st = self.st.groups_status()
        self.assertTrue(st["ready"])
        # F1/F2: три файла в группе
        f1 = self.st.conn.execute(
            "SELECT id, member_count FROM search_groups WHERE mode=?",
            (v4_store.MODE_F1,)).fetchall()
        self.assertEqual(len(f1), 1)
        self.assertEqual(f1[0][1], 3)
        # изменяем размер одного файла -> группа должна распасться на 2
        mk(a, b"Y" * 200)
        self.st.update_subtree(self.src)
        rows = self.st.conn.execute(
            "SELECT g.id, g.member_count FROM search_groups g "
            "WHERE g.mode=? AND g.size=100", (v4_store.MODE_F1,)).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][1], 2)
        # удаляем файл -> остаётся 1, группа исчезает
        os.remove(cpath)
        self.st.update_subtree(self.src)
        row = self.st.conn.execute(
            "SELECT COUNT(*) FROM search_groups WHERE mode=? AND size=100",
            (v4_store.MODE_F1,)).fetchone()[0]
        self.assertEqual(row, 0)
        # исключение не меняет физические группы
        n_before = self.st.conn.execute(
            "SELECT COUNT(*) FROM search_groups").fetchone()[0]
        self.st.add_exclusion(os.path.join(self.src, "a"))
        self.assertEqual(self.st.conn.execute(
            "SELECT COUNT(*) FROM search_groups").fetchone()[0], n_before)


class TestV4SearchApi(TestV4App):
    def test_search_id_pagination_and_totals(self):
        for i in range(4):
            for d in ("a", "b"):
                mk(os.path.join(self.src, "g%d" % i, d, "dup.bin"),
                   bytes([i + 1]) * (1000 + i * 100))
        self.add_source()
        # строим подготовленные группы по готовому индексу (без ФС)
        code, t = self.req("POST", "/api/groups/build")
        self.assertEqual(code, 200, t)
        gt = self.wait_task(t["id"])
        self.assertEqual(gt["state"], "done", gt.get("error"))
        code, s = self.req("POST", "/api/search",
                           {"kind": "file", "min_size_mb": 0,
                            "use_date": False, "use_hash": False})
        self.assertEqual(code, 200, s)
        sid = s["search_id"]
        seen = []
        cursor = None
        pages = 0
        while True:
            q = "/api/search/" + sid + "?limit=2"
            if cursor:
                q += "&cursor=" + cursor
            code, page = self.req("GET", q)
            self.assertEqual(code, 200, page)
            pages += 1
            for g in page["groups"]:
                seen.extend(f["path"] for f in g["files"])
            if not page["has_more"]:
                break
            cursor = page["next_cursor"]
        self.assertEqual(pages, 2)
        self.assertEqual(len(seen), 8)
        code, tot = self.req("GET", "/api/search/" + sid + "/totals")
        self.assertEqual(code, 200, tot)
        self.assertEqual(tot["totals"]["groups"], 4)
        self.assertEqual(tot["totals"]["files_total"], 8)


class TestV4SearchExportVerify(TestV4App):
    def test_search_export_and_verify_by_search_id(self):
        import xlsx_io
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "dup.bin"), b"Q" * 1000)
        self.add_source()
        code, t = self.req("POST", "/api/groups/build")
        self.assertEqual(code, 200, t)
        self.assertEqual(self.wait_task(t["id"])["state"], "done")
        code, s = self.req("POST", "/api/search",
                           {"kind": "file", "min_size_mb": 0,
                            "use_date": False, "use_hash": False})
        sid = s["search_id"]
        code, raw = self.req("GET", "/api/export?search_id=" + sid, raw=True)
        self.assertEqual(code, 200)
        marks = xlsx_io.extract_marks(raw)
        self.assertIsNone(marks.get("error"))
        self.assertEqual(len(marks["rows"]), 2)
        code, t = self.req("POST", "/api/search/%s/verify" % sid)
        self.assertEqual(code, 200, t)
        vt = self.wait_task(t["id"])
        self.assertEqual(vt["state"], "done", vt.get("error"))
        self.assertIn("updated_result", vt["result"])
        self.assertEqual(vt["result"]["updated_result"]["files_total"], 2)


class TestV4Stage2Edge(TestV4App):
    def _build_groups_and_search(self, kind, **params):
        code, t = self.req("POST", "/api/groups/build")
        self.assertEqual(code, 200, t)
        self.assertEqual(self.wait_task(t["id"])["state"], "done")
        body = {"kind": kind, "min_size_mb": 0, "use_date": False,
                "use_hash": False, "hash_mb": 1, "ignore_names": False}
        body.update(params)
        code, s = self.req("POST", "/api/search", body)
        self.assertEqual(code, 200, s)
        return s["search_id"]

    def _all_groups(self, sid):
        out, cursor = [], None
        while True:
            q = "/api/search/" + sid + "?limit=50"
            if cursor:
                q += "&cursor=" + cursor
            code, p = self.req("GET", q)
            self.assertEqual(code, 200, p)
            out.extend(p["groups"])
            if not p["has_more"]:
                return out
            cursor = p["next_cursor"]

    def test_search_dirs_override_and_min_size(self):
        a = os.path.join(self.src, "a", "Album")
        b = os.path.join(self.src, "b", "Album")
        mk(os.path.join(a, "same.bin"), b"S" * 1000)
        mk(os.path.join(b, "same.bin"), b"S" * 1000)
        mk(os.path.join(a, "extra", "unique.bin"), b"U" * 500)
        self.add_source()
        code, r = self.req("POST", "/api/excludes",
                           {"path": os.path.join(a, "extra")})
        self.assertEqual(code, 200, r)
        sid = self._build_groups_and_search("dir", ignore_names=True)
        groups = self._all_groups(sid)
        paths = set()
        for g in groups:
            for m in g["members"]:
                paths.add(m["path"])
        # «только верхний дубликат»: после исключения a/extra активные
        # подписи a и b совпали, поэтому сверху схлопываются сами a и b,
        # а вложенные a/Album и b/Album не дублируются отдельной группой
        self.assertIn(os.path.dirname(a), paths)
        self.assertIn(os.path.dirname(b), paths)
        self.assertNotIn(a, paths)
        self.assertNotIn(b, paths)
        # min_size_mb применяется: порог больше активного размера → пусто
        code, s2 = self.req("POST", "/api/search",
                            {"kind": "dir", "min_size_mb": 10,
                             "use_date": False, "use_hash": False,
                             "ignore_names": True})
        self.assertEqual(self._all_groups(s2["search_id"]), [])

    def test_search_hash_mode_and_min_size(self):
        # одинаковые имя/размер, разное содержимое: hash-режим не подтверждает
        for d, data in (("a", b"A" * 1000), ("b", b"B" * 1000)):
            mk(os.path.join(self.src, d, "same.bin"), data)
        self.add_source()
        sid = self._build_groups_and_search("file", use_hash=True, hash_mb=1)
        self.assertEqual(self._all_groups(sid), [])
        # одинаковое содержимое: группа подтверждена хэшем
        mk(os.path.join(self.src, "b", "same.bin"), b"A" * 1000)
        code, r = self.req("POST", "/api/index/refresh",
                           {"scope": "all"})
        self.assertEqual(code, 200, r)
        self.assertEqual(self.wait_task(r["id"])["state"], "done")
        sid2 = self._build_groups_and_search("file", use_hash=True, hash_mb=1)
        groups = self._all_groups(sid2)
        self.assertEqual(len(groups), 1)
        self.assertTrue(groups[0].get("hash"))
        # min_size_mb учитывается и в hash-режиме
        code, s3 = self.req("POST", "/api/search",
                            {"kind": "file", "min_size_mb": 10,
                             "use_date": False, "use_hash": True,
                             "hash_mb": 1})
        self.assertEqual(self._all_groups(s3["search_id"]), [])

    def test_verify_search_streams_chunks(self):
        for i in range(12):
            for d in ("a", "b"):
                mk(os.path.join(self.src, "g%02d" % i, d, "f.bin"),
                   bytes([i + 1]) * (1000 + i))
        self.add_source()
        sid = self._build_groups_and_search("file", use_hash=False)
        calls = []
        orig = self.server.verify_index

        def spy(tab, groups, mb, use_date=False, task=None):
            calls.append(len(groups))
            return orig(tab, groups, mb, use_date=use_date, task=task)
        self.server.verify_index = spy
        try:
            code, t = self.req("POST", "/api/search/%s/verify" % sid)
            self.assertEqual(code, 200, t)
            vt = self.wait_task(t["id"])
        finally:
            self.server.verify_index = orig
        self.assertEqual(vt["state"], "done", vt.get("error"))
        self.assertGreaterEqual(len(calls), 2, calls)
        self.assertTrue(all(n <= 10 for n in calls), calls)
        self.assertEqual(vt["result"]["updated_result"]["group_count"], 12)
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertIn("peak_rss_mb", st["v4"]["counters"])
        self.assertGreater(st["v4"]["counters"]["peak_rss_mb"], 0)


class TestV4LazyMembersAndMemory(TestV4App):
    def _build_groups(self, kind="file", **params):
        code, t = self.req("POST", "/api/groups/build")
        self.assertEqual(code, 200, t)
        self.assertEqual(self.wait_task(t["id"])["state"], "done")
        body = {"kind": kind, "min_size_mb": 0, "use_date": False,
                "use_hash": False, "hash_mb": 1, "ignore_names": False}
        body.update(params)
        code, s = self.req("POST", "/api/search", body)
        self.assertEqual(code, 200, s)
        return s["search_id"]

    def test_lazy_group_members_file_and_dir(self):
        for i in range(15):
            mk(os.path.join(self.src, "d%02d" % i, "same.bin"),
               b"L" * 1000)
        for i in range(15):
            d = os.path.join(self.src, "dir%02d" % i, "Album")
            mk(os.path.join(d, "inner.bin"), b"D" * 1000)
        self.add_source()
        sid = self._build_groups("file")
        code, page = self.req("GET", "/api/search/" + sid + "?limit=50")
        self.assertEqual(code, 200, page)
        g = page["groups"][0]
        self.assertEqual(g["count"], 15)
        self.assertEqual(len(g["files"]), 10)
        self.assertTrue(g["has_more_members"])
        q = ("/api/search/%s/groups/%s/members?cursor=10&limit=100"
             % (sid, __import__("urllib.parse").parse.quote(g["group_id"], safe="")))
        code, mp = self.req("GET", q)
        self.assertEqual(code, 200, mp)
        self.assertEqual(len(mp["members"]), 5)
        self.assertFalse(mp["has_more"])
        self.assertEqual(mp["count"], 15)
        # каталоги: 15 одинаковых Album, ленивая догрузка
        sid2 = self._build_groups("dir", ignore_names=True)
        code, page2 = self.req("GET", "/api/search/" + sid2 + "?limit=50")
        self.assertEqual(code, 200, page2)
        gd = [x for x in page2["groups"] if x["count"] == 15][0]
        self.assertEqual(len(gd["members"]), 10)
        self.assertTrue(gd["has_more_members"])
        q = ("/api/search/%s/groups/%s/members?cursor=10&limit=100"
             % (sid2, __import__("urllib.parse").parse.quote(gd["group_id"], safe="")))
        code, mp2 = self.req("GET", q)
        self.assertEqual(code, 200, mp2)
        self.assertEqual(len(mp2["members"]), 5)
        self.assertFalse(mp2["has_more"])

    def test_verify_streams_to_db_and_does_not_keep_result_in_memory(self):
        import tracemalloc
        for i in range(60):
            for d in ("a", "b"):
                mk(os.path.join(self.src, "g%03d" % i, d, "f.bin"),
                   bytes([(i % 250) + 1]) * (1000 + i))
        self.add_source()
        sid = self._build_groups("file", use_hash=False)
        tracemalloc.start()
        try:
            base, _ = tracemalloc.get_traced_memory()
            code, t = self.req("POST", "/api/search/%s/verify" % sid)
            self.assertEqual(code, 200, t)
            vt = self.wait_task(t["id"])
            current, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(vt["state"], "done", vt.get("error"))
        rep = vt["result"]
        # полный результат не возвращается в памяти task-результата
        self.assertEqual(rep.get("groups"), [])
        self.assertNotIn("groups", rep["updated_result"])
        self.assertEqual(rep["updated_result"]["group_count"], 60)
        # подтверждённые и отчётные группы записаны в SQLite потоково
        n_res = self.server.STORE.conn.execute(
            "SELECT COUNT(*) FROM verified_groups WHERE search_id=? AND "
            "kind='result'", (sid,)).fetchone()[0]
        n_rep = self.server.STORE.conn.execute(
            "SELECT COUNT(*) FROM verified_groups WHERE search_id=? AND "
            "kind='report'", (sid,)).fetchone()[0]
        self.assertEqual(n_res, 60)
        self.assertEqual(n_rep, 60)
        # пик памяти ограничен (не пропорционален размеру результата)
        self.assertLess(peak - base, 25 * 1024 * 1024, (base, current, peak))
        # после verify search_page отдаёт обновлённый результат постранично
        code, page = self.req("GET", "/api/search/" + sid + "?limit=10")
        self.assertEqual(code, 200, page)
        self.assertEqual(len(page["groups"]), 10)
        self.assertTrue(page["has_more"])
