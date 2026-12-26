# -*- coding: utf-8 -*-
"""Этап 3: раздельные метрики, потоковые/широкие каталоги, пакетные
операции, нагрузочные проверки и диагностика."""

import json
import os
import shutil
import sys
import threading
import time
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

import v4_store  # noqa: E402

FIX = os.path.join(ROOT, ".runtime", "tmp", "stage3fix")
T = 1700000000


def mk(path, data=b"x", mtime=T):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    os.utime(path, (mtime, mtime))


class BaseV4(unittest.TestCase):
    def setUp(self):
        self.case = os.path.join(FIX, self._testMethodName)
        shutil.rmtree(self.case, ignore_errors=True)
        os.makedirs(self.case, exist_ok=True)
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        self.db = os.path.join(self.case, "v4.db")
        self.st = v4_store.V4Store(self.db, batch_rows=5000,
                                   batch_seconds=1.5)

    def tearDown(self):
        try:
            self.st.close()
        except Exception:
            pass
        shutil.rmtree(self.case, ignore_errors=True)

    def index_src(self):
        r = self.st.add_source(self.src)
        self.st.index_root(r["root_id"])
        return r


class TestStage3Metrics(BaseV4):
    def test_split_metrics_and_diagnostics(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "f.bin"), b"X" * 100)
        self.index_src()
        c = self.st.snapshot_counters()
        self.assertGreater(c["fs_scandir_calls"], 0)
        self.assertGreater(c["fs_stat_calls"], 0)
        self.assertGreater(c["time_fs_stat"], 0)
        self.assertGreater(c["time_fs_scandir"], 0)
        self.assertGreater(c["time_sql_write"], 0)
        self.assertGreater(c["time_sql_commit"], 0)
        self.assertGreater(c["time_signatures"], 0)
        self.assertGreater(c["rows_read"], 0)
        self.assertGreater(c["peak_rss_mb"], 0)
        self.assertGreater(c["time_index_total"], 0)
        d = self.st.diagnostics(exact=True)
        self.assertTrue(d["db_persistent"])
        self.assertGreater(d["db_bytes"], 0)
        self.assertIn("page_size", d["pragmas"])
        self.assertEqual(d["pragmas"]["journal_mode"].lower(), "wal")
        self.assertEqual(d["pragmas"]["wal_autocheckpoint"], 0)
        self.assertGreaterEqual(d["pragmas"]["cache_size"], -65536)
        self.assertEqual(d["counts_exact"]["roots"], 1)
        self.assertEqual(d["counts_exact"]["files"], 2)
        self.assertEqual(d["counts_exact"]["dirs"], 3)
        self.assertTrue(any(k.startswith("time_") for k in d["timings"]))
        self.assertEqual(d["config"]["batch_rows"], 5000)

    def test_exclusions_with_many_rules_no_fs_and_fast_lookup(self):
        # 200 файлов + 2000 правил; добавление исключения не обходит NAS
        for i in range(200):
            mk(os.path.join(self.src, "d%03d" % (i % 20),
                            "f%03d.bin" % i), b"Z")
        self.index_src()
        for i in range(2000):
            self.st.add_exclusion(os.path.join(self.src, "phantom", "r%04d" % i))
        self.st.reset_counters()
        self.st.add_exclusion(os.path.join(self.src, "d000"))
        c = self.st.snapshot_counters()
        self.assertEqual(c["fs_scandir"], 0)
        self.assertEqual(c["fs_stat"], 0)
        self.assertEqual(c["fs_open"], 0)
        # корневой/активный каталог теперь имеет override
        self.assertGreaterEqual(
            self.st.conn.execute("SELECT COUNT(*) FROM dir_overrides")
            .fetchone()[0], 1)
        # предикат исключения корректен при вложенных путях
        ex = v4_store.make_excluder([os.path.join(self.src, "a", "b")])
        self.assertTrue(ex(os.path.join(self.src, "a", "b")))
        self.assertTrue(ex(os.path.join(self.src, "a", "b", "c")))
        self.assertFalse(ex(os.path.join(self.src, "a", "bc")))

    def test_incremental_overrides_match_full_recompute(self):
        # вложенные правила + снятие внешнего/внутреннего: инкрементальный
        # пересчёт должен совпадать с полным пересчётом по базе
        mk(os.path.join(self.src, "a", "b", "f1.bin"), b"1" * 10)
        mk(os.path.join(self.src, "a", "b", "sub", "f2.bin"), b"2" * 20)
        mk(os.path.join(self.src, "a", "c", "g1.bin"), b"3" * 30)
        mk(os.path.join(self.src, "a", "d", "h1.bin"), b"4" * 40)
        mk(os.path.join(self.src, "b", "b", "f1.bin"), b"1" * 10)
        self.index_src()
        a = os.path.join(self.src, "a")
        ab = os.path.join(a, "b")
        ac = os.path.join(a, "c")
        abf = os.path.join(ab, "f1.bin")
        acg = os.path.join(ac, "g1.bin")
        self.st.add_exclusion(ab)
        self.st.add_exclusion(abf)
        self.st.add_exclusion(a)
        self.st.add_exclusion(ac)
        self.st.remove_exclusion(a)

        def snap_overrides():
            return self.st.conn.execute(
                "SELECT dir_id, effective_size, effective_files, "
                "effective_dirs, effective_nsig, effective_dsig, "
                "effective_incomplete FROM dir_overrides ORDER BY dir_id"
            ).fetchall()

        inc = snap_overrides()
        self.assertTrue(inc)
        self.st._recompute_overrides_locked()
        self.st._commit()
        full = snap_overrides()
        self.assertEqual(inc, full)
        self.st.remove_exclusion(ac)
        self.st.remove_exclusion(abf)
        self.st.remove_exclusion(ab)
        self.assertEqual(snap_overrides(), [])
        # без исключений активные значения совпадают с сырыми
        r = self.st.conn.execute(
            "SELECT raw_size, raw_files, raw_dirs FROM dirs WHERE path=?",
            (a,)).fetchone()
        self.assertEqual((r[0], r[1], r[2]), (100, 4, 5))


class TestStage3WideAndBatch(BaseV4):
    def test_wide_directory_streaming_and_memory(self):
        import tracemalloc
        wide = os.path.join(self.src, "wide")
        os.makedirs(wide)
        # 5000 файлов в одном каталоге: сигнатура/обход не должны строить
        # список всех записей каталога в памяти
        for i in range(5000):
            with open(os.path.join(wide, "f%05d.bin" % i), "wb") as f:
                f.write(b"x")
        tracemalloc.start()
        try:
            base, _ = tracemalloc.get_traced_memory()
            self.index_src()
            cur, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        row = self.st.conn.execute(
            "SELECT raw_files, raw_dirs FROM dirs WHERE path = ?",
            (wide,)).fetchone()
        self.assertEqual(row[0], 5000)
        self.assertEqual(row[1], 1)
        c = self.st.snapshot_counters()
        # add_source(stat) + 2 каталога (корень/wide) + 5000 файлов
        self.assertEqual(c["fs_stat"], 5003)
        self.assertGreater(c["time_signatures"], 0)
        # потоковая обработка широкого каталога: пик Python-памяти не
        # пропорционален 5000 записям (запас щедрый для разных версий)
        self.assertLess(peak - base, 20 * 1024 * 1024,
                        (base, cur, peak))

    def test_move_10k_style_batch_remove_paths(self):
        # 2 папки с 1000 одинаковых файлов => группы F1/F2; удаление всей
        # папки целиком проверяет пакетное снятие групп/пересчёт предка
        a = os.path.join(self.src, "a")
        b = os.path.join(self.src, "b")
        n = 1000
        for i in range(n):
            data = b"D" * 10
            mk(os.path.join(a, "f%04d.bin" % i), data)
            mk(os.path.join(b, "f%04d.bin" % i), data)
        self.index_src()
        res = self.st.build_search_groups()
        self.assertGreaterEqual(res["groups"], 2 * n)
        self.st.reset_counters()
        items = [(os.path.join(a, "f%04d.bin" % i), "file")
                 for i in range(n)]
        t = time.perf_counter()
        self.st.apply_removed_paths(items)
        elapsed = time.perf_counter() - t
        c = self.st.snapshot_counters()
        self.assertEqual(c["fs_scandir"], 0)
        self.assertEqual(c["fs_stat"], 0)
        # файлы папки a удалены из физического индекса
        left_a = self.st.conn.execute(
            "SELECT COUNT(*) FROM files WHERE path LIKE ?",
            (a + "/%",)).fetchone()[0]
        left_b = self.st.conn.execute(
            "SELECT COUNT(*) FROM files WHERE path LIKE ?",
            (b + "/%",)).fetchone()[0]
        self.assertEqual(left_a, 0)
        self.assertEqual(left_b, n)
        row_a = self.st.conn.execute(
            "SELECT raw_files FROM dirs WHERE path = ?", (a,)).fetchone()
        row_root = self.st.conn.execute(
            "SELECT raw_files FROM dirs WHERE path = ?",
            (self.src,)).fetchone()
        self.assertEqual(row_a[0], 0)
        self.assertEqual(row_root[0], n)
        # группы для файлов остались с member_count=1? По контракту групп
        # >=2 нет: после удаления папки a оставшиеся файлы уникальны.
        gcnt = self.st.conn.execute(
            "SELECT COUNT(*) FROM search_groups WHERE size=10").fetchone()[0]
        self.assertEqual(gcnt, 0)
        # пакетная операция: строк прочитано/изменено примерно O(n), а не
        # квадратично; время на SSD-классе разумное
        self.assertLess(c["rows_read"], 20 * n + 5000, c)
        self.assertLess(elapsed, 10.0)


class TestStage3GroupsSearchHash(BaseV4):
    def _make_synth(self, n_files=30000, n_dirs=6000, copies=5):
        r = self.st.add_source(self.src)
        root = r["root_id"]
        now = time.time()
        root_did = None
        # корневой каталог создаётся обходом; для синтетики вставляем вручную
        cur = self.st.conn.execute(
            "INSERT INTO dirs(root_id,parent_id,name,path,mtime_ns,"
            "mtime_sec,dev,ino,raw_size,raw_files,raw_dirs,raw_nsig,"
            "raw_dsig,sig_version,read_ok,incomplete_count,scan_generation,"
            "updated_at) VALUES (?,NULL,?,?,?,?,?,?,0,0,0,NULL,NULL,1,1,0,1,?)",
            (root, os.path.basename(self.src), self.src, 0, int(now), 0, 0,
             now))
        root_did = cur.lastrowid
        dirs = [os.path.join(self.src, "d%05d" % (i % 1000),
                             "s%05d" % i) for i in range(n_dirs)]
        d_rows = [(root, root_did, os.path.basename(p), p, 0, int(now),
                   0, 0, 0, 1, 1, None, None, 1, 1, 0, 1, now) for p in dirs]
        self.st.conn.executemany(
            "INSERT INTO dirs(root_id,parent_id,name,path,mtime_ns,"
            "mtime_sec,dev,ino,raw_size,raw_files,raw_dirs,raw_nsig,"
            "raw_dsig,sig_version,read_ok,incomplete_count,scan_generation,"
            "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            d_rows)
        dir_ids = [x[0] for x in self.st.conn.execute(
            "SELECT id FROM dirs WHERE parent_id=? ORDER BY id",
            (root_did,)).fetchall()]
        groups = n_files // copies
        f_rows = []
        for j in range(groups):
            name = "f%05d.bin" % j
            size = 1000 + j
            for c in range(copies):
                di = (j * copies + c) % n_dirs
                f_rows.append((root, dir_ids[di], name,
                               os.path.join(dirs[di], name), size,
                               0, int(now), 0, 0, 0, 1, now))
        self.st.conn.executemany(
            "INSERT INTO files(root_id,parent_id,name,path,size,mtime_ns,"
            "mtime_sec,ctime_ns,dev,ino,scan_generation,updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", f_rows)
        self.st.conn.commit()
        return r

    def test_groups_streaming_search_page_and_totals_cache(self):
        self._make_synth()
        self.st.reset_counters()
        t = time.perf_counter()
        res = self.st.build_search_groups()
        elapsed = time.perf_counter() - t
        self.assertGreaterEqual(res["groups"], 6000)
        c = self.st.snapshot_counters()
        self.assertGreater(c["rows_read"], 30000)
        self.assertGreater(c["time_groups"], 0)
        self.assertGreater(c["time_sql_read"], 0)
        self.assertEqual(c["fs_scandir"], 0)
        self.assertLess(elapsed, 30.0)
        s = self.st.create_search("file", {
            "min_size_mb": 0, "use_date": False, "use_hash": False,
            "hash_mb": 1, "ignore_names": False})
        sid = s["search_id"]
        t = time.perf_counter()
        page = self.st.search_page(sid, limit=50)
        self.assertLess(time.perf_counter() - t, 2.0)
        self.assertEqual(len(page["groups"]), 50)
        self.assertTrue(page["has_more"])
        first = self.st.search_totals(sid)
        self.assertEqual(first["groups"], 6000)
        self.assertEqual(first["files_total"], 30000)
        c2 = self.st.snapshot_counters()
        self.assertEqual(c2["search_totals_computed"], 1)
        t = time.perf_counter()
        second = self.st.search_totals(sid)
        self.assertEqual(second, first)
        self.assertLess(time.perf_counter() - t, 0.1)
        c3 = self.st.snapshot_counters()
        self.assertEqual(c3["search_totals_computed"], 1)
        self.assertEqual(c3["search_totals_cached"], 1)
        row = self.st.conn.execute(
            "SELECT totals_state FROM searches WHERE id=?", (sid,)).fetchone()
        self.assertEqual(row[0], "done")
        # изменение данных инвалидирует старый search_id / кэш итогов
        self.st._bump_data_generation()
        self.st._commit()
        with self.assertRaises(v4_store.V4Error):
            self.st.search_totals(sid)

    def test_hash_cache_commits_are_batched(self):
        for i in range(60):
            for d in ("a", "b"):
                mk(os.path.join(self.src, "g%03d" % i, d, "f.bin"),
                   bytes([(i % 250) + 1]) * (100 + i))
        self.index_src()
        self.st.build_search_groups()
        s = self.st.create_search("file", {
            "min_size_mb": 0, "use_date": False, "use_hash": True,
            "hash_mb": 1, "ignore_names": False})
        self.st.reset_counters()
        page = self.st.search_page(s["search_id"], limit=50)
        self.assertTrue(page["groups"])
        c = self.st.snapshot_counters()
        # 50 groups * 2 files = 100 файлов, но коммитов не 100, а единицы
        self.assertGreater(c["fs_open"], 0)
        self.assertLess(c["sql_commits"], 10, c)

    def test_dir_hash_invalidated_after_update(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "Album", "f.bin"), b"Q" * 300)
        self.index_src()
        self.st.build_search_groups()
        s = self.st.create_search("dir", {
            "min_size_mb": 0, "use_date": False, "use_hash": True,
            "hash_mb": 1, "ignore_names": True})
        page = self.st.search_page(s["search_id"], limit=50)
        # «только верхний дубликат»: сверху схлопываются сами a и b,
        # вложенный Album не показывается отдельной группой
        top = [g for g in page["groups"]
               if sorted(m["path"] for m in g.get("members", [])) ==
               sorted([os.path.join(self.src, "a"),
                       os.path.join(self.src, "b")])]
        self.assertEqual(len(top), 1, page["groups"])
        self.assertEqual(len(page["groups"]), 1, page["groups"])
        # меняем содержимое в a — после обновления поддерева dir_hash не
        # должен вернуться из устаревшего кэша как дубликат b
        mk(os.path.join(self.src, "a", "Album", "f.bin"), b"R" * 300)
        self.st.update_subtree(self.src)
        s2 = self.st.create_search("dir", {
            "min_size_mb": 0, "use_date": False, "use_hash": True,
            "hash_mb": 1, "ignore_names": True})
        page2 = self.st.search_page(s2["search_id"], limit=50)
        groups = [g for g in page2["groups"]
                  if any(m["path"].endswith("/a/Album")
                         for m in g.get("members", []))]
        self.assertEqual(groups, [])


class TestStage3ApiDiagnostics(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import server
        cls.server = server
        cls.httpd = server.ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        cls.base = "http://127.0.0.1:%d" % cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever,
                                      daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()

    def setUp(self):
        import urllib.request
        import urllib.error
        self._u = (urllib.request, urllib.error)
        self.case = os.path.join(FIX, "api_" + self._testMethodName)
        shutil.rmtree(self.case, ignore_errors=True)
        os.makedirs(self.case, exist_ok=True)
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        self.server.STORE = v4_store.V4Store(
            os.path.join(self.case, "v4.db"))
        with self.server._TASKS_LOCK:
            self.server.TASKS.clear()

    def tearDown(self):
        try:
            self.server.STORE.close()
        except Exception:
            pass
        shutil.rmtree(self.case, ignore_errors=True)

    def _req(self, method, path, body=None):
        urllib_request, urllib_error = self._u
        data = None if body is None else json.dumps(body).encode()
        r = urllib_request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"})
        try:
            with urllib_request.urlopen(r, timeout=60) as resp:
                return resp.status, json.loads(resp.read().decode())
        except urllib_error.HTTPError as e:
            return e.code, json.loads(e.read().decode())

    def _wait(self, tid):
        end = time.time() + 20
        while time.time() < end:
            code, t = self._req("GET", "/api/task/" + tid)
            self.assertEqual(code, 200, t)
            if t["state"] != "running":
                return t
            time.sleep(0.02)
        self.fail("задача не завершилась")

    def test_diagnostics_endpoint_and_state_metrics(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "f.bin"), b"W" * 100)
        code, r = self._req("POST", "/api/sources", {"path": self.src})
        self.assertEqual(code, 200, r)
        if r.get("task_id"):
            self.assertEqual(self._wait(r["task_id"])["state"], "done")
        code, d = self._req("GET", "/api/diagnostics?exact=1")
        self.assertEqual(code, 200, d)
        self.assertEqual(d["version"], self.server.VERSION)
        self.assertIn("counters", d)
        self.assertIn("timings", d)
        self.assertIn("pragmas", d)
        self.assertIn("config", d)
        self.assertGreater(d["db_bytes"], 0)
        self.assertGreater(d["counters"]["fs_scandir_calls"], 0)
        self.assertGreater(d["counters"]["time_sql_commit"], 0)
        self.assertEqual(d["counts_exact"]["files"], 2)
        self.assertEqual(d["counts_exact"]["dirs"], 3)
        code, st = self._req("GET", "/api/state")
        self.assertEqual(code, 200, st)
        self.assertIn("time_sql_write", st["v4"]["counters"])
        self.assertIn("timings", st["v4"])


if __name__ == "__main__":
    unittest.main()
