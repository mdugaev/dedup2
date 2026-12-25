# -*- coding: utf-8 -*-
"""Тесты API и движка поиска дубликатов (индексная модель).

Фикстуры создаются только в .runtime/tmp/testfix и удаляются в конце.
Сервер поднимается in-process на 127.0.0.1 с порт 0.
"""

import csv
import hashlib
import io
import json
import os
import shutil
import sqlite3
import sys
import threading
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

import server  # noqa: E402

FIX = os.path.join(ROOT, ".runtime", "tmp", "testfix")
T = 1700000000
ONE_MB = 1024 * 1024
TWO_MB = 2 * ONE_MB


def mk(path, data, mtime=T):
    d = os.path.dirname(path)
    if d and not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    os.utime(path, (mtime, mtime))


def build_fixtures():
    if os.path.isdir(FIX):
        _rmtree_fix(FIX)
    files = os.path.join(FIX, "files")
    ident = b"R" * TWO_MB
    diff = os.urandom(TWO_MB)
    head = b"H" * ONE_MB
    # d1-d3: одинаковый report.pdf; d4: тот же имя/размер/дата, иное содержимое
    for i in (1, 2, 3):
        mk(os.path.join(files, "d%d" % i, "report.pdf"), ident)
    mk(os.path.join(files, "d4", "report.pdf"), diff)
    # x.dat: одинаковые первые 1 МБ, разные хвосты
    mk(os.path.join(files, "x1", "x.dat"), head + b"T1")
    mk(os.path.join(files, "x2", "x.dat"), head + b"T2")
    # log.txt: имя+размер совпадают, даты разные
    mk(os.path.join(files, "l1", "log.txt"), b"L" * TWO_MB, T)
    mk(os.path.join(files, "l2", "log.txt"), b"L" * TWO_MB, T - 3600)
    # tiny.txt: ниже порога 1 МБ
    mk(os.path.join(files, "t1", "tiny.txt"), b"t" * 10240)
    mk(os.path.join(files, "t2", "tiny.txt"), b"t" * 10240)
    # symlink на файл — должен игнорироваться
    lnk_dir = os.path.join(files, "lnk")
    os.makedirs(lnk_dir, exist_ok=True)
    os.symlink(os.path.join(files, "d1", "report.pdf"),
               os.path.join(lnk_dir, "report.pdf"))
    # read-only каталог: обход не должен падать и ничего не создавать
    ro = os.path.join(files, "ro")
    os.makedirs(ro, exist_ok=True)
    mk(os.path.join(ro, "dup.txt"), b"O" * TWO_MB)
    os.chmod(ro, 0o555)

    dirs = os.path.join(FIX, "dirs")
    a = b"a" * 2048
    b = b"b" * 1024
    for p in ("p1", "p2"):
        mk(os.path.join(dirs, p, "data", "a.txt"), a)
        mk(os.path.join(dirs, p, "data", "sub", "b.txt"), b)
    q1 = os.urandom(TWO_MB)
    q2 = os.urandom(TWO_MB)
    mk(os.path.join(dirs, "q1", "data", "c.dat"), q1)
    mk(os.path.join(dirs, "q2", "data", "c.dat"), q2)

    # вложенные каталоги с одинаковым именем и размером → containment-фильтр
    nest = os.path.join(FIX, "nest", "base", "level", "data")
    mk(os.path.join(nest, "level", "data", "f.bin"), b"n" * ONE_MB)

    # блокиратор для проверки fallback БД
    with open(os.path.join(FIX, "blocker"), "wb") as f:
        f.write(b"x")


def _rmtree_fix(path):
    if not os.path.isdir(path):
        return
    for root, dirs, _files in os.walk(path):
        for d in dirs:
            try:
                os.chmod(os.path.join(root, d), 0o755)
            except OSError:
                pass
        try:
            os.chmod(root, 0o755)
        except OSError:
            pass
    shutil.rmtree(path)


class TestDedup(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        build_fixtures()
        server.STORE = server.Store(os.path.join(FIX, "init.db"))
        cls.httpd = server.ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        cls.base = "http://127.0.0.1:%d" % cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        _rmtree_fix(FIX)

    def setUp(self):
        db = os.path.join(FIX, "db_%s.db" % self._testMethodName)
        if os.path.exists(db):
            os.remove(db)
        server.STORE = server.Store(db)
        self.db = db

    # ---- HTTP-помощники ----

    def req(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        r = urllib.request.Request(self.base + path, data=data, method=method,
                                   headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    def start_and_wait(self, body, timeout=60):
        code, t = self.req("POST", "/api/scan", body)
        self.assertEqual(code, 200, t)
        return self.wait_task(t["id"], timeout)

    def wait_task(self, tid, timeout=60):
        end = time.time() + timeout
        while time.time() < end:
            code, task = self.req("GET", "/api/task/" + tid)
            self.assertEqual(code, 200)
            if task["state"] != "running":
                return task
            time.sleep(0.05)
        self.fail("задача не завершилась за %s с" % timeout)

    def add_source(self, path):
        code, body = self.req("POST", "/api/sources", {"path": path})
        self.assertEqual(code, 200, body)

    def raw_get(self, path):
        r = urllib.request.Request(self.base + path)
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()

    @staticmethod
    def by_name(groups, name):
        for g in groups:
            if g["name"] == name:
                return g
        return None

    def file_paths(self, res, name):
        g = self.by_name(res["groups"], name)
        self.assertIsNotNone(g, name)
        return [f["path"] for f in (g.get("all_files") or g["files"])]

    # ---- базовые маршруты ----

    def test_health_and_static(self):
        code, h = self.req("GET", "/api/health")
        self.assertEqual(code, 200)
        self.assertTrue(h["ok"])
        self.assertTrue(h.get("boot_id"))
        code, stt = self.req("GET", "/api/state")
        self.assertEqual(stt.get("boot_id"), h.get("boot_id"))
        r = urllib.request.urlopen(self.base + "/", timeout=10)
        html = r.read().decode("utf-8")
        self.assertIn("Поиск дубликатов", html)

    def test_sources_validation(self):
        # файл вместо каталога
        code, _ = self.req("POST", "/api/sources",
                           {"path": os.path.join(FIX, "files", "d1", "report.pdf")})
        self.assertEqual(code, 400)
        # несуществующий путь
        code, _ = self.req("POST", "/api/sources", {"path": "/nonexistent-xyz-123"})
        self.assertEqual(code, 400)
        # относительный путь
        code, _ = self.req("POST", "/api/sources", {"path": "relative"})
        self.assertEqual(code, 400)
        # валидный каталог + удаление
        d = os.path.join(FIX, "files", "d1")
        code, body = self.req("POST", "/api/sources", {"path": d})
        self.assertEqual(code, 200, body)
        code, st = self.req("GET", "/api/state")
        self.assertIn(d, st["sources"])
        from urllib.parse import quote
        code, body = self.req("DELETE", "/api/sources?path=" + quote(d, safe=""))
        self.assertEqual(code, 200, body)
        self.assertTrue(body["removed"])

    def test_scan_without_sources(self):
        code, body = self.req("POST", "/api/scan", {"kind": "file"})
        self.assertEqual(code, 400)
        self.assertIn("источник", body["error"].lower())

    def test_browse(self):
        code, b = self.req("GET", "/api/browse?path=" + os.path.join(FIX, "files"))
        self.assertEqual(code, 200)
        names = sorted(os.path.basename(p) for p in b["dirs"])
        self.assertEqual(names, ["d1", "d2", "d3", "d4", "l1", "l2", "lnk",
                                 "ro", "t1", "t2", "x1", "x2"])
        code, _ = self.req("GET", "/api/browse?path=/nonexistent-xyz-123")
        self.assertEqual(code, 404)

    # ---- индекс: построение при первом поиске, повторный без обхода ----

    def test_index_built_on_first_scan_only(self):
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertGreater(st["index"]["files"], 0)
        self.assertGreater(st["index"]["dirs"], 0)
        lw1 = st["index"]["last_walk"]
        self.assertIsNotNone(lw1)
        # второй поиск идёт по индексу: обход НЕ повторяется
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        code, st2 = self.req("GET", "/api/state")
        self.assertEqual(st2["index"]["last_walk"], lw1)

    def test_index_delete(self):
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        d1f = os.path.join(FIX, "files", "d1", "report.pdf")
        self.assertTrue(os.path.isfile(d1f))
        code, _ = self.req("POST", "/api/index/delete")
        self.assertEqual(code, 200)
        code, st = self.req("GET", "/api/state")
        self.assertEqual(st["index"]["files"], 0)
        self.assertEqual(st["index"]["dirs"], 0)
        self.assertIsNone(st["index"]["last_walk"])
        # файлы на диске не тронуты
        self.assertTrue(os.path.isfile(d1f))

    def test_search_uses_index_until_refresh(self):
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        added = os.path.join(FIX, "files", "added1", "added.dat")
        mk(added, b"A" * TWO_MB)
        try:
            # поиск без обхода: новый файл не виден (индекс устарел намеренно)
            self.assertIsNone(server.STORE.get_file(added))
            self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
            self.assertIsNone(server.STORE.get_file(added))
            # «Обновить индекс» (walk=true): файл появляется
            self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True,
                                 "walk": True})
            self.assertIsNotNone(server.STORE.get_file(added))
        finally:
            shutil.rmtree(os.path.dirname(added))

    def test_sweep_removes_deleted(self):
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        d1f = os.path.join(FIX, "files", "d1", "report.pdf")
        d2 = os.path.join(FIX, "files", "d2")
        ident = b"R" * TWO_MB
        self.assertIsNotNone(server.STORE.get_file(d1f))
        try:
            os.remove(d1f)
            shutil.rmtree(d2)
            self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True,
                                 "walk": True})
            self.assertIsNone(server.STORE.get_file(d1f))
            self.assertIsNone(server.STORE.get_file(os.path.join(d2, "report.pdf")))
            self.assertIsNone(server.STORE.get_dir(d2))
        finally:
            mk(d1f, ident, T)
            mk(os.path.join(d2, "report.pdf"), ident, T)

    # ---- быстрый поиск файлов ----

    def test_scan_files_with_date(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        self.assertEqual(res["group_count"], 2)
        g = self.by_name(res["groups"], "report.pdf")
        self.assertIsNotNone(g)
        self.assertEqual(g["count"], 4)  # symlink проигнорирован, d4 вошёл (та же дата)
        x = self.by_name(res["groups"], "x.dat")
        self.assertEqual(x["count"], 2)
        self.assertIsNone(self.by_name(res["groups"], "log.txt"))  # даты разные
        self.assertEqual(res["wasted_bytes"], 3 * TWO_MB + (ONE_MB + 2))

    def test_scan_files_without_date(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False})
        res = task["result"]
        self.assertEqual(res["group_count"], 3)
        self.assertEqual(self.by_name(res["groups"], "log.txt")["count"], 2)

    def test_scan_files_threshold(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 0, "use_date": True})
        res = task["result"]
        self.assertIsNotNone(self.by_name(res["groups"], "tiny.txt"))

    def test_scan_files_excludes(self):
        self.add_source(os.path.join(FIX, "files"))
        # индекс строится один раз; исключение добавляется позже —
        # оно должно действовать и на уже проиндексированные пути
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        code, _ = self.req("POST", "/api/excludes",
                           {"path": os.path.join(FIX, "files", "d3")})
        self.assertEqual(code, 200)
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        g = self.by_name(task["result"]["groups"], "report.pdf")
        self.assertEqual(g["count"], 3)

    def test_readonly_dir_not_modified(self):
        ro = os.path.join(FIX, "files", "ro")
        before = sorted(os.listdir(ro))
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        self.assertEqual(task["state"], "done")
        after = sorted(os.listdir(ro))
        self.assertEqual(before, after)
        paths = [i["path"] for i in task["result"]["inaccessible"]]
        self.assertNotIn(ro, paths)

    # ---- хэш-режим поиска ----

    def test_scan_hash_mode(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                                    "use_hash": True, "hash_mb": 1})
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        self.assertTrue(res["hash_mode"])
        self.assertEqual(res["prefix_mb"], 1)
        # report.pdf: d1-d3 идентичны (группа), d4 — одиночка (не попала);
        # x.dat: первые 1 МБ совпадают, но sample3-v1 читает и конец файла —
        # разные хвосты → не группа;
        # log.txt: одинаковое содержимое, даты игнорируются → группа
        names = {g["name"]: g["count"] for g in res["groups"]}
        self.assertEqual(names, {"report.pdf": 3, "log.txt": 2})
        self.assertEqual(res["files_total"], 5)
        for g in res["groups"]:
            self.assertTrue(g["hash"])
            self.assertGreaterEqual(g["count"], 2)

    def test_scan_hash_bad_mb(self):
        self.add_source(os.path.join(FIX, "files"))
        code, _ = self.req("POST", "/api/scan", {"kind": "file", "min_size_mb": 1,
                                                 "use_hash": True, "hash_mb": 0})
        self.assertEqual(code, 400)
        code, _ = self.req("POST", "/api/scan", {"kind": "file", "min_size_mb": 1,
                                                 "use_hash": True, "hash_mb": "x"})
        self.assertEqual(code, 400)

    def test_hash_prefix_larger_than_file(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                                    "use_hash": True, "hash_mb": 5})
        self.assertEqual(task["state"], "done")
        expect = hashlib.sha256(b"R" * TWO_MB).hexdigest()
        rep = self.by_name(task["result"]["groups"], "report.pdf")
        self.assertEqual(rep["hash"], expect)

    def test_hash_reuse_and_n_change(self):
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                             "use_hash": True, "hash_mb": 1})
        d1f = os.path.join(FIX, "files", "d1", "report.pdf")
        row = server.STORE.get_file(d1f)
        self.assertEqual(row["hash_mb"], 1)
        calls = [0]
        orig = server.fast_file_hash

        def counted(path, prefix=server.ONE_MB, check=None):
            calls[0] += 1
            return orig(path, prefix, check=check)

        server.fast_file_hash = counted
        try:
            # тот же N=1: все хэши кандидатов переиспользуются, чтения нет
            self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                                 "use_hash": True, "hash_mb": 1})
            self.assertEqual(calls[0], 0)
            # смена N=1→2: кандидаты пересчитываются, хэши с разным N не сравниваются
            self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                                 "use_hash": True, "hash_mb": 2})
            self.assertGreater(calls[0], 0)
            row = server.STORE.get_file(d1f)
            self.assertEqual(row["hash_mb"], 2)
        finally:
            server.fast_file_hash = orig

    def test_export(self):
        with server._LAST_LOCK:
            for k in server.LAST_RESULTS:
                server.LAST_RESULTS[k] = {"scan": None, "verify": None,
                                          "params": None, "stale": False}
        code, _ = self.req("GET", "/api/export?kind=file")
        self.assertEqual(code, 400)
        code, _ = self.req("GET", "/api/export?format=json")
        self.assertEqual(code, 400)

        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                             "use_hash": True, "hash_mb": 2})

        self.add_source(os.path.join(FIX, "dirs"))
        self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        # P1-03: после изменения индекса результат file стал устаревшим;
        # повторный поиск (хэши уже в кэше) даёт свежий результат
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                             "use_hash": True, "hash_mb": 2})

        # экспорт только текущей вкладки — XLSX + снимок в /config/exports
        for kind, expect_groups in (("file", ("report.pdf", "log.txt")),
                                    ("dir", ("data",))):
            code, hdr, raw = self.raw_get("/api/export?kind=" + kind)
            self.assertEqual(code, 200, raw[:200])
            self.assertIn("spreadsheetml", hdr.get("Content-Type", ""))
            self.assertIn(".xlsx", hdr.get("Content-Disposition", ""))
            sheets = server.xlsx_io.read_sheets(raw)
            self.assertEqual(len(sheets), 1)
            hdr_cells = sheets[0]["rows"][0]["cells"]
            headers = [hdr_cells[i + 1] for i in range(len(hdr_cells))]
            # «Файлов» — только в каталогах; «Примечание» — только при
            # наличии сообщений (обычный экспорт без stale/ошибок)
            self.assertEqual(headers,
                             server.move_engine.export_headers(kind, False))
            marks = server.xlsx_io.extract_marks(raw)
            self.assertIsNone(marks["error"])
            rows = marks["rows"]
            self.assertTrue(rows)
            self.assertTrue(all(r["mark"] == "" for r in rows))
            paths = [r["path"] for r in rows]
            if kind == "file":
                self.assertEqual(sum(1 for p in paths if p.endswith("report.pdf")), 3)
                self.assertEqual(sum(1 for p in paths if p.endswith("log.txt")), 2)
                self.assertFalse(any(p.endswith("x.dat") for p in paths))
            else:
                self.assertEqual(len(rows), 4)
                self.assertFalse(any(p.endswith("/sub") for p in paths))
            # снимок экспорта сохранён и связан с ID строк
            eid = rows[0]["row_id"].split(":")[0]
            snap = server.move_engine.load_snapshot(server.STORE, eid)
            self.assertEqual(snap["kind"], kind)
            self.assertEqual(len(snap["rows"]), len(rows))
            self.assertTrue(os.path.isfile(
                os.path.join(server.move_engine.exports_dir(server.STORE),
                             eid + ".json.gz")))
        code, _ = self.req("GET", "/api/export?kind=bad")
        self.assertEqual(code, 400)

    # ---- проверка актуальности найденных ----

    def test_index_verify_files(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        res = task["result"]
        groups = [{"name": g["name"],
                   "paths": [f["path"] for f in (g.get("all_files") or g["files"])]}
                  for g in res["groups"]]
        code, rep = self.req("POST", "/api/index/verify",
                             {"tab": "file", "groups": groups, "hash_mb": 1})
        self.assertEqual(code, 200, rep)
        st = {s["path"]: s for g in rep["groups"] for s in g["statuses"]}
        self.assertTrue(all(s["status"] == "ok" for s in st.values()))

        # измением диск: удалить d3, переписать d1, добавить новый report.pdf
        d1f = os.path.join(FIX, "files", "d1", "report.pdf")
        d3f = os.path.join(FIX, "files", "d3", "report.pdf")
        ident = b"R" * TWO_MB
        newf = os.path.join(FIX, "files", "new1", "report.pdf")
        try:
            os.remove(d3f)
            mk(d1f, b"Z" * TWO_MB, T + 100)
            mk(newf, ident)
            groups[0]["paths"].append(newf)
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "file", "groups": groups, "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            st = {s["path"]: s for g in rep["groups"] for s in g["statuses"]}
            self.assertEqual(st[d3f]["status"], "deleted")
            self.assertEqual(st[d1f]["status"], "changed")
            self.assertTrue(st[d1f].get("rehashed"))
            self.assertEqual(st[newf]["status"], "new")
            # индекс обновлён точечно
            self.assertIsNone(server.STORE.get_file(d3f))
            self.assertIsNotNone(server.STORE.get_file(newf))
            row = server.STORE.get_file(d1f)
            self.assertEqual(row["hash_mb"], 1)
            self.assertTrue(row["hash"])
        finally:
            mk(d1f, ident, T)
            mk(d3f, ident, T)
            shutil.rmtree(os.path.dirname(newf))

    def test_index_verify_dirs(self):
        self.add_source(os.path.join(FIX, "dirs"))
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        res = task["result"]
        groups = [{"name": g["name"],
                   "paths": [m["path"] for m in g["members"]]}
                  for g in res["groups"]]
        code, rep = self.req("POST", "/api/index/verify",
                             {"tab": "dir", "groups": groups, "hash_mb": 1})
        self.assertEqual(code, 200, rep)
        st = {s["path"]: s for g in rep["groups"] for s in g["statuses"]}
        self.assertTrue(all(s["status"] == "ok" for s in st.values()), st)

        # содержимое q1/data изменилось на диске
        q1d = os.path.join(FIX, "dirs", "q1", "data")
        q2d = os.path.join(FIX, "dirs", "q2", "data")
        newf = os.path.join(q1d, "new.txt")
        try:
            mk(newf, b"x" * 1024)
            groups = [{"name": "data", "paths": [q1d, q2d]}]
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "dir", "groups": groups, "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            st = {s["path"]: s for g in rep["groups"] for s in g["statuses"]}
            self.assertEqual(st[q1d]["status"], "changed")
            self.assertTrue(st[q1d].get("rehashed"))
            self.assertEqual(st[q2d]["status"], "ok")
            # индекс q1/data обновлён: новый файл учтён в размере
            d = server.STORE.get_dir(q1d)
            self.assertEqual(d["size"], TWO_MB + 1024)
            self.assertIn("new.txt", [e[0] for e in d["meta"]])
        finally:
            os.remove(newf)

    def test_index_verify_dir_new(self):
        self.add_source(os.path.join(FIX, "dirs"))
        self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        q1d = os.path.join(FIX, "dirs", "q1", "data")
        server.STORE.drop_path(q1d)  # имитируем утрату записи индекса
        code, rep = self.req("POST", "/api/index/verify",
                             {"tab": "dir", "groups": [{"name": "data",
                                                        "paths": [q1d]}],
                              "hash_mb": 1})
        self.assertEqual(code, 200, rep)
        s = rep["groups"][0]["statuses"][0]
        self.assertEqual(s["status"], "new")
        self.assertIsNotNone(server.STORE.get_dir(q1d))

    # ---- пауза/продолжение хэширования ----

    def test_checkpoint_store(self):
        server.STORE.save_paused("file", "scan_file", {"hash_mb": 1},
                                 {"ckpt": {"done": {"/a": "h"}, "errors": {}},
                                  "scan_result": None})
        rec = server.STORE.get_paused("file")
        self.assertEqual(rec["kind"], "scan_file")
        self.assertEqual(rec["payload"]["ckpt"], {"done": {"/a": "h"}, "errors": {}})
        server.STORE.delete_paused("file")
        self.assertIsNone(server.STORE.get_paused("file"))

    def test_settings_roundtrip(self):
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 2.5, "use_date": False,
                             "use_hash": False, "hash_mb": 7})
        # «перезапуск»: новый Store к тому же файлу
        server.STORE = server.Store(self.db)
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        s = st["settings"]
        self.assertEqual(s["file"]["min_size_mb"], 2.5)
        sh = s["shared"]
        self.assertFalse(sh["use_date"])
        self.assertFalse(sh["use_hash"])
        self.assertEqual(sh["hash_mb"], 7)

    def test_pause_resume_api(self):
        gate = threading.Event()
        orig = server.fast_file_hash

        def gated_hash(path, prefix=server.ONE_MB, check=None):
            gate.wait(10)
            return orig(path, prefix, check=check)

        server.fast_file_hash = gated_hash
        try:
            self.add_source(os.path.join(FIX, "files"))
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1, "use_date": False,
                                "use_hash": True, "hash_mb": 1})
            self.assertEqual(code, 200)
            tid = t["id"]
            # ждём фазу хэширования (воркер блокируется на первом файле)
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + tid)
                if task["phase"] == "hash":
                    break
                time.sleep(0.02)
            self.assertEqual(task["phase"], "hash")
            code, _ = self.req("POST", "/api/task/%s/pause" % tid)
            self.assertEqual(code, 200)
            gate.set()  # отпускаем воркер: он дохэширует файл и увидит паузу
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + tid)
                if task["state"] == "paused":
                    break
                time.sleep(0.02)
            self.assertEqual(task["state"], "paused")
            self.assertIsNotNone(server.STORE.get_paused("file"))
            # Продолжение: воркер подхватывает чекпоинт и дихэширует остаток
            code, _ = self.req("POST", "/api/task/%s/resume" % tid)
            self.assertEqual(code, 200)
            task = self.wait_task(tid)
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertTrue(task["result"]["hash_mode"])
            self.assertEqual({g["name"]: g["count"] for g in task["result"]["groups"]},
                             {"report.pdf": 3, "log.txt": 2})
            self.assertIsNone(server.STORE.get_paused("file"))
        finally:
            server.fast_file_hash = orig

    def test_pause_walk_phase_rejected(self):
        self.add_source(os.path.join(FIX, "files"))
        code, t = self.req("POST", "/api/scan",
                           {"kind": "file", "min_size_mb": 1, "use_date": False})
        self.assertEqual(code, 200)
        code, _ = self.req("POST", "/api/task/%s/pause" % t["id"])
        self.assertEqual(code, 409)  # фаза обхода: пауза недоступна (или задача уже готова)
        self.req("POST", "/api/task/%s" % t["id"])  # отменить/завершить

    def test_state_exposes_tasks(self):
        self.add_source(os.path.join(FIX, "files"))
        code, t = self.req("POST", "/api/scan",
                           {"kind": "file", "min_size_mb": 1, "use_date": False})
        self.assertEqual(code, 200)
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertEqual(st["tasks"]["file"]["id"], t["id"])
        self.assertIn(st["tasks"]["file"]["state"], ("running", "done"))
        self.assertIn("index", st)
        self.wait_task(t["id"])  # задача должна завершиться: H5 не допускает
        # наложения задач одного вида со следующей проверкой

    def test_new_scan_invalidates_draft(self):
        server.STORE.save_paused(
            "file", "scan_file",
            {"min_size_mb": 1, "use_date": False, "use_hash": True, "hash_mb": 1},
            {"ckpt": {"done": {"/a": "h"}, "errors": {}}, "scan_result": None})
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False})
        self.assertIsNone(server.STORE.get_paused("file"))

    def test_draft_resume_after_restart(self):
        gate = threading.Event()
        orig = server.fast_file_hash

        def gated_hash(path, prefix=server.ONE_MB, check=None):
            gate.wait(10)
            return orig(path, prefix, check=check)

        server.fast_file_hash = gated_hash
        try:
            self.add_source(os.path.join(FIX, "files"))
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1, "use_date": False,
                                "use_hash": True, "hash_mb": 1})
            self.assertEqual(code, 200)
            end = time.time() + 10
            task = None
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + t["id"])
                if task["phase"] == "hash":
                    break
                time.sleep(0.02)
            self.assertEqual(task["phase"], "hash")
            code, _ = self.req("POST", "/api/task/%s/pause" % t["id"])
            self.assertEqual(code, 200)
            gate.set()
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + t["id"])
                if task["state"] == "paused":
                    break
                time.sleep(0.02)
            self.assertEqual(task["state"], "paused")
        finally:
            server.fast_file_hash = orig

        # «перезапуск контейнера»: новый Store к тому же файлу БД
        server.STORE = server.Store(self.db)
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertIn("file", st["drafts"])
        self.assertEqual(st["drafts"]["file"]["kind"], "scan_file")
        self.assertGreaterEqual(st["drafts"]["file"]["done"], 1)

        code, t = self.req("POST", "/api/draft/file/resume")
        self.assertEqual(code, 200)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertTrue(task["result"]["hash_mode"])
        self.assertEqual({g["name"]: g["count"] for g in task["result"]["groups"]},
                         {"report.pdf": 3, "log.txt": 2})
        self.assertIsNone(server.STORE.get_paused("file"))

    # ---- каталоги ----

    def test_scan_dirs(self):
        self.add_source(os.path.join(FIX, "dirs"))
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        # C2 (эталон — «только верхний»): sub(1024) вложен в подтверждённый
        # data(3072) — схлопнут, остаётся одна группа data
        sizes = sorted(g["size"] for g in res["groups"])
        self.assertEqual(sizes, [3072, TWO_MB])
        for g in res["groups"]:
            self.assertEqual(g["count"], 2)

    def test_dirs_containment_unit(self):
        # «data» и «data/level/data», «level» и «data/level» — вложенные пары
        # одинакового размера; containment-фильтр схлопывает каждую в одну →
        # групп нет вообще (без фильтра было бы две).
        st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        server.walk_index([os.path.join(FIX, "nest", "base")], [], st,
                          threading.Event())
        self.assertEqual(server.query_dir_groups(0, False), [])

    # ---- регрессии аудита, этап 1 (C1, C2, C3, M10, H3) ----

    def test_dirs_date_nested_signature(self):
        # C1: одинаковые имя/размер и mtime верхнего каталога, но разные даты
        # вложенных файлов — НЕ дубликаты (до исправления — ложная группа);
        # после выравнивания вложенных дат — дубликаты
        c1 = os.path.join(FIX, "c1")
        a = os.path.join(c1, "A", "x", "inner.txt")
        b = os.path.join(c1, "B", "x", "inner.txt")
        data = b"D" * 1024
        try:
            mk(a, data, T - 100)
            mk(b, data, T)
            os.utime(os.path.dirname(a), (T, T))
            os.utime(os.path.dirname(b), (T, T))
            self.add_source(c1)
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": True, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 0)
            mk(a, data, T)  # даты вложенных выровнены
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": True, "use_hash": True,
                                        "hash_mb": 1, "walk": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 1)
            g = res["groups"][0]
            self.assertEqual(g["name"], "x")
            self.assertEqual(g["count"], 2)
        finally:
            shutil.rmtree(c1)

    def test_dirs_containment_after_hash(self):
        # C2: родители (p1/data, p2/data) хэш-дубликатами НЕ являются (разные
        # 0-байтовые файлы в составе), но их вложенные одноимённые каталоги —
        # идентичны. До исправления вложенные отбрасывались кандидатами и
        # настоящий дубликат терялся
        c2 = os.path.join(FIX, "c2")
        try:
            for p, z in (("p1", "zero1.bin"), ("p2", "zero2.bin")):
                mk(os.path.join(c2, p, "data", "data", "f.bin"), b"I" * TWO_MB)
                mk(os.path.join(c2, p, "data", z), b"")
            self.add_source(c2)
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 1)
            g = res["groups"][0]
            self.assertEqual(g["name"], "data")
            self.assertEqual(sorted(m["path"] for m in g["members"]),
                             sorted([os.path.join(c2, "p1", "data", "data"),
                                     os.path.join(c2, "p2", "data", "data")]))
        finally:
            shutil.rmtree(c2)

    def test_dir_hash_ancestor_invalidation(self):
        # C3: правка файла на глубине 2 — хэши предков должны инвалидироваться;
        # до исправления «Обновить индекс» оставлял предков со старым хэшем
        # и поиск выдавал их как дубликаты
        c3 = os.path.join(FIX, "c3")
        try:
            for p in ("top1", "top2"):
                mk(os.path.join(c3, p, "data", "sub", "inner", "f.bin"),
                   b"I" * TWO_MB, T)
            self.add_source(c3)
            self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                 "use_date": False, "use_hash": True, "hash_mb": 1})
            mk(os.path.join(c3, "top1", "data", "sub", "inner", "f.bin"),
               b"X" * TWO_MB, T + 1)
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1, "walk": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual({g["name"] for g in task["result"]["groups"]}, set())
            # повторный поиск по индексу — те же честные результаты
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual({g["name"] for g in task["result"]["groups"]}, set())
        finally:
            shutil.rmtree(c3)

    def test_verify_file_updates_ancestors(self):
        # M10: точечная правка файла — meta/размер родителя и агрегат
        # дедушки обновляются в индексе
        files = os.path.join(FIX, "files")
        d1f = os.path.join(files, "d1", "report.pdf")
        ident = b"R" * TWO_MB
        self.add_source(files)
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        root = server.STORE.get_dir(files)
        try:
            mk(d1f, b"Z" * (TWO_MB + 10), T + 100)
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "file", "groups": [{"name": "report.pdf",
                                                             "paths": [d1f]}],
                                  "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            s = rep["groups"][0]["statuses"][0]
            self.assertEqual(s["status"], "changed")
            self.assertTrue(s.get("rehashed"))
            d1 = os.path.join(files, "d1")
            d1n = server.STORE.get_dir(d1)
            self.assertEqual(d1n["size"], TWO_MB + 10)
            entry = [e for e in d1n["meta"] if e[0] == "report.pdf"][0]
            self.assertEqual(entry[2], TWO_MB + 10)
            self.assertEqual(entry[3], T + 100)
            rootn = server.STORE.get_dir(files)
            self.assertEqual(rootn["size"], root["size"] + 10)
        finally:
            mk(d1f, ident, T)

    def test_verify_local_walk_keeps_globals(self):
        # H3: точечная сверка не трогает глобальные метаданные обхода
        files = os.path.join(FIX, "files")
        d1f = os.path.join(files, "d1", "report.pdf")
        ident = b"R" * TWO_MB
        self.add_source(files)
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        src1 = server.STORE.get_meta("indexed_sources")
        lw1 = server.STORE.get_meta("last_walk")
        self.assertEqual(src1, [files])
        try:
            mk(d1f, b"Z" * TWO_MB, T + 100)
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "file", "groups": [{"name": "report.pdf",
                                                             "paths": [d1f]}],
                                  "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            self.assertEqual(server.STORE.get_meta("indexed_sources"), src1)
            self.assertEqual(server.STORE.get_meta("last_walk"), lw1)
        finally:
            mk(d1f, ident, T)

    def test_schema_migration_dsig(self):
        # БД старой схемы (без dirs.dsig): столбец добавляется при открытии,
        # старые строки с dsig=NULL не участвуют в use_date-группировке
        db = os.path.join(FIX, "mig.db")
        conn = sqlite3.connect(db)
        conn.execute("CREATE TABLE dirs (path TEXT PRIMARY KEY, name TEXT, "
                     "size INTEGER, count INTEGER, mtime INTEGER, meta TEXT, "
                     "hash TEXT, hash_mb INTEGER, updated REAL)")
        old = os.path.join(FIX, "old", "data")
        conn.execute("INSERT INTO dirs (path, name, size, count, mtime, meta, updated) "
                     "VALUES (?, 'data', 10, 0, ?, '[]', 0)", (old, T))
        conn.commit()
        conn.close()
        server.STORE = server.Store(db)
        cols = [r[1] for r in server.STORE.q("PRAGMA table_info(dirs)")]
        self.assertIn("dsig", cols)
        self.add_source(os.path.join(FIX, "dirs"))
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                    "use_date": True})
        self.assertEqual(task["state"], "done", task.get("error"))
        members = [m["path"] for g in task["result"]["groups"] for m in g["members"]]
        self.assertFalse(any(m.startswith(os.path.join(FIX, "old")) for m in members))

    # ---- регрессии этапа 2 (H1, H2, H4, H5, H6) ----

    def test_hash_same_second_edit(self):
        # H6: правка файла в пределах той же секунды (размер тот же) —
        # старый кэш по секундам жил, поиск выдавал ложный дубликат
        h6 = os.path.join(FIX, "h6")
        a = os.path.join(h6, "A", "f.bin")
        b = os.path.join(h6, "B", "f.bin")
        try:
            mk(a, b"R" * ONE_MB)
            mk(b, b"R" * ONE_MB)
            self.add_source(h6)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1)
            # правка в ту же секунду: содержимое иное, размер тот же, ns+1
            st0 = os.stat(a)
            mk(a, b"Q" * ONE_MB)
            os.utime(a, ns=(st0.st_atime_ns, st0.st_mtime_ns + 1))
            self.assertEqual(int(os.stat(a).st_mtime), int(st0.st_mtime))
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1, "walk": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 0,
                             task["result"]["groups"])
        finally:
            shutil.rmtree(h6)

    def test_draft_resume_validates_checkpoint(self):
        # H1: черновик старого формата (голые строки в done) + файл,
        # изменённый во время паузы — продолжение обязано дихэшировать,
        # а не доверять старому чекпоинту
        h1 = os.path.join(FIX, "h1")
        a = os.path.join(h1, "A", "f.bin")
        b = os.path.join(h1, "B", "f.bin")
        try:
            mk(a, b"R" * ONE_MB)
            mk(b, b"R" * ONE_MB)
            self.add_source(h1)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1)
            server.STORE.save_paused(
                "file", "scan_file",
                {"min_size_mb": 0, "use_date": False, "use_hash": True,
                 "hash_mb": 1},
                {"ckpt": {"done": {a: "oldhash", b: "oldhash"},
                          "errors": {}},
                 "scan_result": None})
            # файл изменён во время «паузы»; индекс об изменении узнал
            st0 = os.stat(a)
            mk(a, b"Q" * ONE_MB)
            os.utime(a, ns=(st0.st_atime_ns, st0.st_mtime_ns + 1))
            lw = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            server.walk_index([h1], [], lw, threading.Event())
            code, t = self.req("POST", "/api/draft/file/resume")
            self.assertEqual(code, 200, t)
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 0,
                             task["result"]["groups"])
        finally:
            shutil.rmtree(h1)

    def test_ckpt_done_stamp_validation(self):
        # H1 (юнит): _clean_ckpt_done оставляет только записи, чьё
        # состояние совпадает с текущим индексом
        files = os.path.join(FIX, "files")
        self.add_source(files)
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False})
        p = os.path.join(files, "d1", "report.pdf")
        row = server.STORE.get_file(p)
        good = ["h1", [row["size"], row["mtime_ns"]]]
        raw = {p: good,
               os.path.join(files, "d2", "report.pdf"):
                   ["h2", [row["size"], row["mtime_ns"] - 1]],
               "/gone": "old-string"}
        self.assertEqual(server._clean_ckpt_done(raw, "file"), {p: good})

    def test_index_verify_dirs_recursive(self):
        # H2: правка файла во вложенном каталоге (размер тот же, иное
        # время) — старая сверка смотрела только верхний уровень и давала «ok»
        dirs = os.path.join(FIX, "dirs")
        p1 = os.path.join(dirs, "p1", "data")
        p2 = os.path.join(dirs, "p2", "data")
        b1 = os.path.join(p1, "sub", "b.txt")
        self.add_source(dirs)
        self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        mk(b1, b"b" * 1024, T + 50)  # то же содержимое и размер, новая дата
        try:
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "dir",
                                  "groups": [{"name": "data",
                                              "paths": [p1, p2]}],
                                  "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            st = {s["path"]: s for g in rep["groups"] for s in g["statuses"]}
            self.assertEqual(st[p1]["status"], "changed")
            self.assertTrue(st[p1].get("rehashed"))
            self.assertEqual(st[p2]["status"], "ok")
            row = server.STORE.get_file(b1)
            self.assertEqual(row["mtime_ns"], (T + 50) * 10 ** 9)
        finally:
            mk(b1, b"b" * 1024, T)

    def test_unreadable_dir_keeps_index(self):
        # H4: недоступный каталог при обходе — запись индекса (meta, hash)
        # не перезаписывается пустым
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            self.skipTest("root игнорирует chmod 000")
        h4 = os.path.join(FIX, "h4")
        lock = os.path.join(h4, "lock")
        try:
            mk(os.path.join(lock, "f.bin"), b"R" * TWO_MB)
            self.add_source(h4)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            before = server.STORE.get_dir(lock)
            os.chmod(lock, 0o000)
            try:
                task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                            "use_date": False, "use_hash": True,
                                            "hash_mb": 1, "walk": True})
                self.assertEqual(task["state"], "done", task.get("error"))
                paths = [i["path"] for i in task["result"]["inaccessible"]]
                self.assertIn(lock, paths)
                after = server.STORE.get_dir(lock)
                self.assertEqual(after["meta"], before["meta"])
                self.assertEqual(after["hash"], before["hash"])
            finally:
                os.chmod(lock, 0o755)
        finally:
            shutil.rmtree(h4)

    def test_index_ops_blocked_during_task(self):
        # H5: пока идёт хэш-поиск, операции над индексом блокируются (409)
        from urllib.parse import quote
        entered = threading.Event()
        gate = threading.Event()
        orig = server.fast_file_hash

        def gated_hash(path, prefix=server.ONE_MB, check=None):
            entered.set()
            gate.wait(10)
            return orig(path, prefix, check=check)

        server.fast_file_hash = gated_hash
        files = os.path.join(FIX, "files")
        try:
            self.add_source(files)
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1,
                                "use_date": False, "use_hash": True,
                                "hash_mb": 1})
            self.assertEqual(code, 200)
            self.assertTrue(entered.wait(10))
            code, b = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1,
                                "use_date": False})
            self.assertEqual(code, 409, b)
            code, b = self.req("POST", "/api/index/verify",
                               {"tab": "file",
                                "groups": [{"name": "x", "paths": []}],
                                "hash_mb": 1})
            self.assertEqual(code, 409, b)
            code, b = self.req("POST", "/api/index/delete")
            self.assertEqual(code, 409, b)
            code, b = self.req("DELETE", "/api/sources?path="
                               + quote(files, safe=""))
            self.assertEqual(code, 409, b)
            gate.set()
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "file", "groups": [], "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            code, b = self.req("DELETE", "/api/sources?path="
                               + quote(files, safe=""))
            self.assertEqual(code, 200, b)
            self.assertTrue(b["removed"])
        finally:
            gate.set()
            server.fast_file_hash = orig

    # ---- регрессии этапа 3 (M1, M2, M5, M7, M8, M11, M12) ----

    def test_mutators_commit(self):
        # M1: каждая мутация индекса долговечна сама по себе —
        # проверка новым соединением к той же БД («перезапуск»)
        files = os.path.join(FIX, "files")
        d1 = os.path.join(files, "d1")
        d1f = os.path.join(d1, "report.pdf")
        self.add_source(files)
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False})
        server.STORE.set_file_hash(d1f, "h1", 1, time.time())
        server.STORE.set_dir_agg(d1, 42, 7)
        s2 = server.Store(self.db)
        self.assertEqual(s2.get_file(d1f)["hash"], "h1")
        self.assertEqual(s2.get_dir(d1)["size"], 42)
        server.STORE.set_dir_hash(d1, "dh", 1, time.time())
        self.assertEqual(server.Store(self.db).get_dir(d1)["hash"], "dh")
        server.STORE.delete_file(d1f)
        self.assertIsNone(server.Store(self.db).get_file(d1f))

    def test_settings_shared_single_key(self):
        # M2: глобальные настройки — один ключ "shared" (последняя запись
        # побеждает), порог — по вкладке; старые расхождения невозможны
        files = os.path.join(FIX, "files")
        self.add_source(files)
        self.start_and_wait({"kind": "file", "min_size_mb": 2, "use_date": True,
                             "use_hash": False, "hash_mb": 3})
        self.start_and_wait({"kind": "dir", "min_size_mb": 5, "use_date": True,
                             "use_hash": True, "hash_mb": 4})
        server.STORE = server.Store(self.db)  # «перезапуск»
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        sh = st["settings"]["shared"]
        self.assertEqual(sh["hash_mb"], 4)
        self.assertTrue(sh["use_hash"])
        self.assertEqual(st["settings"]["file"]["min_size_mb"], 2)
        self.assertEqual(st["settings"]["dir"]["min_size_mb"], 5)

    def test_invalid_inputs_rejected(self):
        # M7: не-объектный JSON и неконечные числа — 400, а не 500
        files = os.path.join(FIX, "files")
        self.add_source(files)
        for bad in ([], "x", 5):
            code, b = self.req("POST", "/api/scan", bad)
            self.assertEqual(code, 400, (bad, b))
        code, b = self.req("POST", "/api/scan",
                           {"kind": "file", "min_size_mb": float("inf")})
        self.assertEqual(code, 400, b)
        code, b = self.req("POST", "/api/scan",
                           {"kind": "file", "min_size_mb": float("nan")})
        self.assertEqual(code, 400, b)
        code, b = self.req("POST", "/api/index/verify",
                           {"tab": "file", "groups": [], "hash_mb": "x"})
        self.assertEqual(code, 400, b)
        code, b = self.req("POST", "/api/index/verify",
                           {"tab": "file", "groups": [], "hash_mb": 0})
        self.assertEqual(code, 400, b)
        code, b = self.req("POST", "/api/index/verify",
                           {"tab": "file", "groups": [], "hash_mb": 1})
        self.assertEqual(code, 200, b)
        # повреждённый черновик не роняет /api/state
        server.STORE.save_paused("file", "scan_file", {}, {"ckpt": 5})
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertEqual(st["drafts"]["file"]["done"], 0)
        # ревью: resume повреждённого черновика — 409, а не 500;
        # ckpt не-словарь при валидных params → хэширование заново
        server.STORE.save_paused("file", "scan_file", [], {"ckpt": 5})
        code, b = self.req("POST", "/api/draft/file/resume")
        self.assertEqual(code, 409, b)
        server.STORE.save_paused(
            "file", "scan_file",
            {"min_size_mb": 0, "use_date": False, "use_hash": True, "hash_mb": 1},
            {"ckpt": 5})
        code, b = self.req("POST", "/api/draft/file/resume")
        self.assertEqual(code, 200, b)
        task = self.wait_task(b["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertIsNone(server.STORE.get_paused("file"))  # черновик удалён

    def test_sources_symlink_overlap_rejected(self):
        # M8: тот же реальный каталог через симлинк не принимается повторно
        m8 = os.path.join(FIX, "m8")
        real = os.path.join(m8, "real")
        mk(os.path.join(real, "sub", "f.bin"), b"Z" * 1024)
        os.symlink(real, os.path.join(m8, "link"))
        code, b = self.req("POST", "/api/sources", {"path": real})
        self.assertEqual(code, 200, b)
        code, b = self.req("POST", "/api/sources",
                           {"path": os.path.join(m8, "link")})
        self.assertEqual(code, 400, b)
        # вложенность через симлинк (лексически не вложено) — тоже
        code, b = self.req("POST", "/api/sources",
                           {"path": os.path.join(m8, "link", "sub")})
        self.assertEqual(code, 400, b)
        # лексическая вложенность допустима (обход защищает entered)
        code, b = self.req("POST", "/api/sources",
                           {"path": os.path.join(real, "sub")})
        self.assertEqual(code, 200, b)

    def test_index_delete_clears_drafts(self):
        # M11: «Удалить индекс» очищает и черновики пауз
        server.STORE.save_paused("file", "scan_file", {},
                                 {"ckpt": {"done": {}, "errors": {}}})
        code, b = self.req("POST", "/api/index/delete")
        self.assertEqual(code, 200, b)
        self.assertIsNone(server.STORE.get_paused("file"))
        code, st = self.req("GET", "/api/state")
        self.assertEqual(st["drafts"], {})

    def test_dir_hash_late_exclude(self):
        # M5: исключение, добавленное после индексации (без переобхода),
        # учитывается хэшем каталога — старым кодом t1/data совпадал с t2/data
        m5 = os.path.join(FIX, "m5")
        for p in ("t1", "t2"):
            mk(os.path.join(m5, p, "data", "keep.bin"), b"I" * TWO_MB)
            mk(os.path.join(m5, p, "data", "junk", "drop.bin"), b"I" * TWO_MB)
        self.add_source(m5)
        self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False,
                             "use_hash": True, "hash_mb": 1})
        code, b = self.req("POST", "/api/excludes",
                           {"path": os.path.join(m5, "t1", "data", "junk")})
        self.assertEqual(code, 200, b)
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                    "use_date": False, "use_hash": True,
                                    "hash_mb": 1})
        self.assertEqual(task["state"], "done", task.get("error"))
        # t1/data теперь хэшируется без junk → с t2/data не совпадает
        self.assertEqual(task["result"]["group_count"], 0,
                         task["result"]["groups"])

    def test_dir_hash_resume_after_exclude(self):
        # ревью M5: исключение, добавленное во время паузы (задача не
        # running — POST разрешён), а затем resume: кэш хэшей сброшен
        # (clear_dir_hashes) и excluder применён при пересчёте — иначе
        # возобновление вернуло бы старый хэш с исключённым мусором
        m5b = os.path.join(FIX, "m5b")
        mk(os.path.join(m5b, "t1", "data", "keep.bin"), b"I" * TWO_MB)
        mk(os.path.join(m5b, "t1", "data", "junk", "drop.bin"), b"")
        mk(os.path.join(m5b, "t2", "data", "keep.bin"), b"I" * TWO_MB)
        self.add_source(m5b)
        body = {"kind": "dir", "min_size_mb": 0, "use_date": False,
                "use_hash": True, "hash_mb": 1}
        task = self.start_and_wait(body)
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 0,  # хэши с junk
                         task["result"]["groups"])
        # «пауза»: черновик с пустым ckpt; исключение добавлено после
        params = {"min_size_mb": 0, "use_date": False, "use_hash": True,
                  "hash_mb": 1}
        server.STORE.save_paused("dir", "scan_dir", params,
                                 {"ckpt": {"done": {}, "errors": {}}})
        code, b = self.req("POST", "/api/excludes",
                           {"path": os.path.join(m5b, "t1", "data", "junk")})
        self.assertEqual(code, 200, b)
        code, b = self.req("POST", "/api/draft/dir/resume")
        self.assertEqual(code, 200, b)
        task = self.wait_task(b["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 1,
                         task["result"]["groups"])

    def test_dir_hash_unambiguous_names(self):
        # M12: \t и \n в именах больше не делают строки хэша
        # неоднозначными (старый формат склеивал два разных поддерева)
        m12 = os.path.join(FIX, "m12")
        h_empty = hashlib.sha256(b"").hexdigest()
        ta = os.path.join(m12, "a", "x")
        tb = os.path.join(m12, "b", "x")
        mk(os.path.join(ta, "a"), b"")
        mk(os.path.join(ta, "b"), b"")
        mk(os.path.join(tb, "a\t0\t%s\nb" % h_empty), b"")
        lw = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        server.walk_index([m12], [], lw, threading.Event())
        st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        cancel = threading.Event()
        ha = server.ensure_dir_hash(ta, 1, st, cancel)
        hb = server.ensure_dir_hash(tb, 1, st, cancel)
        self.assertNotEqual(ha, hb)
        # ревью (аналог M12): dsig защищён так же — имя потомка,
        # встроенное в строку, не склеивает подписи двух поддеревьев
        tc = os.path.join(m12, "c", "x")
        mk(os.path.join(tc, "a\tf\t%d\nb" % T), b"")
        lw2 = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        server.walk_index([m12], [], lw2, threading.Event())
        da = server.STORE.q("SELECT dsig FROM dirs WHERE path = ?", (ta,))[0][0]
        dc = server.STORE.q("SELECT dsig FROM dirs WHERE path = ?", (tc,))[0][0]
        self.assertNotEqual(da, dc)

    # ---- регрессии этапа 4 (M6, M9, L3, L6) ----

    def test_unsupported_method_json_405(self):
        # L3: единый JSON-ответ на неподдерживаемые методы (не HTML 501)
        r = urllib.request.Request(self.base + "/api/scan", data=b"{}",
                                   method="PUT")
        try:
            with urllib.request.urlopen(r, timeout=10) as resp:
                code, body = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            code, body = e.code, e.read()
        self.assertEqual(code, 405)
        self.assertIn("error", json.loads(body.decode("utf-8")))
        code, b = self.req("GET", "/api/scan")  # POST-only эндпоинт: 405, не 404
        self.assertEqual(code, 405, b)

    def test_group_errors_once(self):
        # L6: ошибки группы прикрепляются один раз — к первой хэш-корзине
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            self.skipTest("root игнорирует chmod 000")
        m6 = os.path.join(FIX, "m6e")
        paths = {}
        for tag, data in (("A", b"R" * ONE_MB), ("B", b"R" * ONE_MB),
                          ("C", b"S" * ONE_MB), ("D", b"S" * ONE_MB),
                          ("E", b"R" * ONE_MB)):
            p = os.path.join(m6, tag, "f.bin")
            mk(p, data)
            paths[tag] = p
        os.chmod(paths["E"], 0o000)
        try:
            self.add_source(m6)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 2)  # корзины A,B и C,D
            with_err = [g for g in res["groups"] if g["errors"]]
            self.assertEqual(len(with_err), 1)
            self.assertEqual([e["path"] for e in with_err[0]["errors"]],
                             [paths["E"]])
        finally:
            os.chmod(paths["E"], 0o755)
            shutil.rmtree(m6)

    def test_sweep_dir_many_children(self):
        # M6: десятки тысяч непосредственных детей — лимит параметров
        # SQLite на «NOT IN (?,…)» не должен ломать обход
        d = os.path.join(FIX, "sweep")
        n = 33000
        paths = [os.path.join(d, "f%05d.bin" % i) for i in range(n)]
        with server.STORE._lock, server.STORE._conn:
            server.STORE._conn.executemany(
                "INSERT OR REPLACE INTO files (path, name, size, mtime, "
                "mtime_ns, updated, parent_path) VALUES (?,?,?,?,?,?,?)",
                [(p, os.path.basename(p), 1, T, T * 10 ** 9, 0.0, d)
                 for p in paths])
        total = len(server.STORE.q("SELECT path FROM files"))
        server.STORE.sweep_dir(d, paths, [])  # все встречены — не удаляем ничего
        self.assertEqual(len(server.STORE.q("SELECT path FROM files")), total)
        server.STORE.sweep_dir(d, paths[:100], [])
        left = len(server.STORE.q("SELECT path FROM files"))
        self.assertEqual(total - left, n - 100)

    def test_drop_subtree_deep(self):
        # M6: глубокая вложенность — drop_subtree не переполняет стек
        d = os.path.join(FIX, "deep")
        chain = d
        rows = []
        for i in range(1200):
            parent = chain
            chain = os.path.join(chain, "l%d" % i)
            rows.append((chain, "l%d" % i, T, "[]", 0.0, parent))
        with server.STORE._lock, server.STORE._conn:
            server.STORE._conn.executemany(
                "INSERT OR REPLACE INTO dirs (path, name, mtime, meta, "
                "updated, parent_path) VALUES (?,?,?,?,?,?)", rows)
        server.STORE.sweep_dir(d, [], [])
        left = len(server.STORE.q(
            "SELECT path FROM dirs WHERE path = ? OR path LIKE ?",
            (d, d + "/%")))
        self.assertEqual(left, 0)

    def test_schema_user_version(self):
        # M9: версия схемы фиксируется в БД (текущая — 2: backfill nsig)
        db = os.path.join(FIX, "uv.db")
        s = server.Store(db)
        self.assertEqual(s.q("PRAGMA user_version")[0][0],
                         server.SCHEMA_VERSION)
        # производительность: WAL + synchronous=NORMAL (fsync не на
        # каждый коммит — обход тысяч файлов не должен занимать минуты)
        self.assertEqual(s.q("PRAGMA journal_mode")[0][0].lower(), "wal")
        self.assertEqual(s.q("PRAGMA synchronous")[0][0], 1)

    # ---- регрессии ревью (стражи resume, dsig×исключения, C2 между
    # корзинами, sweep_dir с корнем, keep-alive после 405) ----

    def test_excludes_change_forces_rewalk_dsig(self):
        # ревью M5: dsig зависит от списка исключений — при его смене
        # обход принудителен, иначе дубликаты каталогов с галочкой даты
        # пропускаются до «Обновить индекс»
        m = os.path.join(FIX, "ex2")
        mk(os.path.join(m, "t1", "data", "keep.bin"), b"I" * TWO_MB)
        mk(os.path.join(m, "t1", "data", "junk", "drop.bin"), b"I" * TWO_MB)
        mk(os.path.join(m, "t2", "data", "keep.bin"), b"I" * TWO_MB)
        self.add_source(m)
        body = {"kind": "dir", "min_size_mb": 0, "use_date": True,
                "use_hash": False}
        task = self.start_and_wait(body)
        self.assertEqual(task["result"]["group_count"], 0,  # dsig/размер с junk
                         task["result"]["groups"])
        code, b = self.req("POST", "/api/excludes",
                           {"path": os.path.join(m, "t1", "data", "junk")})
        self.assertEqual(code, 200, b)
        task = self.start_and_wait(body)
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 1,
                         task["result"]["groups"])

    def test_dir_containment_cross_bucket(self):
        # ревью C2: вложенный дубликат схлопывается, даже если верхний
        # подтвердился в другой корзине (эталон — «только верхний»)
        m = os.path.join(FIX, "xbucket")
        for p in ("p1", "p2"):
            mk(os.path.join(m, p, "data", "f.bin"), b"A" * ONE_MB)
            mk(os.path.join(m, p, "data", "inner", "g.bin"), b"B" * ONE_MB)
        self.add_source(m)
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                    "use_date": False, "use_hash": True,
                                    "hash_mb": 1})
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        self.assertEqual(res["group_count"], 1, res["groups"])
        self.assertEqual([g["name"] for g in res["groups"]], ["data"])
        # быстрый режим — то же схлопывание между группами
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                    "use_date": False, "use_hash": False})
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 1,
                         task["result"]["groups"])

    def test_sweep_dir_root(self):
        # ревью: источник «/» — префикс «//» не матчил детей, строки
        # в корне копились навсегда (ложные дубликаты)
        with server.STORE._lock, server.STORE._conn:
            server.STORE._conn.executemany(
                "INSERT OR REPLACE INTO files (path, name, size, mtime, "
                "mtime_ns, updated, parent_path) VALUES (?,?,?,?,?,?,?)",
                [("/old1.bin", "old1.bin", 1, T, T * 10 ** 9, 0.0, "/"),
                 ("/old2.bin", "old2.bin", 1, T, T * 10 ** 9, 0.0, "/"),
                 ("/deep/a.bin", "a.bin", 1, T, T * 10 ** 9, 0.0, "/deep")])
            server.STORE._conn.execute(
                "INSERT OR REPLACE INTO dirs (path, name, mtime, meta, "
                "updated, parent_path) VALUES (?,?,?,?,?,?)",
                ("/olddir", "olddir", T, "[]", 0.0, "/"))
        removed = server.STORE.sweep_dir("/", [], [])
        self.assertEqual(removed, 2)
        files = sorted(r[0] for r in server.STORE.q("SELECT path FROM files"))
        self.assertEqual(files, ["/deep/a.bin"])  # не прямой ребёнок — не тронут
        dirs = server.STORE.q("SELECT path FROM dirs WHERE path LIKE '/%'")
        self.assertEqual([r[0] for r in dirs], [])  # /olddir со поддеревом

    def test_keepalive_after_405(self):
        # ревью: 405 без дренажа тела портит следующий запрос на том же
        # keep-alive-соединении
        import http.client
        port = int(self.base.rsplit(":", 1)[1])
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        conn.request("PUT", "/api/scan", body=b"x" * 32,
                     headers={"Content-Type": "application/json"})
        r = conn.getresponse()
        r.read()
        self.assertEqual(r.status, 405)
        conn.request("GET", "/api/state")
        r2 = conn.getresponse()
        body2 = r2.read()
        self.assertEqual(r2.status, 200)
        json.loads(body2.decode("utf-8"))
        conn.close()

    # ---- отмена и хранилище ----

    def test_cancel_unit(self):
        st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(server.Cancelled):
            server.walk_index([FIX], [], st, cancel)

    def test_worker_incomplete_flag(self):
        # _worker: сбой в фазе обхода помечает индекс неполным;
        # в фазе хэширования — нет (обход к тому моменту завершён)
        def run(phase, exc):
            t = {"id": "t", "kind": "scan_file", "state": "running", "phase": phase,
                 "params": {}}

            def fn(task):
                raise exc

            server._worker(fn, t)
            return t

        server.STORE.set_meta("walk_incomplete", 0)
        t = run("walk", server.Cancelled())
        self.assertEqual(t["state"], "cancelled")
        self.assertTrue(server.STORE.get_meta("walk_incomplete"))
        server.STORE.set_meta("walk_incomplete", 0)
        t = run("hash", server.Cancelled())
        self.assertEqual(t["state"], "cancelled")
        self.assertFalse(server.STORE.get_meta("walk_incomplete"))
        server.STORE.set_meta("walk_incomplete", 0)
        t = run("walk", RuntimeError("boom"))
        self.assertEqual(t["state"], "error")
        self.assertTrue(server.STORE.get_meta("walk_incomplete"))

    def test_cancel_walk_marks_incomplete(self):
        # отмена в фазе обхода: индекс помечен неполным, следующий скан
        # достраивает его и снимает пометку
        self.add_source(os.path.join(FIX, "files"))
        gate = threading.Event()
        proceed = threading.Event()
        orig = server.STORE.upsert_dir

        def gated_upsert(*a, **kw):
            if not gate.is_set():
                gate.set()        # сигнал тесту: обход идёт
                proceed.wait(10)  # держим воркер внутри обхода до отмены
            return orig(*a, **kw)

        server.STORE.upsert_dir = gated_upsert
        try:
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1, "use_date": False})
            self.assertEqual(code, 200)
            tid = t["id"]
            self.assertTrue(gate.wait(10), "обход не стартовал")
            code, _ = self.req("POST", "/api/task/%s" % tid)
            self.assertEqual(code, 200)
            proceed.set()
            task = self.wait_task(tid)
            self.assertEqual(task["state"], "cancelled")
            self.assertEqual(task["phase"], "walk")
            self.assertTrue(server.STORE.get_meta("walk_incomplete"))
            code, st = self.req("GET", "/api/state")
            self.assertTrue(st["index"]["walk_incomplete"])
            # следующий скан достраивает индекс и снимает пометку
            task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertFalse(server.STORE.get_meta("walk_incomplete"))
            code, st = self.req("GET", "/api/state")
            self.assertFalse(st["index"]["walk_incomplete"])
        finally:
            server.STORE.upsert_dir = orig

    def test_walk_incomplete_forces_walk(self):
        # флаг неполного индекса сам по себе включает обход следующего скана
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False})
        self.assertEqual(task["state"], "done", task.get("error"))
        # без флага обход не нужен: индекс полон, источники не менялись
        code, t = self.req("POST", "/api/scan",
                           {"kind": "file", "min_size_mb": 1, "use_date": False})
        self.assertEqual(code, 200)
        _, task = self.req("GET", "/api/task/" + t["id"])
        self.assertFalse(task["params"]["walk"])
        self.wait_task(t["id"])
        # помечаем индекс неполным — обход включается принудительно
        server.STORE.set_meta("walk_incomplete", 1)
        code, t = self.req("POST", "/api/scan",
                           {"kind": "file", "min_size_mb": 1, "use_date": False})
        self.assertEqual(code, 200)
        _, task = self.req("GET", "/api/task/" + t["id"])
        self.assertTrue(task["params"]["walk"])
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertFalse(server.STORE.get_meta("walk_incomplete"))

    def test_cancel_hash_phase_keeps_complete(self):
        # отмена в фазе хэширования индекс не помечает: обход уже завершён
        gate = threading.Event()
        proceed = threading.Event()
        orig = server.fast_file_hash

        def gated_hash(path, prefix=server.ONE_MB, check=None):
            gate.set()
            proceed.wait(10)
            return orig(path, prefix, check=check)

        server.fast_file_hash = gated_hash
        try:
            self.add_source(os.path.join(FIX, "files"))
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1, "use_date": False,
                                "use_hash": True, "hash_mb": 1})
            self.assertEqual(code, 200)
            tid = t["id"]
            self.assertTrue(gate.wait(10), "хэширование не стартовало")
            code, _ = self.req("POST", "/api/task/%s" % tid)
            self.assertEqual(code, 200)
            proceed.set()
            task = self.wait_task(tid)
            self.assertEqual(task["state"], "cancelled")
            self.assertFalse(server.STORE.get_meta("walk_incomplete"))
            code, st = self.req("GET", "/api/state")
            self.assertFalse(st["index"]["walk_incomplete"])
        finally:
            server.fast_file_hash = orig

    def test_persistence(self):
        db = os.path.join(FIX, "persist.db")
        server.STORE = server.Store(db)
        d = os.path.join(FIX, "files", "d1")
        code, _ = self.req("POST", "/api/sources", {"path": d})
        self.assertEqual(code, 200)
        # «перезапуск»: новый Store к тому же файлу
        server.STORE = server.Store(db)
        code, st = self.req("GET", "/api/state")
        self.assertIn(d, st["sources"])
        self.assertTrue(st["db_persistent"])

    def test_db_fallback(self):
        # путь, где каталог создать нельзя (блок-файл) → режим «в памяти»
        store = server.Store(os.path.join(FIX, "blocker", "dedup.db"))
        self.assertFalse(store.persistent)
        store.add("sources", "/tmp-x")
        self.assertEqual(store.list("sources"), ["/tmp-x"])
        store.remove("sources", "/tmp-x")
        self.assertEqual(store.list("sources"), [])


    # ---- «Игнорировать имена папок» (nsig): группировка без имени корня ----

    def test_dirs_ignore_names_renamed_root(self):
        # переименованный корень при идентичных внутренностях: быстрый ключ
        # (подпись вложенных элементов) не содержит имени корня — пара найдена;
        # без галочки именованный ключ её не находит
        m = os.path.join(FIX, "ign")
        a = b"a" * 2048
        b = b"b" * 1024
        for root in ("Париж 2026", "Путешествие 2026 в Париж"):
            mk(os.path.join(m, root, "data", "a.txt"), a)
            mk(os.path.join(m, root, "data", "sub", "b.txt"), b)
        self.add_source(m)
        body = {"kind": "dir", "min_size_mb": 0, "use_date": False,
                "ignore_names": True}
        task = self.start_and_wait(body)
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        # C2: вложенные data/sub схлопнуты в верхний дубликат — одна группа
        self.assertEqual(res["group_count"], 1, res["groups"])
        g = res["groups"][0]
        self.assertEqual(g["count"], 2)
        self.assertEqual(sorted(x["path"] for x in g["members"]),
                         sorted([os.path.join(m, "Париж 2026"),
                                 os.path.join(m, "Путешествие 2026 в Париж")]))
        # галочка сохранена с настройкой вкладки
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertTrue(st["settings"]["dir"]["ignore_names"])
        # дата ВКЛ — тот же безымянный ключ по dsig (даты вложенных выровнены)
        task = self.start_and_wait(dict(body, use_date=True))
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 1,
                         task["result"]["groups"])
        # без галочки — именованный ключ: корни с разными именами не группа,
        # видны только одноимённые вложенные (data); sub схлопнут в data (C2)
        task = self.start_and_wait(dict(body, ignore_names=False))
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual([g["name"] for g in task["result"]["groups"]], ["data"])

    def test_dirs_ignore_names_false_totals(self):
        # тоталы (размер+число файлов) — НЕ ключ: деревья с равным тоталом и
        # разными именами вложенных не склеиваются (nsig содержит имена и размеры)
        m = os.path.join(FIX, "ftot")
        mk(os.path.join(m, "A", "x.txt"), b"x" * 1024)
        mk(os.path.join(m, "A", "y.txt"), b"y" * 2048)
        mk(os.path.join(m, "B", "p.txt"), b"p" * 2048)
        mk(os.path.join(m, "B", "q.txt"), b"q" * 1024)
        self.add_source(m)
        body = {"kind": "dir", "min_size_mb": 0, "use_date": False,
                "ignore_names": True}
        task = self.start_and_wait(body)
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 0, task["result"]["groups"])
        # дата ВКЛ — dsig тоже содержит имена → групп нет
        task = self.start_and_wait(dict(body, use_date=True))
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 0, task["result"]["groups"])

    def test_dirs_ignore_names_hash_confirms(self):
        # существующий хэш-путь подтверждает/отвергает безымянные группы:
        # одинаковые имя+размер внутри, разное содержимое — отвергнуты;
        # после выравнивания содержимого — подтверждены (в группе есть хэш)
        m = os.path.join(FIX, "ignh")
        mk(os.path.join(m, "A", "f.bin"), b"R" * TWO_MB)
        mk(os.path.join(m, "B", "f.bin"), b"S" * TWO_MB)
        self.add_source(m)
        body = {"kind": "dir", "min_size_mb": 0, "use_date": False,
                "ignore_names": True, "use_hash": True, "hash_mb": 1}
        task = self.start_and_wait(body)
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["group_count"], 0, task["result"]["groups"])
        # mtime смещён — иначе правка в ту же секунду не инвалидирует хэш (H6)
        mk(os.path.join(m, "B", "f.bin"), b"R" * TWO_MB, T + 1)
        task = self.start_and_wait(dict(body, walk=True))
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        self.assertEqual(res["group_count"], 1, res["groups"])
        g = res["groups"][0]
        self.assertTrue(g.get("hash"))
        self.assertEqual(sorted(x["path"] for x in g["members"]),
                         sorted([os.path.join(m, "A"), os.path.join(m, "B")]))

    def test_nsig_backfill_migration(self):
        # БД старой схемы (без dsig/nsig): столбцы добавляются, nsig дособирается
        # один раз из meta без обращения к диску; гейт user_version — повторного
        # бэкфилла при следующих стартах нет
        db = os.path.join(FIX, "mig2.db")
        conn = sqlite3.connect(db)
        conn.execute("CREATE TABLE dirs (path TEXT PRIMARY KEY, name TEXT, "
                     "size INTEGER, count INTEGER, mtime INTEGER, meta TEXT, "
                     "hash TEXT, hash_mb INTEGER, updated REAL)")
        meta = json.dumps([["data", "d", 0, T], ["f.txt", "f", 10, T]])
        leaf = json.dumps([["f.txt", "f", 10, T]])
        for p in ("/x/A", "/x/B"):
            conn.execute("INSERT INTO dirs (path, name, size, count, mtime, "
                         "meta, updated) VALUES (?, ?, 10, 1, ?, ?, 0)",
                         (p, os.path.basename(p), T, meta))
            conn.execute("INSERT INTO dirs (path, name, size, count, mtime, "
                         "meta, updated) VALUES (?, ?, 10, 0, ?, ?, 0)",
                         (p + "/data", "data", T, leaf))
        conn.commit()
        conn.close()
        server.STORE = server.Store(db)
        self.assertEqual(server.STORE.q("PRAGMA user_version")[0][0],
                         server.SCHEMA_VERSION)
        sigs = dict(server.STORE.q("SELECT path, nsig FROM dirs"))
        self.assertIsNotNone(sigs["/x/A"])
        # meta совпадают → подписи совпадают: пара найдена без обхода диска
        self.assertEqual(sigs["/x/A"], sigs["/x/B"])
        groups = server.query_dir_groups(0, False, ignore_names=True)
        self.assertEqual(len(groups), 1)
        self.assertEqual(len(groups[0][1]), 2)
        # гейт: user_version=2 и NULL nsig — бэкфилл НЕ выполняется
        db2 = os.path.join(FIX, "mig3.db")
        conn = sqlite3.connect(db2)
        conn.execute("CREATE TABLE dirs (path TEXT PRIMARY KEY, name TEXT, "
                     "size INTEGER, count INTEGER, mtime INTEGER, meta TEXT, "
                     "hash TEXT, hash_mb INTEGER, updated REAL, dsig TEXT, "
                     "nsig TEXT)")
        conn.execute("INSERT INTO dirs (path, name, size, count, mtime, meta, "
                     "updated) VALUES ('/y/A', 'A', 10, 0, ?, ?, 0)", (T, meta))
        conn.execute("PRAGMA user_version = 2")
        conn.commit()
        conn.close()
        s2 = server.Store(db2)
        self.assertIsNone(s2.q("SELECT nsig FROM dirs WHERE path = '/y/A'")[0][0])

    def test_nsig_invalidation_ancestors(self):
        # invalidate_ancestors сбрасывает nsig вместе с hash/dsig: иначе
        # старая подпись предка склеивала бы изменённое поддерево
        m = os.path.join(FIX, "ninv")
        f = os.path.join(m, "p1", "data", "f.bin")
        mk(f, b"I" * 1024)
        self.add_source(m)
        self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        p = os.path.join(m, "p1")
        row = server.STORE.q("SELECT nsig, dsig, hash FROM dirs WHERE path = ?", (p,))
        self.assertEqual(len(row), 1)
        self.assertIsNotNone(row[0][0])
        server.STORE.invalidate_ancestors(f)
        row = server.STORE.q("SELECT nsig, dsig, hash FROM dirs WHERE path = ?", (p,))
        self.assertEqual(row[0], (None, None, None))


    # ---- батч 1: регрессии аудита 1da054e ----

    def test_c1_incomplete_subdir_not_confirmed(self):
        # C1: поддерево не прочитано (нет доступа) — группы дубликатов в
        # источнике не подтверждаются; после починки подтверждается
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            self.skipTest("root игнорирует chmod 000")
        c1 = os.path.join(FIX, "c1sub")
        try:
            ident = b"C" * TWO_MB
            for d in ("a", "b", "c"):
                mk(os.path.join(c1, d, "report.pdf"), ident)
            os.chmod(os.path.join(c1, "c"), 0o000)
            self.add_source(c1)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 0, res["groups"])
            self.assertEqual(res["files_total"], 0)
            self.assertEqual(res["wasted_bytes"], 0)
            self.assertEqual(len(res["incomplete_groups"]), 1,
                             res["incomplete_groups"])
            self.assertEqual(res["incomplete_groups"][0]["name"], "report.pdf")
            self.assertEqual(res["incomplete_groups"][0]["count"], 2)
            self.assertEqual([i["path"] for i in res["inaccessible"]],
                             [os.path.join(c1, "c")])
            # read_ok: источник неполон, читаемые дети — полны
            self.assertEqual(server.STORE.get_dir(c1)["read_ok"], 0)
            self.assertEqual(server.STORE.get_dir(os.path.join(c1, "a"))["read_ok"], 1)
            os.chmod(os.path.join(c1, "c"), 0o755)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1, "walk": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 1, res["incomplete_groups"])
            self.assertEqual(res["incomplete_groups"], [])
            self.assertEqual(res["groups"][0]["count"], 3)
            self.assertEqual(res["files_total"], 3)
            self.assertEqual(res["wasted_bytes"], 2 * TWO_MB)
        finally:
            shutil.rmtree(c1)

    def test_h1_h2_stale_member_excluded(self):
        # H1/H2: замена содержимого с сохранёнными размером и mtime (видна
        # по ctime) — устаревший хэш не принимается: член уходит в ошибки,
        # группа сжимается; повторный поиск без обхода не «доверяет» кэшу
        h = os.path.join(FIX, "h12")
        try:
            p1 = os.path.join(h, "a1", "f.bin")
            p2 = os.path.join(h, "a2", "f.bin")
            p3 = os.path.join(h, "a3", "f.bin")
            ident = b"S" * TWO_MB
            for p in (p1, p2, p3):
                mk(p, ident)
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1)
            # та же размерность и дата — иначе содержимое
            with open(p2, "wb") as f:
                f.write(b"X" * TWO_MB)
            os.utime(p2, (T, T))
            task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertIn(p2, res["errors"])
            self.assertIn("изменился", res["errors"][p2])
            self.assertEqual(res["group_count"], 1)
            self.assertEqual(res["groups"][0]["count"], 2)
            paths = [f["path"] for f in res["groups"][0]["files"]]
            self.assertNotIn(p2, paths)
        finally:
            shutil.rmtree(h)

    def test_h7_errors_visible_without_groups(self):
        # H7: все члены недоступны — групп нет, но ошибки хэширования видны
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            self.skipTest("root игнорирует chmod 000")
        h7 = os.path.join(FIX, "h7")
        try:
            p1 = os.path.join(h7, "a", "f.bin")
            p2 = os.path.join(h7, "b", "f.bin")
            for p in (p1, p2):
                mk(p, b"R" * TWO_MB)
            self.add_source(h7)
            for p in (p1, p2):
                os.chmod(p, 0o000)
            try:
                task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                            "use_date": False, "use_hash": True,
                                            "hash_mb": 1})
            finally:
                for p in (p1, p2):
                    os.chmod(p, 0o644)
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 0, res["groups"])
            self.assertEqual(res["incomplete_groups"], [])
            self.assertEqual(len(res["errors"]), 2, res["errors"])
        finally:
            shutil.rmtree(h7)

    def test_c2_verify_reevaluates_group(self):
        # C2: сверка переоценивает членство — член с иным хэшем выходит из
        # группы, оставшаяся пара подтверждается (вердикт true, left=[член])
        h = os.path.join(FIX, "c2v")
        try:
            p1 = os.path.join(h, "a", "f.bin")
            p2 = os.path.join(h, "b", "f.bin")
            p3 = os.path.join(h, "c", "f.bin")
            for p in (p1, p2, p3):
                mk(p, b"D" * TWO_MB)
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                        "use_date": False, "use_hash": True,
                                        "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            g = task["result"]["groups"][0]
            mk(p2, b"E" * TWO_MB, T)  # та же дата и размер — иначе хэш
            groups = [{"name": g["name"], "size": g["size"], "date": g["date"],
                       "hash": g["hash"], "paths": [p1, p2, p3]}]
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "file", "groups": groups,
                                  "hash_mb": 1, "use_date": False})
            self.assertEqual(code, 200, rep)
            out = rep["groups"][0]
            st = {s["path"]: s for s in out["statuses"]}
            self.assertEqual(st[p1]["status"], "ok")
            self.assertEqual(st[p3]["status"], "ok")
            self.assertEqual(st[p2]["status"], "changed")
            self.assertTrue(st[p2].get("rehashed"))
            self.assertNotEqual(st[p2].get("hash"), g["hash"])
            self.assertTrue(out["still_duplicate"])
            self.assertEqual(out["left"], [p2])
        finally:
            shutil.rmtree(h)

    def test_m5_verify_errno_statuses(self):
        # M5: сверка различает исчезновение / отказ доступа / смену типа;
        # запись недоступного члена не удаляется
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            self.skipTest("root игнорирует chmod 000")
        h = os.path.join(FIX, "m5v")
        try:
            pa = os.path.join(h, "a", "f.bin")
            pb = os.path.join(h, "b", "f.bin")
            pc = os.path.join(h, "c", "f.bin")
            pd = os.path.join(h, "d", "f.bin")
            for p in (pa, pb, pc, pd):
                mk(p, b"M" * 1024)
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            os.remove(pa)
            # недоступность создаём на родительском каталоге: chmod самого
            # файла изменил бы ctime, и статус был бы «changed» (M5)
            os.chmod(os.path.join(h, "b"), 0o000)
            os.remove(pc)
            os.mkdir(pc)  # файл стал каталогом
            try:
                groups = [{"name": "f.bin", "paths": [pa, pb, pc, pd]}]
                code, rep = self.req("POST", "/api/index/verify",
                                     {"tab": "file", "groups": groups,
                                      "hash_mb": 1})
                self.assertEqual(code, 200, rep)
                st = {s["path"]: s for s in rep["groups"][0]["statuses"]}
                self.assertEqual(st[pa]["status"], "deleted")
                self.assertEqual(st[pb]["status"], "inaccessible")
                self.assertEqual(st[pc]["status"], "changed_type")
                self.assertEqual(st[pd]["status"], "ok")
                self.assertIsNone(server.STORE.get_file(pa))
                self.assertIsNotNone(server.STORE.get_file(pb))  # запись сохранена
                self.assertIsNone(server.STORE.get_file(pc))
            finally:
                os.chmod(os.path.join(h, "b"), 0o755)
        finally:
            shutil.rmtree(h)

    def test_l1_state_defaults(self):
        # L1: /api/state на чистой БД отдаёт серверные дефолты настроек
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertEqual(st["settings"]["shared"],
                         {"use_date": True, "use_hash": False, "hash_mb": 1})

    # ---- регрессии аудита, батч 2 (H3–H6, H8, M1, M6) ----

    def test_h3_walk_flag_set_before_walk(self):
        # H3: walk_incomplete коммитится ДО начала обхода — при гибели
        # процесса посреди обхода индекс будет считаться неполным
        orig_walk = server.walk_index
        seen = []

        def spy_walk(sources, excludes, st, cancel, local=False):
            seen.append(server.STORE.get_meta("walk_incomplete"))
            raise RuntimeError("стоп на входе в обход")

        server.walk_index = spy_walk
        files = os.path.join(FIX, "files")
        try:
            self.add_source(files)
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1,
                                "use_date": False, "walk": True})
            self.assertEqual(code, 200)
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "error", task)
            self.assertEqual(seen, [1])  # флаг уже выставлен на входе
            self.assertEqual(server.STORE.get_meta("walk_incomplete"), 1)
        finally:
            server.walk_index = orig_walk

    def test_h4_delete_source_keeps_covered_subtree(self):
        # H4: удаление под-источника, покрытого оставшимся источником,
        # не стирает его поддерево из индекса; удаление родителя — стирает
        from urllib.parse import quote
        h = os.path.join(FIX, "h4s")
        try:
            par = os.path.join(h, "parent")
            fx = os.path.join(par, "a", "dup.bin")
            fy = os.path.join(par, "b", "dup.bin")
            mk(fx, b"R" * ONE_MB)
            mk(fy, b"R" * ONE_MB)
            self.add_source(par)
            self.add_source(os.path.join(par, "b"))
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1)
            # удаляем под-источник: родитель остаётся → индекс сохраняется
            code, b = self.req("DELETE", "/api/sources?path="
                               + quote(os.path.join(par, "b"), safe=""))
            self.assertEqual(code, 200, b)
            self.assertTrue(b["removed"])
            self.assertIsNotNone(server.STORE.get_file(fy))
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1,
                             task["result"]["groups"])
            # удаляем родителя: индекс НЕ удаляется — источник можно
            # подключить повторно и переиспользовать готовые строки
            code, b = self.req("DELETE", "/api/sources?path="
                               + quote(par, safe=""))
            self.assertEqual(code, 200, b)
            self.assertTrue(b["removed"])
            self.assertIsNotNone(server.STORE.get_file(fx))
            self.assertIsNotNone(server.STORE.get_file(fy))
            code, stt = self.req("GET", "/api/state")
            self.assertEqual(stt["index"]["files"], 0)  # активных источников нет
        finally:
            shutil.rmtree(h)

    def test_h4_verify_out_of_scope(self):
        # H4: сверка не воскрешает пути вне текущей области источников
        from urllib.parse import quote
        h = os.path.join(FIX, "h4v")
        try:
            a = os.path.join(h, "a")
            bdir = os.path.join(h, "b")
            fa = os.path.join(a, "f.bin")
            fb = os.path.join(bdir, "f.bin")
            mk(fa, b"R" * ONE_MB)
            mk(fb, b"R" * ONE_MB)
            self.add_source(a)
            self.add_source(bdir)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1)
            code, b = self.req("DELETE", "/api/sources?path="
                               + quote(bdir, safe=""))
            self.assertEqual(code, 200, b)
            self.assertIsNotNone(server.STORE.get_file(fb))  # индекс сохранён
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "file",
                                  "groups": [{"name": "f.bin",
                                              "paths": [fa, fb]}],
                                  "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            st = {s["path"]: s for s in rep["groups"][0]["statuses"]}
            self.assertEqual(st[fb]["status"], "out_of_scope")
            self.assertIsNotNone(server.STORE.get_file(fb))   # не тронут
            self.assertIsNotNone(server.STORE.get_file(fa))
        finally:
            shutil.rmtree(h)

    def test_h5_verify_restores_parent_sigs(self):
        # H5: точечная правка сбрасывает dsig/nsig предков — сверка
        # обязана восстановить их, иначе датовый поиск теряет группы
        h = os.path.join(FIX, "h5v")
        try:
            trees = [os.path.join(h, n) for n in ("one", "two")]
            for t in trees:
                mk(os.path.join(t, "data", "a.txt"), b"A" * ONE_MB)
                mk(os.path.join(t, "data", "sub", "f.bin"), b"F" * ONE_MB)
            # выравниваем mtime каталогов — деревья идентичны для dsig
            for d in ([h] + trees
                      + [os.path.join(t, "data") for t in trees]
                      + [os.path.join(t, "data", "sub") for t in trees]):
                os.utime(d, (T, T))
            self.add_source(h)
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1,
                             task["result"]["groups"])
            fx = os.path.join(trees[0], "data", "sub", "f.bin")
            fy = os.path.join(trees[1], "data", "sub", "f.bin")
            # правим одинаковые вложенные файлы (содержимое и время)
            mk(fx, b"G" * ONE_MB, T + 100)
            mk(fy, b"G" * ONE_MB, T + 100)
            os.utime(os.path.join(trees[0], "data", "sub"), (T + 100, T + 100))
            os.utime(os.path.join(trees[1], "data", "sub"), (T + 100, T + 100))
            # точечная сверка: ветка файлов сбрасывает подписи предков
            code, rep = self.req("POST", "/api/index/verify",
                                 {"tab": "file",
                                  "groups": [{"name": "f.bin",
                                              "paths": [fx, fy]}],
                                  "hash_mb": 1})
            self.assertEqual(code, 200, rep)
            for d in [h] + trees + [os.path.join(t, "data") for t in trees]:
                r = server.STORE._conn.execute(
                    "SELECT dsig, nsig FROM dirs WHERE path = ?",
                    (d,)).fetchone()
                self.assertIsNotNone(r, d)
                self.assertIsNotNone(r[0], "dsig NULL: " + d)
                self.assertIsNotNone(r[1], "nsig NULL: " + d)
            # датовый поиск по-прежнему находит пару
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            members = sorted(m["path"] for g in task["result"]["groups"]
                             for m in g["members"])
            self.assertEqual(members,
                             sorted(os.path.join(t, "data") for t in trees))
        finally:
            shutil.rmtree(h)

    def test_h6_resume_walks_on_scope_change(self):
        # H6: область черновика устарела (добавился источник) —
        # продолжение обязано идти с полным обходом
        gate = threading.Event()
        orig_hash = server.fast_file_hash
        orig_walk = server.walk_index
        calls = []

        def gated_hash(path, prefix=server.ONE_MB, check=None):
            gate.wait(10)
            return orig_hash(path, prefix, check=check)

        def spy_walk(sources, excludes, st, cancel, local=False):
            calls.append(list(sources))
            return orig_walk(sources, excludes, st, cancel, local=local)

        server.fast_file_hash = gated_hash
        server.walk_index = spy_walk
        ha = os.path.join(FIX, "h6a")
        hb = os.path.join(FIX, "h6b")
        try:
            # дубликаты внутри первого источника — иначе задача завершится
            # раньше фазы хэширования и пауза будет гонкой
            mk(os.path.join(ha, "a", "f.bin"), b"R" * ONE_MB)
            mk(os.path.join(ha, "b", "f.bin"), b"R" * ONE_MB)
            mk(os.path.join(hb, "b", "f.bin"), b"R" * ONE_MB)
            self.add_source(ha)
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 0,
                                "use_date": False, "use_hash": True,
                                "hash_mb": 1})
            self.assertEqual(code, 200)
            tid = t["id"]
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + tid)
                if task["phase"] == "hash":
                    break
                time.sleep(0.02)
            self.assertEqual(task["phase"], "hash")
            code, _ = self.req("POST", "/api/task/%s/pause" % tid)
            self.assertEqual(code, 200)
            gate.set()
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + tid)
                if task["state"] == "paused":
                    break
                time.sleep(0.02)
            self.assertEqual(task["state"], "paused")
            self.add_source(hb)  # область черновика устарела
            calls.clear()
            code, t = self.req("POST", "/api/draft/file/resume")
            self.assertEqual(code, 200, t)
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertTrue(any(hb in c for c in calls),
                            "возобновление без обхода нового источника: %s"
                            % calls)
            self.assertEqual(task["result"]["group_count"], 1)
            self.assertEqual(task["result"]["groups"][0]["count"], 3)
        finally:
            gate.set()
            server.fast_file_hash = orig_hash
            server.walk_index = orig_walk
            shutil.rmtree(ha, ignore_errors=True)
            shutil.rmtree(hb, ignore_errors=True)

    def test_h8_second_tab_blocked_while_running(self):
        # H8: пока выполняется ЛЮБАЯ задача, запуск вкладки-соседа
        # отклоняется (единый writer-guard)
        gate = threading.Event()
        orig = server.fast_file_hash

        def gated_hash(path, prefix=server.ONE_MB, check=None):
            gate.wait(10)
            return orig(path, prefix, check=check)

        server.fast_file_hash = gated_hash
        files = os.path.join(FIX, "files")
        try:
            self.add_source(files)
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 1,
                                "use_date": False, "use_hash": True,
                                "hash_mb": 1})
            self.assertEqual(code, 200)
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + t["id"])
                if task["phase"] == "hash":
                    break
                time.sleep(0.02)
            self.assertEqual(task["phase"], "hash")
            code, b = self.req("POST", "/api/scan",
                               {"kind": "dir", "min_size_mb": 1,
                                "use_date": False})
            self.assertEqual(code, 409, b)
            code, st = self.req("GET", "/api/state")
            self.assertEqual(code, 200)
            # TASKS глобален между тестами: важна не пустота, а отсутствие
            # НОВОЙ выполняющейся dir-задачи
            d = st["tasks"].get("dir")
            self.assertFalse(d and d["state"] == "running",
                             "dir-задача запущена вопреки guard: %s" % d)
            self.assertEqual(st["tasks"]["file"]["state"], "running")
            gate.set()
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
        finally:
            gate.set()
            server.fast_file_hash = orig

    def test_m1_index_delete_clears_results(self):
        # M1: удаление индекса гасит задачи и последние результаты —
        # экспорт и loadState не показывают устаревшее
        files = os.path.join(FIX, "files")
        self.add_source(files)
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1,
                                    "use_date": False})
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertIsNotNone(server.LAST_RESULTS["file"]["scan"])
        self.assertTrue(server.TASKS)
        code, b = self.req("POST", "/api/index/delete")
        self.assertEqual(code, 200, b)
        self.assertEqual(server.TASKS, {})
        self.assertIsNone(server.LAST_RESULTS["file"]["scan"])
        self.assertIsNone(server.LAST_RESULTS["file"]["params"])
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertFalse(st["tasks"])
        code, b = self.req("GET", "/api/export?format=json")
        self.assertEqual(code, 400, b)

    def test_m6_refresh_keeps_settings_and_results(self):
        # M6: «Обновить индекс» не сохраняет настройки, не затирает
        # последний результат и не трогает черновик вкладки
        files = os.path.join(FIX, "files")
        self.add_source(files)
        task = self.start_and_wait({"kind": "file", "min_size_mb": 2,
                                    "use_date": True, "use_hash": True,
                                    "hash_mb": 2})
        self.assertEqual(task["state"], "done", task.get("error"))
        shared_before = server.STORE.get_setting("shared")
        file_before = server.STORE.get_setting("file")
        last_before = server.LAST_RESULTS["file"]["scan"]
        params_before = server.LAST_RESULTS["file"]["params"]
        self.assertIsNotNone(shared_before)
        lw0 = server.STORE.get_meta("last_walk")
        # черновик паузы до обновления: refresh_only не должен его трогать
        server.STORE.save_paused("file", "scan_file",
                                 {"min_size_mb": 2}, {"ckpt": {"done": {}}})
        code, t = self.req("POST", "/api/scan",
                           {"kind": "file", "min_size_mb": 99,
                            "use_date": False, "use_hash": False,
                            "hash_mb": 1, "walk": True,
                            "refresh_only": True})
        self.assertEqual(code, 200)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        # обход действительно случился
        self.assertGreater(server.STORE.get_meta("last_walk"), lw0)
        # настройки не изменились
        self.assertEqual(server.STORE.get_setting("shared"), shared_before)
        self.assertEqual(server.STORE.get_setting("file"), file_before)
        # черновик хэширования на вкладке жив
        self.assertIsNotNone(server.STORE.get_paused("file"))
        server.STORE.delete_paused("file")
        # последний результат — прежний (тот же объект), не результат обновления
        self.assertIs(last_before, server.LAST_RESULTS["file"]["scan"])
        self.assertIs(params_before, server.LAST_RESULTS["file"]["params"])


    # ---- регрессии аудита, батч 3 (H9, M3, M4, M7, L2) ----

    def test_h9_migration_backfill(self):
        # H9: строки до появления parent_path получают ключ при
        # «перезапуске» — иначе равенственные выборки их не видят
        db = os.path.join(FIX, "h9m.db")
        s = server.Store(db)
        s.upsert_file(os.path.join(FIX, "h9m", "x", "f.bin"), "f.bin",
                      10, T, T * 10 ** 9, 0.0)
        s.upsert_dir(os.path.join(FIX, "h9m", "x"), "x", T, "[]", 0.0)
        # имитация БД старой схемы: ключ стёрт и версия схемы старая
        with s._lock, s._conn:
            s._conn.execute("UPDATE files SET parent_path = NULL")
            s._conn.execute("UPDATE dirs SET parent_path = NULL")
            s._conn.execute("PRAGMA user_version = 3")
            s._conn.commit()
        s2 = server.Store(db)  # «перезапуск» — миграция и backfill
        self.assertEqual(
            s2.q("SELECT parent_path FROM files WHERE path = ?",
                 (os.path.join(FIX, "h9m", "x", "f.bin"),))[0][0],
            os.path.join(FIX, "h9m", "x"))
        # равенственная зачистка по ключу работает после backfill
        self.assertEqual(s2.sweep_dir(os.path.join(FIX, "h9m", "x"), [], []), 1)
        self.assertEqual(s2.q("SELECT COUNT(*) FROM files")[0][0], 0)

    def test_h9_children_by_index(self):
        # H9: непосредственные дети ищутся по индексу parent_path,
        # без префиксного сканирования (EXPLAIN QUERY PLAN)
        files = os.path.join(FIX, "files")
        self.add_source(files)
        self.start_and_wait({"kind": "file", "min_size_mb": 1,
                             "use_date": False})
        for table, idx in (("files", "ix_files_parent"),
                           ("dirs", "ix_dirs_parent")):
            plan = " ".join(str(r) for r in server.STORE.q(
                "EXPLAIN QUERY PLAN SELECT path FROM %s WHERE parent_path = ?"
                % table, ("/x",)))
            self.assertIn(idx, plan, plan)

    def test_h9_walk_scales_to_4k_dirs(self):
        # H9: бенчмарк аудита — 4000 каталогов × 1 файл. До parent_path
        # повторный обход деградировал квадратично (3,2 с на 4k в быстрой
        # облачной машине). Порог щадящий: ловим только раздувание.
        root = os.path.join(FIX, "h9bench")
        try:
            for i in range(4000):
                d = os.path.join(root, "d%04d" % i)
                os.makedirs(d, exist_ok=True)
                mk(os.path.join(d, "f.bin"), b"x")
            st1 = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            t0 = time.time()
            server.walk_index([root], [], st1, threading.Event())
            t1 = time.time()
            st2 = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            server.walk_index([root], [], st2, threading.Event())
            t2 = time.time()
            self.assertEqual(st2["files_seen"], 4000)
            self.assertEqual(len(server.STORE.q("SELECT path FROM files")),
                             4000)
            print("H9 bench: обход %.2fs, повторный %.2fs (4000 каталогов)"
                  % (t1 - t0, t2 - t1))
            self.assertLess(t2 - t1, 30)
        finally:
            shutil.rmtree(root)


    def test_m3_hardlinks_freed_estimate(self):
        # M3: жёсткие ссылки — одно физическое содержимое под разными
        # именами: логический «лишний объём» не равен освобождаемому
        h = os.path.join(FIX, "m3")
        try:
            a = os.path.join(h, "a", "f.bin")
            b = os.path.join(h, "b", "f.bin")
            mk(a, b"R" * ONE_MB)
            os.makedirs(os.path.dirname(b), exist_ok=True)
            os.link(a, b)
            os.utime(b, (T, T))
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 1)
            self.assertEqual(res["wasted_bytes"], ONE_MB)  # логически 2 копии
            self.assertEqual(res["freed_bytes"], 0)        # один inode
            # отдельная копия освобождает объём
            c = os.path.join(h, "c", "f.bin")
            mk(c, b"R" * ONE_MB)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False, "walk": True})
            res = task["result"]
            self.assertEqual(res["group_count"], 1)
            self.assertEqual(res["wasted_bytes"], 2 * ONE_MB)
            self.assertEqual(res["freed_bytes"], ONE_MB)  # 2 inode, 1 лишний
        finally:
            shutil.rmtree(h)

    def test_m4_pause_stops_mid_directory(self):
        # M4: пауза срабатывает между файлами каталога-кандидата —
        # каталог со сотнями файлов не хэшируется после «Остановить»
        gate = threading.Event()
        orig = server.fast_file_hash
        calls = []

        def gated_hash(path, prefix=server.ONE_MB, check=None):
            calls.append(path)
            gate.wait(10)
            return orig(path, prefix, check=check)

        server.fast_file_hash = gated_hash
        h = os.path.join(FIX, "m4")
        try:
            for p in ("p1", "p2"):
                for i in range(100):
                    mk(os.path.join(h, p, "data", "f%03d.bin" % i),
                       b"x" * 4096)
            self.add_source(h)
            code, t = self.req("POST", "/api/scan",
                               {"kind": "dir", "min_size_mb": 0,
                                "use_date": False, "use_hash": True,
                                "hash_mb": 1})
            self.assertEqual(code, 200)
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + t["id"])
                if task["phase"] == "hash":
                    break
                time.sleep(0.02)
            self.assertEqual(task["phase"], "hash")
            end = time.time() + 10
            while time.time() < end and len(calls) < 1:
                time.sleep(0.02)
            self.assertTrue(calls)  # воркер вошёл в хэширование файлов
            code, _ = self.req("POST", "/api/task/%s/pause" % t["id"])
            self.assertEqual(code, 200)
            gate.set()
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "paused", task.get("error"))
            self.assertLess(len(calls), 10,
                            "после паузы досохранено %d файлов" % len(calls))
            # продолжение достраивает подпись из кэша файлов
            code, _ = self.req("POST", "/api/task/%s/resume" % t["id"])
            self.assertEqual(code, 200)
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1)
            self.assertEqual(task["result"]["groups"][0]["count"], 2)
        finally:
            gate.set()
            server.fast_file_hash = orig

    def test_m4_cancel_midfile_no_state(self):
        # NEW-2 (ревью): отмена между блоками чтения — исключение
        # проходит насквозь, частичный хэш не записывается
        h = os.path.join(FIX, "m4c")
        try:
            p = os.path.join(h, "big.bin")
            mk(p, b"C" * (2 * ONE_MB + 100))
            self.add_source(h)
            self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                 "use_date": False})
            # прямой вызов: check на втором блоке — Cancelled насквозь
            calls = [0]

            def boom():
                calls[0] += 1
                if calls[0] == 2:
                    raise server.Cancelled()

            with self.assertRaises(server.Cancelled):
                server.fast_file_hash(p, 3 * server.ONE_MB, check=boom)
            self.assertEqual(calls[0], 2)
            # ensure_file_hash: отмена до первого блока — хэш не записан
            cancel = threading.Event()
            cancel.set()
            st = {"files_seen": 0, "message": ""}
            with self.assertRaises(server.Cancelled):
                server.ensure_file_hash(p, 1, st, cancel)
            self.assertIsNone(server.STORE.get_file(p)["hash"])
        finally:
            shutil.rmtree(h)

    def test_m3_unknown_identity_separate_copies(self):
        # M3: строки индекса без отпечатка (старые записи до H2) —
        # оценка считает их отдельными копиями: freed == wasted
        h = os.path.join(FIX, "m3u")
        try:
            for sub in ("a", "b"):
                mk(os.path.join(h, sub, "f.bin"), b"U" * ONE_MB)
            self.add_source(h)
            self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                 "use_date": False})
            with server.STORE._lock, server.STORE._conn:
                server.STORE._conn.execute(
                    "UPDATE files SET ino = NULL, dev = NULL")
            # скан без обхода: отпечаток не восстанавливается
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            res = task["result"]
            self.assertEqual(res["group_count"], 1)
            self.assertEqual(res["freed_bytes"], res["wasted_bytes"])
            self.assertEqual(res["freed_bytes"], ONE_MB)
        finally:
            shutil.rmtree(h)

    def test_m8_history_keeps_only_latest_result(self):
        # M8 (частично): история задач — метаданные; результат остаётся
        # только у последней задачи вкладки и в LAST_RESULTS
        self.add_source(os.path.join(FIX, "files"))
        t1 = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                  "use_date": False})
        self.assertEqual(t1["state"], "done", t1.get("error"))
        self.assertIsNotNone(t1["result"])
        self.start_and_wait({"kind": "file", "min_size_mb": 0,
                             "use_date": False})
        code, old = self.req("GET", "/api/task/" + t1["id"])
        self.assertEqual(code, 200)
        self.assertIsNone(old["result"])
        self.assertEqual(old["state"], "done")
        self.assertIsNotNone(server.LAST_RESULTS["file"]["scan"])

    def test_m7_export_stale_and_single_kind(self):
        # Экспорт XLSX: только текущая вкладка, stale-пометка в снимке/файле
        h = os.path.join(FIX, "m7")
        try:
            for sub in ("a", "b"):
                mk(os.path.join(h, sub, "m7f.bin"), b"Z" * ONE_MB)
            for d in ("d1", "d2"):
                mk(os.path.join(h, d, "inner.bin"), b"Q" * ONE_MB)
            self.add_source(h)
            self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                 "use_date": False})

            def export_snapshot(kind="file"):
                code, _hdr, raw = self.raw_get("/api/export?kind=" + kind)
                self.assertEqual(code, 200, raw[:200])
                marks = server.xlsx_io.extract_marks(raw)
                self.assertIsNone(marks["error"])
                eid = marks["rows"][0]["row_id"].split(":")[0]
                snap = server.move_engine.load_snapshot(server.STORE, eid)
                return marks, snap, raw

            marks, snap, raw = export_snapshot("file")
            self.assertFalse(snap["stale"])
            self.assertTrue(all(r["note"] == "" for r in snap["rows"]))
            self.assertTrue(all(not str(r.get("note", "")).startswith("Результат устарел")
                                for r in server.xlsx_io.extract_marks(raw)["rows"]))
            # файлы и каталоги в одном экспорте не смешиваются
            self.assertEqual(snap["kind"], "file")
            self.assertTrue(all(r["kind"] == "file" for r in snap["rows"]))

            # refresh_only: результат остаётся, экспорт разрешён, stale виден
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 0,
                                "use_date": False, "walk": True,
                                "refresh_only": True})
            self.assertEqual(code, 200)
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
            _marks2, snap2, _raw2 = export_snapshot("file")
            self.assertTrue(snap2["stale"])
            self.assertTrue(any("устарел" in (r.get("note") or "").lower()
                                for r in snap2["rows"]))
            # новый поиск сбрасывает stale
            self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                 "use_date": False})
            _marks3, snap3, _raw3 = export_snapshot("file")
            self.assertFalse(snap3["stale"])
        finally:
            shutil.rmtree(h)


    def test_clear_dir_hashes_lazy_epoch_and_delete_exclude(self):
        # M5 + производительность: смена исключений не делает UPDATE всей
        # таблицы dirs (на большом индексе это блокировало сервер), а
        # увеличивает эпоху кэша; старые хэши/подписи не используются,
        # после переобхода/пересчёта снова валидны
        h = os.path.join(FIX, "lazy_epoch")
        try:
            for p in ("t1", "t2"):
                mk(os.path.join(h, p, "data", "keep.bin"), b"K" * ONE_MB)
                mk(os.path.join(h, p, "data", "junk", "drop.bin"),
                   b"J" * ONE_MB)
            self.add_source(h)
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": False,
                                        "use_hash": True, "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            data = os.path.join(h, "t1", "data")
            row = server.STORE.get_dir(data)
            self.assertIsNotNone(row["hash"])
            raw0 = server.STORE.q(
                "SELECT hash, hash_epoch, nsig, sig_epoch FROM dirs "
                "WHERE path = ?", (data,))[0]
            ep0 = server.STORE.dir_cache_epoch()
            sql = []
            server.STORE._conn.set_trace_callback(sql.append)
            try:
                server.STORE.clear_dir_hashes()
            finally:
                server.STORE._conn.set_trace_callback(None)
            self.assertFalse(any(st.strip().upper().startswith("UPDATE DIRS")
                                 for st in sql), sql)
            self.assertLessEqual(len(sql), 5, sql)
            self.assertGreater(server.STORE.dir_cache_epoch(), ep0)
            raw1 = server.STORE.q(
                "SELECT hash, hash_epoch, nsig, sig_epoch FROM dirs "
                "WHERE path = ?", (data,))[0]
            self.assertEqual(raw1[0], raw0[0])  # значение не переписывали
            self.assertEqual(raw1[1], raw0[1])  # строка не обновлялась
            self.assertEqual(raw1[3], raw0[3])
            self.assertNotEqual(server.STORE.dir_cache_epoch(), raw1[1])
            # кэш хэша не доверяется до пересчёта (в т.ч. после перезапуска:
            # эпоха хранится в index_meta и переживает новый Store)
            self.assertIsNone(server.STORE.get_dir(data)["hash"])
            s2 = server.Store(self.db)
            try:
                self.assertEqual(s2.dir_cache_epoch(),
                                 server.STORE.dir_cache_epoch())
                self.assertIsNone(s2.get_dir(data)["hash"])
            finally:
                s2.close()
            # старые подписи не участвуют в поиске ignore_names до обновления
            self.assertEqual(server.query_dir_groups(
                0, False, ignore_names=True, sources=[h]), [])
            # исключение через API (тот же путь clear_dir_hashes) не вешает
            # сервер: сразу отвечает, состояние и новые пути доступны
            code, b = self.req("POST", "/api/excludes",
                               {"path": os.path.join(h, "t1", "data", "junk")})
            self.assertEqual(code, 200, b)
            code, st = self.req("GET", "/api/state")
            self.assertEqual(code, 200, st)
            self.assertIn(os.path.join(h, "t1", "data", "junk"),
                          st["excludes"])
            extra = os.path.join(FIX, "lazy_epoch_extra")
            os.makedirs(extra, exist_ok=True)
            try:
                code, b = self.req("POST", "/api/sources", {"path": extra})
                self.assertEqual(code, 200, b)
                self.assertIn(extra, self.req("GET", "/api/state")[1]["sources"])
                code, b = self.req(
                    "DELETE", "/api/sources?path=" +
                    urllib.parse.quote(extra, safe=""))
                self.assertEqual(code, 200, b)
                self.assertTrue(b["removed"])
                self.assertNotIn(extra,
                                 self.req("GET", "/api/state")[1]["sources"])
            finally:
                shutil.rmtree(extra, ignore_errors=True)
            # удаление исключения через API тоже сразу отвечает
            code, b = self.req(
                "DELETE", "/api/excludes?path=" +
                urllib.parse.quote(os.path.join(h, "t1", "data", "junk"),
                                   safe=""))
            self.assertEqual(code, 200, b)
            self.assertTrue(b["removed"])
            # после переобхода (исключений снова нет) группа снова найдена
            task = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                        "use_date": False,
                                        "use_hash": True, "hash_mb": 1})
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertEqual(task["result"]["group_count"], 1,
                             task["result"]["groups"])
        finally:
            shutil.rmtree(h, ignore_errors=True)

    def test_upsert_files_batch_and_invalidate_ancestors_batch(self):
        st = server.STORE
        p1 = "/bp/a/f1"
        p2 = "/bp/a/f2"
        changed = st.upsert_files_batch([
            (p1, "f1", 10, T, T * 10 ** 9, 1, 2, 3),
            (p2, "f2", 20, T, T * 10 ** 9, 1, 2, 4),
        ], 100.0)
        self.assertEqual(changed, [])
        row = st.q("SELECT size, parent_path, hash FROM files WHERE path = ?",
                   (p1,))[0]
        self.assertEqual(row, (10, "/bp/a", None))
        self.assertEqual(st.q("SELECT COUNT(*) FROM files")[0][0], 2)
        # без изменений хэш сохраняется, строка не возвращается как changed
        with st._lock:
            st._conn.execute("UPDATE files SET hash = 'abc', hash_mb = 1 "
                             "WHERE path = ?", (p1,))
            st._conn.commit()
        changed = st.upsert_files_batch([
            (p1, "f1", 10, T, T * 10 ** 9, 1, 2, 3),
        ], 101.0)
        self.assertEqual(changed, [])
        self.assertEqual(st.q("SELECT hash FROM files WHERE path = ?", (p1,))[0][0],
                         "abc")
        # изменение существующей строки → путь в changed, хэш обнулён
        changed = st.upsert_files_batch([
            (p1, "f1", 11, T, T * 10 ** 9, 1, 2, 3),
        ], 102.0)
        self.assertEqual(changed, [p1])
        r = st.q("SELECT hash, size, updated FROM files WHERE path = ?", (p1,))[0]
        self.assertIsNone(r[0])
        self.assertEqual((r[1], r[2]), (11, 102.0))
        # пакетная инвалидация предков
        st.upsert_dir("/bp/a", "a", T, "[]", 100.0)
        st.upsert_dir("/bp", "bp", T, "[]", 100.0)
        with st._lock:
            st._conn.execute(
                "UPDATE dirs SET hash='h', hash_mb=1, dsig='d', nsig='n' "
                "WHERE path IN ('/bp', '/bp/a')")
            st._conn.commit()
        st.invalidate_ancestors_batch([p1, "/bp/a/f2"])
        rows = st.q("SELECT hash, hash_mb, dsig, nsig FROM dirs "
                    "WHERE path IN ('/bp', '/bp/a')")
        self.assertEqual(rows, [(None, None, None, None)] * 2)

    def test_walk_streams_large_dir_batches_and_cancel(self):
        h = os.path.join(FIX, "walk_big")
        big = os.path.join(h, "big")
        os.makedirs(big, exist_ok=True)
        total = 2300
        for i in range(total):
            with open(os.path.join(big, "f%05d.bin" % i), "wb") as f:
                f.write(b"123")
        try:
            calls = []
            st = server.STORE
            orig = st.upsert_files_batch

            def spy(items, now):
                items = list(items)
                calls.append(len(items))
                return orig(items, now)

            st.upsert_files_batch = spy
            info = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            try:
                server.walk_index([h], [], info, threading.Event())
            finally:
                st.upsert_files_batch = orig
            self.assertEqual(info["files_seen"], total)
            self.assertGreaterEqual(len(calls), 3, calls)
            self.assertTrue(all(n <= server.WALK_FILE_BATCH for n in calls), calls)
            self.assertEqual(sum(calls), total)
            drow = st.get_dir(big)
            self.assertEqual(len(drow["meta"]), total)
            self.assertEqual(drow["size"], total * 3)
            self.assertEqual(drow["count"], total)
            self.assertEqual(st.q("SELECT COUNT(*) FROM files")[0][0], total)
            # отмена внутри большого каталога: успевает зафиксировать часть
            # батчей, но прерывается на следующей проверке cancel
            h2 = os.path.join(FIX, "walk_big_cancel")
            big2 = os.path.join(h2, "big")
            os.makedirs(big2, exist_ok=True)
            total2 = 1200
            for i in range(total2):
                with open(os.path.join(big2, "c%05d.bin" % i), "wb") as f:
                    f.write(b"x")
            old_every = server.WALK_CHECK_EVERY
            server.WALK_CHECK_EVERY = 1
            cancel = threading.Event()

            def spy_cancel(items, now):
                r = orig(items, now)
                cancel.set()
                return r

            st.upsert_files_batch = spy_cancel
            info2 = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            try:
                with self.assertRaises(server.Cancelled):
                    server.walk_index([h2], [], info2, cancel)
            finally:
                st.upsert_files_batch = orig
                server.WALK_CHECK_EVERY = old_every
            partial = st.q("SELECT COUNT(*) FROM files WHERE path LIKE ?",
                           (h2 + "/%",))[0][0]
            self.assertGreater(partial, 0)
            self.assertLess(partial, total2)
            # повторный обход без отмены достраивает индекс целиком
            info3 = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            server.walk_index([h2], [], info3, threading.Event())
            self.assertEqual(st.q("SELECT COUNT(*) FROM files WHERE path LIKE ?",
                                  (h2 + "/%",))[0][0], total2)
            self.assertEqual(len(st.get_dir(big2)["meta"]), total2)
        finally:
            shutil.rmtree(h, ignore_errors=True)
            shutil.rmtree(os.path.join(FIX, "walk_big_cancel"),
                          ignore_errors=True)

    def test_sweep_dir_cancel_keeps_rows(self):
        d = os.path.join(FIX, "sweep_cancel", "dir")
        os.makedirs(d, exist_ok=True)
        p = os.path.join(d, "f.bin")
        with open(p, "wb") as f:
            f.write(b"x")
        try:
            info = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            server.walk_index([os.path.join(FIX, "sweep_cancel")], [], info,
                              threading.Event())
            cancel = threading.Event()
            cancel.set()
            with self.assertRaises(server.Cancelled):
                server.STORE.sweep_dir(d, [], [], cancel=cancel)
            self.assertIsNotNone(server.STORE.get_file(p))
            self.assertEqual(server.STORE.sweep_dir(d, [], [], cancel=None), 1)
            self.assertIsNone(server.STORE.get_file(p))
        finally:
            shutil.rmtree(os.path.join(FIX, "sweep_cancel"),
                          ignore_errors=True)

    def test_state_readonly_does_not_wait_for_writer_lock(self):
        # /api/state идёт через короткое read-only соединение и отвечает,
        # даже если писательское соединение занято длинным SQL
        self.add_source(FIX)
        lock = server.STORE._lock
        lock.acquire()
        try:
            t0 = time.time()
            code, st = self.req("GET", "/api/state")
            elapsed = time.time() - t0
        finally:
            lock.release()
        self.assertEqual(code, 200, st)
        self.assertIn(FIX, st["sources"])
        self.assertLess(elapsed, 2.0, "state ждал блокировку писателя")

    def test_incremental_counters_triggers_and_nested_sources(self):
        st = server.STORE
        st.add("sources", "/s")
        st.add("sources", "/s/sub")
        st.upsert_file("/s/a", "a", 10, T, T * 10 ** 9, 1.0)
        st.upsert_file("/s/sub/b", "b", 20, T, T * 10 ** 9, 1.0)
        # активные корни: /s покрывает /s/sub → без двойного счёта
        self.assertEqual(st.index_stats(), {"files": 2, "dirs": 0})
        # изменение существующей строки и повтор без изменений не меняют счётчик
        st.upsert_file("/s/a", "a", 11, T, T * 10 ** 9, 1.0)
        self.assertEqual(st.index_stats(), {"files": 2, "dirs": 0})
        # удаление родительского источника: остаётся вложенный, его счётчик
        # поддерживался триггерами отдельно
        st.remove("sources", "/s")
        self.assertEqual(st.index_stats(), {"files": 1, "dirs": 0})
        # удаление строки уменьшает счётчик
        st.delete_file("/s/sub/b")
        self.assertEqual(st.index_stats(), {"files": 0, "dirs": 0})
        # повторное подключение родителя: сохранённые счётчики без COUNT
        st.add("sources", "/s")
        self.assertEqual(st.index_stats(), {"files": 1, "dirs": 0})
        # сброс индекса обнуляет счётчики и сохраняет источники
        st.clear_index()
        self.assertEqual(st.index_stats(), {"files": 0, "dirs": 0})
        self.assertEqual(sorted(st.list("sources")), ["/s", "/s/sub"])

    def test_async_verify_task_progress_and_gate(self):
        h = os.path.join(FIX, "verify_async")
        try:
            for sub in ("a", "b"):
                mk(os.path.join(h, sub, "f.bin"), b"V" * ONE_MB)
            self.add_source(h)
            task0 = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                         "use_date": False})
            res = task0["result"]
            self.assertEqual(res["group_count"], 1)
            groups = [{
                "name": g["name"], "size": g["size"], "date": g.get("date"),
                "hash": g.get("hash"),
                "paths": [f["path"] for f in (g.get("all_files") or g["files"])],
            } for g in res["groups"]]
            gate = threading.Event()
            orig = server.fast_file_hash

            def gated(path, prefix=server.ONE_MB, check=None):
                gate.wait(10)
                return orig(path, prefix, check=check)

            server.fast_file_hash = gated
            try:
                code, t = self.req("POST", "/api/index/verify",
                                   {"tab": "file", "groups": groups,
                                    "hash_mb": 1, "use_date": False,
                                    "async": True})
                self.assertEqual(code, 200, t)
                tid = t["id"]
                end = time.time() + 5
                while time.time() < end:
                    code, task = self.req("GET", "/api/task/" + tid)
                    if task["state"] == "running" and task.get("total"):
                        break
                    time.sleep(0.02)
                self.assertEqual(task["state"], "running")
                self.assertEqual(task["phase"], "verify")
                self.assertEqual(task["total"], 2)
                # пока идёт сверка, любые изменения/задачи получают 409
                code, b = self.req("POST", "/api/sources", {"path": h})
                self.assertEqual(code, 409, b)
                code, b = self.req("POST", "/api/db/check")
                self.assertEqual(code, 409, b)
                code, st = self.req("GET", "/api/state")
                self.assertEqual(code, 200)
                self.assertIn("verify_file", st["tasks"])
                gate.set()
                code, task = self.req("GET", "/api/task/" + tid)
                end = time.time() + 10
                while time.time() < end:
                    code, task = self.req("GET", "/api/task/" + tid)
                    if task["state"] != "running":
                        break
                    time.sleep(0.03)
            finally:
                gate.set()
                server.fast_file_hash = orig
            self.assertEqual(task["state"], "done", task.get("error"))
            rep = task["result"]
            self.assertTrue(rep["groups"][0]["still_duplicate"], rep)
            self.assertIn("updated_result", rep)
            self.assertEqual(rep["updated_result"]["files_total"], 2)
            with server._LAST_LOCK:
                self.assertEqual(server.LAST_RESULTS["file"]["scan"]["files_total"], 2)
        finally:
            shutil.rmtree(h, ignore_errors=True)

    def test_db_maintenance_endpoints(self):
        h = os.path.join(FIX, "dbmaint")
        try:
            for sub in ("a", "b"):
                mk(os.path.join(h, sub, "f.bin"), b"W" * ONE_MB)
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["state"], "done", task.get("error"))
            code, info = self.req("GET", "/api/db/info")
            self.assertEqual(code, 200, info)
            self.assertGreater(info["db_bytes"], 0)
            self.assertEqual(info["stats"], {"files": 2, "dirs": 3})
            # сжатие WAL
            code, cp = self.req("POST", "/api/db/checkpoint")
            self.assertEqual(code, 200, cp)
            self.assertTrue(cp["ok"], cp)
            self.assertEqual(cp["busy"], 0)
            self.assertLessEqual(cp["wal_bytes_after"],
                                 cp["wal_bytes_before"])
            # проверка целостности — только явная операция
            code, chk = self.req("POST", "/api/db/check")
            self.assertEqual(code, 200, chk)
            self.assertTrue(chk["ok"], chk)
            self.assertEqual(chk["status"], "ok")
            # пересчёт счётчиков
            code, rc = self.req("POST", "/api/db/recount")
            self.assertEqual(code, 200, rc)
            self.assertEqual(rc["stats"], {"files": 2, "dirs": 3})
            # во время задачи обслуживание недоступно (409)
            server.TASKS["fake-run"] = {
                "id": "fake-run", "kind": "scan_file", "state": "running",
                "created": time.time()}
            try:
                code, b = self.req("POST", "/api/db/checkpoint")
                self.assertEqual(code, 409, b)
            finally:
                server.TASKS.pop("fake-run", None)
        finally:
            shutil.rmtree(h, ignore_errors=True)

    def test_wal_checkpoint_hard_limit_stops_walk(self):
        st = server.STORE
        orig_size, orig_cp = st.wal_size, st.wal_checkpoint
        orig_soft, orig_hard = server.WAL_SOFT_LIMIT, server.WAL_HARD_LIMIT
        try:
            server.WAL_SOFT_LIMIT = 1000
            server.WAL_HARD_LIMIT = 2000
            st.wal_size = lambda: 5000
            st.wal_checkpoint = lambda mode="PASSIVE": {
                "busy": 1, "log": 10, "checkpointed": 0, "wal_bytes": 5000}
            with self.assertRaises(RuntimeError) as cm:
                server._wal_checkpoint_step({"id": "x"}, force=True)
            self.assertIn("WAL не сбрасывается", str(cm.exception))
        finally:
            st.wal_size, st.wal_checkpoint = orig_size, orig_cp
            server.WAL_SOFT_LIMIT, server.WAL_HARD_LIMIT = orig_soft, orig_hard

    def test_search_query_plans_use_covering_indexes(self):
        # Планы всех режимов поиска: range по size, покрывающий индекс,
        # без полного скана по path и без TEMP B-TREE для GROUP BY.
        st = server.STORE
        self.assertTrue(st.search_indexes_status()["ready"])
        captured = []
        orig_qc = st.q_cancel

        def spy(sql, args=(), cancel=None):
            captured.append((sql, args))
            return orig_qc(sql, args, cancel)

        st.q_cancel = spy
        try:
            ev = threading.Event()
            for use_date in (False, True):
                captured.clear()
                server.query_file_groups(0, use_date, sources=[FIX], cancel=ev)
                self.assertEqual(len(captured), 1)
                sql, args = captured[0]
                plan = "\n".join(
                    r[-1] for r in st.q("EXPLAIN QUERY PLAN " + sql, args))
                self.assertIn("USING COVERING INDEX ix_files_search", plan)
                self.assertIn("size>?", plan)
                self.assertNotIn("TEMP B-TREE FOR GROUP BY", plan)
            for use_date in (False, True):
                for ignore_names in (False, True):
                    captured.clear()
                    server.query_dir_groups(
                        0, use_date, ignore_names=ignore_names,
                        sources=[FIX], cancel=ev)
                    self.assertEqual(len(captured), 1)
                    sql, args = captured[0]
                    plan = "\n".join(
                        r[-1] for r in st.q("EXPLAIN QUERY PLAN " + sql, args))
                    idx = "ix_dirs_search_" + (
                        ("dsig" if use_date else "nsig") if ignore_names
                        else ("name_date" if use_date else "name"))
                    self.assertIn("USING COVERING INDEX " + idx, plan)
                    self.assertIn("size>?", plan)
                    self.assertNotIn("TEMP B-TREE FOR GROUP BY", plan)
        finally:
            st.q_cancel = orig_qc

    def test_search_indexes_migration_and_build_task(self):
        # Новая пустая база получает поисковые индексы сразу; старая
        # накопленная база — только по явной кнопке (задача с прогрессом).
        db = os.path.join(FIX, "searchidx.db")
        if os.path.exists(db):
            os.remove(db)
        s = server.Store(db)
        self.assertTrue(s.search_indexes_status()["ready"])
        self.assertEqual(s.q("PRAGMA user_version")[0][0],
                         server.SCHEMA_VERSION)
        s.add("sources", FIX)
        s.upsert_file(os.path.join(FIX, "files", "d1", "report.pdf"),
                      "report.pdf", 10, T, T * 10 ** 9, 1.0)
        with s._lock, s._conn:
            for name, _table, _cols in server.SEARCH_INDEXES:
                s._conn.execute("DROP INDEX IF EXISTS %s" % name)
            s._conn.execute("PRAGMA user_version = %d"
                            % (server.SCHEMA_VERSION - 1))
            s._conn.commit()
        s.close()
        s2 = server.Store(db)
        server.STORE = s2
        self.assertEqual(s2.q("PRAGMA user_version")[0][0],
                         server.SCHEMA_VERSION)
        status = s2.search_indexes_status()
        self.assertFalse(status["ready"])
        self.assertEqual(len(status["missing"]), len(server.SEARCH_INDEXES))
        # без индексов поиск остаётся корректным (просто медленнее)
        ev = threading.Event()
        ev.set()
        with self.assertRaises(server.Cancelled):
            s2.build_search_indexes(cancel=ev)
        self.assertFalse(s2.search_indexes_status()["ready"])
        code, info = self.req("GET", "/api/db/info")
        self.assertEqual(code, 200, info)
        self.assertFalse(info["indexes"]["ready"])
        # запуск построения как задачи + writer-gate на время операции
        gate = threading.Event()
        started = threading.Event()
        orig = s2.build_search_indexes

        def gated(*a, **kw):
            started.set()
            gate.wait(10)
            return orig(*a, **kw)

        s2.build_search_indexes = gated
        try:
            code, t = self.req("POST", "/api/db/build-indexes")
            self.assertEqual(code, 200, t)
            self.assertTrue(started.wait(5))
            code, task = self.req("GET", "/api/task/" + t["id"])
            self.assertEqual(code, 200, task)
            self.assertEqual(task["state"], "running")
            code, stt = self.req("GET", "/api/state")
            self.assertEqual(code, 200, stt)
            self.assertIn("indexes", stt["tasks"])
            code, b = self.req("POST", "/api/db/check")
            self.assertEqual(code, 409, b)
            gate.set()
            task = self.wait_task(t["id"], timeout=30)
        finally:
            gate.set()
            s2.build_search_indexes = orig
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(sorted(task["result"]["created"]),
                         sorted(n for n, _tb, _c in server.SEARCH_INDEXES))
        self.assertTrue(task["result"]["indexes"]["ready"])
        code, info = self.req("GET", "/api/db/info")
        self.assertEqual(code, 200, info)
        self.assertTrue(info["indexes"]["ready"])
        self.assertEqual(info["indexes"]["total"], len(server.SEARCH_INDEXES))

    def test_p2_03_query_groups_single_join_query(self):
        # P2-03: участники всех групп выбираются одним SQL-запросом
        # (а не N+1 по группе) для файлов и каталогов во всех режимах
        hf = os.path.join(FIX, "p203f")
        hd = os.path.join(FIX, "p203d")
        try:
            for i in range(5):
                for root in ("a", "b"):
                    mk(os.path.join(hf, "g%d" % i, root, "dup.bin"),
                       bytes([i + 1]) * (1000 * (i + 1)))
            for j in range(3):
                for root in ("p", "q"):
                    mk(os.path.join(hd, "dirgrp%d" % j, root,
                                    "data%d" % j, "inner.bin"),
                       bytes([10 + j]) * (2000 * (j + 1)))
            st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            server.walk_index([hf, hd], [], st, threading.Event())
            counts = {"q": 0, "q_cancel": 0}
            orig_q = server.STORE.q
            orig_qc = server.STORE.q_cancel

            def spy_q(*args, **kw):
                counts["q"] += 1
                return orig_q(*args, **kw)

            def spy_qc(*args, **kw):
                counts["q_cancel"] += 1
                return orig_qc(*args, **kw)

            server.STORE.q = spy_q
            server.STORE.q_cancel = spy_qc
            try:
                for use_date in (False, True):
                    counts["q"] = counts["q_cancel"] = 0
                    cands = server.query_file_groups(0, use_date, sources=[hf])
                    self.assertEqual(len(cands), 5)
                    self.assertEqual(counts["q"] + counts["q_cancel"], 1)
                    for _gk, members in cands:
                        self.assertEqual(len(members), 2)
                for use_date in (False, True):
                    for ignore_names in (False, True):
                        counts["q"] = counts["q_cancel"] = 0
                        cands = server.query_dir_groups(
                            0, use_date, hash_mode=True,
                            ignore_names=ignore_names, sources=[hd])
                        self.assertTrue(cands, (use_date, ignore_names))
                        self.assertEqual(counts["q"] + counts["q_cancel"], 1)
                        if not ignore_names:
                            names = sorted(gk[0] for gk, _m in cands)
                            self.assertEqual(names,
                                             ["data0", "data1", "data2"])
                            for _gk, members in cands:
                                self.assertEqual(len(members), 2)
            finally:
                server.STORE.q = orig_q
                server.STORE.q_cancel = orig_qc
        finally:
            shutil.rmtree(hf, ignore_errors=True)
            shutil.rmtree(hd, ignore_errors=True)

    def test_p1_03_global_index_generation_stale_both_tabs(self):
        # единая версия индекса: изменение индекса в одной вкладке делает
        # устаревшими результаты обеих вкладок; снимок экспорта помнит версию
        h = os.path.join(FIX, "p103")
        try:
            for d in ("a", "b"):
                mk(os.path.join(h, d, "data", "inner.bin"), b"G" * ONE_MB)
            mk(os.path.join(h, "f1", "other.bin"), b"O" * ONE_MB)
            mk(os.path.join(h, "f2", "other.bin"), b"O" * ONE_MB)
            self.add_source(h)
            task_dir = self.start_and_wait({"kind": "dir", "min_size_mb": 0,
                                            "use_date": False})
            self.assertEqual(task_dir["result"]["group_count"], 1,
                             task_dir["result"]["groups"])
            _c, st = self.req("GET", "/api/state")
            gen1 = st["index"]["generation"]
            self.assertEqual(task_dir["result"]["index_generation"], gen1)
            # экспорт каталогов свежий
            code, _hdr, raw = self.raw_get("/api/export?kind=dir")
            self.assertEqual(code, 200, raw[:200])
            marks = server.xlsx_io.extract_marks(raw)
            eid = marks["rows"][0]["row_id"].split(":")[0]
            snap1 = server.move_engine.load_snapshot(server.STORE, eid)
            self.assertFalse(snap1["stale"])
            self.assertEqual(snap1["index_generation"], gen1)
            # изменение индекса в другой вкладке (refresh_only file)
            code, t = self.req("POST", "/api/scan",
                               {"kind": "file", "min_size_mb": 0,
                                "use_date": False, "walk": True,
                                "refresh_only": True})
            self.assertEqual(code, 200)
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
            _c, st2 = self.req("GET", "/api/state")
            gen2 = st2["index"]["generation"]
            self.assertGreater(gen2, gen1)
            # результат dir (построенный до изменения) теперь устарел
            code, _hdr, raw = self.raw_get("/api/export?kind=dir")
            self.assertEqual(code, 200, raw[:200])
            marks = server.xlsx_io.extract_marks(raw)
            eid = marks["rows"][0]["row_id"].split(":")[0]
            snap2 = server.move_engine.load_snapshot(server.STORE, eid)
            self.assertTrue(snap2["stale"])
            self.assertEqual(snap2["index_generation"], gen2)
            self.assertTrue(any("устарел" in (r.get("note") or "").lower()
                                for r in snap2["rows"]))
            # добавление источника тоже меняет версию индекса
            h2 = os.path.join(FIX, "p103b")
            os.makedirs(os.path.join(h2, "only"), exist_ok=True)
            mk(os.path.join(h2, "only", "one.bin"), b"1")
            self.add_source(h2)
            _c, st3 = self.req("GET", "/api/state")
            self.assertGreater(st3["index"]["generation"], gen2)
        finally:
            shutil.rmtree(h, ignore_errors=True)
            h2 = os.path.join(FIX, "p103b")
            if os.path.isdir(h2):
                shutil.rmtree(h2, ignore_errors=True)

    # ---- регрессии отчёта пользователя: старый индекс и активные источники ----

    def test_source_remove_preserves_index_and_readd_reuses(self):
        from urllib.parse import quote
        h = os.path.join(FIX, "keepidx")
        try:
            fa = os.path.join(h, "a", "f.bin")
            fb = os.path.join(h, "b", "f.bin")
            mk(fa, b"K" * ONE_MB)
            mk(fb, b"K" * ONE_MB)
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(task["result"]["group_count"], 1)
            walk_before = server.STORE.get_meta("last_walk")
            # удаляем источник: строки индекса в БД остаются, активные
            # счётчики становятся нулевыми, список источников сразу пуст
            code, b = self.req("DELETE", "/api/sources?path="
                               + quote(h, safe=""))
            self.assertEqual(code, 200, b)
            self.assertTrue(b["removed"])
            self.assertIsNotNone(server.STORE.get_file(fa))
            self.assertIsNotNone(server.STORE.get_file(fb))
            code, stt = self.req("GET", "/api/state")
            self.assertNotIn(h, stt["sources"])
            self.assertEqual(stt["index"]["files"], 0)
            self.assertEqual(stt["index"]["dirs"], 0)
            # повторно подключаем: индекс переиспользуется, обхода нет
            calls = []
            orig = server.walk_index

            def spy(*a, **kw):
                calls.append(list(a[0]) if a else kw.get("sources"))
                return orig(*a, **kw)

            server.walk_index = spy
            try:
                self.add_source(h)
                # счётчики активной области пересчитываются в фоне
                end = time.time() + 5
                while time.time() < end:
                    code, stt = self.req("GET", "/api/state")
                    if not stt["index"].get("stats_pending"):
                        break
                    time.sleep(0.02)
                self.assertEqual(stt["index"]["files"], 2)
                task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                            "use_date": False})
                self.assertEqual(task["result"]["group_count"], 1)
                self.assertEqual(task["result"]["files_total"], 2)
                self.assertEqual(calls, [], "обход при повторном подключении: %s" % calls)
                self.assertEqual(server.STORE.get_meta("last_walk"), walk_before)
            finally:
                server.walk_index = orig
            # только явное «Удалить индекс» очищает сохранённые строки
            code, b = self.req("POST", "/api/index/delete")
            self.assertEqual(code, 200, b)
            self.assertIsNone(server.STORE.get_file(fa))
            self.assertIsNone(server.STORE.get_file(fb))
        finally:
            shutil.rmtree(h)

    def test_adding_source_walks_only_new_source(self):
        h1 = os.path.join(FIX, "addwalk1")
        h2 = os.path.join(FIX, "addwalk2")
        try:
            mk(os.path.join(h1, "a", "f.bin"), b"W" * ONE_MB)
            mk(os.path.join(h2, "b", "f.bin"), b"W" * ONE_MB)
            self.add_source(h1)
            calls = []
            orig = server.walk_index

            def spy(*a, **kw):
                calls.append(list(a[0]) if a else kw.get("sources"))
                return orig(*a, **kw)

            server.walk_index = spy
            try:
                self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                     "use_date": False})
                self.assertEqual(calls, [[h1]])
                calls.clear()
                self.add_source(h2)
                task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                            "use_date": False})
                self.assertEqual(task["result"]["group_count"], 1)
                self.assertEqual(task["result"]["files_total"], 2)
                self.assertEqual(calls, [[h2]],
                                 "должен обходиться только новый источник: %s" % calls)
            finally:
                server.walk_index = orig
        finally:
            shutil.rmtree(h1)
            shutil.rmtree(h2)

    def test_old_index_rows_outside_active_sources_ignored(self):
        from urllib.parse import quote
        old = os.path.join(FIX, "oldscope")
        new = os.path.join(FIX, "newscope")
        try:
            mk(os.path.join(old, "a", "old.bin"), b"O" * ONE_MB)
            mk(os.path.join(old, "b", "old.bin"), b"O" * ONE_MB)
            mk(os.path.join(new, "c", "new.bin"), b"N" * ONE_MB)
            mk(os.path.join(new, "d", "new.bin"), b"N" * ONE_MB)
            self.add_source(old)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False})
            self.assertEqual(self.by_name(task["result"]["groups"], "old.bin")["count"], 2)
            code, _b = self.req("DELETE", "/api/sources?path=" + quote(old, safe=""))
            self.assertEqual(code, 200)
            self.add_source(new)
            calls = []
            orig = server.walk_index

            def spy(*a, **kw):
                calls.append(list(a[0]) if a else kw.get("sources"))
                return orig(*a, **kw)

            server.walk_index = spy
            try:
                task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                            "use_date": False})
            finally:
                server.walk_index = orig
            self.assertEqual(calls, [[new]])
            groups = task["result"]["groups"]
            self.assertEqual(len(groups), 1)
            self.assertEqual(groups[0]["name"], "new.bin")
            self.assertEqual(groups[0]["count"], 2)
            # старые строки целы, но в активные счётчики не входят
            self.assertIsNotNone(server.STORE.get_file(
                os.path.join(old, "a", "old.bin")))
            code, stt = self.req("GET", "/api/state")
            self.assertEqual(stt["index"]["files"], 2)
        finally:
            shutil.rmtree(old)
            shutil.rmtree(new)

    def test_cancel_after_walk_finishes_task(self):
        h = os.path.join(FIX, "cancelpost")
        try:
            mk(os.path.join(h, "a", "f.bin"), b"C" * ONE_MB)
            mk(os.path.join(h, "b", "f.bin"), b"C" * ONE_MB)
            self.add_source(h)
            orig = server.query_file_groups

            def slow_query(*a, **kw):
                cancel = kw.get("cancel")
                if cancel is not None:
                    cancel.wait(5)
                    return []
                return orig(*a, **kw)

            server.query_file_groups = slow_query
            try:
                code, t = self.req("POST", "/api/scan",
                                   {"kind": "file", "min_size_mb": 0,
                                    "use_date": False})
                self.assertEqual(code, 200, t)
                tid = t["id"]
                end = time.time() + 10
                while time.time() < end:
                    _, task = self.req("GET", "/api/task/" + tid)
                    if task.get("phase") == "query":
                        break
                    time.sleep(0.02)
                self.assertEqual(task.get("phase"), "query", task)
                self.assertEqual(task["state"], "running")
                code, _ = self.req("POST", "/api/task/%s/cancel" % tid)
                self.assertEqual(code, 200)
                task = self.wait_task(tid, timeout=10)
            finally:
                server.query_file_groups = orig
            self.assertEqual(task["state"], "cancelled", task)
            # обход был завершён до отмены — индекс не помечен неполным
            self.assertEqual(server.STORE.get_meta("walk_incomplete"), 0)
        finally:
            shutil.rmtree(h)

    def test_q_cancel_interrupts_long_sql(self):
        ev = threading.Event()
        caught = []

        def run():
            try:
                server.STORE.q_cancel(
                    "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL "
                    "SELECT x+1 FROM cnt WHERE x < 100000000) "
                    "SELECT SUM(x) FROM cnt", cancel=ev)
            except server.Cancelled:
                caught.append("cancelled")
            except Exception as e:
                caught.append("err:%s" % e)

        th = threading.Thread(target=run)
        th.start()
        time.sleep(0.05)
        ev.set()
        th.join(5)
        self.assertFalse(th.is_alive(), "q_cancel не прервал длинный SQL")
        self.assertEqual(caught, ["cancelled"])

    # ---- регрессии отчёта пользователя: кэш счётчиков, RAM обхода ----

    def test_stats_cache_avoids_count_per_request(self):
        # /api/state не должен делать COUNT(*) на каждый запрос: счётчики
        # кэшируются, refresh_stats их обновляет. Отчёт: COUNT по 9,5 ГБ
        # под записью обхода подвисал на минуты и блокировал и обход,
        # и загрузку страницы (прогресс «пропадал» после перезагрузки)
        import sqlite3
        st = server.STORE
        st.add("sources", "/")  # активная область — все абсолютные пути /c*
        st.upsert_file("/c1", "c1", 10, 1, 1000, 2.0)
        st.upsert_file("/c2", "c2", 10, 1, 1000, 2.0)
        st.refresh_stats()
        self.assertEqual(st.index_stats(), {"files": 2, "dirs": 0})
        # триггер обновляет инкрементальный счётчик и при внешней вставке
        conn = sqlite3.connect(self.db)
        conn.execute("INSERT INTO files (path, name, size, mtime, mtime_ns, "
                     "updated) VALUES ('/c3', 'c3', 10, 1, 1000, 2.0)")
        conn.commit()
        conn.close()
        self.assertEqual(st.index_stats(), {"files": 3, "dirs": 0})
        st.refresh_stats()
        self.assertEqual(st.index_stats(), {"files": 3, "dirs": 0})
        # после перезапуска счётчики восстанавливаются из source_counts
        st2 = server.Store(self.db)
        self.assertEqual(st2.index_stats(), {"files": 3, "dirs": 0})

    def test_stats_refresh_points(self):
        # счётчики согласованы с индексом в точках мутаций: обход (скан),
        # удаление источника, «Удалить индекс» — /api/state не врёт
        from urllib.parse import quote
        h = os.path.join(FIX, "statsr")
        try:
            mk(os.path.join(h, "a", "x.bin"), b"X" * ONE_MB)
            mk(os.path.join(h, "a", "y.bin"), b"Y" * ONE_MB)
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False, "walk": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            code, stt = self.req("GET", "/api/state")
            self.assertEqual(stt["index"]["files"], 2)
            # удаление источника исключает его из активной области: строки
            # индекса сохраняются, активный счётчик становится 0
            code, b = self.req("DELETE", "/api/sources?path="
                               + quote(h, safe=""))
            self.assertEqual(code, 200, b)
            code, stt = self.req("GET", "/api/state")
            self.assertEqual(stt["index"]["files"], 0)
            # повторный обход — счётчик снова совпадает с реальностью
            self.add_source(h)
            task = self.start_and_wait({"kind": "file", "min_size_mb": 0,
                                        "use_date": False, "walk": True})
            self.assertEqual(task["state"], "done", task.get("error"))
            code, stt = self.req("GET", "/api/state")
            self.assertEqual(stt["index"]["files"], 2)
            # «Удалить индекс» обнуляет счётчики
            code, b = self.req("POST", "/api/index/delete")
            self.assertEqual(code, 200, b)
            code, stt = self.req("GET", "/api/state")
            self.assertEqual(stt["index"]["files"], 0)
            self.assertEqual(stt["index"]["dirs"], 0)
        finally:
            shutil.rmtree(h)


    # ---- Целостность базы: защита старта, проверка после аварии ----

    def test_schema_failure_falls_back_to_memory(self):
        # Битая схема (миграция не проходит): ошибка не роняет приложение —
        # деградация в память; иначе на NAS контейнер ушёл бы в crash-loop
        db = os.path.join(FIX, "db_schema_fail.db")

        def boom(self):
            raise sqlite3.DatabaseError("database disk image is malformed")

        orig = server.Store._ensure_schema
        server.Store._ensure_schema = boom
        try:
            s = server.Store(db)
        finally:
            server.Store._ensure_schema = orig
        self.assertFalse(s.persistent)
        s.add("sources", "/x")
        self.assertEqual(s.list("sources"), ["/x"])

    def test_garbage_db_falls_back_to_memory(self):
        # Файл БД — мусор: connect ленив, ошибка вылезает на первом запросе;
        # Store обязан выжить и работать в памяти
        db = os.path.join(FIX, "db_garbage.db")
        with open(db, "wb") as f:
            f.write(b"not a sqlite database at all" * 64)
        s = server.Store(db)
        self.assertFalse(s.persistent)
        s.add("sources", "/x")
        self.assertEqual(s.list("sources"), ["/x"])

    def test_close_removes_wal_clean_restart_skips_check(self):
        # Аккуратное закрытие: checkpoint + удаление -wal; на чистом
        # рестарте проверять нечего (триггер честный, не на каждом старте)
        db = os.path.join(FIX, "db_clean_restart.db")
        s = server.Store(db)
        s.add("sources", "/x")
        self.assertTrue(os.path.getsize(db + "-wal") > 0)
        s.close()
        self.assertFalse(os.path.exists(db + "-wal"))
        s2 = server.Store(db)
        s2.startup_db_check()  # синхронно: нет WAL → нет проверки
        self.assertIsNone(s2.db_check)

    def test_startup_db_check_runs_after_dirty_shutdown(self):
        # Процесс убит: -wal ненулевой → проверка запускается и даёт ok
        db = os.path.join(FIX, "db_dirty_ok.db")
        s = server.Store(db)
        s.add("sources", "/x")
        self.assertTrue(os.path.getsize(db + "-wal") > 0)
        s2 = server.Store(db)  # «перезапуск» без закрытия первой БД
        s2.startup_db_check()
        self.assertIsNotNone(s2.db_check)
        self.assertEqual(s2.db_check["status"], "ok")

    def test_startup_db_check_detects_corruption(self):
        # Повреждение страницы таблицы, не читаемой при инициализации
        # (sources): init выживает, quick_check находит битую страницу
        db = os.path.join(FIX, "db_corrupt_check.db")
        s = server.Store(db)
        s.add("sources", "/x")
        s.close()  # чисто: WAL удалён — триггер будет создан заново записью
        s2 = server.Store(db)
        s2.add("excludes", "/y")  # запись → ненулевой -wal остался
        self.assertTrue(os.path.getsize(db + "-wal") > 0)
        raw = sqlite3.connect(db)
        try:
            page_size = raw.execute("PRAGMA page_size").fetchone()[0]
            root = raw.execute(
                "SELECT rootpage FROM sqlite_master "
                "WHERE name = 'sources'").fetchone()[0]
        finally:
            raw.close()
        self.assertGreater(root, 1)  # страницу 1 (заголовок+схема) не трогаем
        with open(db, "r+b") as f:
            f.seek(root * page_size)
            f.write(b"\xff" * 64)
        s2.startup_db_check()
        self.assertIsNotNone(s2.db_check)
        self.assertEqual(s2.db_check["status"], "corrupt")
        self.assertTrue(s2.db_check.get("detail"))

    def test_index_delete_recovers_from_corrupt_db(self):
        # «Удалить индекс» на повреждённой БД обязан завершиться успехом —
        # это путь восстановления из плашки «индекс повреждён»
        def boom():
            raise sqlite3.DatabaseError("database disk image is malformed")

        server.STORE.clear_index = boom
        code, body = self.req("POST", "/api/index/delete")
        self.assertEqual(code, 200, body)
        self.assertFalse(server.STORE.persistent)
        self.assertIsNone(server.STORE.db_check)

    def test_state_includes_db_check(self):
        code, st = self.req("GET", "/api/state")
        self.assertEqual(code, 200)
        self.assertIn("db_check", st)
        self.assertIsNone(st["db_check"])  # свежая БД, проверка не запускалась

    def test_logs_endpoint(self):
        # P3: журнал отдаёт строки с seq > since и текущий номер
        server.log("тест-журнал-%d" % int(time.time()))
        code, body = self.req("GET", "/api/logs?since=0")
        self.assertEqual(code, 200)
        self.assertTrue(any("тест-журнал" in ln for ln in body["lines"]))
        seq = body["seq"]
        code2, body2 = self.req("GET", "/api/logs?since=%d" % seq)
        self.assertEqual(code2, 200)
        self.assertNotIn("тест-журнал", " ".join(body2["lines"]))

    # ---- v2: обновление кода из UI ----

    def test_update_restart_does_not_block_on_store_close(self):
        # регрессия: checkpoint/close БД после большого обхода может
        # зависнуть; execv нового кода не должен его ждать
        real_execv = server.os.execv
        real_delay = server.RESTART_DELAY
        real_close = server.STORE.close
        gate = threading.Event()
        calls = []
        server.RESTART_DELAY = 0.05
        server.os.execv = lambda exe, args: calls.append(args)
        server.STORE.close = lambda: gate.wait(30)

        try:
            server.restart_into("/tmp/new-server.py")
            end = time.time() + 2
            while time.time() < end and not calls:
                time.sleep(0.02)
            self.assertEqual(len(calls), 1,
                             "execv не вызван, пока STORE.close заблокирован")
            self.assertEqual(calls[0], [sys.executable, "/tmp/new-server.py"])
        finally:
            gate.set()
            server.os.execv = real_execv
            server.RESTART_DELAY = real_delay
            server.STORE.close = real_close

    def test_close_store_best_effort_timeout(self):
        real_close = server.STORE.close
        gate = threading.Event()
        server.STORE.close = lambda: gate.wait(30)
        try:
            started = time.time()
            ok = server._close_store_best_effort(0.15)
            elapsed = time.time() - started
            self.assertFalse(ok)
            self.assertLess(elapsed, 2.0,
                            "best-effort close должен вернуться по таймауту")
        finally:
            gate.set()
            server.STORE.close = real_close

    def test_update_refused_while_task_running(self):
        # своп кода под пишущим обходом недопустим — 409
        server.TASKS["fake-running"] = {
            "id": "fake-running", "kind": "file_scan", "state": "running",
            "created": time.time()}
        try:
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 409, body)
        finally:
            server.TASKS.pop("fake-running", None)

    def test_update_swaps_backs_up_and_restarts(self):
        root = server.update_root()
        shutil.rmtree(root, ignore_errors=True)
        cur = os.path.join(root, "current")
        os.makedirs(cur)
        with open(os.path.join(cur, "server.py"), "w") as f:
            f.write("OLD = 1\n")
        real_fetch, real_execv = server.fetch_url, server.os.execv
        real_delay = server.RESTART_DELAY
        server.RESTART_DELAY = 0.05
        calls = []
        server.os.execv = lambda exe, args: calls.append(args)

        def fake_fetch(url, timeout=30):
            if url.endswith("FILES"):
                return b"server.py\n"
            return b"STUB = 1\n"

        server.fetch_url = fake_fetch
        try:
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 200, body)
            self.assertTrue(body["restarting"])
            # новый код на месте, прежний — бэкап в prev (только кода)
            with open(os.path.join(cur, "server.py")) as f:
                self.assertEqual(f.read(), "STUB = 1\n")
            self.assertTrue(os.path.isdir(os.path.join(root, "prev")))
            time.sleep(0.4)  # даём таймеру перезапуска сработать
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0],
                             [sys.executable, os.path.join(cur, "server.py")])
        finally:
            server.fetch_url = real_fetch
            server.os.execv = real_execv
            server.RESTART_DELAY = real_delay
            shutil.rmtree(root, ignore_errors=True)

    def test_update_parallel_rejected_and_lock_released(self):
        # одновременное обновление отклоняется 409; после ошибки/неудачного
        # запуска блокировка снимается, кнопку можно нажать снова
        root = server.update_root()
        shutil.rmtree(root, ignore_errors=True)
        cur = os.path.join(root, "current")
        os.makedirs(cur)
        with open(os.path.join(cur, "server.py"), "w") as f:
            f.write("OLD = 1\n")
        real_fetch, real_execv = server.fetch_url, server.os.execv
        real_delay = server.RESTART_DELAY
        server.RESTART_DELAY = 0.05
        calls = []
        server.os.execv = lambda exe, args: calls.append(args)
        gate = threading.Event()
        started = threading.Event()

        def slow_fetch(url, timeout=30):
            if url.endswith("FILES"):
                return b"server.py\n"
            started.set()
            gate.wait(5)
            return b"STUB = 1\n"

        server.fetch_url = slow_fetch
        first = []

        def run_first():
            first.append(self.req("POST", "/api/update"))

        try:
            th = threading.Thread(target=run_first)
            th.start()
            self.assertTrue(started.wait(5), "первое обновление не началось")
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 409, body)
            self.assertIn("уже выполняется", body["error"])
            # на время обновления новые задачи и мутации запрещены
            code, body = self.req("POST", "/api/scan",
                                  {"kind": "file", "min_size_mb": 0,
                                   "use_date": False})
            self.assertEqual(code, 409, body)
            code, body = self.req("POST", "/api/sources", {"path": FIX})
            self.assertEqual(code, 409, body)
            code, body = self.req("POST", "/api/index/delete")
            self.assertEqual(code, 409, body)
            gate.set()
            th.join(10)
            self.assertEqual(first and first[0][0], 200, first)
            time.sleep(0.3)  # таймер тестового execv снимает блокировку
            self.assertFalse(server._UPDATE_LOCK.locked())
            # ошибка скачивания тоже снимает блокировку
            def bad_fetch(url, timeout=30):
                if url.endswith("FILES"):
                    return b"server.py\n"
                raise OSError("network down")
            server.fetch_url = bad_fetch
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 500, body)
            self.assertIn("network down", body["error"])
            self.assertFalse(server._UPDATE_LOCK.locked())
        finally:
            gate.set()
            server.fetch_url = real_fetch
            server.os.execv = real_execv
            server.RESTART_DELAY = real_delay
            if server._UPDATE_LOCK.locked():
                server._UPDATE_LOCK.release()
            shutil.rmtree(root, ignore_errors=True)

    def test_update_restart_setup_error_releases_lock(self):
        root = server.update_root()
        shutil.rmtree(root, ignore_errors=True)
        cur = os.path.join(root, "current")
        os.makedirs(cur)
        with open(os.path.join(cur, "server.py"), "w") as f:
            f.write("OLD = 1\n")
        real_fetch, real_restart = server.fetch_url, server.restart_into
        server.fetch_url = lambda url, timeout=30: (
            b"server.py\n" if url.endswith("FILES") else b"STUB = 1\n")

        def broken_restart(path, on_fail=None):
            raise RuntimeError("cannot start timer")

        server.restart_into = broken_restart
        try:
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 500, body)
            self.assertIn("cannot start timer", body["error"])
            self.assertFalse(server._UPDATE_LOCK.locked())
        finally:
            server.fetch_url = real_fetch
            server.restart_into = real_restart
            if server._UPDATE_LOCK.locked():
                server._UPDATE_LOCK.release()
            shutil.rmtree(root, ignore_errors=True)

    def test_update_swap_failure_rolls_back_current(self):
        root = server.update_root()
        shutil.rmtree(root, ignore_errors=True)
        cur = os.path.join(root, "current")
        os.makedirs(cur)
        with open(os.path.join(cur, "server.py"), "w") as f:
            f.write("OLD = 1\n")
        real_fetch = server.fetch_url
        real_replace = server.os.replace
        server.fetch_url = lambda url, timeout=30: (
            b"server.py\n" if url.endswith("FILES") else b"STUB = 1\n")

        def flaky_replace(src, dst):
            if os.path.basename(os.path.dirname(src)).startswith("app") and \
                    os.path.basename(src).startswith("staging-"):
                raise OSError(28, "No space left on device")
            return real_replace(src, dst)

        server.os.replace = flaky_replace
        try:
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 500, body)
            self.assertFalse(server._UPDATE_LOCK.locked())
            with open(os.path.join(cur, "server.py")) as f:
                self.assertEqual(f.read(), "OLD = 1\n")
        finally:
            server.fetch_url = real_fetch
            server.os.replace = real_replace
            if server._UPDATE_LOCK.locked():
                server._UPDATE_LOCK.release()
            shutil.rmtree(root, ignore_errors=True)

    def test_origin_check_blocks_cross_site_mutations(self):
        # запрос без Origin/Referer (curl/тесты) разрешён; чужой Origin — 403
        import urllib.request
        data = json.dumps({"kind": "file"}).encode("utf-8")
        r = urllib.request.Request(self.base + "/api/scan", data=data,
                                   method="POST",
                                   headers={"Content-Type": "application/json",
                                            "Origin": "http://evil.example"})
        with self.assertRaises(urllib.error.HTTPError) as cm:
            urllib.request.urlopen(r, timeout=10)
        self.assertEqual(cm.exception.code, 403)
        r = urllib.request.Request(
            self.base + "/api/scan", data=data, method="POST",
            headers={"Content-Type": "application/json",
                     "Referer": "http://evil.example/page"})
        with self.assertRaises(urllib.error.HTTPError) as cm:
            urllib.request.urlopen(r, timeout=10)
        self.assertEqual(cm.exception.code, 403)
        # свой Origin совпадает с Host — пропускается (здесь дальше 400:
        # нет источников, но не 403)
        r = urllib.request.Request(self.base + "/api/scan", data=data,
                                   method="POST",
                                   headers={"Content-Type": "application/json",
                                            "Origin": self.base})
        with self.assertRaises(urllib.error.HTTPError) as cm:
            urllib.request.urlopen(r, timeout=10)
        self.assertEqual(cm.exception.code, 400)

    def test_update_check_timeout_releases_lock(self):
        # зависшая проверка кода прерывается через 2 минуты (таймаут),
        # ошибка показывается на экране, current не меняется, блокировка снята
        self.assertEqual(server.UPDATE_CHECK_TIMEOUT, 120)
        root = server.update_root()
        shutil.rmtree(root, ignore_errors=True)
        cur = os.path.join(root, "current")
        os.makedirs(cur)
        with open(os.path.join(cur, "server.py"), "w") as f:
            f.write("OLD = 1\n")
        real_fetch = server.fetch_url
        real_run = server.subprocess.run
        server.fetch_url = lambda url, timeout=30: (
            b"server.py\n" if url.endswith("FILES") else b"STUB = 1\n")

        def fake_run(cmd, **kw):
            raise server.subprocess.TimeoutExpired(cmd, kw.get("timeout", 120))

        server.subprocess.run = fake_run
        try:
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 500, body)
            self.assertIn("таймаут 120", body["error"])
            self.assertIn("compile", body["error"])
            self.assertFalse(server._UPDATE_LOCK.locked())
            with open(os.path.join(cur, "server.py")) as f:
                self.assertEqual(f.read(), "OLD = 1\n")
            self.assertEqual(os.listdir(root), ["current"])
        finally:
            server.fetch_url = real_fetch
            server.subprocess.run = real_run
            if server._UPDATE_LOCK.locked():
                server._UPDATE_LOCK.release()
            shutil.rmtree(root, ignore_errors=True)

    def test_update_broken_code_not_swapped(self):
        # сломанный код не становится current: compile-проверка до подмены
        root = server.update_root()
        shutil.rmtree(root, ignore_errors=True)
        real_fetch = server.fetch_url
        server.fetch_url = lambda url, timeout=30: (
            b"server.py\n" if url.endswith("FILES") else b"def broken(:\n")
        try:
            code, body = self.req("POST", "/api/update")
            self.assertEqual(code, 500, body)
            self.assertIn("compile", body["error"])
            self.assertFalse(os.path.isdir(os.path.join(root, "current")))
            self.assertEqual(os.listdir(root), [])  # staging убран
        finally:
            server.fetch_url = real_fetch
            shutil.rmtree(root, ignore_errors=True)

    def test_walk_heartbeat(self):
        # хартбит: при HB_INTERVAL=0 пишется на каждой итерации — журнал
        # всегда имеет свежий контекст рядом с возможной точкой смерти
        root = os.path.join(FIX, "hb_tree")
        for i in range(5):
            mk(os.path.join(root, "d%d" % i, "f.txt"), b"x")
        real = server.HB_INTERVAL
        server.HB_INTERVAL = 0
        try:
            server.walk_index([root], [],
                              {"files_seen": 0, "dirs_seen": 0, "message": ""},
                              threading.Event())
            lines, _seq = server.logs_since(0)
            self.assertTrue(any("хартбит" in ln for ln in lines))
        finally:
            server.HB_INTERVAL = real


def ref_dir_sig(root):
    """B: независимая reference-реализация ОРИГИНАЛЬНОГО алгоритма подписей:
    списки Python-строк, префикс «имя/» на полную строку ребёнка, сортировка
    строк, join "\\n", sha256. Возвращает {path: (size, count, dsig, nsig,
    read_ok, dlines, nlines)} — строки детей нужны только для проверки.
    Путь допустим только для полного чтения дерева (без excluded/symlink)."""
    out = {}

    def rec(d):
        entries = []
        kids = []
        own_s = own_c = 0
        for ent in os.scandir(d):
            if ent.is_symlink():
                continue
            if ent.is_dir(follow_symlinks=False):
                kids.append(ent.path)
                rec(ent.path)
                try:
                    cmt = int(os.stat(ent.path).st_mtime)
                except OSError:
                    cmt = 0
                entries.append([ent.name, "d", 0, cmt])
            elif ent.is_file(follow_symlinks=False):
                info = ent.stat(follow_symlinks=False)
                own_s += info.st_size
                own_c += 1
                entries.append([ent.name, "f", info.st_size, int(info.st_mtime)])
        entries.sort(key=lambda e: (e[0], e[1]))
        kmap = {os.path.basename(k): k for k in kids}
        dlines = []
        nls = []
        s, c = own_s, own_c
        for name, kind, size, m in entries:
            pl = "%s\t%s\t%d" % (name, kind, m)
            dlines.append("%d\t%s" % (len(pl.encode("utf-8")), pl))
            npl = "%s\t%s\t%d" % (name, kind, size)
            nls.append("%d\t%s" % (len(npl.encode("utf-8")), npl))
            if kind == "d":
                kp = kmap.get(name)
                if kp in out:
                    s += out[kp][0]
                    c += out[kp][1]
                    for ln in out[kp][5]:
                        dl = name + "/" + ln
                        dlines.append("%d\t%s" % (len(dl.encode("utf-8")), dl))
                    for ln in out[kp][6]:
                        dl = name + "/" + ln
                        nls.append("%d\t%s" % (len(dl.encode("utf-8")), dl))
        dlines.sort()
        nls.sort()
        dsig = hashlib.sha256("\n".join(dlines).encode("utf-8")).hexdigest()
        nsig = hashlib.sha256("\n".join(nls).encode("utf-8")).hexdigest()
        out[d] = (s, c, dsig, nsig, 1, dlines, nls)

    rec(root)
    return out


class TestBoundedSignatures(unittest.TestCase):
    """B: побайтовая эквивалентность подписей, отмена в агрегации, журнал."""

    @classmethod
    def setUpClass(cls):
        build_fixtures()

    @classmethod
    def tearDownClass(cls):
        _rmtree_fix(FIX)

    def setUp(self):
        db = os.path.join(FIX, "db_%s.db" % self._testMethodName)
        if os.path.exists(db):
            os.remove(db)
        server.STORE = server.Store(db)
        self.db = db

    def test_signatures_match_reference(self):
        # B: dsig/nsig/size/count/read_ok побайтово равны старому алгоритму
        # на дереве с юникодом, \t в именах, пустым каталогом, вложенностью
        # и широкими соседями (путь поглощения прогонов через pop)
        root = os.path.join(FIX, "golden_sig")
        mk(os.path.join(root, "a", "x", "inner.txt"), b"D" * 10, T - 5)
        mk(os.path.join(root, "a", "b.txt"), b"B" * 20)
        os.makedirs(os.path.join(root, "a", "empty"), exist_ok=True)
        mk(os.path.join(root, "a\ttab.txt"), b"t", T + 3)
        os.makedirs(os.path.join(root, "папка", "вложенный"), exist_ok=True)
        mk(os.path.join(root, "папка", "файл.txt"), "у".encode("utf-8"), T - 1)
        for i in range(40):
            mk(os.path.join(root, "wide", "f%02d.bin" % i), bytes([i]) * (i + 1))
        lw = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        server.walk_index([root], [], lw, threading.Event())
        ref = ref_dir_sig(root)
        for path, vals in ref.items():
            row = server.STORE.q(
                "SELECT size, count, dsig, nsig, read_ok FROM dirs "
                "WHERE path = ?", (path,))
            self.assertEqual(len(row), 1, path)
            self.assertEqual(
                (row[0][0], row[0][1], row[0][2], row[0][3], row[0][4]),
                vals[:5], path)

    def test_cancel_during_signature_aggregation(self):
        # B: отмена проверяется в агрегации — обход прерывается, а не
        # доводит миллионы каталогов до конца
        root = os.path.join(FIX, "cancel_agg")
        for i in range(3):
            mk(os.path.join(root, "d%d" % i, "f.txt"), b"x" * (i + 1))
        cancel = threading.Event()
        real = server.STORE.set_dir_agg_sig

        def wrapped(*a, **kw):
            real(*a, **kw)
            cancel.set()  # отмена сразу после первого каталога

        server.STORE.set_dir_agg_sig = wrapped
        try:
            with self.assertRaises(server.Cancelled):
                server.walk_index([root], [],
                                  {"files_seen": 0, "dirs_seen": 0, "message": ""},
                                  cancel)
        finally:
            server.STORE.set_dir_agg_sig = real


if __name__ == "__main__":
    unittest.main(verbosity=2)
