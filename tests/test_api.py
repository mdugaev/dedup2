# -*- coding: utf-8 -*-
"""Тесты API и движка поиска дубликатов.

Фикстуры создаются только в .runtime/tmp/testfix и удаляются в конце.
Сервер поднимается in-process на 127.0.0.1 с порт 0.
"""

import csv
import hashlib
import io
import json
import os
import shutil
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
        end = time.time() + timeout
        while time.time() < end:
            code, task = self.req("GET", "/api/task/" + t["id"])
            self.assertEqual(code, 200)
            if task["state"] != "running":
                return task
            time.sleep(0.05)
        self.fail("задача не завершилась за %s с" % timeout)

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

    def wait_verify(self, vid):
        end = time.time() + 60
        while time.time() < end:
            code, vt = self.req("GET", "/api/task/" + vid)
            if vt["state"] != "running":
                return vt
            time.sleep(0.05)
        self.fail("расширенная проверка не завершилась")

    @staticmethod
    def by_name(groups, name):
        for g in groups:
            if g["name"] == name:
                return g
        return None

    # ---- базовые маршруты ----

    def test_health_and_static(self):
        code, h = self.req("GET", "/api/health")
        self.assertEqual(code, 200)
        self.assertTrue(h["ok"])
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

    # ---- расширенная проверка файлов ----

    def test_verify_files(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        code, v = self.req("POST", "/api/verify", {"scan_id": task["id"]})
        self.assertEqual(code, 200, v)
        end = time.time() + 60
        while time.time() < end:
            code, vt = self.req("GET", "/api/task/" + v["id"])
            if vt["state"] != "running":
                break
            time.sleep(0.05)
        self.assertEqual(vt["state"], "done", vt.get("error"))
        vres = vt["result"]
        self.assertEqual(vres["errors_total"], 0)
        rep = self.by_name(vres["groups"], "report.pdf")
        # d1-d3 совпали, d4 — отдельно
        sizes = sorted(len(h["files"]) for h in rep["hashes"])
        self.assertEqual(sizes, [1, 3])
        x = self.by_name(vres["groups"], "x.dat")
        # первые 1 МБ одинаковы → одна корзина из двух файлов
        self.assertEqual(len(x["hashes"]), 1)
        self.assertEqual(len(x["hashes"][0]["files"]), 2)

    def test_verify_unknown_scan(self):
        code, _ = self.req("POST", "/api/verify", {"scan_id": "99999"})
        self.assertEqual(code, 404)

    def test_export(self):
        with server._LAST_LOCK:
            for k in server.LAST_RESULTS:
                server.LAST_RESULTS[k] = {"scan": None, "verify": None, "params": None}
        code, _ = self.req("GET", "/api/export?format=csv")
        self.assertEqual(code, 400)

        self.add_source(os.path.join(FIX, "files"))
        t = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        code, v = self.req("POST", "/api/verify", {"scan_id": t["id"]})
        self.assertEqual(code, 200)
        self.assertEqual(self.wait_verify(v["id"])["state"], "done")

        self.add_source(os.path.join(FIX, "dirs"))
        t2 = self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        code, v2 = self.req("POST", "/api/verify", {"scan_id": t2["id"]})
        self.assertEqual(code, 200)
        self.assertEqual(self.wait_verify(v2["id"])["state"], "done")

        # JSON: полный слепок обоих режимов
        code, _hdr, raw = self.raw_get("/api/export?format=json")
        self.assertEqual(code, 200)
        data = json.loads(raw.decode("utf-8"))
        self.assertEqual(set(data["results"]), {"file", "dir"})
        rep = self.by_name(data["results"]["file"]["scan"]["groups"], "report.pdf")
        self.assertEqual(len(rep["all_files"]), 4)
        self.assertIsNotNone(data["results"]["file"]["verify"])
        self.assertEqual(len(data["results"]["dir"]["scan"]["groups"]), 3)

        # CSV: одна таблица, строка на каждую найденную запись
        code, hdr, raw = self.raw_get("/api/export?format=csv")
        self.assertEqual(code, 200)
        self.assertIn("attachment", hdr.get("Content-Disposition", ""))
        rows = list(csv.reader(io.StringIO(raw.decode("utf-8-sig"))))
        self.assertEqual(rows[0], server.Handler.CSV_HEADER)
        self.assertEqual(len(rows) - 1, 12)  # 4 report + 2 x.dat + 4 data + 2 sub
        counts = {}
        for r in rows[1:]:
            counts[(r[1], r[3])] = counts.get((r[1], r[3]), 0) + 1
        self.assertEqual(counts[("file", "report.pdf")], 4)
        self.assertEqual(counts[("file", "x.dat")], 2)
        self.assertEqual(counts[("dir", "data")], 4)
        self.assertEqual(counts[("dir", "sub")], 2)
        hashed = [r for r in rows[1:] if r[15]]
        self.assertTrue(hashed)
        self.assertTrue(all(r[10] == "yes" for r in hashed))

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
        # x.dat: совпадают первые 1 МБ (хэш префикса) → группа;
        # log.txt: одинаковое содержимое, даты игнорируются → группа
        names = {g["name"]: g["count"] for g in res["groups"]}
        self.assertEqual(names, {"report.pdf": 3, "x.dat": 2, "log.txt": 2})
        self.assertEqual(res["files_total"], 7)
        for g in res["groups"]:
            self.assertTrue(g["hash"])
            self.assertGreaterEqual(g["count"], 2)
        # расширенная проверка в хэш-режиме не нужна и недоступна
        code, _ = self.req("POST", "/api/verify", {"scan_id": task["id"]})
        self.assertEqual(code, 409)

    def test_scan_hash_bad_mb(self):
        self.add_source(os.path.join(FIX, "files"))
        code, _ = self.req("POST", "/api/scan", {"kind": "file", "min_size_mb": 1,
                                                 "use_hash": True, "hash_mb": 0})
        self.assertEqual(code, 400)
        code, _ = self.req("POST", "/api/scan", {"kind": "file", "min_size_mb": 1,
                                                 "use_hash": True, "hash_mb": "x"})
        self.assertEqual(code, 400)

    def test_export_hash_mode(self):
        with server._LAST_LOCK:
            for k in server.LAST_RESULTS:
                server.LAST_RESULTS[k] = {"scan": None, "verify": None, "params": None}
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                                    "use_hash": True, "hash_mb": 2})
        self.assertEqual(task["state"], "done")
        code, _hdr, raw = self.raw_get("/api/export?format=csv")
        self.assertEqual(code, 200)
        rows = list(csv.reader(io.StringIO(raw.decode("utf-8-sig"))))
        self.assertEqual(rows[0], server.Handler.CSV_HEADER)
        # при префиксе 2 МБ x.dat (разные хвосты в пределах 2 МБ) не дубликаты:
        # только report.pdf (3) и log.txt (2)
        self.assertEqual(len(rows) - 1, 5)
        names = {r[3] for r in rows[1:]}
        self.assertEqual(names, {"report.pdf", "log.txt"})
        for r in rows[1:]:
            self.assertEqual(r[10], "yes")          # verified
            self.assertEqual(r[8], "True")          # use_hash
            self.assertEqual(r[9], "2")             # hash_mb
            self.assertTrue(r[15])                  # hash
            self.assertEqual(r[16], "2")             # hash_prefix_mb (из params)
            self.assertGreaterEqual(int(r[17]), 2)  # match_count

    # ---- пауза/продолжение хэширования ----

    def test_checkpoint_store(self):
        server.STORE.save_paused("file", "scan_file", {"hash_mb": 1},
                                 {"ckpt": {"done": {"a": "h"}}, "scan_result": None})
        rec = server.STORE.get_paused("file")
        self.assertEqual(rec["kind"], "scan_file")
        self.assertEqual(rec["payload"]["ckpt"], {"done": {"a": "h"}})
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
        self.assertEqual(st["settings"]["file"],
                         {"min_size_mb": 2.5, "use_date": False,
                          "use_hash": False, "hash_mb": 7})

    def test_completed_persist(self):
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": True})
        rec = server.STORE.get_completed("file")
        self.assertIsNotNone(rec)
        self.assertEqual(len(rec["data"]["scan"]["groups"]), 2)
        # восстановление в память после «рестарта»
        with server._LAST_LOCK:
            server.LAST_RESULTS["file"] = {"scan": None, "verify": None, "params": None}
        server.STORE = server.Store(self.db)
        server.load_persisted()
        with server._LAST_LOCK:
            self.assertIsNotNone(server.LAST_RESULTS["file"]["scan"])
        code, data = self.req("GET", "/api/last?tab=file")
        self.assertEqual(code, 200)
        self.assertEqual(data["scan"]["group_count"], 2)

    def test_completed_limit(self):
        old = server.COMPLETED_LIMIT
        try:
            server.COMPLETED_LIMIT = 10
            self.assertFalse(server.STORE.save_completed("file", {"x": "y" * 100}))
        finally:
            server.COMPLETED_LIMIT = old

    def test_hash_prefix_larger_than_file(self):
        self.add_source(os.path.join(FIX, "files"))
        task = self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False,
                                    "use_hash": True, "hash_mb": 5})
        self.assertEqual(task["state"], "done")
        expect = hashlib.sha256(b"R" * TWO_MB).hexdigest()
        rep = self.by_name(task["result"]["groups"], "report.pdf")
        self.assertEqual(rep["hash"], expect)

    def test_scan_files_pause_resume_unit(self):
        class StubPause:
            def __init__(self, n):
                self.n = n
                self.calls = 0

            def is_set(self):
                self.calls += 1
                return self.calls > self.n

        src = [os.path.join(FIX, "files")]
        st = {"files_seen": 0, "dirs_seen": 0, "message": "", "pause": StubPause(2)}
        with self.assertRaises(server.Paused) as cm:
            server.scan_files(src, [], 0, False, st, threading.Event(),
                              use_hash=True, hash_mb=server.ONE_MB)
        ckpt = cm.exception.ckpt
        self.assertEqual(len(ckpt["done"]["0"]), 2)  # 2 файла уже посчитаны
        server.STORE.save_paused("file", "scan_file", {},
                                 {"ckpt": ckpt, "scan_result": None})
        loaded = server.STORE.get_paused("file")["payload"]["ckpt"]
        st2 = {"files_seen": 0, "dirs_seen": 0, "message": "",
               "pause": threading.Event()}
        res2 = server.scan_files(src, [], 0, False, st2, threading.Event(),
                                 use_hash=True, hash_mb=server.ONE_MB, resume=loaded)
        st3 = {"files_seen": 0, "dirs_seen": 0, "message": "", "pause": None}
        fresh = server.scan_files(src, [], 0, False, st3, threading.Event(),
                                  use_hash=True, hash_mb=server.ONE_MB)
        self.assertEqual(res2["groups"], fresh["groups"])
        server.STORE.delete_paused("file")

    def test_verify_pause_resume_unit(self):
        class StubPause:
            def __init__(self, n):
                self.n = n
                self.calls = 0

            def is_set(self):
                self.calls += 1
                return self.calls > self.n

        src = [os.path.join(FIX, "files")]
        st0 = {"files_seen": 0, "dirs_seen": 0, "message": "", "pause": None}
        scan = server.scan_files(src, [], 0, False, st0, threading.Event())
        st = {"files_seen": 0, "dirs_seen": 0, "message": "", "pause": StubPause(1)}
        with self.assertRaises(server.Paused) as cm:
            server.verify_files(scan, st, threading.Event(), server.ONE_MB)
        ckpt = cm.exception.ckpt
        total = sum(len(v) for v in ckpt["done"].values())
        self.assertEqual(total, 1)
        server.STORE.save_paused("file", "verify_file", {},
                                 {"ckpt": ckpt, "scan_result": scan})
        st2 = {"files_seen": 0, "dirs_seen": 0, "message": "",
               "pause": threading.Event()}
        res2 = server.verify_files(scan, st2, threading.Event(), server.ONE_MB,
                                   resume=server.STORE.get_paused("file")["payload"]["ckpt"])
        st3 = {"files_seen": 0, "dirs_seen": 0, "message": "", "pause": None}
        fresh = server.verify_files(scan, st3, threading.Event(), server.ONE_MB)
        self.assertEqual(res2["groups"], fresh["groups"])
        server.STORE.delete_paused("file")

    def test_pause_resume_api(self):
        gate = threading.Event()
        orig = server.fast_file_hash

        def gated_hash(path, prefix=server.ONE_MB):
            gate.wait(10)
            return orig(path, prefix)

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
            # пауза в фазе обхода недоступна — здесь фаза хэша, должна пройти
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
            end = time.time() + 10
            while time.time() < end:
                _, task = self.req("GET", "/api/task/" + tid)
                if task["state"] != "running":
                    break
                time.sleep(0.02)
            self.assertEqual(task["state"], "done", task.get("error"))
            self.assertTrue(task["result"]["hash_mode"])
            self.assertEqual({g["name"]: g["count"] for g in task["result"]["groups"]},
                             {"report.pdf": 3, "x.dat": 2, "log.txt": 2})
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

    def test_new_scan_invalidates_draft(self):
        server.STORE.save_paused(
            "file", "scan_file",
            {"min_size_mb": 1, "use_date": False, "use_hash": True, "hash_mb": 1},
            {"ckpt": {"done": {}, "errors": {}, "walk_groups": []}, "scan_result": None})
        self.add_source(os.path.join(FIX, "files"))
        self.start_and_wait({"kind": "file", "min_size_mb": 1, "use_date": False})
        self.assertIsNone(server.STORE.get_paused("file"))

    def test_draft_resume_after_restart(self):
        gate = threading.Event()
        orig = server.fast_file_hash

        def gated_hash(path, prefix=server.ONE_MB):
            gate.wait(10)
            return orig(path, prefix)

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
                         {"report.pdf": 3, "x.dat": 2, "log.txt": 2})
        self.assertIsNone(server.STORE.get_paused("file"))

    # ---- каталоги ----

    def test_scan_dirs(self):
        self.add_source(os.path.join(FIX, "dirs"))
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        # data(3072): p1/p2; sub(1024): p1/p2; data(2МБ): q1/q2
        sizes = sorted(g["size"] for g in res["groups"])
        self.assertEqual(sizes, [1024, 3072, TWO_MB])
        for g in res["groups"]:
            self.assertEqual(g["count"], 2)

    def test_verify_dirs(self):
        self.add_source(os.path.join(FIX, "dirs"))
        task = self.start_and_wait({"kind": "dir", "min_size_mb": 0, "use_date": False})
        code, v = self.req("POST", "/api/verify", {"scan_id": task["id"]})
        self.assertEqual(code, 200, v)
        end = time.time() + 60
        while time.time() < end:
            code, vt = self.req("GET", "/api/task/" + v["id"])
            if vt["state"] != "running":
                break
            time.sleep(0.05)
        self.assertEqual(vt["state"], "done", vt.get("error"))
        vres = vt["result"]
        for g in vres["groups"]:
            if g["size"] == TWO_MB:
                # q1/q2: содержимое разное → две корзины по одному каталогу
                self.assertEqual(len(g["hashes"]), 2)
                for h in g["hashes"]:
                    self.assertEqual(len(h["dirs"]), 1)
            else:
                # p1/p2 (data и sub): идентичны → одна корзина на два каталога
                self.assertEqual(len(g["hashes"]), 1)
                self.assertEqual(len(g["hashes"][0]["dirs"]), 2)

    def test_dirs_containment_unit(self):
        # «data» и «data/level/data», «level» и «data/level» — вложенные пары
        # одинакового размера; containment-фильтр схлопывает каждую в одну →
        # групп нет вообще (без фильтра было бы две).
        st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        res = server.scan_dirs([os.path.join(FIX, "nest", "base")], [], 0, False,
                               st, threading.Event())
        self.assertEqual(res["groups"], [])

    # ---- отмена и хранилище ----

    def test_cancel_unit(self):
        st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(server.Cancelled):
            server.scan_files([FIX], [], 0, False, st, cancel)
        with self.assertRaises(server.Cancelled):
            server.scan_dirs([FIX], [], 0, False, st, cancel)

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


if __name__ == "__main__":
    unittest.main(verbosity=2)
