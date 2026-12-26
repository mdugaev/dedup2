# -*- coding: utf-8 -*-
"""Тесты единого контракта прогресса: точный/оценочный процент, ETA,
пробный проход нового источника, отсутствие бегущей полоски в API."""

import json
import os
import shutil
import sys
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

import progress as progress_mod  # noqa: E402
import v4_store  # noqa: E402

FIX = os.path.join(ROOT, ".runtime", "tmp", "progfix")
T = 1700000000


def mk(path, data=b"x", mtime=T):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    os.utime(path, (mtime, mtime))


class TestProgressContract(unittest.TestCase):
    def test_exact_progress_percent_and_eta(self):
        t = {"id": "1", "phase": ""}
        progress_mod.start(t, "hash", "files", total=100, source="exact")
        progress_mod.update(t, phase="hash", unit="files", done=50,
                            total=100, message="/data/a.bin")
        snap = progress_mod.snapshot(t, "running")
        self.assertTrue(snap["known"])
        self.assertFalse(snap["estimated"])
        self.assertEqual(snap["percent"], 50.0)
        self.assertIsNone(snap["eta_sec"])  # ещё рано показывать ETA
        # имитируем 5 секунд стабильной работы (10 файлов/с)
        p = t["_prog"]
        now = time.monotonic()
        p["phase_started"] = now - 5.0
        p["samples"] = [(now - 5.0, 0), (now, 50)]
        snap = progress_mod.snapshot(t, "running")
        self.assertAlmostEqual(snap["rate"], 10.0, places=1)
        self.assertEqual(snap["eta_sec"], 5)
        # до завершения процент не достигает 100
        progress_mod.update(t, done=100, total=100)
        snap = progress_mod.snapshot(t, "running")
        self.assertEqual(snap["percent"], 99.0)
        snap = progress_mod.snapshot(t, "done")
        self.assertEqual(snap["percent"], 100.0)

    def test_estimated_sample_no_eta_and_revision(self):
        t = {"id": "2", "phase": ""}
        progress_mod.start(t, "walk", "objects", total=1000,
                           estimated=True, source="sample", done=0)
        progress_mod.update(t, phase="walk", unit="objects", done=900,
                            total=1000, files_done=500, dirs_done=400)
        p = t["_prog"]
        now = time.monotonic()
        p["phase_started"] = now - 30.0
        p["samples"] = [(now - 30.0, 0), (now, 900)]
        snap = progress_mod.snapshot(t, "running")
        self.assertTrue(snap["estimated"])
        self.assertEqual(snap["estimate_source"], "sample")
        self.assertEqual(snap["percent"], 90.0)
        self.assertIsNone(snap["eta_sec"])  # для грубой оценки ETA скрыта
        # оценка уточнена вверх — процент честно пересчитан, помечен revised
        progress_mod.update(t, done=950, total=2000)
        snap = progress_mod.snapshot(t, "running")
        self.assertEqual(snap["percent"], 47.5)
        self.assertTrue(snap["estimate_revised"])
        self.assertTrue(snap["estimated"])
        self.assertIsNone(snap["eta_sec"])

    def test_prev_index_eta_only_after_stability(self):
        t = {"id": "3", "phase": ""}
        progress_mod.start(t, "walk", "objects", total=1000,
                           estimated=True, source="prev_index", done=0)
        progress_mod.update(t, phase="walk", unit="objects", done=200,
                            total=1000)
        p = t["_prog"]
        now = time.monotonic()
        p["phase_started"] = now - 20.0
        p["estimate_changed_at"] = now - 1.0  # оценка только что изменилась
        p["samples"] = [(now - 20.0, 0), (now, 200)]
        snap = progress_mod.snapshot(t, "running")
        self.assertTrue(snap["estimated"])
        self.assertEqual(snap["percent"], 20.0)
        self.assertIsNone(snap["eta_sec"])
        p["estimate_changed_at"] = now - 20.0
        snap = progress_mod.snapshot(t, "running")
        self.assertIsNotNone(snap["eta_sec"])
        self.assertLess(snap["eta_sec"], 100)

    def test_unknown_total_has_no_percent_or_bouncing_bar(self):
        t = {"id": "4", "phase": ""}
        progress_mod.start(t, "walk", "objects", total=None, source=None,
                           message="/data")
        progress_mod.update(t, phase="walk", unit="objects", done=7,
                            files_done=5, dirs_done=2, message="/data/sub")
        snap = progress_mod.snapshot(t, "running")
        self.assertFalse(snap["known"])
        self.assertIsNone(snap["percent"])
        self.assertEqual(snap["done"], 7)
        self.assertEqual(snap["files_done"], 5)
        self.assertEqual(snap["dirs_done"], 2)
        self.assertEqual(snap["current_path"], "/data/sub")


class TestV4ProgressEvents(unittest.TestCase):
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

    def test_new_root_probe_exact_and_walk_progress(self):
        mk(os.path.join(self.src, "a", "f1.bin"), b"1")
        mk(os.path.join(self.src, "b", "f2.bin"), b"22")
        res = self.st.add_source(self.src)
        self.assertTrue(res["need_index"])
        events = []
        self.st.index_root(res["root_id"], progress=events.append)
        probe = [e for e in events if e.get("phase") == "probe"]
        self.assertTrue(probe)
        final_probe = [e for e in probe if e.get("total") is not None][-1]
        # маленькое дерево пробник обходит целиком => точный объём
        self.assertFalse(final_probe.get("estimated"))
        self.assertEqual(final_probe.get("estimate_source"), "exact")
        self.assertEqual(final_probe["total"], 5)  # 3 каталога + 2 файла
        walks = [e for e in events if e.get("phase") == "walk"]
        self.assertTrue(walks)
        self.assertTrue(all(e.get("unit") == "objects" for e in walks))
        self.assertTrue(all(e.get("total") == 5 for e in walks))
        dones = [e["done"] for e in walks]
        self.assertEqual(dones, sorted(dones))
        self.assertEqual(dones[-1], 5)
        self.assertTrue(any(e.get("phase") == "finalize" for e in events))

    def test_existing_root_uses_prev_index_and_subtree_estimate(self):
        mk(os.path.join(self.src, "a", "f.bin"), b"x")
        mk(os.path.join(self.src, "b", "f.bin"), b"y")
        res = self.st.add_source(self.src)
        self.st.index_root(res["root_id"])
        events = []
        self.st.update_subtree(self.src, progress=events.append)
        walks = [e for e in events if e.get("phase") == "walk"]
        self.assertTrue(walks)
        self.assertTrue(all(e.get("estimate_source") == "prev_index"
                            for e in walks))
        self.assertTrue(all(e.get("estimated") for e in walks))
        expected = 3 + 2  # root, a, b + 2 файла
        self.assertEqual(walks[0]["total"], expected)
        self.assertEqual(walks[-1]["done"], expected)

    def test_probe_incomplete_uses_sample_and_revises(self):
        # дерево больше лимита пробника: 1 + 20 + 100 каталогов и файлы
        for i in range(20):
            for j in range(5):
                mk(os.path.join(self.src, "d%02d" % i, "s%d" % j,
                                "f.bin"), b"x")
        res = self.st.add_source(self.src)
        events = []
        with mock.patch.object(v4_store, "PROBE_MAX_DIRS", 2):
            self.st.index_root(res["root_id"], progress=events.append)
        probe = [e for e in events if e.get("phase") == "probe"
                 and e.get("total") is not None]
        self.assertTrue(probe)
        self.assertTrue(probe[-1]["estimated"])
        self.assertEqual(probe[-1]["estimate_source"], "sample")
        walks = [e for e in events if e.get("phase") == "walk"]
        self.assertTrue(walks)
        self.assertTrue(all(e.get("estimated") for e in walks))
        totals = [e["total"] for e in walks]
        self.assertTrue(any(totals[i] > totals[i - 1]
                            for i in range(1, len(totals))),
                        "оценка должна уточняться вверх при обходе")
        actual = 121 + 100  # каталоги + файлы
        self.assertEqual(walks[-1]["done"], actual)


class TestApiTaskProgress(unittest.TestCase):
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
        import urllib.request
        import urllib.error
        self._urllib = (urllib.request, urllib.error)
        self.case = os.path.join(FIX, "api_" + self._testMethodName)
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

    def _req(self, method, path, body=None):
        urllib_request, urllib_error = self._urllib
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
        last = None
        while time.time() < end:
            code, t = self._req("GET", "/api/task/" + tid)
            self.assertEqual(code, 200, t)
            last = t
            if t["state"] != "running":
                return t
            time.sleep(0.02)
        self.fail("задача не завершилась: %r" % (last,))

    def _add_source(self):
        code, r = self._req("POST", "/api/sources", {"path": self.src})
        self.assertEqual(code, 200, r)
        if r.get("task_id"):
            t = self._wait(r["task_id"])
            self.assertEqual(t["state"], "done", t.get("error"))
            # конечный снимок задачи не отдаёт внутренний _prog
            self.assertIn("progress", t)
            self.assertNotIn("_prog", t)
        return r

    def test_groups_build_progress_modes(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "f.bin"), b"X" * 100)
        self._add_source()
        code, r = self._req("POST", "/api/groups/build", {})
        self.assertEqual(code, 200, r)
        t = self._wait(r["id"])
        self.assertEqual(t["state"], "done", t.get("error"))
        p = t["progress"]
        self.assertEqual(p["phase"], "groups")
        self.assertEqual(p["unit"], "modes")
        self.assertTrue(p["known"])
        self.assertFalse(p["estimated"])
        self.assertEqual(p["total"], 6)
        self.assertEqual(p["done"], 6)
        self.assertEqual(p["percent"], 100.0)

    def test_verify_search_and_bench_progress(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "f.bin"), b"V" * 1000)
        self._add_source()
        code, r = self._req("POST", "/api/groups/build", {})
        self.assertEqual(code, 200, r)
        self.assertEqual(self._wait(r["id"])["state"], "done")
        code, s = self._req("POST", "/api/search", {
            "kind": "file", "min_size_mb": 0, "use_date": False,
            "use_hash": False, "hash_mb": 1})
        self.assertEqual(code, 200, s)
        code, r = self._req("POST", "/api/search/%s/verify" % s["search_id"], {})
        self.assertEqual(code, 200, r)
        t = self._wait(r["id"])
        self.assertEqual(t["state"], "done", t.get("error"))
        p = t["progress"]
        self.assertEqual(p["phase"], "verify")
        self.assertEqual(p["unit"], "objects")
        self.assertFalse(p["known"])
        self.assertIsNone(p["percent"])  # объём заранее неизвестен
        self.assertEqual(p["done"], 2)
        self.assertEqual(p["files_done"], 2)
        # bench: точный прогресс в байтах
        fpath = os.path.join(self.src, "a", "bench.bin")
        mk(fpath, b"B" * (2 * 1024 * 1024 + 7))
        code, r = self._req("POST", "/api/bench/hash", {"path": fpath})
        self.assertEqual(code, 200, r)
        t = self._wait(r["id"])
        self.assertEqual(t["state"], "done", t.get("error"))
        p = t["progress"]
        self.assertEqual(p["phase"], "read")
        self.assertEqual(p["unit"], "bytes")
        self.assertTrue(p["known"])
        self.assertFalse(p["estimated"])
        self.assertEqual(p["total"], 2 * 1024 * 1024 + 7)
        self.assertEqual(p["done"], p["total"])
        self.assertEqual(p["percent"], 100.0)

    def test_state_exposes_single_active_task(self):
        t = {
            "id": "99999", "kind": "index_refresh", "state": "running",
            "created": time.time(), "phase": "walk", "message": "/data/x",
            "files_seen": 3, "dirs_seen": 1,
            "cancel": threading.Event(), "pause": threading.Event(),
        }
        progress_mod.start(t, "walk", "objects", total=10, estimated=True,
                           source="sample", done=4, files_done=3, dirs_done=1,
                           message="/data/x")
        with self.server._TASKS_LOCK:
            self.server.TASKS["99999"] = t
        try:
            code, st = self._req("GET", "/api/state")
            self.assertEqual(code, 200, st)
            at = st.get("active_task")
            self.assertIsNotNone(at, st)
            self.assertEqual(at["id"], "99999")
            self.assertEqual(at["kind"], "index_refresh")
            self.assertEqual(at["state"], "running")
            p = at["progress"]
            self.assertEqual(p["phase"], "walk")
            self.assertTrue(p["known"])
            self.assertTrue(p["estimated"])
            self.assertEqual(p["done"], 4)
            # завершённая задача не считается активной
            t["state"] = "done"
            code, st = self._req("GET", "/api/state")
            self.assertEqual(code, 200)
            self.assertIsNone(st.get("active_task"))
        finally:
            with self.server._TASKS_LOCK:
                self.server.TASKS.pop("99999", None)

    def test_index_refresh_progress_fields(self):
        for d in ("a", "b"):
            mk(os.path.join(self.src, d, "f.bin"), b"Y" * 50)
        self._add_source()
        code, r = self._req("POST", "/api/index/refresh", {"scope": "all"})
        self.assertEqual(code, 200, r)
        t = self._wait(r["id"])
        self.assertEqual(t["state"], "done", t.get("error"))
        p = t["progress"]
        self.assertIn("phase", p)
        self.assertIn("unit", p)
        self.assertIn("known", p)
        self.assertIn("estimated", p)
        self.assertIn("estimate_source", p)
        self.assertIn("elapsed_sec", p)
        self.assertEqual(p["done"], 5)  # 3 каталога + 2 файла в finalize
        self.assertEqual(p["dirs_done"], 3)
        self.assertEqual(p["files_done"], 2)


if __name__ == "__main__":
    unittest.main()
