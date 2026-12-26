# -*- coding: utf-8 -*-
"""Все move-сценарии tests/test_move.py, прогнанные на V4Store.

Наследует 70 сценариев из test_move.TestMove, но:
  * поднимает V4Store вместо legacy Store;
  * выборка/экспорт идут через основной путь v4.4:
    /api/search -> /api/export?search_id=...;
  * отдельные legacy-специфичные проверки внутренних таблиц/Store
    переопределены эквивалентами для V4Store.
"""

import json
import os
import shutil
import sys
import threading
import time
import unittest
import urllib.parse

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))
sys.path.insert(0, os.path.dirname(__file__))

import server  # noqa: E402
import v4_store  # noqa: E402
import xlsx_io  # noqa: E402
import move_engine  # noqa: E402
import test_move as _tm  # noqa: E402


class TestV4Move(_tm.TestMove):
    def setUp(self):
        self.case = os.path.join(_tm.MFIX, "v4_" + self._testMethodName)
        _tm.rmtree_force(self.case)
        os.makedirs(self.case, exist_ok=True)
        self.db = os.path.join(self.case, "v4.db")
        server.STORE = v4_store.V4Store(self.db)
        with server._TASKS_LOCK:
            server.TASKS.clear()
        with server._LAST_LOCK:
            for k in server.LAST_RESULTS:
                server.LAST_RESULTS[k] = {"scan": None, "verify": None,
                                          "params": None, "stale": False,
                                          "generation": None}
        with server._MOVE_LOCK:
            server.MOVE_STATE["upload"] = None
            server.MOVE_STATE["checked"] = None
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)
        self._searches = {}

    def add_source(self, path=None):
        code, body = self.req("POST", "/api/sources",
                              {"path": path or self.src})
        self.assertEqual(code, 200, body)
        if body.get("task_id"):
            t = self.wait_task(body["task_id"])
            self.assertEqual(t["state"], "done", t.get("error", t))

    def scan(self, kind="file", **kw):
        walk = bool(kw.pop("walk", False))
        refresh_only = bool(kw.pop("refresh_only", False))
        if walk or refresh_only:
            code, r = self.req("POST", "/api/index/refresh", {"scope": "all"})
            self.assertEqual(code, 200, r)
            t = self.wait_task(r["id"])
            self.assertEqual(t["state"], "done", t.get("error", t))
        body = {
            "kind": kind,
            "min_size_mb": kw.pop("min_size_mb", 1),
            "use_date": kw.pop("use_date", False),
            "use_hash": kw.pop("use_hash", False),
            "hash_mb": kw.pop("hash_mb", 1),
        }
        body.update(kw)
        code, s = self.req("POST", "/api/search", body)
        self.assertEqual(code, 200, s)
        sid = s["search_id"]
        self._searches[kind] = (sid, body)
        groups = []
        cursor = None
        while True:
            q = "/api/search/" + sid + "?limit=200"
            if cursor:
                q += "&cursor=" + urllib.parse.quote(cursor, safe="")
            code, page = self.req("GET", q)
            self.assertEqual(code, 200, page)
            groups.extend(page.get("groups") or [])
            if not page.get("has_more"):
                break
            cursor = page.get("next_cursor")
            if not cursor:
                break
        if kind == "file":
            files_total = sum(int(g.get("count") or 0) for g in groups)
            wasted = sum(int(g.get("size") or 0) *
                         max(0, int(g.get("count") or 0) - 1)
                         for g in groups)
            res = {"kind": "file", "groups": groups,
                   "group_count": len(groups), "files_total": files_total,
                   "wasted_bytes": wasted, "freed_bytes": wasted,
                   "search_id": sid,
                   "hash_mode": bool(body.get("use_hash")),
                   "index_generation": server.STORE.index_generation()}
        else:
            dirs_total = sum(int(g.get("count") or 0) for g in groups)
            res = {"kind": "dir", "groups": groups,
                   "group_count": len(groups), "dirs_total": dirs_total,
                   "search_id": sid,
                   "hash_mode": bool(body.get("use_hash")),
                   "index_generation": server.STORE.index_generation()}
        with server._LAST_LOCK:
            server.LAST_RESULTS[kind] = {
                "scan": res, "verify": None, "params": dict(body),
                "stale": False, "generation": server.STORE.index_generation()}
        return res

    def export(self, kind="file"):
        if kind not in self._searches:
            self.scan(kind)
        sid, _body = self._searches[kind]
        code, hdr, raw = self.raw_get("/api/export?search_id=" + sid)
        self.assertEqual(code, 200, raw[:300])
        self.assertIn(".xlsx", hdr.get("Content-Disposition", ""))
        marks = xlsx_io.extract_marks(raw)
        self.assertIsNone(marks["error"], marks)
        return raw, marks["rows"]

    # ---- переопределения legacy-специфичных проверок ----

    def test_p2_02_move_refresh_updates_index_without_walk(self):
        a = os.path.join(self.src, "a", "photo.jpg")
        b = os.path.join(self.src, "b", "photo.jpg")
        _tm.mk(a, _tm.big(32))
        _tm.mk(b, _tm.big(32))
        self.add_source()
        self.scan("file")
        parent = os.path.dirname(b)
        before = server.STORE.get_dir(parent)
        self.assertIn("photo.jpg", [e[0] for e in before["meta"]])
        self.assertGreaterEqual(before["size"], 1150 * 1024)
        raw, rows = self.export("file")
        marked = self.make_marked(rows, {b: "1"})
        rep = self.check_xlsx(marked)
        self.assertTrue(rep["can_move"], rep)
        called = []
        orig_walk = server.walk_index

        def spy_walk(*args, **kw):
            called.append(args[:1])
            return orig_walk(*args, **kw)

        server.walk_index = spy_walk
        try:
            res = self.execute_check(rep["check_id"])
        finally:
            server.walk_index = orig_walk
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertEqual(called, [])
        self.assertIsNone(server.STORE.get_file(b))
        self.assertIsNotNone(server.STORE.get_file(a))
        after = server.STORE.get_dir(parent)
        self.assertNotIn("photo.jpg", [e[0] for e in after["meta"]])
        self.assertEqual(after["size"], 0)
        self.assertEqual(after["count"], 0)
        self.assertIsNotNone(after["dsig"])
        self.assertIsNotNone(after["nsig"])
        root = server.STORE.get_dir(self.src)
        self.assertEqual(root["size"], 1150 * 1024)
        self.assertEqual(root["count"], 1)
        self.assertTrue(server.LAST_RESULTS["file"]["stale"])

    def test_p2_06_finished_move_runs_drop_plan_payload(self):
        plan = {"targets": [{"path": "/x/" + "p" * 200}], "pad": "x" * 5000}
        server.STORE.move_run_start("run-clean", "batch-clean", plan)
        row = server.STORE.conn.execute(
            "SELECT plan FROM move_runs WHERE id=?", ("run-clean",)).fetchone()
        self.assertIn("targets", row[0])
        server.STORE.move_run_finish("run-clean", "finished")
        row = server.STORE.conn.execute(
            "SELECT plan, state FROM move_runs WHERE id=?",
            ("run-clean",)).fetchone()
        self.assertEqual(row[1], "finished")
        self.assertEqual(json.loads(row[0]), {})
        self.assertEqual(server.STORE.open_move_runs(), [])

        db2 = os.path.join(self.case, "clean_runs.db")
        s = v4_store.V4Store(db2)
        s.move_run_start("run-open", "batch-open", plan)
        s.move_run_start("run-old", "batch-old", plan)
        s.conn.execute(
            "UPDATE move_runs SET state='finished', plan=? WHERE id='run-old'",
            (json.dumps(plan),))
        s.conn.commit()
        s.close()
        s2 = v4_store.V4Store(db2)
        try:
            rows = dict((r[0], (r[1], r[2])) for r in s2.conn.execute(
                "SELECT id, state, plan FROM move_runs").fetchall())
            # P2-06: V4Store тоже должен чистить план завершённых run при открытии
            self.assertEqual(json.loads(rows["run-old"][1]), {})
            self.assertIn("targets", json.loads(rows["run-open"][1]))
            self.assertEqual(len(s2.open_move_runs()), 1)
        finally:
            s2.close()

    def test_sample3_reads_start_middle_end_and_scheme_cache(self):
        budget = 1024 * 1024
        size = 3 * budget
        ranges = server.move_engine.sample3_ranges(size, budget)
        self.assertEqual(sum(ln for _o, ln in ranges), budget)
        self.assertEqual(len(ranges), 3)
        self.assertEqual(server.move_engine.sample3_ranges(100, budget),
                         [(0, 100)])
        base = bytearray(b"Z" * size)
        p0 = os.path.join(self.case, "s3-0.bin")
        _tm.mk(p0, bytes(base))
        h0 = server.move_engine.sample3_hash(p0, budget)
        for off, ln in ranges:
            changed = bytearray(base)
            changed[off + ln // 2] ^= 0xFF
            p = os.path.join(self.case, "s3-%d.bin" % off)
            _tm.mk(p, bytes(changed))
            self.assertNotEqual(server.move_engine.sample3_hash(p, budget), h0)
        gap = bytearray(base)
        gap[600000] ^= 0xFF
        pg = os.path.join(self.case, "s3-gap.bin")
        _tm.mk(pg, bytes(gap))
        self.assertEqual(server.move_engine.sample3_hash(pg, budget), h0)
        self.assertNotEqual(server.move_engine.full_file_hash(pg),
                            server.move_engine.full_file_hash(p0))
        # v4: хэш хранится в file_hashes с обязательной схемой
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        _tm.mk(a, _tm.big(80))
        _tm.mk(b, _tm.big(80))
        self.add_source()
        self.scan("file", use_hash=True, hash_mb=1, min_size_mb=1)
        row = server.STORE.get_file(a)
        self.assertEqual(row["hash_scheme"], server.HASH_SCHEME)
        # удаляем кэш хэша в v4-таблице file_hashes
        with server.STORE._lock:
            server.STORE.conn.execute("DELETE FROM file_hashes")
            server.STORE.conn.commit()
        self.assertIsNone(server.STORE.get_file(a)["hash"])
        calls = []
        orig = server.fast_file_hash

        def spy(*args, **kw):
            calls.append(args[0])
            return orig(*args, **kw)

        server.fast_file_hash = spy
        try:
            st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
            server.ensure_file_hash(a, 1, st, threading.Event())
        finally:
            server.fast_file_hash = orig
        self.assertIn(a, calls)
        self.assertEqual(server.STORE.get_file(a)["hash_scheme"],
                         server.HASH_SCHEME)

    def test_dir_intersection_paths_blocks(self):
        g1 = os.path.join(self.src, "g1", "Album")
        g2 = os.path.join(self.src, "g2", "Album")
        g3 = os.path.join(self.src, "g3", "Sub")
        for p in (g1, g2):
            os.makedirs(os.path.join(p, "Sub"), exist_ok=True)
            _tm.mk(os.path.join(p, "Sub", "sub.bin"), _tm.big(26), _tm.T)
        os.makedirs(g3, exist_ok=True)
        _tm.mk(os.path.join(g3, "sub.bin"), _tm.big(26), _tm.T)
        for p in (os.path.join(self.src, "g1"),
                  os.path.join(self.src, "g2"),
                  os.path.join(self.src, "g3")):
            _tm.fix_tree_mtimes(p)
        self.add_source()
        excl = server.make_excluder([])

        def sig(pp):
            s, err = server._subtree_sig_disk(pp, excl)
            self.assertIsNone(err)
            return move_engine.sig_digest(s)

        eid = "20260101-010101-abcdef"
        rows = []

        def add(rid, gid, glabel, path):
            st = os.stat(path)
            rows.append({"row_id": eid + ":r" + rid, "kind": "dir",
                         "group_id": gid, "group_label": glabel,
                         "path": path, "size": 0, "files_count": 0,
                         "mtime": int(st.st_mtime), "note": "",
                         "is_error": False, "dir_sig": sig(path)})

        add("000001", "dir-0", "Album", g1)
        add("000002", "dir-0", "Album", g2)
        add("000003", "dir-1", "Sub", os.path.join(g1, "Sub"))
        add("000004", "dir-1", "Sub", os.path.join(g2, "Sub"))
        add("000005", "dir-1", "Sub", g3)
        move_engine.save_snapshot(server.STORE, {
            "version": 1, "format": "v4", "export_id": eid,
            "created_at": time.time(),
            "exported_at": "2026-01-01T01:01:01", "kind": "dir",
            "params": {}, "stale": False,
            "index_generation": server.STORE.index_generation(),
            "rows": rows})
        marked = xlsx_io.write_workbook(_tm.FULL_HEADERS, [
            ["1", g1, "", "", "", "", "", eid + ":r000001"],
            ["1", g3, "", "", "", "", "", eid + ":r000005"],
            ["0", os.path.join(g1, "Sub"), "", "", "", "", "",
             eid + ":r000003"],
            ["0", os.path.join(g2, "Sub"), "", "", "", "", "",
             eid + ":r000004"],
            ["0", g2, "", "", "", "", "", eid + ":r000002"],
        ])
        rep = self.check_xlsx(marked)
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "path_intersection"
                            for e in rep["errors"]), rep["errors"])

    def test_verify_rebuilds_corrected_result_and_export(self):
        base = os.path.join(self.src, "mix")
        x, y, z = _tm.big(70), _tm.big(71), _tm.big(72)
        paths = {
            "x1": os.path.join(base, "x1", "mix.bin"),
            "x2": os.path.join(base, "x2", "mix.bin"),
            "y1": os.path.join(base, "y1", "mix.bin"),
            "y2": os.path.join(base, "y2", "mix.bin"),
            "z1": os.path.join(base, "z1", "mix.bin"),
        }
        for key, data in (("x1", x), ("x2", x), ("y1", y),
                          ("y2", y), ("z1", z)):
            _tm.mk(paths[key], data)
        c1 = os.path.join(self.src, "clip", "c1", "clip.bin")
        c2 = os.path.join(self.src, "clip", "c2", "clip.bin")
        _tm.mk(c1, _tm.big(73))
        _tm.mk(c2, _tm.big(74))
        self.add_source()
        res = self.scan("file", use_hash=False, hash_mb=2)
        self.assertEqual(res["group_count"], 2)
        self.assertEqual(res["files_total"], 7)
        _raw, rows_before = self.export("file")
        self.assertEqual(len(rows_before), 7)
        sid = self._searches["file"][0]
        code, t = self.req("POST", "/api/search/%s/verify" % sid, {})
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error", task))
        upd = task["result"]["updated_result"]
        self.assertEqual(upd["group_count"], 2, upd)
        self.assertEqual(upd["files_total"], 4, upd)
        _raw2, rows_after = self.export("file")
        self.assertEqual(len(rows_after), 4, rows_after)
        paths_after = sorted(r["path"] for r in rows_after)
        self.assertEqual(paths_after,
                         sorted([paths["x1"], paths["x2"],
                                 paths["y1"], paths["y2"]]))
        self.assertNotIn(paths["z1"], paths_after)
        self.assertNotIn(c1, paths_after)
        self.assertNotIn(c2, paths_after)
        eid = rows_after[0]["row_id"].split(":")[0]
        snap = move_engine.load_snapshot(server.STORE, eid)
        self.assertEqual(len(snap["rows"]), 4)
        self.assertEqual(snap.get("format"), "v4")
        self.assertFalse(snap["stale"])

    def test_verify_rebuilds_corrected_dir_result_and_export(self):
        a = os.path.join(self.src, "a", "data")
        b = os.path.join(self.src, "b", "data")
        c = os.path.join(self.src, "c", "data")
        _tm.mk(os.path.join(a, "inner.bin"), _tm.big(80))
        _tm.mk(os.path.join(b, "inner.bin"), _tm.big(80))
        _tm.mk(os.path.join(c, "inner.bin"), _tm.big(81))
        self.add_source()
        res = self.scan("dir", min_size_mb=0, use_hash=False, hash_mb=2)
        self.assertEqual(res["group_count"], 1, res)
        self.assertEqual(res["dirs_total"], 3)
        _raw, rows_before = self.export("dir")
        self.assertEqual(len(rows_before), 3)
        sid = self._searches["dir"][0]
        code, t = self.req("POST", "/api/search/%s/verify" % sid, {})
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error", task))
        upd = task["result"]["updated_result"]
        self.assertEqual(upd["group_count"], 1, upd)
        self.assertEqual(upd["dirs_total"], 2, upd)
        _raw2, rows = self.export("dir")
        self.assertEqual(sorted(r["path"] for r in rows), sorted([a, b]))

    def test_v4_dir_hash_nested_search_export_move(self):
        """Каталоги с use_hash: вложенный sub не дублируется, движок
        перемещает верхний каталог и пишет note/log/history в v4."""
        a = os.path.join(self.src, "a", "Album")
        b = os.path.join(self.src, "b", "Album")
        for root in (a, b):
            _tm.mk(os.path.join(root, "cover.jpg"), _tm.big(120))
            _tm.mk(os.path.join(root, "sub", "inner.bin"), _tm.big(121))
            _tm.fix_tree_mtimes(root)
        self.add_source()
        res = self.scan("dir", min_size_mb=0, use_hash=True, hash_mb=1)
        self.assertEqual(res["group_count"], 1, res)
        self.assertEqual(res["dirs_total"], 2, res)
        _raw, rows = self.export("dir")
        self.assertEqual(sorted(r["path"] for r in rows), sorted([a, b]))
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["can_move"], rep)
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertFalse(os.path.exists(a))
        self.assertTrue(os.path.isdir(b))
        note = os.path.join(self.src, "a", "!DEDUP.txt")
        txt = open(note, "rb").read().decode("utf-8-sig")
        self.assertIn("ПАПКА: Album", txt)
        logp = os.path.join(self.src, move_engine.SERVICE_BIN,
                            "!DEDUP-LOG.txt")
        lt = open(logp, "rb").read().decode("utf-8-sig")
        self.assertIn("ПЕРЕМЕЩЁН", lt)
        code, hist = self.req("GET", "/api/history")
        self.assertEqual(code, 200)
        self.assertEqual([e["status"] for e in hist["events"]], ["moved"])
        self.assertIsNone(server.STORE.get_file(
            os.path.join(a, "cover.jpg")))

    def test_v4_export_all_groups_across_pages_then_move(self):
        paths = []
        for i in range(60):
            for root in ("a", "b"):
                p = os.path.join(self.src, "g%02d" % i, root,
                                 "f%02d.bin" % i)
                _tm.mk(p, bytes([i + 1]) * 2048)
                paths.append(p)
        self.add_source()
        res = self.scan("file", min_size_mb=0)
        self.assertEqual(res["group_count"], 60, res)
        sid = self._searches["file"][0]
        code, page = self.req("GET", "/api/search/%s?limit=50" % sid)
        self.assertEqual(code, 200, page)
        self.assertEqual(len(page["groups"]), 50)
        self.assertTrue(page["has_more"])
        _raw, rows = self.export("file")
        self.assertEqual(len(rows), 120)
        target = paths[1]
        rep = self.check_xlsx(self.make_marked(rows, {target: "1"}))
        self.assertTrue(rep["can_move"], rep)
        out = self.execute_check(rep["check_id"])
        self.assertEqual(len(out["moved"]), 1, out)
        self.assertFalse(os.path.exists(target))
        self.assertIsNone(server.STORE.get_file(target))
        code, hist = self.req("GET", "/api/history")
        self.assertEqual(code, 200)
        self.assertEqual(hist["events"][0]["source_path"], target)


if __name__ == "__main__":
    unittest.main()
