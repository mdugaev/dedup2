# -*- coding: utf-8 -*-
"""Тесты безопасного перемещения дубликатов в корзину (XLSX, проверка, корзина)."""

import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import sys
import threading
import time
import unittest
import zipfile
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

import server  # noqa: E402
import move_engine  # noqa: E402
import xlsx_io  # noqa: E402
import testdata  # noqa: E402

MFIX = os.path.join(ROOT, ".runtime", "tmp", "movefix")
T = 1700000000
ONE_MB = 1024 * 1024
FULL_HEADERS = move_engine.export_headers("dir", True)


def rmtree_force(path):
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


def mk(path, data, mtime=T):
    d = os.path.dirname(path)
    if d and not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    os.utime(path, (mtime, mtime))


def fix_tree_mtimes(root, mtime=T):
    for cur, _dirs, _files in os.walk(root, topdown=False):
        try:
            os.utime(cur, (mtime, mtime))
        except OSError:
            pass


def big(seed, size=1150 * 1024):
    b = bytes([seed & 0xFF]) * 4096
    return (b * (size // len(b) + 1))[:size]


class TestMove(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        rmtree_force(MFIX)
        os.makedirs(MFIX, exist_ok=True)
        cls.httpd = server.ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        cls.base = "http://127.0.0.1:%d" % cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        rmtree_force(MFIX)

    def setUp(self):
        self.case = os.path.join(MFIX, self._testMethodName)
        rmtree_force(self.case)
        os.makedirs(self.case, exist_ok=True)
        self.db = os.path.join(self.case, "db.sqlite")
        server.STORE = server.Store(self.db)
        with server._TASKS_LOCK:
            server.TASKS.clear()
        with server._LAST_LOCK:
            for k in server.LAST_RESULTS:
                server.LAST_RESULTS[k] = {"scan": None, "verify": None,
                                          "params": None, "stale": False}
        with server._MOVE_LOCK:
            server.MOVE_STATE["upload"] = None
            server.MOVE_STATE["checked"] = None
        self.src = os.path.join(self.case, "src")
        os.makedirs(self.src, exist_ok=True)

    def tearDown(self):
        with server._TASKS_LOCK:
            for t in server.TASKS.values():
                try:
                    t["cancel"].set()
                except Exception:
                    pass
        try:
            server.STORE.close()
        except Exception:
            pass
        rmtree_force(self.case)

    # ---- HTTP helpers ----

    def req(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        r = urllib.request.Request(self.base + path, data=data, method=method,
                                   headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    def raw_get(self, path):
        r = urllib.request.Request(self.base + path)
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()

    def add_source(self, path=None):
        code, body = self.req("POST", "/api/sources",
                              {"path": path or self.src})
        self.assertEqual(code, 200, body)

    def wait_task(self, tid, timeout=60):
        end = time.time() + timeout
        while time.time() < end:
            code, task = self.req("GET", "/api/task/" + tid)
            self.assertEqual(code, 200)
            if task["state"] != "running":
                return task
            time.sleep(0.02)
        self.fail("задача не завершилась")

    def scan(self, kind="file", **kw):
        body = {"kind": kind, "min_size_mb": kw.pop("min_size_mb", 1),
                "use_date": kw.pop("use_date", False),
                "use_hash": kw.pop("use_hash", False),
                "hash_mb": kw.pop("hash_mb", 1)}
        body.update(kw)
        code, t = self.req("POST", "/api/scan", body)
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        return task["result"]

    def export(self, kind="file"):
        code, hdr, raw = self.raw_get("/api/export?kind=" + kind)
        self.assertEqual(code, 200, raw[:300])
        self.assertIn(".xlsx", hdr.get("Content-Disposition", ""))
        marks = xlsx_io.extract_marks(raw)
        self.assertIsNone(marks["error"])
        return raw, marks["rows"]

    def make_marked(self, rows, marks, omit=()):
        out = []
        for r in rows:
            if r["row_id"] in omit:
                continue
            m = marks.get(r["path"], marks.get(r["row_id"], ""))
            out.append([m, r["path"], "", "", "", "", "", r["row_id"]])
        return xlsx_io.write_workbook(FULL_HEADERS, out)

    def upload_bytes(self, data, filename="marked.xlsx"):
        url = self.base + "/api/move/upload?filename=" + urllib.parse.quote(filename)
        r = urllib.request.Request(url, data=data, method="POST",
                                   headers={"Content-Type": "application/octet-stream"})
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    def check_xlsx(self, data, filename="marked.xlsx"):
        code, up = self.upload_bytes(data, filename)
        self.assertEqual(code, 200, up)
        code, t = self.req("POST", "/api/move/check", {"upload_id": up["upload_id"]})
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        return task["result"]

    def execute_check(self, check_id, expect_code=200):
        code, t = self.req("POST", "/api/move/execute", {"check_id": check_id})
        self.assertEqual(code, expect_code, t)
        if expect_code != 200:
            return t
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        return task["result"]

    def snapshot_rows_for_xlsx(self, kind="file", params=None):
        raw, rows = self.export(kind)
        eid = rows[0]["row_id"].split(":")[0]
        snap = move_engine.load_snapshot(server.STORE, eid)
        return snap

    # ---- XLSX ----

    def test_xlsx_roundtrip_special_values_and_bad_zip(self):
        headers = FULL_HEADERS
        vals = [
            ["", "/src/имя, с запятой \"и\" кавычками\tтаб\nновая строка.txt",
             "Файл", "1 — группа", "1,25 МБ", "", "=формула не исполняется", "e:r000001"],
            ["1", "/src/\x01control", "Каталог", "2", "", "", "", "e:r000002"],
        ]
        data = xlsx_io.write_workbook(headers, vals)
        sheets = xlsx_io.read_sheets(data)
        self.assertEqual(len(sheets), 1)
        got = xlsx_io.extract_marks(data)
        self.assertIsNone(got["error"])
        self.assertEqual(got["rows"][0]["mark"], "")
        self.assertEqual(got["rows"][0]["path"], vals[0][1])
        self.assertEqual(got["rows"][1]["mark"], "1")
        # повреждённый XLSX
        self.assertIn("error", xlsx_io.extract_marks(b"not a zip"))
        # 1.0 как число Excel нормализуется в 1; строковые "да" остаются как есть
        # (проверка меток покрыта отдельным тестом)

    def _mutate_sheet(self, data, fn):
        src = zipfile.ZipFile(io.BytesIO(data))
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
            for info in src.infolist():
                b = src.read(info.filename)
                if info.filename == "xl/worksheets/sheet1.xml":
                    b = fn(b.decode("utf-8")).encode("utf-8")
                dst.writestr(info.filename, b)
        src.close()
        return out.getvalue()

    def test_p1_05_formulas_in_control_columns_blocked(self):
        a = os.path.join(self.src, "a", "photo.jpg")
        b = os.path.join(self.src, "b", "photo.jpg")
        mk(a, big(41))
        mk(b, big(41))
        self.add_source()
        self.scan("file")
        raw, rows = self.export("file")
        # mark=A2, path=B2, ID=? (последняя колонка F2 для файлов без Примечания)
        marked = self.make_marked(rows, {a: "1"})
        base_rows = xlsx_io.extract_marks(marked)["rows"]
        self.assertEqual(len(base_rows), 2)
        # формулы в каждой управляющей колонке (с кэшированным значением)
        cases = {
            "mark": ("A2", '<c r="A2"><f>IF(1=1,1,0)</f><v>1</v></c>'),
            "path": ("B2", '<c r="B2"><f>"x"</f><v>%s</v></c>' % base_rows[0]["path"]),
            "id": (xlsx_io._col_letter(FULL_HEADERS.index("ID строки") + 1) + "2",
                   '<c r="%s2"><f>"id"</f><v>%s</v></c>'
                   % (xlsx_io._col_letter(FULL_HEADERS.index("ID строки") + 1),
                      base_rows[0]["row_id"])),
        }
        for name, (ref, repl) in cases.items():
            def replacer(xml, ref=ref, repl=repl):
                pat = re.compile(r'<c r="%s"[^>]*>.*?</c>' % ref)
                if pat.search(xml):
                    return pat.sub(repl, xml, count=1)
                return xml
            broken = self._mutate_sheet(marked, replacer)
            parsed = xlsx_io.extract_marks(broken)
            self.assertIsNotNone(parsed.get("error"), (name, parsed))
            self.assertIn("формула", parsed["error"].lower(), name)
            rep = self.check_xlsx(broken)
            self.assertTrue(rep["blocking"], (name, rep))
            self.assertFalse(rep["can_move"], name)
            self.assertTrue(any(e["code"] == "xlsx" and
                                "формула" in e["message"].lower()
                                for e in rep["errors"]), (name, rep["errors"]))
        # формула в необязательной колонке (если она есть) не блокирует:
        # для файла без «Примечание» возьмём отдельную книгу с доп. колонкой
        data = xlsx_io.write_workbook(
            ["Удалить (1 — да; 0 или пусто — нет)", "Путь", "Тип", "Группа",
             "Размер", "Примечание", "ID строки"],
            [["1", base_rows[0]["path"], "", "", "", "=1+1", base_rows[0]["row_id"]]])
        def extra_formula(xml):
            return re.sub(r'<c r="F2"[^>]*>.*?</c>',
                          '<c r="F2"><f>1+1</f><v>2</v></c>', xml, count=1)
        data = self._mutate_sheet(data, extra_formula)
        parsed = xlsx_io.extract_marks(data)
        self.assertIsNone(parsed.get("error"), parsed)
        self.assertEqual(parsed["rows"][0]["mark"], "1")

    def test_p1_06_multiple_sheets_and_delete_columns_rejected(self):
        headers = move_engine.export_headers("file", False)
        row = ["1", "/src/a", "Файл", "1 — g", "1 КБ", "20260101-000000-abcdef:r000001"]
        data = xlsx_io.write_workbook(headers, [row])
        # второй лист с такими же заголовками
        src = zipfile.ZipFile(io.BytesIO(data))
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
            for info in src.infolist():
                b = src.read(info.filename)
                if info.filename == "xl/worksheets/sheet1.xml":
                    dst.writestr("xl/worksheets/sheet1.xml", b)
                    dst.writestr("xl/worksheets/sheet2.xml", b)
                    continue
                if info.filename == "xl/workbook.xml":
                    txt = b.decode("utf-8").replace(
                        "</sheets>",
                        '<sheet name="Копия" sheetId="2" r:id="rId2"/></sheets>')
                    b = txt.encode("utf-8")
                elif info.filename == "xl/_rels/workbook.xml.rels":
                    txt = b.decode("utf-8").replace(
                        "</Relationships>",
                        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/></Relationships>')
                    b = txt.encode("utf-8")
                elif info.filename == "[Content_Types].xml":
                    txt = b.decode("utf-8").replace(
                        "</Types>",
                        '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>')
                    b = txt.encode("utf-8")
                dst.writestr(info.filename, b)
        src.close()
        multi = out.getvalue()
        parsed = xlsx_io.extract_marks(multi)
        self.assertIsNotNone(parsed.get("error"))
        self.assertIn("несколько листов", parsed["error"])
        # две колонки «Удалить»
        h2 = ["Удалить (1 — да)", "Удалить ещё", "Путь", "ID строки"]
        data2 = xlsx_io.write_workbook(
            h2, [["1", "0", "/src/a", "20260101-000000-abcdef:r000001"]])
        parsed2 = xlsx_io.extract_marks(data2)
        self.assertIsNotNone(parsed2.get("error"))
        self.assertIn("несколько колонок", parsed2["error"])
        # две шапки на одном листе
        def double_header(xml):
            return xml.replace(
                '<row r="2">',
                '<row r="2">' + "".join(
                    '<c r="%s2" t="inlineStr"><is><t>%s</t></is></c>'
                    % ("ABCDEF"[i], h) for i, h in enumerate(headers)) + '</row><row r="3">',
                1)
        data3 = self._mutate_sheet(data, double_header)
        parsed3 = xlsx_io.extract_marks(data3)
        self.assertIsNotNone(parsed3.get("error"))
        self.assertIn("несколько", parsed3["error"].lower())
        # через проверку файла — блокирующая ошибка xlsx
        rep = self.check_xlsx(multi)
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "xlsx" for e in rep["errors"]))

    def test_p1_05_trailing_spaces_in_path_preserved(self):
        name = "photo.jpg "  # пробел в конце имени — часть пути
        a = os.path.join(self.src, "a", name)
        b = os.path.join(self.src, "b", name)
        mk(a, big(42))
        mk(b, big(42))
        self.add_source()
        self.scan("file")
        raw, rows = self.export("file")
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(r["path"].endswith("photo.jpg ") for r in rows))
        marked = self.make_marked(rows, {a: "1"})
        parsed = xlsx_io.extract_marks(marked)
        self.assertIsNone(parsed["error"], parsed)
        self.assertTrue(all(r["path"].endswith("photo.jpg ")
                            for r in parsed["rows"]))
        rep = self.check_xlsx(marked)
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"], rep)
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertTrue(res["moved"][0]["dest"].endswith("photo.jpg "))
        self.assertTrue(os.path.isfile(res["moved"][0]["dest"]))
        self.assertFalse(os.path.exists(a))

    def test_workbook_stream_roundtrip_and_limits(self):
        headers = move_engine.export_headers("file", False)
        rows = [
            ["1", "/src/a/f.bin", "Файл", "1 — g", "1,25 МБ", "e:r000001"],
            ["", "/src/b/f.bin", "Файл", "1 — g", "1,25 МБ", "e:r000002"],
        ]
        path = os.path.join(self.case, "streamed.xlsx")
        wb = xlsx_io.WorkbookStream(path, headers,
                                    sheet_name="Файлы",
                                    hidden_cols=[len(headers)])
        for r in rows:
            wb.add_row(r)
        wb.finish()
        with open(path, "rb") as f:
            data = f.read()
        marks = xlsx_io.extract_marks(data)
        self.assertIsNone(marks["error"], marks)
        self.assertEqual([r["path"] for r in marks["rows"]],
                         ["/src/a/f.bin", "/src/b/f.bin"])
        self.assertEqual([r["mark"] for r in marks["rows"]], ["1", ""])
        sheets = xlsx_io.read_sheets(data)
        self.assertEqual(len(sheets), 1)
        self.assertEqual(sheets[0]["name"], "Файлы")
        # лимиты строк соблюдаются потоково
        orig = xlsx_io.MAX_ROWS
        xlsx_io.MAX_ROWS = 1
        p2 = os.path.join(self.case, "streamed_limit.xlsx")
        wb2 = xlsx_io.WorkbookStream(p2, headers)
        try:
            with self.assertRaises(xlsx_io.XlsxError):
                wb2.add_row(rows[0])
                wb2.add_row(rows[1])
        finally:
            wb2.abort()
            xlsx_io.MAX_ROWS = orig
        self.assertFalse(os.path.exists(p2))

    def test_p2_05_export_limits_aligned_and_enforced(self):
        # единый лимит загрузки; writer проверяет лимиты чтения до выдачи
        self.assertEqual(server.MAX_UPLOAD_BYTES, xlsx_io.MAX_FILE_BYTES)
        headers = ["Удалить", "Путь", "ID строки"]
        orig_rows = xlsx_io.MAX_ROWS
        orig_un = xlsx_io.MAX_UNCOMPRESSED
        orig_file = xlsx_io.MAX_FILE_BYTES
        try:
            xlsx_io.MAX_ROWS = 2
            with self.assertRaises(xlsx_io.XlsxError) as cm:
                xlsx_io.write_workbook(headers, [["", "/a", "id1"],
                                                 ["", "/b", "id2"],
                                                 ["", "/c", "id3"]])
            self.assertIn("строк", str(cm.exception))
            # две строки (на границе) пишутся и читаются обратно
            ok = xlsx_io.write_workbook(headers, [["", "/a", "id1"],
                                                 ["", "/b", "id2"]])
            self.assertEqual(len(xlsx_io.read_sheets(ok)[0]["rows"]), 3)
        finally:
            xlsx_io.MAX_ROWS = orig_rows
        try:
            xlsx_io.MAX_UNCOMPRESSED = 10
            with self.assertRaises(xlsx_io.XlsxError) as cm:
                xlsx_io.write_workbook(headers, [["", "/a", "id1"]])
            self.assertIn("распаковки", str(cm.exception))
        finally:
            xlsx_io.MAX_UNCOMPRESSED = orig_un
        try:
            xlsx_io.MAX_FILE_BYTES = 10
            with self.assertRaises(xlsx_io.XlsxError) as cm:
                xlsx_io.write_workbook(headers, [["", "/a", "id1"]])
            self.assertIn("слишком большой", str(cm.exception))
        finally:
            xlsx_io.MAX_FILE_BYTES = orig_file

    def test_export_xlsx_layout_wrap_hidden_id_no_dropdown(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(44))
        mk(b, big(44))
        self.add_source()
        self.scan()
        raw, rows = self.export("file")
        self.assertTrue(rows)
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            sheet = zf.read("xl/worksheets/sheet1.xml").decode("utf-8")
            styles = zf.read("xl/styles.xml").decode("utf-8")
        # шапка: высота в две строки, перенос текста, без принудительного \n
        self.assertIn('<row r="1" ht="30" customHeight="1">', sheet)
        self.assertIn('wrapText="1"', styles)
        self.assertIn('<alignment vertical="center" wrapText="1"/>', styles)
        self.assertIn('<col min="1" max="1" width="20" customWidth="1"/>', sheet)
        sheets = xlsx_io.read_sheets(raw)
        header_cells = sheets[0]["rows"][0]["cells"]
        self.assertEqual(header_cells[1],
                         "Удалить (1 — да; 0 или пусто — нет)")
        # в файловом экспорте нет «Файлов» и (без сообщений) «Примечания»
        headers = [header_cells[i + 1] for i in range(len(header_cells))]
        self.assertEqual(headers,
                         ["Удалить (1 — да; 0 или пусто — нет)", "Путь",
                          "Тип", "Группа", "Размер", "ID строки"])
        self.assertEqual(header_cells[6], "ID строки")
        # ID строки — последняя скрытая колонка (остаётся в файле)
        self.assertIn('<col min="6" max="6" width="26" customWidth="1" hidden="1"/>',
                      sheet)
        self.assertTrue(rows[0]["row_id"])
        # принудительного выпадающего списка 0/1 больше нет
        self.assertNotIn("dataValidations", sheet)

    def test_export_dir_files_column_and_note_only_when_needed(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 45)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 45)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        raw, rows = self.export("dir")
        self.assertEqual(len(rows), 2)
        sheets = xlsx_io.read_sheets(raw)
        header_cells = sheets[0]["rows"][0]["cells"]
        headers = [header_cells[i + 1] for i in range(len(header_cells))]
        self.assertEqual(headers,
                         ["Удалить (1 — да; 0 или пусто — нет)", "Путь",
                          "Тип", "Группа", "Размер", "Файлов", "ID строки"])
        # «Файлов» заполнено для каталогов (cover.jpg + sub/info.txt = 2)
        row2 = sheets[0]["rows"][1]["cells"]
        self.assertEqual(row2[6], "2")
        self.assertEqual(header_cells[7], "ID строки")
        # после refresh_only результат устаревает → появляется «Примечание»
        code, t = self.req("POST", "/api/scan",
                           {"kind": "dir", "min_size_mb": 1, "use_date": False,
                            "walk": True, "refresh_only": True})
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        raw2, rows2 = self.export("dir")
        self.assertEqual(len(rows2), 2)
        sh2 = xlsx_io.read_sheets(raw2)
        hc2 = sh2[0]["rows"][0]["cells"]
        headers2 = [hc2[i + 1] for i in range(len(hc2))]
        self.assertEqual(headers2,
                         ["Удалить (1 — да; 0 или пусто — нет)", "Путь",
                          "Тип", "Группа", "Размер", "Файлов", "Примечание",
                          "ID строки"])
        vals2 = sh2[0]["rows"][1]["cells"]
        self.assertIn("устарел", vals2[7].lower())
        with zipfile.ZipFile(io.BytesIO(raw2)) as zf:
            sheet2 = zf.read("xl/worksheets/sheet1.xml").decode("utf-8")
        self.assertIn('<col min="8" max="8" width="26" customWidth="1" hidden="1"/>',
                      sheet2)

    def test_upload_rejects_non_xlsx(self):
        code, body = self.upload_bytes(b"hello", "bad.txt")
        self.assertEqual(code, 400, body)
        code, body = self.upload_bytes(b"", "empty.xlsx")
        self.assertEqual(code, 400, body)

    def test_xlsx_reader_shared_strings_like_excel(self):
        # Минимальный XLSX в стиле Excel: строки в sharedStrings.xml,
        # ссылки ячеек A1:C2. Проверяем, что reader читает такой файл.
        ss = ['<?xml version="1.0" encoding="UTF-8"?>',
              '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="6" uniqueCount="6">',
              '<si><t>Удалить (1 — да; 0 или пусто — нет)</t></si>',
              '<si><t>Путь</t></si>',
              '<si><t>ID строки</t></si>',
              '<si><t>1</t></si>',
              '<si><t>/tmp/a.bin</t></si>',
              '<si><t>e:r1</t></si>', '</sst>']
        sheet = ('<?xml version="1.0" encoding="UTF-8"?>'
                 '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                 '<sheetData>'
                 '<row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c><c r="C1" t="s"><v>2</v></c></row>'
                 '<row r="2"><c r="A2" t="s"><v>3</v></c><c r="B2" t="s"><v>4</v></c><c r="C2" t="s"><v>5</v></c></row>'
                 '</sheetData></worksheet>')
        wb = ('<?xml version="1.0" encoding="UTF-8"?>'
              '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
              'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
              '<sheets><sheet name="Лист1" sheetId="1" r:id="rId1"/></sheets></workbook>')
        rels = ('<?xml version="1.0" encoding="UTF-8"?>'
                '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
                '</Relationships>')
        root_rels = ('<?xml version="1.0" encoding="UTF-8"?>'
                     '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                     '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
                     '</Relationships>')
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>')
            zf.writestr("_rels/.rels", root_rels)
            zf.writestr("xl/workbook.xml", wb)
            zf.writestr("xl/_rels/workbook.xml.rels", rels)
            zf.writestr("xl/sharedStrings.xml", "".join(ss))
            zf.writestr("xl/worksheets/sheet1.xml", sheet)
        got = xlsx_io.extract_marks(buf.getvalue())
        self.assertIsNone(got["error"], got)
        self.assertEqual(len(got["rows"]), 1)
        self.assertEqual(got["rows"][0]["mark"], "1")
        self.assertEqual(got["rows"][0]["path"], "/tmp/a.bin")
        self.assertEqual(got["rows"][0]["row_id"], "e:r1")

    def test_source_not_writable_blocks_check(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(41))
        mk(b, big(41))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        marked = self.make_marked(rows, {a: "1"})
        os.chmod(self.src, 0o555)
        try:
            rep = self.check_xlsx(marked)
        finally:
            os.chmod(self.src, 0o755)
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "source_not_writable"
                            for e in rep["errors"]), rep["errors"])
        self.assertFalse(rep["can_move"])

    def test_history_survives_manual_bin_cleanup(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(42))
        mk(b, big(42))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        rep = self.check_xlsx(self.make_marked(rows, {b: "1"}))
        self.assertTrue(rep["can_move"], rep)
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 1)
        bin_root = os.path.join(self.src, move_engine.SERVICE_BIN)
        shutil.rmtree(bin_root)  # пользователь вручную очистил корзину
        code, hist = self.req("GET", "/api/history")
        self.assertEqual(code, 200)
        self.assertTrue(any(e["source_path"] == b and e["status"] == "moved"
                            for e in hist["events"]))

    def test_check_accepts_current_hash_mb_and_persists(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(43))
        mk(b, big(43))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        data = self.make_marked(rows, {a: "1"})
        code, up = self.upload_bytes(data)
        self.assertEqual(code, 200)
        code, t = self.req("POST", "/api/move/check",
                           {"upload_id": up["upload_id"], "hash_mb": 2})
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        self.assertEqual(task["result"]["hash_mb"], 2)
        self.assertEqual(server._current_hash_mb(), 2)
        code, err = self.req("POST", "/api/move/check",
                             {"upload_id": up["upload_id"], "hash_mb": 0})
        self.assertEqual(code, 400, err)

    # ---- проверка файлов ----

    def test_file_clean_move_bin_note_log_history_index(self):
        a = os.path.join(self.src, "a", "photo.jpg")
        b = os.path.join(self.src, "b", "photo.jpg")
        mk(a, big(1))
        mk(b, big(1))
        self.add_source()
        self.scan("file")
        raw, rows = self.export("file")
        self.assertEqual(len(rows), 2)
        marked = self.make_marked(rows, {b: "1"})
        rep = self.check_xlsx(marked)
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"])
        self.assertFalse(rep["errors"])
        self.assertFalse(rep["warnings"])
        self.assertEqual(rep["hash_mb"], 1)
        self.assertEqual(rep["planned_count"], 1)
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertFalse(res["failed"])
        self.assertFalse(res["batch_errors"])
        # файл в корзине, оригинал на месте
        moved = res["moved"][0]
        dest = moved["dest"]
        self.assertTrue(dest.startswith(os.path.join(self.src,
                        move_engine.SERVICE_BIN, res["batch_id"])))
        self.assertTrue(dest.endswith(os.path.join("b", "photo.jpg")))
        self.assertTrue(os.path.isfile(dest))
        self.assertFalse(os.path.exists(b))
        self.assertTrue(os.path.isfile(a))
        # !DEDUP.txt в исходной папке
        note = os.path.join(self.src, "b", "!DEDUP.txt")
        self.assertTrue(os.path.isfile(note))
        text = open(note, "rb").read()
        self.assertTrue(text.startswith(b"\xef\xbb\xbf"))
        t = text.decode("utf-8-sig")
        self.assertIn("ФАЙЛ: photo.jpg", t)
        self.assertIn("Оригинал оставлен: " + a, t)
        self.assertIn("Куда: " + dest, t)
        # !DEDUP-LOG.txt в корне корзины
        bin_root = os.path.join(self.src, move_engine.SERVICE_BIN)
        log = os.path.join(bin_root, "!DEDUP-LOG.txt")
        self.assertTrue(os.path.isfile(log))
        lt = open(log, "rb").read().decode("utf-8-sig")
        self.assertIn("ПЕРЕМЕЩЁН", lt)
        self.assertIn(res["batch_id"], lt)
        self.assertIn(b, lt)
        self.assertIn(dest, lt)
        self.assertIn("оригинал: " + a, lt)
        # история в SQLite и API
        code, hist = self.req("GET", "/api/history")
        self.assertEqual(code, 200)
        self.assertEqual(len(hist["events"]), 1)
        ev = hist["events"][0]
        self.assertEqual(ev["status"], "moved")
        self.assertEqual(ev["source_path"], b)
        self.assertEqual(ev["originals"], [a])
        # индекс обновлён, результаты stale
        self.assertIsNone(server.STORE.get_file(b))
        self.assertIsNotNone(server.STORE.get_file(a))
        self.assertTrue(server.LAST_RESULTS["file"]["stale"])
        # повторный поиск не видит корзину и !DEDUP.txt
        self.scan("file")
        raw2, rows2 = self.export("file")
        self.assertEqual(rows2, [])  # группы photo.jpg больше нет (a один)

    def test_p1_03_check_move_warns_when_index_changed_after_export(self):
        # снимок помнит версию индекса; изменение индекса после экспорта
        # делает проверку предупреждающей (stale)
        a = os.path.join(self.src, "a", "clip.bin")
        b = os.path.join(self.src, "b", "clip.bin")
        mk(a, big(31))
        mk(b, big(31))
        self.add_source()
        self.scan("file")
        raw, rows = self.export("file")
        gen = server.STORE.index_generation()
        marked = self.make_marked(rows, {b: "1"})
        # изменение индекса: обновление версии (как от другой вкладки)
        server.STORE.bump_index_generation()
        self.assertGreater(server.STORE.index_generation(), gen)
        rep = self.check_xlsx(marked)
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["stale"], rep)
        self.assertTrue(any(w["code"] == "stale" for w in rep["warnings"]),
                        rep["warnings"])
        self.assertTrue(rep["can_move"])

    def test_p2_02_move_refresh_updates_index_without_walk(self):
        # после перемещения индекс обновляется точечно (без walk_index):
        # запись файла, meta/агрегаты/подписи родителя и предков
        a = os.path.join(self.src, "a", "photo.jpg")
        b = os.path.join(self.src, "b", "photo.jpg")
        mk(a, big(32))
        mk(b, big(32))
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
        self.assertEqual(called, [], "обновление после перемещения не должно вызывать walk_index")
        self.assertIsNone(server.STORE.get_file(b))
        self.assertIsNotNone(server.STORE.get_file(a))
        after = server.STORE.get_dir(parent)
        self.assertNotIn("photo.jpg", [e[0] for e in after["meta"]])
        self.assertEqual(after["size"], 0)
        self.assertEqual(after["count"], 0)
        sigs = server.STORE.q(
            "SELECT dsig, nsig FROM dirs WHERE path = ?", (parent,))[0]
        self.assertIsNotNone(sigs[0])
        self.assertIsNotNone(sigs[1])
        # корневой каталог источника: размер/счётчик уменьшились
        root = server.STORE.get_dir(self.src)
        self.assertEqual(root["size"], 1150 * 1024)
        self.assertEqual(root["count"], 1)
        # результаты обеих вкладок помечены устаревшими
        self.assertTrue(server.LAST_RESULTS["file"]["stale"])

    def test_p1_02_cancel_mid_batch_finalizes_moved(self):
        # отмена после первого перемещения: новые объекты не трогаем,
        # уже перемещённые — в !DEDUP.txt, истории/журнале и индексе
        a = os.path.join(self.src, "a", "photo.jpg")
        b = os.path.join(self.src, "b", "photo.jpg")
        c = os.path.join(self.src, "c", "photo.jpg")
        for p in (a, b, c):
            mk(p, big(33))
        self.add_source()
        self.scan("file")
        raw, rows = self.export("file")
        rep = self.check_xlsx(self.make_marked(rows, {b: "1", c: "1"}))
        self.assertTrue(rep["can_move"], rep)
        self.assertEqual(rep["planned_count"], 2)
        orig = move_engine._log_event
        state = {"n": 0}

        def spy_log(bin_root, store, ev, line, log_fn=None):
            orig(bin_root, store, ev, line, log_fn)
            if ev.get("status") == "moved" and state["n"] == 0:
                state["n"] += 1
                with server._TASKS_LOCK:
                    for t in server.TASKS.values():
                        if t.get("kind") == "move_exec" and t["state"] == "running":
                            t["cancel"].set()

        move_engine._log_event = spy_log
        try:
            code, t = self.req("POST", "/api/move/execute",
                               {"check_id": rep["check_id"]})
            self.assertEqual(code, 200, t)
            task = self.wait_task(t["id"])
        finally:
            move_engine._log_event = orig
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        self.assertTrue(res["cancelled"], res)
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertFalse(res["failed"])
        moved_path = res["moved"][0]["path"]
        other_path = c if moved_path == b else b
        self.assertFalse(os.path.exists(moved_path))
        self.assertTrue(os.path.isfile(other_path))
        # !DEDUP.txt у перемещённого обновлён
        note = os.path.join(os.path.dirname(moved_path), "!DEDUP.txt")
        self.assertTrue(os.path.isfile(note))
        # индекс согласован: перемещённый убран, второй остался
        self.assertIsNone(server.STORE.get_file(moved_path))
        self.assertIsNotNone(server.STORE.get_file(other_path))
        # незавершённых партий не осталось
        self.assertEqual(server.STORE.open_move_runs(), [])
        # история содержит только реально перемещённый объект
        code, hist = self.req("GET", "/api/history")
        self.assertEqual(code, 200)
        self.assertEqual(len([e for e in hist["events"]
                              if e["status"] == "moved"]), 1)

    def test_p1_02_crash_recovery_finalizes_moved(self):
        # сбой после rename до записи истории/!DEDUP.txt/индекса:
        # запись move_runs позволяет восстановить всё при запуске
        a = os.path.join(self.src, "a", "photo.jpg")
        b = os.path.join(self.src, "b", "photo.jpg")
        c = os.path.join(self.src, "c", "photo.jpg")
        for p in (a, b, c):
            mk(p, big(34))
        self.add_source()
        self.scan("file")
        raw, rows = self.export("file")
        rep = self.check_xlsx(self.make_marked(rows, {b: "1", c: "1"}))
        self.assertTrue(rep["can_move"], rep)
        with server._MOVE_LOCK:
            plan = json.loads(json.dumps(server.MOVE_STATE["checked"]["plan"]))
        batch_id = "crash-batch"
        server.STORE.move_run_start("run-crash-test", batch_id, plan)
        bin_root = os.path.join(self.src, move_engine.SERVICE_BIN)
        batch_dir = os.path.join(bin_root, batch_id)
        dest_b = os.path.join(batch_dir, "b", "photo.jpg")
        os.makedirs(os.path.dirname(dest_b), exist_ok=True)
        os.rename(b, dest_b)  # как будто процесс упал сразу после rename
        recovered = server.recover_move_runs(store=server.STORE)
        self.assertEqual(len(recovered), 1, recovered)
        self.assertEqual(len(recovered[0]["moved"]), 1)
        # история и журнал восстановлены
        code, hist = self.req("GET", "/api/history")
        self.assertEqual(code, 200)
        moved_events = [e for e in hist["events"] if e["status"] == "moved"]
        self.assertEqual(len(moved_events), 1, hist)
        self.assertEqual(moved_events[0]["source_path"], b)
        self.assertEqual(moved_events[0]["dest_path"], dest_b)
        log_path = os.path.join(bin_root, "!DEDUP-LOG.txt")
        self.assertTrue(os.path.isfile(log_path))
        with open(log_path, "rb") as f:
            lt = f.read().decode("utf-8-sig")
        self.assertIn("ПЕРЕМЕЩЁН", lt)
        self.assertIn(b, lt)
        # !DEDUP.txt обновлён
        note = os.path.join(self.src, "b", "!DEDUP.txt")
        self.assertTrue(os.path.isfile(note))
        with open(note, "rb") as f:
            nt = f.read().decode("utf-8-sig")
        self.assertIn("ФАЙЛ: photo.jpg", nt)
        self.assertIn("Куда: " + dest_b, nt)
        # индекс согласован; нетронутый c остался в индексе
        self.assertIsNone(server.STORE.get_file(b))
        self.assertIsNotNone(server.STORE.get_file(c))
        after = server.STORE.get_dir(os.path.dirname(b))
        self.assertNotIn("photo.jpg", [e[0] for e in after["meta"]])
        # повторное восстановление ничего не дублирует
        self.assertEqual(server.recover_move_runs(store=server.STORE), [])
        code, hist2 = self.req("GET", "/api/history")
        self.assertEqual(len([e for e in hist2["events"]
                              if e["status"] == "moved"]), 1)

    def test_p0_01_same_physical_object_blocked(self):
        # P0-01: один и тот же физический объект (здесь жёсткая ссылка с
        # одинаковыми dev/ino; в реальности также bind mount) не может быть
        # одновременно помеченной целью и «независимым» оригиналом
        a = os.path.join(self.src, "a", "link.bin")
        b = os.path.join(self.src, "b", "link.bin")
        mk(a, big(40))
        os.makedirs(os.path.dirname(b), exist_ok=True)
        os.link(a, b)
        self.add_source()
        self.scan("file")
        _raw, rows = self.export("file")
        self.assertEqual(len(rows), 2)
        rep = self.check_xlsx(self.make_marked(rows, {b: "1"}))
        self.assertTrue(rep["blocking"], rep)
        self.assertFalse(rep["can_move"])
        self.assertTrue(any(e["code"] == "same_physical_object"
                            for e in rep["errors"]), rep["errors"])
        self.assertTrue(os.path.isfile(a) and os.path.isfile(b))

    def test_p1_05_nested_service_objects_block_move(self):
        # P1-05: вложенная корзина !DEDUP-RECYCLE-BIN блокирует перемещение
        # родителя; обычный !DEDUP.txt допустим, но каталог с таким именем —
        # неподдерживаемый объект
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 120)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 120)
        mk(os.path.join(a, move_engine.SERVICE_BIN, "old.bin"),
           b"old" * 1024)
        self.add_source()
        self.scan("dir", min_size_mb=0)
        _raw, rows = self.export("dir")
        self.assertEqual(len(rows), 2)
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["blocking"], rep)
        self.assertFalse(rep["can_move"])
        errs = [e for e in rep["errors"] if e["code"] == "unsupported_inside"]
        self.assertTrue(errs, rep["errors"])
        self.assertTrue(any("служебная корзина" in (e.get("message") or "")
                            for e in errs), errs)
        self.assertTrue(os.path.isdir(a) and os.path.isdir(b))
        # обычная заметка игнорируется, каталог с именем заметки — блокирует
        t = os.path.join(self.case, "svc-tree")
        os.makedirs(os.path.join(t, "sub"))
        mk(os.path.join(t, move_engine.SERVICE_NOTE), b"note")
        self.assertIsNone(move_engine._unsupported_in_tree(t))
        # каталог с именем !DEDUP.txt внутри — блокирующий неожиданный тип
        t2 = os.path.join(self.case, "svc-tree2")
        os.makedirs(os.path.join(t2, move_engine.SERVICE_NOTE, "sub2"))
        issue = move_engine._unsupported_in_tree(t2)
        self.assertIsNotNone(issue)
        self.assertIn("не является обычным файлом", issue[0])

    def test_p1_01_plan_save_failure_blocks_move(self):
        # P1-01: без долговечно сохранённого плана партии перемещение не
        # начинается (никаких rename/создания корзины)
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(41))
        mk(b, big(41))
        self.add_source()
        self.scan("file")
        _raw, rows = self.export("file")
        rep = self.check_xlsx(self.make_marked(rows, {b: "1"}))
        self.assertTrue(rep["can_move"], rep)
        orig = server.STORE.move_run_start

        def boom(*args, **kw):
            raise sqlite3.OperationalError("disk full")

        server.STORE.move_run_start = boom
        try:
            res = self.execute_check(rep["check_id"])
        finally:
            server.STORE.move_run_start = orig
        self.assertFalse(res.get("plan_saved"))
        self.assertEqual(res["moved"], [], res)
        self.assertEqual(res["failed"], [], res)
        self.assertTrue(res["batch_errors"], res)
        self.assertIn("план", res["batch_errors"][0]["reason"].lower())
        self.assertTrue(os.path.isfile(a) and os.path.isfile(b))
        self.assertFalse(os.path.exists(
            os.path.join(self.src, move_engine.SERVICE_BIN)))
        self.assertEqual(server.STORE.open_move_runs(), [])

    def test_p1_03_cancel_immediately_before_rename(self):
        # P1-03: отмена, пришедшая после проверок и подготовки каталогов,
        # но до os.rename(), не должна перемещать текущий объект
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(42))
        mk(b, big(42))
        self.add_source()
        self.scan("file")
        _raw, rows = self.export("file")
        rep = self.check_xlsx(self.make_marked(rows, {b: "1"}))
        self.assertTrue(rep["can_move"], rep)
        orig = move_engine._make_batch_parents

        def hook(parent, batch, uid=None, gid=None):
            orig(parent, batch, uid, gid)
            with server._TASKS_LOCK:
                for t in server.TASKS.values():
                    if t.get("kind") == "move_exec" and t["state"] == "running":
                        t["cancel"].set()

        move_engine._make_batch_parents = hook
        try:
            res = self.execute_check(rep["check_id"])
        finally:
            move_engine._make_batch_parents = orig
        self.assertTrue(res.get("cancelled"), res)
        self.assertEqual(res["moved"], [], res)
        self.assertEqual(res["failed"], [], res)
        self.assertTrue(os.path.isfile(b))
        self.assertTrue(os.path.isfile(a))

    def test_p1_02_index_refresh_failure_leaves_run_open_and_recovers(self):
        # P1-02: партия закрывается только после успешного обновления
        # индекса; ошибка индекса не меняет версию и оставляет run открытым
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(43))
        mk(b, big(43))
        self.add_source()
        self.scan("file")
        _raw, rows = self.export("file")
        rep = self.check_xlsx(self.make_marked(rows, {b: "1"}))
        self.assertTrue(rep["can_move"], rep)
        gen0 = server.STORE.index_generation()
        orig = server.STORE.apply_removed_paths

        def boom(items):
            raise sqlite3.OperationalError("database is locked")

        server.STORE.apply_removed_paths = boom
        try:
            res = self.execute_check(rep["check_id"])
        finally:
            server.STORE.apply_removed_paths = orig
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertTrue(res.get("index_refresh_error"), res)
        self.assertEqual(server.STORE.index_generation(), gen0)
        self.assertIsNotNone(server.STORE.get_file(b))  # индекс ещё старый
        self.assertEqual(len(server.STORE.open_move_runs()), 1)
        # восстановление при старте дозавершает индекс и закрывает партию
        rec = server.recover_move_runs(store=server.STORE)
        self.assertEqual(len(rec), 1, rec)
        self.assertEqual(server.STORE.open_move_runs(), [])
        self.assertIsNone(server.STORE.get_file(b))
        self.assertIsNotNone(server.STORE.get_file(a))
        self.assertGreater(server.STORE.index_generation(), gen0)

    def test_p1_04_recovery_new_file_same_name_and_source_missing(self):
        # P1-04: новый файл с тем же именем после сбоя не маскирует
        # уже перемещённый старый объект; недоступный источник откладывает
        # восстановление и не закрывает партию
        a = os.path.join(self.src, "a", "photo.jpg")
        b = os.path.join(self.src, "b", "photo.jpg")
        c = os.path.join(self.src, "c", "photo.jpg")
        for p in (a, b, c):
            mk(p, big(44))
        self.add_source()
        self.scan("file")
        _raw, rows = self.export("file")
        rep = self.check_xlsx(self.make_marked(rows, {b: "1", c: "1"}))
        self.assertTrue(rep["can_move"], rep)
        with server._MOVE_LOCK:
            plan = json.loads(json.dumps(server.MOVE_STATE["checked"]["plan"]))
        batch_id = "crash-new-file"
        server.STORE.move_run_start("run-crash-new", batch_id, plan)
        bin_root = os.path.join(self.src, move_engine.SERVICE_BIN)
        dest_b = os.path.join(bin_root, batch_id, "b", "photo.jpg")
        os.makedirs(os.path.dirname(dest_b), exist_ok=True)
        os.rename(b, dest_b)
        # на исходном месте появился новый файл с тем же именем
        mk(b, big(99))
        recovered = server.recover_move_runs(store=server.STORE)
        self.assertEqual(len(recovered), 1, recovered)
        self.assertEqual(len(recovered[0]["moved"]), 1)
        self.assertTrue(os.path.isfile(dest_b))
        self.assertTrue(os.path.isfile(b))  # новый файл не тронут
        self.assertIsNone(server.STORE.get_file(b))  # старая запись убрана
        self.assertIsNotNone(server.STORE.get_file(c))
        code, hist = self.req("GET", "/api/history")
        moved_ev = [e for e in hist["events"] if e["status"] == "moved"]
        self.assertEqual(len(moved_ev), 1, hist)
        self.assertEqual(moved_ev[0]["source_path"], b)
        self.assertEqual(server.STORE.open_move_runs(), [])

        # недоступный источник: партия остаётся running до подключения
        mk(b, big(44))
        a2 = os.path.join(self.src, "a", "second.bin")
        b2 = os.path.join(self.src, "b", "second.bin")
        mk(a2, big(45))
        mk(b2, big(45))
        self.scan("file", walk=True)
        _raw, rows2 = self.export("file")
        rep2 = self.check_xlsx(self.make_marked(rows2, {b2: "1"}))
        self.assertTrue(rep2["can_move"], rep2)
        with server._MOVE_LOCK:
            plan2 = json.loads(json.dumps(server.MOVE_STATE["checked"]["plan"]))
        batch2 = "crash-offline"
        server.STORE.move_run_start("run-crash-off", batch2, plan2)
        dest2 = os.path.join(bin_root, batch2, "b", "second.bin")
        os.makedirs(os.path.dirname(dest2), exist_ok=True)
        os.rename(b2, dest2)
        away = self.src + "-offline"
        os.rename(self.src, away)
        try:
            self.assertEqual(
                server.recover_move_runs(store=server.STORE), [])
            self.assertEqual(len(server.STORE.open_move_runs()), 1)
        finally:
            os.rename(away, self.src)
        rec2 = server.recover_move_runs(store=server.STORE)
        self.assertEqual(len(rec2), 1, rec2)
        self.assertEqual(server.STORE.open_move_runs(), [])

    def test_p1_09_p1_10_hash_metadata_and_generation(self):
        # P1-09: изменившийся файл не получает новый хэш со старыми
        # метаданными — запись обновляется, кандидат требует повторного поиска.
        # P1-10: запись хэша неизменённого файла не меняет версию индекса.
        a = os.path.join(self.src, "a", "changed.bin")
        b = os.path.join(self.src, "b", "stable.bin")
        mk(a, big(46))
        mk(b, big(47))
        self.add_source()
        self.scan("file", use_hash=False, min_size_mb=0)
        old_size = server.STORE.get_file(a)["size"]
        new_data = big(48, 1300 * 1024)
        mk(a, new_data, T + 20)
        st = {"files_seen": 0, "dirs_seen": 0, "message": ""}
        gen0 = server.STORE.index_generation()
        with self.assertRaises(OSError) as cm:
            server.ensure_file_hash(a, 1, st, threading.Event())
        self.assertIn("изменился с момента индексации", str(cm.exception))
        row_a = server.STORE.get_file(a)
        self.assertNotEqual(old_size, len(new_data))
        self.assertEqual(row_a["size"], len(new_data))
        self.assertEqual(row_a["mtime_ns"], os.lstat(a).st_mtime_ns)
        self.assertIsNone(row_a["hash"])
        self.assertGreater(server.STORE.index_generation(), gen0)
        # неизменённый файл: хэш пишется, версия индекса не меняется
        gen_b = server.STORE.index_generation()
        h = server.ensure_file_hash(b, 1, st, threading.Event())
        self.assertTrue(h)
        self.assertEqual(server.STORE.index_generation(), gen_b)
        self.assertEqual(server.STORE.get_file(b)["hash"], h)

    def test_p1_06_full_dir_hash_includes_empty_subdirs(self):
        # P1-06: пустая подпапка — часть структуры каталога; полный хэш
        # деревьев, отличающихся только ею, не должен совпадать, а проверка
        # XLSX должна блокировать перемещение
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 90)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 90)
        h_b = move_engine.full_dir_hash(b)
        os.makedirs(os.path.join(a, "Empty", "Nested"))
        fix_tree_mtimes(a, T)
        h_a = move_engine.full_dir_hash(a)
        self.assertNotEqual(h_a, h_b)
        self.add_source()
        self.scan("dir", min_size_mb=0)
        _raw, rows = self.export("dir")
        self.assertEqual(len(rows), 2)
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["blocking"], rep)
        self.assertFalse(rep["can_move"])
        self.assertTrue(any(e["code"] == "full_hash_mismatch"
                            for e in rep["errors"]), rep["errors"])
        self.assertTrue(os.path.isdir(a) and os.path.isdir(b))

    def test_p2_01_finished_tasks_release_upload_and_plan(self):
        # P2-01: завершённые задачи не удерживают байты XLSX и план
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(91))
        mk(b, big(91))
        self.add_source()
        self.scan("file")
        _raw, rows = self.export("file")
        data = self.make_marked(rows, {b: "1"})
        code, up = self.upload_bytes(data)
        self.assertEqual(code, 200, up)
        code, t = self.req("POST", "/api/move/check",
                           {"upload_id": up["upload_id"]})
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        raw = server.TASKS[t["id"]]
        self.assertNotIn("upload", raw)
        self.assertIsNotNone(raw.get("result"))
        rep = task["result"]
        self.assertTrue(rep["can_move"], rep)
        code, t2 = self.req("POST", "/api/move/execute",
                            {"check_id": rep["check_id"]})
        self.assertEqual(code, 200, t2)
        task2 = self.wait_task(t2["id"])
        self.assertEqual(task2["state"], "done", task2.get("error"))
        raw2 = server.TASKS[t2["id"]]
        self.assertNotIn("plan", raw2)
        self.assertEqual(len(task2["result"]["moved"]), 1, task2["result"])

    def test_p2_06_finished_move_runs_drop_plan_payload(self):
        # P2-06: после завершения партии тяжёлый JSON плана очищается;
        # старые завершённые записи чистятся при открытии базы, running — нет
        plan = {"targets": [{"path": "/x/" + "p" * 200}], "pad": "x" * 5000}
        server.STORE.move_run_start("run-clean", "batch-clean", plan)
        row = server.STORE.q(
            "SELECT plan FROM move_runs WHERE id = ?", ("run-clean",))[0][0]
        self.assertIn("targets", row)
        server.STORE.move_run_finish("run-clean", "finished")
        row = server.STORE.q(
            "SELECT plan, state FROM move_runs WHERE id = ?",
            ("run-clean",))[0]
        self.assertEqual(row[1], "finished")
        self.assertEqual(json.loads(row[0]), {})
        self.assertEqual(server.STORE.open_move_runs(), [])

        db2 = os.path.join(self.case, "clean_runs.db")
        s = server.Store(db2)
        s.move_run_start("run-open", "batch-open", plan)
        s.move_run_start("run-old", "batch-old", plan)
        with s._lock, s._conn:
            s._conn.execute(
                "UPDATE move_runs SET state = 'finished', plan = ? "
                "WHERE id = 'run-old'", (json.dumps(plan),))
            s._conn.commit()
        s.close()
        s2 = server.Store(db2)
        try:
            rows = dict((r[0], (r[1], r[2])) for r in s2.q(
                "SELECT id, state, plan FROM move_runs"))
            self.assertEqual(json.loads(rows["run-old"][1]), {})
            self.assertIn("targets", json.loads(rows["run-open"][1]))
            self.assertEqual(len(s2.open_move_runs()), 1)
        finally:
            s2.close()

    def test_p2_12_plan_preserves_excel_row_order(self):
        # P2-12: порядок целей в плане совпадает с порядком помеченных
        # строк в Excel (set используется только для проверок)
        paths = []
        for i, d in enumerate(("a", "b", "c", "d")):
            p = os.path.join(self.src, d, "same.bin")
            mk(p, big(92))
            paths.append(p)
        self.add_source()
        self.scan("file")
        _raw, rows = self.export("file")
        by_path = {r["path"]: r for r in rows}
        order = [paths[3], paths[1], paths[0]]
        out = [["1", p, "", "", "", "", "", by_path[p]["row_id"]]
               for p in order]
        data = xlsx_io.write_workbook(FULL_HEADERS, out)
        rep = self.check_xlsx(data)
        self.assertTrue(rep["can_move"], rep)
        self.assertEqual([x["path"] for x in rep["planned"]], order)
        with server._MOVE_LOCK:
            plan = server.MOVE_STATE["checked"]["plan"]
        self.assertEqual([x["path"] for x in plan["targets"]], order)

    def test_p2_04_export_batches_identities_and_single_pass(self):
        # P2-04/P2-03: экспорт не делает N+1 get_file на строку — отпечатки
        # читаются пакетно на группу, снимок и XLSX строятся без дублей
        paths = []
        for i in range(4):
            for root in ("a", "b"):
                p = os.path.join(self.src, "g%d" % i, root, "f%d.bin" % i)
                mk(p, big(50 + i))
                paths.append(p)
        self.add_source()
        self.scan("file")
        ids_calls = []
        get_calls = []
        orig_ids = server.STORE.file_identities
        orig_get = server.STORE.get_file

        def spy_ids(batch):
            batch = list(batch)
            ids_calls.append(len(batch))
            return orig_ids(batch)

        def spy_get(path):
            get_calls.append(path)
            return orig_get(path)

        server.STORE.file_identities = spy_ids
        server.STORE.get_file = spy_get
        try:
            raw, rows = self.export("file")
        finally:
            server.STORE.file_identities = orig_ids
            server.STORE.get_file = orig_get
        self.assertEqual(len(rows), 8)
        self.assertEqual(sum(ids_calls), 8)
        self.assertTrue(all(n == 2 for n in ids_calls), ids_calls)
        self.assertEqual(get_calls, [])
        eid = rows[0]["row_id"].split(":")[0]
        snap = move_engine.load_snapshot(server.STORE, eid)
        self.assertEqual(len(snap["rows"]), 8)
        self.assertTrue(all(r.get("ino") is not None and
                            r.get("mtime_ns") is not None for r in snap["rows"]))

    def test_p0_02_dir_original_rechecked_before_each_move(self):
        # P0-02: состав оригинала-каталога перепроверяется перед КАЖДЫМ
        # перемещением (кэш между переносами запрещён)
        o = os.path.join(self.src, "a", "data")
        m1 = os.path.join(self.src, "b", "data")
        m2 = os.path.join(self.src, "c", "data")
        for d in (o, m1, m2):
            mk(os.path.join(d, "inner.bin"), big(51))
        self.add_source()
        self.scan("dir", min_size_mb=0)
        _raw, rows = self.export("dir")
        marks = {}
        for r in rows:
            if r["path"] in (m1, m2):
                marks[r["path"]] = "1"
        rep = self.check_xlsx(self.make_marked(rows, marks))
        self.assertTrue(rep["can_move"], rep)
        self.assertEqual(rep["planned_count"], 2)
        calls = []
        orig_sig = server._subtree_sig_disk

        def spy_sig(path, excluded, strict=False):
            calls.append(path)
            return orig_sig(path, excluded, strict=strict)

        server._subtree_sig_disk = spy_sig
        try:
            res = self.execute_check(rep["check_id"])
        finally:
            server._subtree_sig_disk = orig_sig
        self.assertEqual(len(res["moved"]), 2, res)
        self.assertEqual(calls.count(o), 2, calls)
        self.assertTrue(os.path.isdir(o))

    def test_p0_02_original_change_between_moves_blocks_next(self):
        # Изменение вложенного файла оригинала после первого переноса
        # (mtime корня каталога не меняется) должно блокировать следующий
        # перенос, а не пропускаться из-за кэша.
        o = os.path.join(self.src, "a", "data")
        m1 = os.path.join(self.src, "b", "data")
        m2 = os.path.join(self.src, "c", "data")
        for d in (o, m1, m2):
            mk(os.path.join(d, "inner.bin"), big(52))
        self.add_source()
        self.scan("dir", min_size_mb=0)
        _raw, rows = self.export("dir")
        marks = {r["path"]: "1" for r in rows if r["path"] in (m1, m2)}
        rep = self.check_xlsx(self.make_marked(rows, marks))
        self.assertTrue(rep["can_move"], rep)
        state = {"mutated": False}
        orig_log = move_engine._log_event

        def spy_log(bin_root, store, ev, line, log_fn=None):
            orig_log(bin_root, store, ev, line, log_fn)
            if ev.get("status") == "moved" and not state["mutated"]:
                state["mutated"] = True
                # только содержимое вложенного файла; корень o не трогаем
                with open(os.path.join(o, "inner.bin"), "wb") as f:
                    f.write(big(99))
                os.utime(os.path.join(o, "inner.bin"), (T, T))

        move_engine._log_event = spy_log
        try:
            res = self.execute_check(rep["check_id"])
        finally:
            move_engine._log_event = orig_log
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertEqual(len(res["failed"]), 1, res)
        self.assertIn("состав оригинала изменился после проверки",
                      res["failed"][0]["reason"])
        self.assertTrue(os.path.isdir(o))
        remaining = m2 if res["moved"][0]["path"] == m1 else m1
        self.assertTrue(os.path.isdir(remaining))
        self.assertEqual(server.STORE.open_move_runs(), [])

    def test_7_3_reduced_hash_mb_warns(self):
        # 7.3: проверка с N меньше, чем при исходном поиске с хэшем —
        # предупреждение (не блокировка), видимое в отчёте и плане
        a = os.path.join(self.src, "a", "clip.bin")
        b = os.path.join(self.src, "b", "clip.bin")
        mk(a, big(60))
        mk(b, big(60))
        self.add_source()
        self.scan("file", use_hash=True, hash_mb=2)
        _raw, rows = self.export("file")
        marked = self.make_marked(rows, {b: "1"})

        def check_with(mb):
            code, up = self.upload_bytes(marked)
            self.assertEqual(code, 200, up)
            code, t = self.req("POST", "/api/move/check",
                               {"upload_id": up["upload_id"], "hash_mb": mb})
            self.assertEqual(code, 200, t)
            task = self.wait_task(t["id"])
            self.assertEqual(task["state"], "done", task.get("error"))
            return task["result"]

        rep = check_with(1)
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"], rep)
        self.assertEqual(rep["search_hash_mb"], 2)
        w = [x for x in rep["warnings"] if x["code"] == "hash_mb_reduced"]
        self.assertEqual(len(w), 1, rep["warnings"])
        self.assertIn("N=2", w[0]["message"])
        self.assertIn("N=1", w[0]["message"])
        with server._MOVE_LOCK:
            plan = server.MOVE_STATE["checked"]["plan"]
        self.assertTrue(any("N=1" in x and "N поиска (2 МБ)" in x and
                            "полный SHA-256" in x
                            for x in plan["targets"][0]["warnings"]),
                        plan["targets"][0]["warnings"])
        # то же N — предупреждения нет
        rep2 = check_with(2)
        self.assertFalse(rep2["blocking"], rep2)
        self.assertFalse(any(x["code"] == "hash_mb_reduced"
                             for x in rep2["warnings"]), rep2["warnings"])
        # поиск был без хэша — N поиска не с чем сравнивать, предупреждения нет
        self.scan("file", use_hash=False, hash_mb=2)
        _raw, rows2 = self.export("file")
        marked = self.make_marked(rows2, {b: "1"})
        rep3 = check_with(1)
        self.assertFalse(rep3["blocking"], rep3)
        self.assertFalse(any(x["code"] == "hash_mb_reduced"
                             for x in rep3["warnings"]), rep3["warnings"])

    def test_verify_rebuilds_corrected_result_and_export(self):
        # «Проверить актуальность найденных» после быстрого поиска:
        # ложные пары исчезают, быстрая группа распадается на валидные
        # хэш-подгруппы, результат и экспорт используют обновлённый список
        base = os.path.join(self.src, "mix")
        x = big(70)
        y = big(71)
        z = big(72)
        paths = {
            "x1": os.path.join(base, "x1", "mix.bin"),
            "x2": os.path.join(base, "x2", "mix.bin"),
            "y1": os.path.join(base, "y1", "mix.bin"),
            "y2": os.path.join(base, "y2", "mix.bin"),
            "z1": os.path.join(base, "z1", "mix.bin"),
        }
        for key, data in (("x1", x), ("x2", x), ("y1", y),
                          ("y2", y), ("z1", z)):
            mk(paths[key], data)
        c1 = os.path.join(self.src, "clip", "c1", "clip.bin")
        c2 = os.path.join(self.src, "clip", "c2", "clip.bin")
        mk(c1, big(73))
        mk(c2, big(74))
        self.add_source()
        res = self.scan("file", use_hash=False, hash_mb=2)
        self.assertEqual(res["group_count"], 2)
        self.assertEqual(res["files_total"], 7)
        _raw, rows_before = self.export("file")
        self.assertEqual(len(rows_before), 7)
        groups = []
        for g in res["groups"]:
            groups.append({
                "name": g["name"], "size": g["size"],
                "date": g.get("date"), "hash": g.get("hash"),
                "paths": [f["path"] for f in (g.get("all_files") or g["files"])],
            })
        code, rep = self.req("POST", "/api/index/verify",
                             {"tab": "file", "groups": groups,
                              "hash_mb": 2, "use_date": False})
        self.assertEqual(code, 200, rep)
        upd = rep["updated_result"]
        self.assertEqual(upd["group_count"], 2)
        self.assertEqual(upd["files_total"], 4)
        self.assertTrue(upd["hash_mode"])
        self.assertTrue(upd["verified"])
        self.assertEqual(upd["verified_hash_mb"], 2)
        self.assertEqual(upd["prefix_mb"], 2)
        self.assertEqual(upd["wasted_bytes"], 2 * len(x))
        got = sorted(sorted(f["path"] for f in g["all_files"])
                     for g in upd["groups"])
        self.assertEqual(got, sorted([sorted([paths["x1"], paths["x2"]]),
                                      sorted([paths["y1"], paths["y2"]])]))
        # отчёт: было/стало, бакеты и выбывшие пути
        self.assertEqual(rep["summary_before"]["group_count"], 2)
        self.assertEqual(rep["summary_before"]["files_total"], 7)
        self.assertEqual(rep["summary_after"]["group_count"], 2)
        self.assertEqual(rep["summary_after"]["files_total"], 4)
        mix_g = [g for g in rep["groups"] if g["name"] == "mix.bin"][0]
        clip_g = [g for g in rep["groups"] if g["name"] == "clip.bin"][0]
        self.assertEqual(len(mix_g["buckets"]), 2)
        self.assertEqual(sorted(mix_g["dropped"]), [paths["z1"]])
        self.assertEqual(clip_g["buckets"], [])
        self.assertEqual(sorted(clip_g["dropped"]), sorted([c1, c2]))
        # сервер заменил результат вкладки — экспорт теперь обновлённый
        with server._LAST_LOCK:
            slot = server.LAST_RESULTS["file"]
            self.assertEqual(slot["scan"]["files_total"], 4)
            self.assertTrue(slot["params"]["use_hash"])
            self.assertEqual(slot["params"]["hash_mb"], 2)
            self.assertFalse(slot["stale"])
        _raw2, rows_after = self.export("file")
        self.assertEqual(len(rows_after), 4)
        paths_after = sorted(r["path"] for r in rows_after)
        self.assertEqual(paths_after,
                         sorted([paths["x1"], paths["x2"],
                                 paths["y1"], paths["y2"]]))
        self.assertNotIn(paths["z1"], paths_after)
        self.assertNotIn(c1, paths_after)
        eid = rows_after[0]["row_id"].split(":")[0]
        snap = move_engine.load_snapshot(server.STORE, eid)
        self.assertEqual(len(snap["rows"]), 4)
        self.assertTrue(snap["params"]["use_hash"])
        self.assertEqual(snap["params"]["hash_mb"], 2)
        self.assertFalse(snap["stale"])

    def test_verify_rebuilds_corrected_dir_result_and_export(self):
        a = os.path.join(self.src, "a", "data")
        b = os.path.join(self.src, "b", "data")
        c = os.path.join(self.src, "c", "data")
        mk(os.path.join(a, "inner.bin"), big(80))
        mk(os.path.join(b, "inner.bin"), big(80))
        mk(os.path.join(c, "inner.bin"), big(81))
        self.add_source()
        res = self.scan("dir", min_size_mb=0, use_hash=False, hash_mb=2)
        self.assertEqual(res["group_count"], 1, res)
        self.assertEqual(res["dirs_total"], 3)
        groups = [{
            "name": g["name"], "size": g["size"], "date": g.get("date"),
            "hash": g.get("hash"),
            "paths": [m["path"] for m in g["members"]],
        } for g in res["groups"]]
        code, rep = self.req("POST", "/api/index/verify",
                             {"tab": "dir", "groups": groups,
                              "hash_mb": 2, "use_date": False})
        self.assertEqual(code, 200, rep)
        upd = rep["updated_result"]
        self.assertEqual(upd["group_count"], 1, upd)
        self.assertEqual(upd["dirs_total"], 2, upd)
        members = sorted(m["path"] for m in upd["groups"][0]["members"])
        self.assertEqual(members, sorted([a, b]))
        self.assertEqual(rep["summary_before"]["dirs_total"], 3)
        self.assertEqual(rep["summary_after"]["dirs_total"], 2)
        self.assertEqual(rep["groups"][0]["dropped"], [c])
        _raw, rows = self.export("dir")
        self.assertEqual(sorted(r["path"] for r in rows), sorted([a, b]))

    def test_fast_mode_full_hash_mismatch_is_blocking(self):
        # одинаковые первые N МБ, разные хвосты: префиксный хэш совпал,
        # но полный SHA-256 различает файлы — блокирующая ошибка
        a = os.path.join(self.src, "a", "clip.bin")
        b = os.path.join(self.src, "b", "clip.bin")
        # различие в невыборочной зоне (sample3-v1 читает начало/середину/
        # конец), поэтому префиксный sample3 совпадает, а полный SHA-256 — нет
        size = 3 * ONE_MB
        da = bytearray(b"H" * size)
        db = bytearray(da)
        da[600000] = 65
        db[600000] = 66
        mk(a, bytes(da))
        mk(b, bytes(db))
        self.add_source()
        self.scan("file", use_hash=False, min_size_mb=1)
        raw, rows = self.export("file")
        self.assertEqual(len(rows), 2)
        calls = []
        full_calls = []
        orig = move_engine.fresh_file_hash
        orig_full = move_engine.full_file_hash

        def spy(path, prefix, cancel_check=None):
            calls.append((path, prefix))
            return orig(path, prefix, cancel_check)

        def spy_full(path, cancel_check=None, progress_cb=None):
            full_calls.append(path)
            return orig_full(path, cancel_check, progress_cb)

        move_engine.fresh_file_hash = spy
        move_engine.full_file_hash = spy_full
        try:
            rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        finally:
            move_engine.fresh_file_hash = orig
            move_engine.full_file_hash = orig_full
        self.assertTrue(rep["blocking"], rep)
        self.assertFalse(rep["can_move"])
        self.assertTrue(any(e["code"] == "full_hash_mismatch"
                            for e in rep["errors"]), rep["errors"])
        self.assertFalse(any(w["code"] == "hash_mismatch" for w in rep["warnings"]))
        self.assertEqual({p for p, _ in calls}, {a, b})
        self.assertTrue(all(prefix == ONE_MB for _p, prefix in calls))
        self.assertEqual(set(full_calls), {a, b})
        self.execute_check(rep["check_id"], 409)

    def test_mixed_group_uses_only_full_hash_matching_originals(self):
        # быстрый режим собрал 3 файла с одинаковым именем/размером/датой:
        # a и b идентичны, c — другой. Полный SHA-256 должен оставить в
        # оригинале только b, без group-warning hash_mismatch.
        a = os.path.join(self.src, "a", "same.bin")
        b = os.path.join(self.src, "b", "same.bin")
        c = os.path.join(self.src, "c", "same.bin")
        data = big(77)
        mk(a, data)
        mk(b, data)
        mk(c, big(78))
        self.add_source()
        self.scan("file", use_hash=False, min_size_mb=1)
        _raw, rows = self.export("file")
        self.assertEqual(len(rows), 3)
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"], rep)
        self.assertFalse(any(w["code"] == "hash_mismatch" for w in rep["warnings"]))
        self.assertEqual(rep["planned"][0]["originals"], [b])
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 1, res)
        note = open(os.path.join(self.src, "a", "!DEDUP.txt"), "rb").read().decode("utf-8-sig")
        self.assertIn("Оригинал оставлен: " + b, note)
        self.assertNotIn(c, note)

    def test_missing_marked_excluded_and_no_plan(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(2))
        mk(b, big(2))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        marks = self.make_marked(rows, {a: "1"})
        os.remove(a)
        rep = self.check_xlsx(marks)
        self.assertFalse(rep["blocking"], rep)
        self.assertFalse(rep["can_move"])
        self.assertEqual(rep["planned_count"], 0)
        self.assertTrue(any(w["code"] == "missing_marked" for w in rep["warnings"]))
        self.assertEqual(rep["marked_count"], 1)
        err = self.execute_check(rep["check_id"], 409)
        self.assertIn("проверка", err["error"].lower())

    def test_missing_unmarked_original_blocks_whole_file(self):
        # две группы: в одной пропал оригинал — блокируется весь файл
        for seed, name in ((3, "one.bin"), (4, "two.bin")):
            mk(os.path.join(self.src, "a" + str(seed), name), big(seed))
            mk(os.path.join(self.src, "b" + str(seed), name), big(seed))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        marks = self.make_marked(rows, {
            os.path.join(self.src, "a3", "one.bin"): "1",
            os.path.join(self.src, "a4", "two.bin"): "1",
        })
        os.remove(os.path.join(self.src, "b3", "one.bin"))
        rep = self.check_xlsx(marks)
        self.assertTrue(rep["blocking"])
        self.assertFalse(rep["can_move"])
        self.assertTrue(any(e["code"] == "original_missing" for e in rep["errors"]))
        self.assertEqual(rep["planned_count"], 0)
        self.execute_check(rep["check_id"], 409)

    def test_changed_file_warning(self):
        a = os.path.join(self.src, "a", "chg.bin")
        b = os.path.join(self.src, "b", "chg.bin")
        mk(a, big(5))
        mk(b, big(5))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        marks = self.make_marked(rows, {a: "1"})
        os.utime(a, (T + 100, T + 100))  # только mtime, содержимое то же
        rep = self.check_xlsx(marks)
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(any(w["code"] == "changed_file" for w in rep["warnings"]))
        self.assertTrue(rep["can_move"])

    def test_all_marked_warning_and_repeated_records_note_merge(self):
        # два разных файла в одной папке src + существующий !DEDUP.txt
        files = {
            "alpha.bin": (big(6), "a-alpha", "other1-alpha"),
            "beta.bin": (big(7), "a-beta", "other2-beta"),
        }
        for name, (data, d1, d2) in files.items():
            mk(os.path.join(self.src, "src", name), data)
            mk(os.path.join(self.src, d1, name), data)
            mk(os.path.join(self.src, d2, name), data)
        note_path = os.path.join(self.src, "src", "!DEDUP.txt")
        mk(note_path, (
            "!DEDUP.txt — что перемещено из этой папки\r\n"
            "Обновлено: 01.01.2026 10:00\r\n\r\n"
            "ФАЙЛ: old.bin\r\n"
            "  Перемещён: 01.01.2026 10:00\r\n"
            "  Куда: /old/dest\r\n"
            "  Оригинал оставлен: /old/orig\r\n\r\n"
            "Ручная заметка\r\n").encode("utf-8"))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        # помечаем ВСЕ копии обеих групп (в каждой группе по 3 копии)
        marks_map = {}
        for r in rows:
            if os.path.basename(r["path"]) in ("alpha.bin", "beta.bin"):
                marks_map[r["path"]] = "1"
        marks = self.make_marked(rows, marks_map)
        rep = self.check_xlsx(marks)
        self.assertFalse(rep["blocking"], rep)
        self.assertEqual(len(rep["all_marked"]), 2)  # 2 группы, в каждой все помечены
        self.assertTrue(any(w["code"] == "all_marked" for w in rep["warnings"]))
        self.assertTrue(rep["can_move"])
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 6, res)
        txt = open(note_path, "rb").read().decode("utf-8-sig")
        self.assertIn("ФАЙЛ: old.bin", txt)       # старая запись сохранена
        self.assertIn("ФАЙЛ: alpha.bin", txt)
        self.assertIn("ФАЙЛ: beta.bin", txt)
        self.assertIn("Ручная заметка", txt)      # незнакомый текст сохранён
        self.assertEqual(txt.count("ФАЙЛ: alpha.bin"), 1)
        # предупреждения попали в историю/лог
        log = open(os.path.join(self.src, move_engine.SERVICE_BIN,
                                "!DEDUP-LOG.txt"), "rb").read().decode("utf-8-sig")
        self.assertIn("помечены все участники группы", log)

    def test_update_note_replaces_same_path_not_accumulates(self):
        d = os.path.join(self.case, "notedir")
        os.makedirs(d)
        p = move_engine.update_dedup_note(d, [{
            "name": "f.bin", "type": "ФАЙЛ", "dest": "/bin/1/f.bin",
            "originals": ["/o1/f.bin"]}], T)
        p2 = move_engine.update_dedup_note(d, [{
            "name": "f.bin", "type": "ФАЙЛ", "dest": "/bin/2/f.bin",
            "originals": ["/o2/f.bin"]}], T + 60)
        self.assertEqual(p, p2)
        txt = open(p, "rb").read().decode("utf-8-sig")
        self.assertEqual(txt.count("ФАЙЛ: f.bin"), 1)
        self.assertIn("/bin/2/f.bin", txt)
        self.assertNotIn("/bin/1/f.bin", txt)
        self.assertIn("Оригинал оставлен: /o2/f.bin", txt)

    def test_invalid_mark_values_block_and_zero_empty_keep(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(8))
        mk(b, big(8))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        for bad in ("да", "x", "2", "1,0", "true"):
            rep = self.check_xlsx(self.make_marked(rows, {a: bad}))
            self.assertTrue(rep["blocking"], (bad, rep))
            self.assertTrue(any(e["code"] == "bad_mark" for e in rep["errors"]), bad)
        # 0 и пусто — оставить; удалённая строка — тоже оставить
        rep = self.check_xlsx(self.make_marked(rows, {a: "0", b: ""}))
        self.assertFalse(rep["blocking"], rep)
        self.assertFalse(rep["can_move"])
        self.assertEqual(rep["marked_count"], 0)
        self.assertFalse(rep["errors"])

    def test_deleted_row_in_xlsx_means_keep(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(9))
        mk(b, big(9))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        row_b = [r for r in rows if r["path"] == b][0]
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}, omit={row_b["row_id"]}))
        self.assertFalse(rep["blocking"], rep)
        self.assertEqual(rep["marked_count"], 1)
        self.assertEqual(rep["planned_count"], 1)
        plan = server.MOVE_STATE["checked"]["plan"]
        self.assertEqual(plan["targets"][0]["path"], a)
        self.assertEqual(plan["targets"][0]["originals"], [b])

    def test_unknown_row_and_bad_headers_errors(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(10))
        mk(b, big(10))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        # повреждённый XLSX
        rep = self.check_xlsx(b"not a zip", filename="broken.xlsx")
        self.assertTrue(rep["blocking"])
        self.assertTrue(any(e["code"] == "xlsx" for e in rep["errors"]))
        # плохая шапка
        bad = xlsx_io.write_workbook(["Нет колонок"], [["x"]])
        rep = self.check_xlsx(bad)
        self.assertTrue(rep["blocking"])
        # неизвестный ID строки
        bad = xlsx_io.write_workbook(FULL_HEADERS, [
            ["1", a, "", "", "", "", "", "20260101-010101-abcdef:r999999"]])
        rep = self.check_xlsx(bad)
        self.assertTrue(rep["blocking"])
        # путь изменён в Excel
        bad = xlsx_io.write_workbook(FULL_HEADERS, [
            ["1", "/other/path", "", "", "", "", "", rows[0]["row_id"]]])
        rep = self.check_xlsx(bad)
        self.assertTrue(any(e["code"] == "path_changed" for e in rep["errors"]))

    def test_check_invalidated_by_hash_mb_change(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(11))
        mk(b, big(11))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["can_move"])
        server.STORE.save_setting("shared", {"use_date": False, "use_hash": False,
                                             "hash_mb": 2})
        err = self.execute_check(rep["check_id"], 409)
        self.assertIn("N МБ", err["error"])

    # ---- проверка каталогов ----

    def _mk_dir(self, root, seed, mtime=T):
        mk(os.path.join(root, "cover.jpg"), big(seed, 1160 * 1024), mtime)
        mk(os.path.join(root, "sub", "info.txt"), b"I" * 50 * 1024, mtime)
        fix_tree_mtimes(root, mtime)
        return root

    def test_dir_clean_move_and_parent_note(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 21)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 21)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        self.assertEqual(len(rows), 2)
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"])
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertFalse(os.path.exists(a))
        self.assertTrue(os.path.isdir(b))
        dest = res["moved"][0]["dest"]
        self.assertTrue(os.path.isdir(dest))
        self.assertTrue(dest.endswith(os.sep + os.path.join("a", "Album")))
        note = os.path.join(self.src, "a", "!DEDUP.txt")
        self.assertTrue(os.path.isfile(note))
        txt = open(note, "rb").read().decode("utf-8-sig")
        self.assertIn("ПАПКА: Album", txt)
        self.assertIn("Оригинал оставлен: " + b, txt)

    def test_dir_changed_composition_blocks(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 22)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 22)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        marks = self.make_marked(rows, {a: "1"})
        mk(os.path.join(a, "new.txt"), b"new")
        rep = self.check_xlsx(marks)
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "dir_changed" for e in rep["errors"]))

    def test_dir_ignore_names_hash_and_move(self):
        a = os.path.join(self.src, "a", "Париж 2026")
        b = os.path.join(self.src, "b", "Путешествие 2026")
        mk(os.path.join(a, "p.jpg"), big(23))
        mk(os.path.join(b, "p.jpg"), big(23))
        fix_tree_mtimes(a)
        fix_tree_mtimes(b)
        self.add_source()
        self.scan("dir", min_size_mb=1, ignore_names=True)
        _raw, rows = self.export("dir")
        self.assertEqual(len(rows), 2)
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"])

    def test_dir_missing_original_and_missing_marked(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 24)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 24)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        marks = self.make_marked(rows, {a: "1"})
        shutil.rmtree(b)
        rep = self.check_xlsx(marks)
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "original_missing" for e in rep["errors"]))
        # восстановим оригинал и проверим пропавший помеченный
        self._mk_dir(b, 24)
        shutil.rmtree(a)
        rep2 = self.check_xlsx(marks)
        self.assertFalse(rep2["blocking"], rep2)
        self.assertTrue(any(w["code"] == "missing_marked" for w in rep2["warnings"]))
        self.assertFalse(rep2["can_move"])

    def test_dir_intersection_paths_blocks(self):
        # ручной снимок: Album(g1,g2) и Sub(g1/Album/Sub, g2/Album/Sub, g3/Sub)
        g1 = self._mk_dir(os.path.join(self.src, "g1", "Album"), 25)
        self._mk_dir(os.path.join(self.src, "g2", "Album"), 25)
        mk(os.path.join(g1, "Sub", "sub.bin"), big(26), T)
        mk(os.path.join(self.src, "g2", "Album", "Sub", "sub.bin"), big(26), T)
        g3 = os.path.join(self.src, "g3", "Sub")
        mk(os.path.join(g3, "sub.bin"), big(26), T)
        fix_tree_mtimes(os.path.join(self.src, "g1"))
        fix_tree_mtimes(os.path.join(self.src, "g2"))
        fix_tree_mtimes(os.path.join(self.src, "g3"))
        self.add_source()
        # индекс не нужен: строим снимок с dir_sig по диску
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
        add("000002", "dir-0", "Album", os.path.join(self.src, "g2", "Album"))
        add("000003", "dir-1", "Sub", os.path.join(g1, "Sub"))
        add("000004", "dir-1", "Sub", os.path.join(self.src, "g2", "Album", "Sub"))
        add("000005", "dir-1", "Sub", g3)
        move_engine.save_snapshot(server.STORE, {
            "version": 1, "export_id": eid, "created_at": time.time(),
            "exported_at": "2026-01-01T01:01:01", "kind": "dir",
            "params": {}, "stale": False, "rows": rows})
        marked = xlsx_io.write_workbook(FULL_HEADERS, [
            ["1", g1, "", "", "", "", "", eid + ":r000001"],
            ["1", g3, "", "", "", "", "", eid + ":r000005"],
            ["0", os.path.join(g1, "Sub"), "", "", "", "", "", eid + ":r000003"],
            ["0", os.path.join(self.src, "g2", "Album", "Sub"), "", "", "", "", "", eid + ":r000004"],
            ["0", os.path.join(self.src, "g2", "Album"), "", "", "", "", "", eid + ":r000002"],
        ])
        rep = self.check_xlsx(marked)
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "path_intersection" for e in rep["errors"]),
                        rep["errors"])

    def test_dir_all_marked_warning(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 27)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 27)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        rep = self.check_xlsx(self.make_marked(rows, {a: "1", b: "1"}))
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(any(w["code"] == "all_marked" for w in rep["warnings"]))
        self.assertTrue(rep["can_move"])

    # ---- частичные ошибки, batch error, сервисные файлы, RO ----

    def test_dir_excluded_subpath_blocks_move(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 71)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 71)
        # исключённый путь внутри помеченного каталога (даже уникальный файл)
        mk(os.path.join(a, "private", "secret.bin"), big(72), T)
        fix_tree_mtimes(a, T)
        code, ex = self.req("POST", "/api/excludes",
                            {"path": os.path.join(a, "private")})
        self.assertEqual(code, 200, ex)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        self.assertEqual(len(rows), 2)
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "excluded_inside"
                            for e in rep["errors"]), rep["errors"])
        self.assertTrue(os.path.isdir(a))

    def test_dir_symlink_inside_blocks_move(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 73)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 73)
        os.symlink(os.path.join(b, "cover.jpg"), os.path.join(a, "link.jpg"))
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        self.assertEqual(len(rows), 2)
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "unsupported_inside"
                            for e in rep["errors"]), rep["errors"])

    def test_dir_unsupported_object_appears_after_check_blocks_execute(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 74)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 74)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["can_move"], rep)
        os.symlink(os.path.join(b, "cover.jpg"),
                   os.path.join(a, "sub", "late-link.jpg"))
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 0, res)
        self.assertIn("неподдерживаемый объект", res["failed"][0]["reason"])
        self.assertTrue(os.path.isdir(a))

    def test_dir_unreadable_subdir_blocks_check(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 75)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 75)
        sub = os.path.join(a, "sub")
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        os.chmod(sub, 0o000)
        try:
            rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        finally:
            os.chmod(sub, 0o755)
        self.assertTrue(rep["blocking"], rep)
        self.assertTrue(any(e["code"] == "unsupported_inside"
                            for e in rep["errors"]), rep["errors"])

    def test_static_path_nested_sources_blocked(self):
        # P0-03: цель не может быть источником или содержать другой источник
        base = os.path.join(self.case, "nested-src")
        parent = os.path.join(base, "data")
        sub = os.path.join(parent, "Archive")
        inner = os.path.join(sub, "Inner")
        container = os.path.join(parent, "Container")
        inner_src = os.path.join(container, "SubSource")
        os.makedirs(inner)
        os.makedirs(inner_src)
        src, err = move_engine._static_path_error(sub, [parent, sub], None)
        self.assertIsNone(src)
        self.assertIn("корень источника", err)
        src, err = move_engine._static_path_error(
            container, [parent, inner_src], None)
        self.assertIsNone(src)
        self.assertIn("содержащий другой источник", err)
        # обычный вложенный файл/каталог по-прежнему разрешён
        src, err = move_engine._static_path_error(inner, [parent], None)
        self.assertEqual(src, parent)
        self.assertIsNone(err)

    def test_export_identity_fields_detect_replacement(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(76))
        mk(b, big(76))
        self.add_source()
        self.scan()
        raw, rows = self.export()
        eid = rows[0]["row_id"].split(":")[0]
        snap = move_engine.load_snapshot(server.STORE, eid)
        r = [x for x in snap["rows"] if x["path"] == a][0]
        for k in ("mtime_ns", "ctime_ns", "ino", "dev"):
            self.assertIsNotNone(r.get(k), k)
        marks = self.make_marked(rows, {a: "1"})
        # заменяем файл другим с тем же размером и восстановленным mtime
        with open(a, "wb") as f:
            f.write(big(76))
        os.utime(a, (T, T))
        rep = self.check_xlsx(marks)
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(any(w["code"] == "changed_file"
                            for w in rep["warnings"]), rep["warnings"])

    def test_execute_rechecks_originals_before_move(self):
        # три группы; после проверки оригинал 1 удалён, оригинал 2 изменён
        # (размер/mtime те же, изменён ctime) — эти объекты не перемещаются,
        # третья группа перемещается штатно (частичное продолжение)
        fs = []
        for i, seed in ((1, 61), (2, 62), (3, 63)):
            name = "f%d.bin" % i
            o = os.path.join(self.src, "a%d" % i, name)
            m = os.path.join(self.src, "b%d" % i, name)
            mk(o, big(seed))
            mk(m, big(seed))
            fs.append((o, m))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        marks = {m: "1" for _o, m in fs}
        rep = self.check_xlsx(self.make_marked(rows, marks))
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"], rep)
        o1, m1 = fs[0]
        o2, m2 = fs[1]
        o3, m3 = fs[2]
        os.remove(o1)
        with open(o2, "wb") as f:
            f.write(big(99))  # тот же размер, другое содержимое
        os.utime(o2, (T, T))  # mtime восстановлен; ctime изменился
        res = self.execute_check(rep["check_id"])
        self.assertEqual([x["path"] for x in res["moved"]], [m3], res)
        failed = {x["path"]: x["reason"] for x in res["failed"]}
        self.assertEqual(set(failed), {m1, m2})
        self.assertIn("оригинал исчез после проверки", failed[m1])
        self.assertIn("оригинал изменился после проверки", failed[m2])
        self.assertTrue(os.path.isfile(m1) and os.path.isfile(m2))
        self.assertFalse(os.path.exists(m3))
        code, hist = self.req("GET", "/api/history")
        statuses = {e["source_path"]: e["status"] for e in hist["events"]}
        self.assertEqual(statuses[m1], "error")
        self.assertEqual(statuses[m2], "error")
        self.assertEqual(statuses[m3], "moved")

    def test_execute_rechecks_dir_subtree_after_check(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 46)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 46)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["can_move"], rep)
        # меняем файл глубоко в подкаталоге: mtime корня Album не меняется
        mk(os.path.join(a, "sub", "new_deep.txt"), b"new")
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 0, res)
        self.assertEqual(len(res["failed"]), 1, res)
        self.assertIn("состав каталога изменился после проверки",
                      res["failed"][0]["reason"])
        self.assertTrue(os.path.isdir(a))
        self.assertTrue(os.path.isdir(b))

    def test_execute_rechecks_original_dir_subtree(self):
        a = self._mk_dir(os.path.join(self.src, "a", "Album"), 47)
        b = self._mk_dir(os.path.join(self.src, "b", "Album"), 47)
        self.add_source()
        self.scan("dir", min_size_mb=1)
        _raw, rows = self.export("dir")
        rep = self.check_xlsx(self.make_marked(rows, {a: "1"}))
        self.assertTrue(rep["can_move"], rep)
        # меняем состав непомеченного оригинала b (глубоко внутри)
        mk(os.path.join(b, "sub", "new_deep.txt"), b"new")
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 0, res)
        self.assertIn("состав оригинала изменился после проверки",
                      res["failed"][0]["reason"])
        self.assertTrue(os.path.isdir(a))

    def test_shared_strings_corruption_is_blocking_xlsx_error(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(64))
        mk(b, big(64))
        self.add_source()
        self.scan()
        good = xlsx_io.write_workbook(
            move_engine.export_headers("file", False),
            [["1", a, "", "", "", "e:r1"]])
        bad = io.BytesIO()
        with zipfile.ZipFile(io.BytesIO(good)) as zin, \
                zipfile.ZipFile(bad, "w") as zout:
            for item in zin.infolist():
                zout.writestr(item, zin.read(item.filename))
            zout.writestr("xl/sharedStrings.xml", "<sst><si><t>broken")
        parsed = xlsx_io.extract_marks(bad.getvalue())
        self.assertTrue(parsed.get("error"))
        self.assertIn("sharedStrings", parsed["error"])
        rep = self.check_xlsx(bad.getvalue())
        self.assertTrue(rep["blocking"])
        self.assertTrue(any(e["code"] == "xlsx" for e in rep["errors"]))

    def test_append_log_handles_partial_writes(self):
        d = os.path.join(self.case, "logdir")
        os.makedirs(d)
        line = "длинная строка журнала — " + "x" * 500
        orig_write = move_engine.os.write
        calls = []

        def partial_write(fd, data):
            calls.append(len(data))
            return orig_write(fd, bytes(data[:17]))

        move_engine.os.write = partial_write
        try:
            move_engine._append_log_file(d, line)
        finally:
            move_engine.os.write = orig_write
        self.assertGreater(len(calls), 1)
        raw = open(os.path.join(d, move_engine.SERVICE_LOG), "rb").read()
        self.assertIn(line, raw.decode("utf-8-sig"))

    def test_partial_failure_continues_and_logs_error(self):
        # два файла в разных папках, один rename искусственно падает
        a1 = os.path.join(self.src, "a1", "f.bin")
        b1 = os.path.join(self.src, "b1", "f.bin")
        a2 = os.path.join(self.src, "a2", "g.bin")
        b2 = os.path.join(self.src, "b2", "g.bin")
        mk(a1, big(28))
        mk(b1, big(28))
        mk(a2, big(29))
        mk(b2, big(29))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        rep = self.check_xlsx(self.make_marked(rows, {b1: "1", b2: "1"}))
        self.assertTrue(rep["can_move"], rep)
        real_rename = move_engine.os.rename

        def flaky(src, dst):
            if src == b1:
                raise OSError(13, "denied")
            return real_rename(src, dst)

        move_engine.os.rename = flaky
        try:
            res = self.execute_check(rep["check_id"])
        finally:
            move_engine.os.rename = real_rename
        self.assertEqual(len(res["moved"]), 1, res)
        self.assertEqual(len(res["failed"]), 1, res)
        self.assertEqual(res["failed"][0]["path"], b1)
        self.assertFalse(os.path.exists(b2))  # успешно перемещён
        self.assertTrue(os.path.isfile(a2))   # оригинал на месте
        self.assertTrue(os.path.isfile(b1))   # не перемещён из-за ошибки
        log = open(os.path.join(self.src, move_engine.SERVICE_BIN,
                                "!DEDUP-LOG.txt"), "rb").read().decode("utf-8-sig")
        self.assertIn("ПЕРЕМЕЩЁН", log)
        self.assertIn("ОШИБКА", log)
        code, hist = self.req("GET", "/api/history")
        statuses = {e["source_path"]: e["status"] for e in hist["events"]}
        self.assertEqual(statuses.get(b1), "error")
        self.assertEqual(statuses.get(b2), "moved")

    def test_batch_error_single_generic_record(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(30))
        mk(b, big(30))
        self.add_source()
        self.scan()
        _raw, rows = self.export()
        rep = self.check_xlsx(self.make_marked(rows, {a: "1", b: "1"}))
        self.assertFalse(rep["blocking"], rep)
        self.assertTrue(rep["can_move"])
        # корзина существует как файл — подготовка партии невозможна
        with open(os.path.join(self.src, move_engine.SERVICE_BIN), "wb") as f:
            f.write(b"x")
        res = self.execute_check(rep["check_id"])
        self.assertEqual(len(res["moved"]), 0)
        self.assertEqual(len(res["failed"]), 0)
        self.assertEqual(len(res["batch_errors"]), 1)
        code, hist = self.req("GET", "/api/history")
        self.assertEqual(len(hist["events"]), 1)
        self.assertEqual(hist["events"][0]["status"], "batch_error")
        self.assertTrue(os.path.isfile(a) and os.path.isfile(b))

    def test_service_files_excluded_from_index_and_hash(self):
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(31))
        mk(b, big(31))
        # служебные файлы и корзина с "дубликатом" не должны индексироваться
        mk(os.path.join(self.src, "a", "!DEDUP.txt"), b"note")
        mk(os.path.join(self.src, "a", "!DEDUP-LOG.txt"), b"log")
        binroot = os.path.join(self.src, move_engine.SERVICE_BIN)
        mk(os.path.join(binroot, "x", "f.bin"), big(31))
        self.add_source()
        res = self.scan()
        g = [x for x in res["groups"] if x["name"] == "f.bin"][0]
        self.assertEqual(g["count"], 2)
        self.assertIsNone(server.STORE.get_file(os.path.join(self.src, "a", "!DEDUP.txt")))
        self.assertIsNone(server.STORE.get_file(os.path.join(binroot, "x", "f.bin")))

    # ---- генератор и API тестовых данных ----

    def test_sample3_reads_start_middle_end_and_scheme_cache(self):
        budget = ONE_MB
        size = 3 * ONE_MB
        ranges = move_engine.sample3_ranges(size, budget)
        self.assertEqual(sum(ln for _o, ln in ranges), budget)
        self.assertEqual(len(ranges), 3)
        # файлы короче бюджета хэшируются целиком
        self.assertEqual(move_engine.sample3_ranges(100, budget), [(0, 100)])
        base = bytearray(b"Z" * size)
        p0 = os.path.join(self.case, "s3-0.bin")
        mk(p0, bytes(base))
        h0 = move_engine.sample3_hash(p0, budget)
        for off, ln in ranges:
            changed = bytearray(base)
            changed[off + ln // 2] ^= 0xFF
            p = os.path.join(self.case, "s3-%d.bin" % off)
            mk(p, bytes(changed))
            self.assertNotEqual(move_engine.sample3_hash(p, budget), h0,
                                "изменение в окне offset=%d не повлияло" % off)
        # изменение в невыборочной зоне не меняет sample3, но меняет полный хэш
        gap = bytearray(base)
        gap[600000] ^= 0xFF
        pg = os.path.join(self.case, "s3-gap.bin")
        mk(pg, bytes(gap))
        self.assertEqual(move_engine.sample3_hash(pg, budget), h0)
        self.assertNotEqual(move_engine.full_file_hash(pg),
                            move_engine.full_file_hash(p0))
        # старая схема кэша (без hash_scheme) игнорируется и пересчитывается
        a = os.path.join(self.src, "a", "f.bin")
        b = os.path.join(self.src, "b", "f.bin")
        mk(a, big(80))
        mk(b, big(80))
        self.add_source()
        self.scan("file", use_hash=True, hash_mb=1, min_size_mb=1)
        row = server.STORE.get_file(a)
        self.assertEqual(row["hash_scheme"], server.HASH_SCHEME)
        server.STORE._exec(
            "UPDATE files SET hash_scheme = NULL WHERE path = ?", (a,))
        row = server.STORE.get_file(a)
        self.assertIsNotNone(row["hash"])
        # ensure_file_hash не доверяет старому хэшу без схемы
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

    def test_bench_browse_hash_and_cancel(self):
        data = (b"bench-block-" * 200000)  # > 2 МБ
        fpath = os.path.join(self.case, "bench.bin")
        mk(fpath, data)
        sub = os.path.join(self.case, "subdir")
        os.makedirs(sub)
        mk(os.path.join(sub, "small.txt"), b"x")
        link = os.path.join(self.case, "link.bin")
        os.symlink(fpath, link)
        # пикер: каталоги и обычные файлы, без симлинков
        code, b = self.req("GET", "/api/bench/browse?path=" +
                           urllib.parse.quote(self.case, safe=""))
        self.assertEqual(code, 200, b)
        self.assertEqual(b["path"], self.case)
        self.assertFalse(b["is_file"])
        self.assertIn(sub, b["dirs"])
        names = {f["name"]: f for f in b["files"]}
        self.assertIn("bench.bin", names)
        self.assertEqual(names["bench.bin"]["size"], len(data))
        self.assertNotIn("link.bin", names)
        # прямой путь к файлу
        code, b = self.req("GET", "/api/bench/browse?path=" +
                           urllib.parse.quote(fpath, safe=""))
        self.assertEqual(code, 200, b)
        self.assertTrue(b["is_file"])
        self.assertEqual(b["file"]["path"], fpath)
        # запрет симлинка/каталога/несуществующего пути
        code, b = self.req("POST", "/api/bench/hash", {"path": link})
        self.assertEqual(code, 400, b)
        code, b = self.req("POST", "/api/bench/hash", {"path": self.case})
        self.assertEqual(code, 400, b)
        code, b = self.req("POST", "/api/bench/hash",
                           {"path": os.path.join(self.case, "nope.bin")})
        self.assertEqual(code, 404, b)
        # полный SHA-256 и метрики
        code, t = self.req("POST", "/api/bench/hash", {"path": fpath})
        self.assertEqual(code, 200, t)
        task = self.wait_task(t["id"])
        self.assertEqual(task["state"], "done", task.get("error"))
        res = task["result"]
        self.assertEqual(res["size_bytes"], len(data))
        self.assertEqual(res["file_size"], len(data))
        self.assertEqual(res["sha256"], hashlib.sha256(data).hexdigest())
        self.assertGreater(res["elapsed_sec"], 0)
        self.assertGreater(res["speed_mbps"], 0)
        self.assertFalse(res["changed"])
        self.assertEqual(res["chunk_bytes"], server.BENCH_CHUNK)
        # отмена до начала чтения
        tt = {"path": fpath, "cancel": threading.Event()}
        tt["cancel"].set()
        with self.assertRaises(server.Cancelled):
            server._bench_hash_task(tt)

    def test_testdata_generator_and_api(self):
        target = os.path.join(self.case, "testdata")
        os.makedirs(target)
        code, res = self.req("POST", "/api/testdata/generate", {"path": target})
        self.assertEqual(code, 200, res)
        self.assertTrue(os.path.isdir(res["files_dir"]))
        self.assertTrue(os.path.isdir(res["dirs_dir"]))
        self.assertTrue(os.path.isfile(os.path.join(target, testdata.MARKER)))
        # детерминированность содержимого и mtime
        p1 = os.path.join(res["files_dir"], "01-normal", "a", "photo.jpg")
        p2 = os.path.join(res["files_dir"], "01-normal", "b", "photo.jpg")
        self.assertEqual(open(p1, "rb").read(), open(p2, "rb").read())
        self.assertEqual(int(os.stat(p1).st_mtime), int(os.stat(p2).st_mtime))
        self.assertTrue(os.path.isfile(os.path.join(
            res["files_dir"], "01-normal", "a", "photo.jpg")))
        # повтор (даже с overwrite) запрещён: перезаписи/удаления больше нет
        before = open(p1, "rb").read()
        code, err = self.req("POST", "/api/testdata/generate",
                             {"path": target, "overwrite": True})
        self.assertEqual(code, 409, err)
        self.assertIn("пустой", err["error"])
        self.assertEqual(open(p1, "rb").read(), before)
        # непустая папка с пользовательским файлом не трогается
        other = os.path.join(self.case, "real-data")
        os.makedirs(other)
        keep = os.path.join(other, "important.txt")
        mk(keep, b"real user data")
        code, err = self.req("POST", "/api/testdata/generate", {"path": other})
        self.assertEqual(code, 409, err)
        self.assertTrue(os.path.isfile(keep))
        self.assertEqual(sorted(os.listdir(other)), ["important.txt"])
        # имена файлов/каталогов укладываются в 255 байт (ext4/btrfs)
        for root, dirs, files in os.walk(target):
            for name in dirs + files:
                self.assertLessEqual(len(os.fsencode(name)), 255,
                                     "имя длиннее 255 байт: %r" % name)
        # русские имена файлов и каталогов присутствуют
        self.assertTrue(os.path.isfile(os.path.join(
            res["files_dir"], "09-special", "a", "Отчёт за 2026 год.txt")))
        self.assertTrue(os.path.isfile(os.path.join(
            res["files_dir"], "09-special", "a", "фото — весна.jpg")))
        self.assertTrue(os.path.isfile(os.path.join(
            res["dirs_dir"], "10-russian-names", "a", "Отпуск 2026",
            "Фото 1.jpg")))
        self.assertTrue(os.path.isfile(os.path.join(
            res["dirs_dir"], "10-russian-names", "a", "Отпуск 2026",
            "Заметка к поездке.txt")))
        # набор реально находится поиском (файлы и каталоги, русские имена)
        self.add_source(res["files_dir"])
        self.add_source(res["dirs_dir"])
        fres = self.scan("file", min_size_mb=1, use_date=True)
        fnames = {g["name"] for g in fres["groups"]}
        self.assertTrue({"Отчёт за 2026 год.txt", "фото — весна.jpg",
                         "данные (копия).csv", "photo.jpg", "diff.bin",
                         "alpha.bin", "svc.bin"}.issubset(fnames), fnames)
        dres = self.scan("dir", min_size_mb=1, use_date=True)
        dnames = {g["name"] for g in dres["groups"]}
        self.assertTrue({"Отпуск 2026", "Album", "Triple", "WithService",
                         "Copy", "ChangeMe", "KeepMe", "Gone"}.issubset(dnames),
                        dnames)
        g_ru = [g for g in dres["groups"] if g["name"] == "Отпуск 2026"]
        self.assertEqual(len(g_ru), 1)
        self.assertEqual(g_ru[0]["count"], 2)
        # чек-лист доступен
        code, _hdr, raw = self.raw_get("/api/testdata/checklist")
        self.assertEqual(code, 200)
        self.assertIn("Чек-лист", raw.decode("utf-8")[:200])

    def test_testdata_failure_leaves_no_partial_set(self):
        target = os.path.join(self.case, "badgen")
        os.makedirs(target)
        orig = testdata._mk_files

        def broken(root):
            os.makedirs(os.path.join(root, "partial"), exist_ok=True)
            raise OSError(36, "File name too long (test)")

        testdata._mk_files = broken
        try:
            with self.assertRaises(OSError):
                testdata.generate(target)
        finally:
            testdata._mk_files = orig
        self.assertFalse(os.path.exists(os.path.join(target, "acceptance-files")))
        self.assertFalse(os.path.exists(os.path.join(target, "acceptance-dirs")))
        self.assertEqual([n for n in os.listdir(target)
                          if n.startswith(".dedup-testdata-tmp-")], [])
        # после сбоя генерация проходит нормально
        res = testdata.generate(target)
        self.assertTrue(os.path.isdir(res["files_dir"]))
