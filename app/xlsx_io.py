# -*- coding: utf-8 -*-
"""Минимальный XLSX writer/reader на стандартной библиотеке Python.

Используется только для экспорта разметки сканирования и чтения
размеченного пользователем файла. Внешние зависимости не требуются.
"""

import io
import os
import re
import zipfile
import xml.etree.ElementTree as ET

MAX_ROWS = 500000
MAX_ENTRIES = 10000
MAX_UNCOMPRESSED = 200 * 1024 * 1024
MAX_FILE_BYTES = 50 * 1024 * 1024


class XlsxError(Exception):
    pass


# ---------------------------------------------------------------------------
# запись XLSX
# ---------------------------------------------------------------------------

def _xml_escape_text(s):
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace('"', "&quot;").replace("'", "&apos;"))


_LITERAL_X = re.compile(r"_x[0-9A-Fa-f]{4}_")


def _xlsx_encode_text(s):
    """Экранирование в стиле Excel: литеральные _xHHHH_ и управляющие
    символы, недопустимые в XML 1.0."""
    s = _LITERAL_X.sub(lambda m: "_x005F_" + m.group(0)[1:], s)
    out = []
    for ch in s:
        code = ord(ch)
        if code < 0x20 and ch not in ("\t", "\n"):
            out.append("_x%04X_" % code)
        elif code in (0xFFFE, 0xFFFF) or 0xD800 <= code <= 0xDFFF:
            out.append("_x%04X_" % code)
        else:
            out.append(ch)
    return "".join(out)


_X_ESC = re.compile(r"_x([0-9A-Fa-f]{4})_")


def _xlsx_decode_text(s):
    return _X_ESC.sub(lambda m: chr(int(m.group(1), 16)), s)


def _col_letter(idx):
    """1 -> A, 26 -> Z, 27 -> AA."""
    s = ""
    while idx > 0:
        idx, rem = divmod(idx - 1, 26)
        s = chr(65 + rem) + s
    return s


def write_workbook(headers, rows, sheet_name="Лист", col_widths=None,
                   mark_col=1, hidden_cols=None):
    """Собрать XLSX. headers — список строк; rows — список списков значений.
    Пустые значения (None/"") пишутся как отсутствующая ячейка.
    Все значения пишутся строками (inlineStr) — формулы не исполняются.
    hidden_cols — номера колонок (1-based), скрываемых от пользователя
    (например, служебный ID строки); они остаются в файле для импорта.
    Шапка оформлена с переносом текста и высотой в две строки, выпадающих
    списков в колонке отметки нет."""
    # P2-05: экспорт обязан удовлетворять собственным ограничениям импорта
    # (MAX_ROWS строк данных, MAX_UNCOMPRESSED распаковки, MAX_FILE_BYTES файла)
    if len(rows) > MAX_ROWS:
        raise XlsxError("слишком много строк для одного листа Excel "
                        "(максимум %d строк данных)" % MAX_ROWS)
    sheet_name = re.sub(r"[\\/*?:\[\]]", "_", str(sheet_name or "Лист"))[:31] or "Лист"
    ncols = len(headers)
    col_widths = col_widths or ([18] + [14] * (ncols - 1))
    hidden = {int(x) for x in (hidden_cols or ())}

    def cell(ref, value, style=0):
        text = "" if value is None else str(value)
        if text == "":
            return ""
        st = ' s="%d"' % style if style else ""
        return '<c r="%s"%s t="inlineStr"><is><t xml:space="preserve">%s</t></is></c>' % (
            ref, st, _xml_escape_text(_xlsx_encode_text(text)))

    max_r = len(rows) + 1
    out = []
    out.append('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>')
    out.append('<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">')
    out.append('<dimension ref="A1:%s%d"/>' % (_col_letter(max(1, ncols)), max_r))
    out.append('<sheetViews><sheetView workbookViewId="0">'
               '<pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>'
               '<selection pane="bottomLeft" activeCell="A2" sqref="A2"/>'
               '</sheetView></sheetViews>')
    out.append('<sheetFormatPr defaultRowHeight="15"/>')
    cols = []
    for i in range(ncols):
        w = col_widths[i] if i < len(col_widths) else 14
        hid = ' hidden="1"' if (i + 1) in hidden else ""
        cols.append('<col min="%d" max="%d" width="%s" customWidth="1"%s/>'
                    % (i + 1, i + 1, w, hid))
    out.append('<cols>%s</cols>' % "".join(cols))
    out.append('<sheetData>')
    # шапка: стиль 2 — жирный шрифт + перенос текста; высота две строки
    cells = [cell("%s1" % _col_letter(i + 1), h, 2) for i, h in enumerate(headers)]
    out.append('<row r="1" ht="30" customHeight="1">%s</row>' % "".join(cells))
    for ri, row in enumerate(rows, start=2):
        cells = []
        for ci in range(ncols):
            v = row[ci] if ci < len(row) else ""
            if ci + 1 == mark_col:
                # пустая метка удаления: ячейку не создаём, но колонка есть
                if v not in (None, ""):
                    cells.append(cell("%s%d" % (_col_letter(ci + 1), ri), v))
            else:
                c = cell("%s%d" % (_col_letter(ci + 1), ri), v)
                if c:
                    cells.append(c)
        out.append('<row r="%d">%s</row>' % (ri, "".join(cells)))
    out.append('</sheetData>')
    out.append('<autoFilter ref="A1:%s%d"/>' % (_col_letter(max(1, ncols)), max_r))
    out.append('</worksheet>')
    sheet_xml = "".join(out).encode("utf-8")

    styles = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<fonts count="2">'
        '<font><sz val="11"/><name val="Calibri"/></font>'
        '<font><b/><sz val="11"/><name val="Calibri"/></font>'
        '</fonts>'
        '<fills count="2"><fill><patternFill patternType="none"/></fill>'
        '<fill><patternFill patternType="gray125"/></fill></fills>'
        '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        '<cellXfs count="3">'
        '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
        '<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1"/>'
        '<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" '
        'applyFont="1" applyAlignment="1">'
        '<alignment vertical="center" wrapText="1"/></xf>'
        '</cellXfs>'
        '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
        '</styleSheet>'
    ).encode("utf-8")

    workbook_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheets><sheet name="%s" sheetId="1" r:id="rId1"/></sheets>'
        '</workbook>' % _xml_escape_text(sheet_name)
    ).encode("utf-8")

    wb_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        '</Relationships>'
    ).encode("utf-8")

    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        '</Relationships>'
    ).encode("utf-8")

    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        '</Types>'
    ).encode("utf-8")

    uncompressed = (len(content_types) + len(root_rels) + len(workbook_xml) +
                    len(wb_rels) + len(styles) + len(sheet_xml))
    if uncompressed > MAX_UNCOMPRESSED:
        raise XlsxError("XLSX слишком большой после распаковки (максимум %d МБ)"
                        % (MAX_UNCOMPRESSED // (1024 * 1024)))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("xl/workbook.xml", workbook_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels)
        zf.writestr("xl/styles.xml", styles)
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)
    body = buf.getvalue()
    if len(body) > MAX_FILE_BYTES:
        raise XlsxError("XLSX слишком большой для загрузки (максимум %d МБ)"
                        % (MAX_FILE_BYTES // (1024 * 1024)))
    return body


class WorkbookStream:
    """Потоковый XLSX writer во временный файл: строки пишутся по одной,
    без хранения всех rows/XML/zip в памяти. Лимиты те же, что у чтения
    (MAX_ROWS, MAX_UNCOMPRESSED, MAX_FILE_BYTES)."""

    def __init__(self, path, headers, sheet_name="Лист", col_widths=None,
                 mark_col=1, hidden_cols=None):
        self.path = path
        self.headers = list(headers)
        self.mark_col = int(mark_col)
        self.hidden = {int(x) for x in (hidden_cols or ())}
        self.row_count = 0
        self.uncompressed = 0
        self._sheet = None
        self._zf = zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED)
        sheet_name = re.sub(r"[\\/*?:\[\]]", "_", str(sheet_name or "Лист"))[:31] or "Лист"
        ncols = len(self.headers)
        col_widths = col_widths or ([18] + [14] * (ncols - 1))

        workbook_xml = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<sheets><sheet name="%s" sheetId="1" r:id="rId1"/></sheets>'
            '</workbook>' % _xml_escape_text(sheet_name)
        ).encode("utf-8")
        wb_rels = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
            '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
            '</Relationships>'
        ).encode("utf-8")
        root_rels = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            '</Relationships>'
        ).encode("utf-8")
        content_types = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
            '</Types>'
        ).encode("utf-8")
        styles = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            '<fonts count="2">'
            '<font><sz val="11"/><name val="Calibri"/></font>'
            '<font><b/><sz val="11"/><name val="Calibri"/></font>'
            '</fonts>'
            '<fills count="2"><fill><patternFill patternType="none"/></fill>'
            '<fill><patternFill patternType="gray125"/></fill></fills>'
            '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
            '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
            '<cellXfs count="3">'
            '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
            '<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1"/>'
            '<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" '
            'applyFont="1" applyAlignment="1">'
            '<alignment vertical="center" wrapText="1"/></xf>'
            '</cellXfs>'
            '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
            '</styleSheet>'
        ).encode("utf-8")
        fixed = (("[Content_Types].xml", content_types),
                 ("_rels/.rels", root_rels),
                 ("xl/workbook.xml", workbook_xml),
                 ("xl/_rels/workbook.xml.rels", wb_rels),
                 ("xl/styles.xml", styles))
        for name, data in fixed:
            self._zf.writestr(name, data)
            self.uncompressed += len(data)
        self._sheet = self._zf.open("xl/worksheets/sheet1.xml", "w")
        self._write(
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            '<sheetViews><sheetView workbookViewId="0">'
            '<pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>'
            '<selection pane="bottomLeft" activeCell="A2" sqref="A2"/>'
            '</sheetView></sheetViews>'
            '<sheetFormatPr defaultRowHeight="15"/>')
        cols = []
        for i in range(ncols):
            w = col_widths[i] if i < len(col_widths) else 14
            hid = ' hidden="1"' if (i + 1) in self.hidden else ""
            cols.append('<col min="%d" max="%d" width="%s" customWidth="1"%s/>'
                        % (i + 1, i + 1, w, hid))
        self._write('<cols>%s</cols><sheetData>' % "".join(cols))
        cells = [self._cell("%s1" % _col_letter(i + 1), h, 2)
                 for i, h in enumerate(self.headers)]
        self._write('<row r="1" ht="30" customHeight="1">%s</row>' % "".join(cells))

    def _write(self, text):
        data = text.encode("utf-8")
        self._sheet.write(data)
        self.uncompressed += len(data)
        if self.uncompressed > MAX_UNCOMPRESSED:
            raise XlsxError("XLSX слишком большой после распаковки (максимум %d МБ)"
                            % (MAX_UNCOMPRESSED // (1024 * 1024)))

    @staticmethod
    def _cell(ref, value, style=0):
        text = "" if value is None else str(value)
        if text == "":
            return ""
        st = ' s="%d"' % style if style else ""
        return '<c r="%s"%s t="inlineStr"><is><t xml:space="preserve">%s</t></is></c>' % (
            ref, st, _xml_escape_text(_xlsx_encode_text(text)))

    def add_row(self, row):
        self.row_count += 1
        if self.row_count > MAX_ROWS:
            raise XlsxError("слишком много строк для одного листа Excel "
                            "(максимум %d строк данных)" % MAX_ROWS)
        ri = self.row_count + 1
        cells = []
        for ci in range(len(self.headers)):
            v = row[ci] if ci < len(row) else ""
            if ci + 1 == self.mark_col:
                if v not in (None, ""):
                    cells.append(self._cell("%s%d" % (_col_letter(ci + 1), ri), v))
            else:
                c = self._cell("%s%d" % (_col_letter(ci + 1), ri), v)
                if c:
                    cells.append(c)
        self._write('<row r="%d">%s</row>' % (ri, "".join(cells)))

    def finish(self):
        if self._sheet is not None:
            try:
                self._write('</sheetData><autoFilter ref="A1:%s%d"/></worksheet>'
                            % (_col_letter(max(1, len(self.headers))),
                               self.row_count + 1))
            finally:
                self._sheet.close()
                self._sheet = None
        self._zf.close()
        if os.path.getsize(self.path) > MAX_FILE_BYTES:
            raise XlsxError("XLSX слишком большой для загрузки (максимум %d МБ)"
                            % (MAX_FILE_BYTES // (1024 * 1024)))
        return self.path

    def abort(self):
        try:
            if self._sheet is not None:
                self._sheet.close()
        except Exception:
            pass
        self._sheet = None
        try:
            self._zf.close()
        except Exception:
            pass
        try:
            os.unlink(self.path)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# чтение XLSX
# ---------------------------------------------------------------------------

def _local(tag):
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _normalize_zip_target(base_dir, target):
    target = target.replace("\\", "/")
    if target.startswith("/"):
        return target.lstrip("/")
    parts = (base_dir.rstrip("/") + "/" + target).split("/")
    out = []
    for p in parts:
        if p in ("", "."):
            continue
        if p == "..":
            if out:
                out.pop()
        else:
            out.append(p)
    return "/".join(out)


def _parse_shared_strings(zf, names):
    if "xl/sharedStrings.xml" not in names:
        return []
    try:
        data = zf.read("xl/sharedStrings.xml")
    except KeyError:
        return []
    try:
        root = ET.fromstring(data)
    except ET.ParseError as e:
        raise XlsxError("повреждён xl/sharedStrings.xml: %s" % e)
    out = []
    for si in root:
        if _local(si.tag) != "si":
            continue
        parts = []
        for el in si.iter():
            if _local(el.tag) == "t":
                parts.append(el.text or "")
        out.append(_xlsx_decode_text("".join(parts)))
    return out


def _cell_value(c, shared):
    t = c.get("t") or ""
    if t == "inlineStr":
        parts = []
        for el in c.iter():
            if _local(el.tag) == "t":
                parts.append(el.text or "")
        return _xlsx_decode_text("".join(parts))
    v = None
    for ch in c:
        if _local(ch.tag) == "v":
            v = ch.text if ch.text is not None else ""
            break
    if t == "s":
        try:
            return shared[int(v)]
        except (TypeError, ValueError, IndexError):
            return ""
    if t == "b":
        return "TRUE" if str(v).strip() in ("1", "true", "TRUE") else "FALSE"
    if t == "e":
        return str(v or "")
    if t in ("str", "d"):
        return _xlsx_decode_text(str(v or ""))
    if v is None:
        return ""
    v = str(v)
    try:
        f = float(v)
        if f.is_integer():
            return str(int(f))
    except (TypeError, ValueError):
        pass
    return v


def read_sheets(data):
    """Вернуть список листов: [{"name": str, "rows": [{"row": n, "cells": {1: str}}]}]."""
    if not isinstance(data, (bytes, bytearray)) or not data:
        raise XlsxError("файл пуст")
    try:
        zf = zipfile.ZipFile(io.BytesIO(data))
    except (zipfile.BadZipFile, OSError):
        raise XlsxError("файл не является корректным XLSX (zip)")
    with zf:
        infos = zf.infolist()
        if len(infos) > MAX_ENTRIES:
            raise XlsxError("слишком много файлов внутри XLSX")
        total = sum(max(0, i.file_size) for i in infos)
        if total > MAX_UNCOMPRESSED:
            raise XlsxError("XLSX слишком большой после распаковки")
        names = set(zf.namelist())
        if "xl/workbook.xml" not in names:
            raise XlsxError("в XLSX нет xl/workbook.xml")
        shared = _parse_shared_strings(zf, names)
        try:
            wb = ET.fromstring(zf.read("xl/workbook.xml"))
        except ET.ParseError as e:
            raise XlsxError("повреждён xl/workbook.xml: %s" % e)
        rels = {}
        rel_path = "xl/_rels/workbook.xml.rels"
        if rel_path in names:
            try:
                rr = ET.fromstring(zf.read(rel_path))
            except ET.ParseError as e:
                raise XlsxError("повреждены связи книги: %s" % e)
            for rel in rr:
                if _local(rel.tag) == "Relationship":
                    rels[rel.get("Id")] = rel.get("Target") or ""
        sheet_defs = []
        for el in wb.iter():
            if _local(el.tag) == "sheet":
                rid = None
                for k, val in el.attrib.items():
                    if _local(k) == "id":
                        rid = val
                target = rels.get(rid, "")
                if target:
                    sheet_defs.append((el.get("name") or "Лист",
                                       _normalize_zip_target("xl", target)))
        if not sheet_defs:
            raise XlsxError("в XLSX нет листов")
        sheets = []
        for name, path in sheet_defs:
            if path not in names:
                continue
            try:
                rows = _read_sheet(zf, path, shared)
            except ET.ParseError as e:
                raise XlsxError("повреждён лист %s: %s" % (name, e))
            sheets.append({"name": name, "rows": rows})
        if not sheets:
            raise XlsxError("не найдено ни одного читаемого листа")
        return sheets


def _read_sheet(zf, path, shared):
    rows = []
    count = 0
    with zf.open(path) as f:
        for _event, elem in ET.iterparse(f, events=("end",)):
            if _local(elem.tag) != "row":
                continue
            count += 1
            if count > MAX_ROWS + 1:
                raise XlsxError("слишком много строк в XLSX (максимум %d)" % MAX_ROWS)
            rnum = elem.get("r")
            try:
                rnum = int(rnum) if rnum else len(rows) + 1
            except ValueError:
                rnum = len(rows) + 1
            cells = {}
            formulas = set()
            for c in elem:
                if _local(c.tag) != "c":
                    continue
                ref = c.get("r") or ""
                m = re.match(r"^([A-Za-z]+)", ref)
                if not m:
                    col = len(cells) + 1
                else:
                    col = 0
                    for ch in m.group(1).upper():
                        col = col * 26 + (ord(ch) - 64)
                # P1-05: ячейка с формулой (<f>) отличается от значения
                if any(_local(ch.tag) == "f" for ch in c):
                    formulas.add(col)
                val = _cell_value(c, shared)
                if val != "":
                    cells[col] = val
            if cells or formulas:
                row_obj = {"row": rnum, "cells": cells}
                if formulas:
                    row_obj["formulas"] = formulas
                rows.append(row_obj)
            elem.clear()
    return rows


def _header_cols(hrow):
    """Найти управляющие колонки в строке-шапке.
    Возвращает {"Удалить": [...], "Путь": [...], "ID строки": [...]}."""
    found = {"Удалить": [], "Путь": [], "ID строки": []}
    for col, val in hrow["cells"].items():
        h = str(val).strip()
        if h.startswith("Удалить"):
            found["Удалить"].append(col)
        elif h.lower() == "путь":
            found["Путь"].append(col)
        elif h.lower() == "id строки":
            found["ID строки"].append(col)
    return found


def extract_marks(data):
    """Прочитать единственный подходящий лист с колонками «Удалить», «Путь»,
    «ID строки». Возвращает dict:
      {"sheet": name, "rows": [{"row": n, "row_id": str, "path": str,
                                "mark": str}], "error": str|None}
    mark нормализован: '1', '0' или '' (пусто); иные значения остаются
    как есть — их классифицирует проверка. Пробелы в путях сохраняются
    как есть (имена файлов могут заканчиваться пробелом).
    P1-05/P1-06: формулы в управляющих колонках, несколько подходящих
    листов/шапок/управляющих колонок — ошибка структуры."""
    try:
        sheets = read_sheets(data)
    except XlsxError as e:
        return {"error": str(e)}
    last_err = "не найден лист с обязательными колонками «Удалить», «Путь», «ID строки»"
    candidates = []
    for sh in sheets:
        if not sh["rows"]:
            continue
        for hi, hrow in enumerate(sh["rows"][:10]):
            found = _header_cols(hrow)
            if all(found[k] for k in found):
                candidates.append((sh, hi, found))
                continue
            # запомним более точную причину, если шапка почти есть
            hs = [str(v).strip() for v in hrow["cells"].values()]
            if any(h.startswith("Удалить") for h in hs) or \
                    any(h.lower() == "путь" for h in hs):
                last_err = ("в листе нет всех обязательных колонок: "
                            "«Удалить», «Путь», «ID строки»")
    if not candidates:
        return {"error": last_err}
    # P1-06: неоднозначность — несколько листов/шапок/колонок
    sheet_names = []
    for sh, _hi, _f in candidates:
        if sh["name"] not in sheet_names:
            sheet_names.append(sh["name"])
    if len(sheet_names) > 1:
        return {"error": "найдено несколько листов с обязательными колонками: %s — "
                         "оставьте один лист" % ", ".join("«%s»" % n for n in sheet_names)}
    if len(candidates) > 1:
        return {"error": "на листе «%s» найдено несколько строк-шапок с "
                         "обязательными колонками — оставьте одну" % sheet_names[0]}
    sh, hi, found = candidates[0]
    for label in ("Удалить", "Путь", "ID строки"):
        if len(found[label]) > 1:
            return {"error": "на листе «%s» найдено несколько колонок «%s» — "
                             "оставьте одну" % (sh["name"], label)}
    col_del = found["Удалить"][0]
    col_path = found["Путь"][0]
    col_id = found["ID строки"][0]
    hrow = sh["rows"][hi]
    hformulas = hrow.get("formulas") or set()
    for label, col in (("Удалить", col_del), ("Путь", col_path),
                       ("ID строки", col_id)):
        if col in hformulas:
            return {"error": "формула в управляющей колонке «%s» (лист «%s», "
                             "строка %d) запрещена — вставьте результат как значения"
                             % (label, sh["name"], hrow["row"])}
    out_rows = []
    for rr in sh["rows"][hi + 1:]:
        cells = rr["cells"]
        formulas = rr.get("formulas") or set()
        for label, col in (("Удалить", col_del), ("Путь", col_path),
                           ("ID строки", col_id)):
            if col in formulas:
                return {"error": "формула в управляющей колонке «%s» "
                                 "(лист «%s», строка %d) запрещена — вставьте "
                                 "результат как значения"
                                 % (label, sh["name"], rr["row"])}
        raw_del = cells.get(col_del, "")
        raw_path = cells.get(col_path, "")
        raw_id = cells.get(col_id, "")
        mark = str(raw_del).strip()
        # P1-05/P1-06: путь не обрезаем — пробелы могут быть частью имени
        path = str(raw_path)
        rid = str(raw_id).strip()
        if mark == "" and path == "" and rid == "":
            continue
        out_rows.append({"row": rr["row"], "row_id": rid,
                         "path": path, "mark": mark})
    return {"sheet": sh["name"], "rows": out_rows, "error": None}
