#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Единый контракт прогресса фоновых задач.

Задача — обычный dict с служебным ключом ``_prog``. Модуль не зависит от
server.py и move_engine.py, поэтому используется и там, и там.

Контракт снимка (``snapshot``):
  phase, unit, done, total, known, estimated, estimate_source, percent,
  files_done, dirs_done, current_path, elapsed_sec, rate, rate_unit, eta_sec,
  phase_index, phase_count, estimate_revised, message.

Принципы:
  * точный процент — только когда объём известен;
  * для нового источника объём оценивается пробным проходом
    (source="sample") и уточняется вверх: процент помечается как оценка,
    ETA для такой оценки не показывается;
  * для обновления существующего индекса объём берётся из прошлого
    индекса (source="prev_index") — процент почти точный, ETA допустима
    после стабилизации;
  * без известного/оценённого объёма percent=None (UI не рисует
    бессмысленную бегущую полоску, а показывает реальные счётчики).
"""

import time

_UNSET = object()

SAMPLE_INTERVAL = 0.25      # как часто запоминать точку для скорости
RATE_WINDOW = 20.0          # окно сглаживания скорости, с
ETA_MIN_ELAPSED = 2.0       # ETA не показываем на первых секундах
PREV_EST_STABLE_SEC = 5.0   # оценка по прошлому индексу должна устояться


def start(t, phase, unit, total=None, estimated=None, source=None,
          message=None, phase_index=None, phase_count=None,
          done=0, files_done=None, dirs_done=None, legacy_phase=None):
    """Начать/переключить фазу прогресса задачи ``t``."""
    if not isinstance(t, dict):
        return
    now = time.monotonic()
    p = t.get("_prog")
    if p is None:
        p = {
            "started": now,
            "phase_started": now,
            "samples": [],
            "revised": False,
        }
        t["_prog"] = p
    p["phase"] = phase
    p["phase_started"] = now
    p["unit"] = unit or "items"
    p["done"] = 0 if done is None else done
    p["phase_done0"] = p["done"]
    p["total"] = int(total) if total is not None else None
    if source is None:
        source = "exact" if p["total"] is not None else None
    p["source"] = source
    if estimated is None:
        estimated = source in ("prev_index", "sample")
    p["estimated"] = bool(estimated)
    p["estimate_changed_at"] = now
    p["revised"] = False
    p["samples"] = [(now, p["done"])]
    p["phase_index"] = phase_index
    p["phase_count"] = phase_count
    p["files_done"] = files_done if files_done is not None else None
    p["dirs_done"] = dirs_done if dirs_done is not None else None
    p["message"] = message or ""
    p["finished"] = False
    t["phase"] = legacy_phase or phase
    if message is not None:
        t["message"] = message
    return p


def update(t, done=_UNSET, total=_UNSET, phase=_UNSET, unit=_UNSET,
           estimated=_UNSET, source=_UNSET, message=_UNSET,
           phase_index=_UNSET, phase_count=_UNSET,
           files_done=_UNSET, dirs_done=_UNSET, legacy_phase=_UNSET):
    """Обновить прогресс. Неизвестные поля не меняются."""
    if not isinstance(t, dict):
        return None
    p = t.get("_prog")
    if p is None:
        # задача без явного start: инициализируем по текущей фазе
        p = start(t, t.get("phase") or "work", "items",
                  message=t.get("message") or "")
    now = time.monotonic()
    old_phase = p.get("phase")
    if phase is not _UNSET and phase != old_phase:
        p["phase"] = phase
        p["phase_started"] = now
        p["phase_done0"] = p.get("done", 0)
        p["samples"] = [(now, p.get("done", 0))]
        t["phase"] = legacy_phase if legacy_phase is not _UNSET else phase
    if unit is not _UNSET:
        p["unit"] = unit
    if done is not _UNSET:
        p["done"] = done
    if total is not _UNSET:
        new_total = int(total) if total is not None else None
        old_total = p.get("total")
        if (old_total is not None and new_total is not None
                and new_total > old_total):
            # оценка объёма уточнена вверх: честно помечаем и запрещаем
            # ETA, пока новая оценка не устоится
            p["estimate_changed_at"] = now
            p["revised"] = True
        elif old_total is None and new_total is not None:
            p["estimate_changed_at"] = now
        p["total"] = new_total
    if estimated is not _UNSET:
        p["estimated"] = bool(estimated)
    if source is not _UNSET:
        p["source"] = source
    if message is not _UNSET:
        p["message"] = message or ""
        t["message"] = message or ""
    if phase_index is not _UNSET:
        p["phase_index"] = phase_index
    if phase_count is not _UNSET:
        p["phase_count"] = phase_count
    if files_done is not _UNSET:
        p["files_done"] = files_done
        t["files_seen"] = files_done
    if dirs_done is not _UNSET:
        p["dirs_done"] = dirs_done
        t["dirs_seen"] = dirs_done
    if legacy_phase is not _UNSET:
        t["phase"] = legacy_phase
    # точка для скорости — не чаще SAMPLE_INTERVAL
    samples = p.get("samples")
    if samples is None:
        samples = p["samples"] = []
    cur_done = p.get("done", 0)
    if not samples or (now - samples[-1][0] >= SAMPLE_INTERVAL):
        samples.append((now, cur_done))
        if len(samples) > 120:
            del samples[:len(samples) - 120]
    return p


def finish(t):
    if isinstance(t, dict):
        p = t.get("_prog")
        if isinstance(p, dict):
            p["finished"] = True


def _rate(p, now, done):
    samples = p.get("samples") or []
    win = [(ts, d) for ts, d in samples if now - ts <= RATE_WINDOW]
    if len(win) >= 2 and win[-1][0] - win[0][0] >= 0.25:
        dt = win[-1][0] - win[0][0]
        dd = win[-1][1] - win[0][1]
        if dt > 0:
            return max(0.0, dd / dt)
    phase_elapsed = now - p.get("phase_started", now)
    if phase_elapsed >= 0.5:
        d0 = p.get("phase_done0", 0)
        dd = done - d0
        if dd > 0:
            return dd / phase_elapsed
    return None


def _pct(done, total, state):
    if total is None:
        return None
    if total <= 0:
        return 100.0 if state == "done" else 0.0
    if state == "done":
        return 100.0
    pct = done * 100.0 / total
    if pct < 0:
        pct = 0.0
    if pct > 99.0:
        pct = 99.0  # до реального завершения не показываем 100%
    return round(pct, 1)


def _snapshot_from_prog(t, p, state):
    now = time.monotonic()
    done = p.get("done")
    if done is None:
        done = 0
    total = p.get("total")
    if total is not None:
        try:
            total = int(total)
        except (TypeError, ValueError):
            total = None
    phase = p.get("phase") or t.get("phase") or ""
    unit = p.get("unit") or "items"
    source = p.get("source")
    estimated = bool(p.get("estimated"))
    elapsed = max(0.0, now - p.get("started", now))
    phase_elapsed = max(0.0, now - p.get("phase_started", now))
    rate = _rate(p, now, done)
    eta = None
    if (total is not None and rate is not None and rate > 0
            and total > done and phase_elapsed >= ETA_MIN_ELAPSED):
        stable = (now - p.get("estimate_changed_at", now)) >= PREV_EST_STABLE_SEC
        if source == "exact" or (source == "prev_index" and stable):
            eta = int(round((total - done) / rate))
            if eta < 0:
                eta = None
    pct = _pct(done, total, state)
    files_done = p.get("files_done")
    if files_done is None:
        files_done = t.get("files_seen") or 0
    dirs_done = p.get("dirs_done")
    if dirs_done is None:
        dirs_done = t.get("dirs_seen") or 0
    message = p.get("message") or t.get("message") or ""
    return {
        "phase": phase,
        "unit": unit,
        "done": done,
        "total": total,
        "known": total is not None,
        "estimated": estimated,
        "estimate_source": source,
        "estimate_revised": bool(p.get("revised")),
        "percent": pct,
        "phase_index": p.get("phase_index"),
        "phase_count": p.get("phase_count"),
        "files_done": int(files_done or 0),
        "dirs_done": int(dirs_done or 0),
        "current_path": message,
        "message": message,
        "elapsed_sec": round(elapsed, 1),
        "rate": round(rate, 2) if rate is not None else None,
        "rate_unit": "%s/s" % unit,
        "eta_sec": eta,
    }


def _infer(t, state):
    """Снимок для старых/неинструментированных задач по legacy-полям."""
    phase = t.get("phase") or ""
    files = int(t.get("files_seen") or 0)
    dirs = int(t.get("dirs_seen") or 0)
    unit = "items"
    done = 0
    total = None
    source = None
    extra_path = t.get("message") or ""
    if phase == "bench" or t.get("total_bytes") is not None:
        unit = "bytes"
        total = t.get("total_bytes")
        done = int(t.get("done_bytes") or 0)
    elif phase in ("hash", "full_hash") and t.get("full_total_bytes") is not None:
        unit = "bytes"
        total = t.get("full_total_bytes")
        done = int(t.get("full_done_bytes") or 0)
    elif phase in ("hash", "verify"):
        unit = "files"
        total = t.get("total")
        done = int(t.get("hashed") or 0)
    elif phase == "indexes":
        unit = "steps"
        total = t.get("total")
        done = int(t.get("hashed") or 0)
    elif phase == "groups":
        unit = "modes"
        total = t.get("total") or None
        done = t.get("hashed") or 0
    elif phase in ("walk", "query", "search", "probe", "move", ""):
        unit = "objects" if phase in ("walk", "probe") else t.get("_unit") or "objects"
        done = files + dirs if unit == "objects" else 0
        total = t.get("_total")
        extra_path = extra_path or ""
    if total is not None:
        try:
            total = int(total)
        except (TypeError, ValueError):
            total = None
    if source is None and total is not None:
        source = "exact"
    created = t.get("created")
    elapsed = 0.0
    if created:
        elapsed = max(0.0, time.time() - float(created))
    return {
        "phase": phase,
        "unit": unit,
        "done": done,
        "total": total,
        "known": total is not None,
        "estimated": False,
        "estimate_source": source,
        "estimate_revised": False,
        "percent": _pct(done, total, state),
        "phase_index": t.get("phase_index"),
        "phase_count": t.get("phase_count"),
        "files_done": files,
        "dirs_done": dirs,
        "current_path": extra_path,
        "message": t.get("message") or "",
        "elapsed_sec": round(elapsed, 1),
        "rate": None,
        "rate_unit": "%s/s" % unit,
        "eta_sec": None,
    }


def snapshot(t, state=None):
    """Вернуть JSON-совместимый снимок прогресса задачи."""
    p = t.get("_prog") if isinstance(t, dict) else None
    if isinstance(p, dict):
        return _snapshot_from_prog(t, p, state)
    return _infer(t, state)
