#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Запускатор контейнера (версия 2): код предпочитает том /config.

Если в томе есть обновлённый код (<CONFIG_DIR>/app/current/server.py) —
исполняет его; иначе встроенную копию образа. Благодаря этому образ
больше не пересобирается: все обновления живут в томе и приходят
кнопкой «Загрузить новую версию» в вкладке «Настройки».
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CURRENT = os.path.join(os.environ.get("CONFIG_DIR") or "/config",
                       "app", "current", "server.py")
target = CURRENT if os.path.exists(CURRENT) else os.path.join(HERE, "server.py")
os.execv(sys.executable, [sys.executable, target])
