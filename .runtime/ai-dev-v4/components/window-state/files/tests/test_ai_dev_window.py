import tempfile
import unittest
from pathlib import Path
from dataclasses import asdict
from ai_dev_support.window_state import Rect, WindowState, restore_geometry


class WindowTest(unittest.TestCase):
    def test_multi_monitor_and_offscreen(self):
        primary = Rect(0, 0, 1000, 800)
        left = Rect(-1000, 0, 1000, 800)
        self.assertEqual(restore_geometry(asdict(Rect(-900, 20, 600, 500)), [primary, left]),
                         Rect(-900, 20, 600, 500))
        r = restore_geometry(asdict(Rect(-900, 20, 600, 500)), [primary])
        self.assertGreaterEqual(r.x, 0)
        self.assertLessEqual(r.x+r.width, 1000)
        self.assertIsNone(restore_geometry(None, []))
        self.assertEqual(restore_geometry({"width": -1}, [primary]), Rect(50, 75, 900, 650))

    def test_flush_restart_independent_window_ids(self):
        base = Path(__file__).resolve().parents[1] / ".runtime" / "tmp"
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as tmp:
            errors = []
            screen = Rect(0, 0, 1200, 900)
            state = WindowState(tmp, "main", on_error=errors.append, delay=60)
            state.restore([screen])
            desired = Rect(100, 120, 600, 480)
            state.record(desired)
            state.flush()
            other = WindowState(tmp, "main", on_error=errors.append)
            self.assertEqual(other.restore([screen]), desired)
            self.assertNotEqual(WindowState(tmp, "details", on_error=errors.append).restore([screen]), desired)
            self.assertEqual(errors, [])
