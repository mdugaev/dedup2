import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from ai_dev_support.atomic_io import atomic_write_text


class AtomicTest(unittest.TestCase):
    def test_failure_leaves_original_and_cleans_temp(self):
        base = Path(__file__).resolve().parents[1] / ".runtime" / "tmp"
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as tmp:
            path = Path(tmp) / "value.txt"
            atomic_write_text(path, "old")
            with patch("ai_dev_support.atomic_io.os.replace", side_effect=OSError("test failure")):
                with self.assertRaises(OSError):
                    atomic_write_text(path, "new")
            self.assertEqual(path.read_text(), "old")
            self.assertEqual(list(path.parent.iterdir()), [path])
            atomic_write_text(path, "new")
            self.assertEqual(path.read_text(), "new")
            link = path.parent / "link"
            link.symlink_to(path)
            with self.assertRaises(ValueError):
                atomic_write_text(link, "bad")
            self.assertEqual(path.read_text(), "new")
