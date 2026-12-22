import tempfile
import unittest
from pathlib import Path
from ai_dev_support.settings_store import SettingsStore, SettingsError


class SettingsTest(unittest.TestCase):
    def test_restart_unknown_keys_and_corruption(self):
        base = Path(__file__).resolve().parents[1] / ".runtime" / "tmp"
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as tmp:
            path = Path(tmp) / "settings.json"
            defaults = {"enabled": False, "path": "", "size": 1}
            store = SettingsStore(path, defaults=defaults)
            self.assertEqual(store.load(), defaults)
            store.update(enabled=True, path="/missing/resource", future="keep")
            other = SettingsStore(path, defaults=defaults)
            self.assertEqual(other.load()["path"], "/missing/resource")
            self.assertTrue(other.load()["enabled"])
            other.update(size=3)
            self.assertEqual(other.load()["future"], "keep")
            path.write_text("{bad", encoding="utf-8")
            with self.assertRaises(SettingsError):
                other.update(enabled=False)
            self.assertEqual(path.read_text(), "{bad")
            path.write_text('{"schema_version": 2, "values": {}}', encoding="utf-8")
            with self.assertRaises(SettingsError):
                other.load()
