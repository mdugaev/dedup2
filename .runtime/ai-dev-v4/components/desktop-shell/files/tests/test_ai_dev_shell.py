import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from ai_dev_support.desktop_shell import create_local_window, start_local
from ai_dev_support.project_paths import ProjectPaths


class ShellTest(unittest.TestCase):
    def test_local_file_and_private_no_http_contract(self):
        base = Path(__file__).resolve().parents[1] / ".runtime" / "tmp"
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as tmp:
            root = Path(tmp)
            entry = root / "index.html"
            entry.write_text("<html></html>")
            paths = ProjectPaths(root)
            mock = MagicMock()
            with patch.dict(sys.modules, {"webview": mock}):
                create_local_window(paths, title="Test", entry=entry)
                self.assertEqual(mock.create_window.call_args.kwargs["url"], str(entry.resolve()))
                start_local(paths)
                self.assertFalse(mock.start.call_args.kwargs["http_server"])
                self.assertTrue(mock.start.call_args.kwargs["private_mode"])
                self.assertEqual(mock.start.call_args.kwargs["storage_path"], str(root / ".runtime" / "webview"))
