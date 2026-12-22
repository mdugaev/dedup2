import tempfile
import unittest
from pathlib import Path
from ai_dev_support.project_paths import ProjectPaths


class PathsTest(unittest.TestCase):
    def test_explicit_root_and_containment(self):
        test_root = Path(__file__).resolve().parents[1] / ".runtime" / "tmp"
        test_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=test_root) as tmp:
            root = Path(tmp)
            paths = ProjectPaths(root).prepare()
            self.assertTrue(paths.data.is_dir())
            self.assertTrue(paths.within(".runtime", "tmp").is_dir())
            with self.assertRaises(ValueError):
                paths.within("..", "escape")
            (root / "link").symlink_to(root.parent, target_is_directory=True)
            with self.assertRaises(ValueError):
                paths.within("link", "file")
