"""Minimal pywebview setup; no product layout, data model or HTTP server."""
from pathlib import Path
from .project_paths import ProjectPaths


def create_local_window(paths: ProjectPaths, *, title, entry, js_api=None, geometry=None,
                        minimum=(320, 240)):
    import webview
    entry_path = Path(entry).resolve(strict=True)
    if not entry_path.is_file() or not entry_path.is_relative_to(paths.root):
        raise ValueError("GUI entry must be a local project file")
    options = {"min_size": minimum}
    if geometry is not None:
        options.update(x=geometry.x, y=geometry.y, width=geometry.width, height=geometry.height)
    return webview.create_window(title, url=str(entry_path), js_api=js_api, **options)


def current_screens():
    """Logical screen bounds. Native work areas can be narrower; verify on Mac."""
    import webview
    from .window_state import Rect
    return [Rect(int(s.x), int(s.y), int(s.width), int(s.height)) for s in webview.screens
            if s.width > 0 and s.height > 0]


def start_local(paths: ProjectPaths):
    import webview
    paths.prepare()
    webview.start(http_server=False, private_mode=True,
                  storage_path=str(paths.within(".runtime", "webview")))
