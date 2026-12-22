"""Window geometry, independent of native toolkit, with debounced persistence."""
from dataclasses import asdict, dataclass
from pathlib import Path
import re
from threading import RLock, Timer
from .settings_store import SettingsStore, SettingsError


@dataclass(frozen=True)
class Rect:
    x: int
    y: int
    width: int
    height: int

    @classmethod
    def parse(cls, raw):
        if not isinstance(raw, dict):
            return None
        values = [raw.get(k) for k in ("x", "y", "width", "height")]
        if not all(type(v) is int for v in values) or min(values[2:]) <= 0:
            return None
        return cls(*values)


def overlap(a, b):
    return max(0, min(a.x+a.width, b.x+b.width)-max(a.x,b.x)) * max(
        0, min(a.y+a.height, b.y+b.height)-max(a.y,b.y))


def restore_geometry(saved, screens, *, minimum=(320, 240), default=(900, 650)):
    """screens: current valid logical-coordinate work areas, primary first.

    Invalid/off-screen saved geometry centers on primary. A smaller screen
    takes priority over an impossible minimum; caller may adapt UI accordingly.
    """
    screens = [s for s in screens if isinstance(s, Rect) and s.width > 0 and s.height > 0]
    if not screens:
        return None  # toolkit chooses position; do not invent screen metrics
    candidate = Rect.parse(saved)
    screen = max(screens, key=lambda s: overlap(candidate, s)) if candidate else screens[0]
    visible = candidate is not None and overlap(candidate, screen) > 0
    width = min(screen.width, max(minimum[0], candidate.width if visible else default[0]))
    height = min(screen.height, max(minimum[1], candidate.height if visible else default[1]))
    x = min(max(candidate.x, screen.x), screen.x+screen.width-width) if visible else screen.x+(screen.width-width)//2
    y = min(max(candidate.y, screen.y), screen.y+screen.height-height) if visible else screen.y+(screen.height-height)//2
    return Rect(x, y, width, height)


class WindowState:
    """One stable window ID, one file, one owner; errors go to caller's UI/log."""
    def __init__(self, directory, window_id, *, on_error, delay=0.35):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", window_id):
            raise ValueError("Invalid stable window ID")
        self.store = SettingsStore(Path(directory) / (window_id + ".json"),
                                   defaults={"geometry": None})
        self.on_error = on_error
        self.delay = delay
        self.lock = RLock()
        self.timer = None
        self.generation = 0
        self.rect = None
        self.closed = False

    def restore(self, screens, **options):
        try:
            saved = self.store.load()["geometry"]
            if saved is not None and Rect.parse(saved) is None:
                self.on_error(SettingsError("Invalid saved window geometry; using safe default"))
        except (SettingsError, OSError) as exc:
            self.on_error(exc)
            saved = None
        self.rect = restore_geometry(saved, screens, **options)
        return self.rect

    def record(self, rect):
        if not isinstance(rect, Rect) or Rect.parse(asdict(rect)) is None:
            return
        with self.lock:
            if self.closed or rect == self.rect:
                return
            self.rect = rect
            self.generation += 1
            if self.timer is not None:
                self.timer.cancel()
            self.timer = Timer(self.delay, self._flush_generation, args=(self.generation,))
            self.timer.daemon = True
            self.timer.start()

    def _flush_generation(self, generation):
        with self.lock:
            if generation == self.generation:
                self._save()

    def _save(self):
        if self.rect is not None:
            try:
                self.store.update(geometry=asdict(self.rect))
            except (SettingsError, OSError, ValueError) as exc:
                self.on_error(exc)

    def flush(self):
        with self.lock:
            self.generation += 1
            if self.timer is not None:
                self.timer.cancel()
                self.timer = None
            self._save()

    def bind_pywebview(self, window):
        """Bind normal window geometry. Native maximize/fullscreen state is
        product-specific and must be wired/tested separately when applicable.
        """
        def changed(*_):
            try:
                self.record(Rect(int(window.x), int(window.y), int(window.width), int(window.height)))
            except (TypeError, ValueError, AttributeError, RuntimeError) as exc:
                self.on_error(exc)

        def closing(*_):
            changed()
            with self.lock:
                self.closed = True
                self.flush()

        window.events.moved += changed
        window.events.resized += changed
        window.events.closing += closing
        return self
