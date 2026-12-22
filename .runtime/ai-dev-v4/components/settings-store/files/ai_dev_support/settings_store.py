"""Single-process versioned JSON settings with explicit recovery semantics."""
import copy
import json
from pathlib import Path
from threading import RLock
from .atomic_io import atomic_write_text


class SettingsError(ValueError):
    pass


def _reject_constant(value):
    raise SettingsError(f"Invalid JSON constant: {value}")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise SettingsError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


class SettingsStore:
    def __init__(self, path, *, defaults, schema_version=1, validate=None):
        self.path = Path(path)
        self.defaults = copy.deepcopy(dict(defaults))
        self.version = schema_version
        self.validate = validate
        self.lock = RLock()

    def _checked(self, values):
        if not isinstance(values, dict):
            raise SettingsError("Expected settings object")
        result = copy.deepcopy(self.defaults)
        result.update(copy.deepcopy(values))
        if self.validate is not None:
            self.validate(result)
        return result

    def load(self):
        with self.lock:
            if self.path.is_symlink():
                raise SettingsError("Unexpected settings symlink")
            try:
                raw = self.path.read_text(encoding="utf-8")
            except FileNotFoundError:
                return self._checked({})
            except (OSError, UnicodeError) as exc:
                raise SettingsError(f"Cannot read settings: {exc}") from exc
            try:
                doc = json.loads(raw, parse_constant=_reject_constant, object_pairs_hook=_unique_object)
                if (not isinstance(doc, dict) or type(doc.get("schema_version")) is not int
                        or doc["schema_version"] != self.version):
                    raise SettingsError("Unsupported settings schema; migrate or recover explicitly")
                return self._checked(doc["values"])
            except (KeyError, TypeError, ValueError) as exc:
                raise SettingsError(f"Invalid settings; original preserved: {exc}") from exc

    def save(self, values):
        """Persist accepted values. Refuse to overwrite corrupt/unknown schema."""
        with self.lock:
            previous = self.load()
            if not isinstance(values, dict):
                raise SettingsError("Expected settings object")
            previous.update(values)
            checked = self._checked(previous)
            doc = {"schema_version": self.version, "values": checked}
            payload = json.dumps(doc, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
            self.path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_text(self.path, payload)
            return copy.deepcopy(checked)

    def update(self, **changes):
        return self.save(changes)
