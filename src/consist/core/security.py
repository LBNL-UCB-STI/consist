"""Security hardening and vulnerability mitigations for Consist dependencies."""

from __future__ import annotations

import datetime
import io
import logging
import pickle
from types import SimpleNamespace
from typing import Any, cast

logger = logging.getLogger(__name__)

_PYTABLES_DEFANGED = False

_SAFE_PICKLE_GLOBALS: dict[tuple[str, str], Any] = {
    ("datetime", "timezone"): datetime.timezone,
    ("datetime", "timedelta"): datetime.timedelta,
}


class _RestrictedUnpickler(pickle.Unpickler):
    """Unpickler permitting only primitive opcodes and safe datetime value types."""

    def find_class(self, module: str, name: str) -> Any:
        safe = _SAFE_PICKLE_GLOBALS.get((module, name))
        if safe is not None:
            return safe
        raise pickle.UnpicklingError(
            f"Global '{module}.{name}' is forbidden in PyTables HDF5 attributes "
            "(CVE-2026-134019)."
        )


def _safe_loads(data: Any, *, encoding: str = "ASCII", errors: str = "strict") -> Any:
    return _RestrictedUnpickler(
        io.BytesIO(bytes(data)), encoding=encoding, errors=errors
    ).load()


def defang_pytables_unpickler() -> bool:
    """
    Mitigate CVE-2026-134019 (PyTables arbitrary code execution via auto-unpickling).

    PyTables <= 3.12 automatically deserializes attribute bytes ending in '.' with
    ``pickle.loads()``. Pandas' ``HDFStore`` / ``read_hdf`` relies on primitive
    pickled attributes (such as ``b'N.'`` for ``None``) and ``datetime.timezone``.
    By replacing the ``pickle`` module binding on ``tables.attributeset`` (without
    mutating ``sys.modules["pickle"]``) with a ``RestrictedUnpickler`` that only
    permits primitive opcodes and ``datetime.timezone``/``datetime.timedelta``, we
    block arbitrary code execution while keeping standard pandas HDF5 table
    metadata functional.

    Note: ``tables.atom.ObjectAtom`` (``VLArray`` dataset unpickling) and
    ``builtins.getattr``-based classes (such as ``zoneinfo.ZoneInfo``) are out
    of scope / intentionally blocked.

    Returns
    -------
    bool
        ``True`` if PyTables is present and defanged, ``False`` otherwise.
    """
    global _PYTABLES_DEFANGED
    if _PYTABLES_DEFANGED:
        return True

    try:
        import tables.attributeset
    except ImportError:
        return False

    try:
        # Replace the module binding rather than mutating pickle.loads globally.
        cast(Any, tables.attributeset).pickle = SimpleNamespace(
            loads=_safe_loads,
            dumps=pickle.dumps,
            HIGHEST_PROTOCOL=pickle.HIGHEST_PROTOCOL,
            UnpicklingError=pickle.UnpicklingError,
        )
        _PYTABLES_DEFANGED = True
        logger.debug(
            "[Consist Security] PyTables attribute unpickler defanged (CVE-2026-134019)."
        )
        return True
    except Exception as exc:
        logger.warning(
            "[Consist Security] Failed to defang PyTables unpickler: %s", exc
        )
        return False
