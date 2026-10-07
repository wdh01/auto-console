"""Isolation shim installed into the bundled runtime's site-packages.

AutoConsole ships its own Python and its own packages. On a machine that also
has CPython installed, ``site`` still appends that user's per-user site
directory to ``sys.path``; those entries come *before* the bundled ones and
would silently shadow them. Strip anything that is not part of this runtime so
the bundle behaves the same everywhere.
"""

import os
import site
import sys


def _foreign_paths() -> set:
    candidates = {getattr(site, "USER_SITE", None)}
    try:
        user_site = site.getusersitepackages()
    except Exception:
        user_site = None
    if isinstance(user_site, str):
        candidates.add(user_site)

    inside = os.path.normcase(os.path.abspath(sys.prefix))
    foreign = set()
    for path in candidates:
        if not path:
            continue
        normalized = os.path.normcase(os.path.abspath(path))
        if not normalized.startswith(inside):
            foreign.add(path)
    return foreign


try:
    foreign = _foreign_paths()
    if foreign:
        sys.path[:] = [entry for entry in sys.path if entry not in foreign]
        site.ENABLE_USER_SITE = False
except Exception:  # pragma: no cover - never break the interpreter
    pass
