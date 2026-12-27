#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#
#  This file is part of Pyrogram.
#
#  Pyrogram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Pyrogram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Pyrogram.  If not, see <http://www.gnu.org/licenses/>.

"""Environment flag reading. Leaf module: no pyrogram imports, so any module
(including ones early in the import graph like ``session``) can use it at
class-definition time without a circular import."""

import os


def env_flag(name: str, default: bool) -> bool:
    """Read a boolean VEKGRAM_* environment flag (1/true/yes/on, 0/false/no/off)."""
    raw = os.environ.get(name)

    if raw is None:
        return default

    raw = raw.strip().lower()

    if raw in ("1", "true", "yes", "on"):
        return True

    if raw in ("0", "false", "no", "off"):
        return False

    raise ValueError(f"{name} must be a boolean (1/0, true/false), got {raw!r}")


def env_float(name: str, default: float) -> float:
    """Read a float VEKGRAM_* environment knob; unparsable falls back to the default."""
    raw = os.environ.get(name)

    if raw is None:
        return default

    try:
        return float(raw)
    except ValueError:
        return default
