#
# Copyright 2025 ABSA Group Limited
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Custom logging levels and log level resolution.

Adds a TRACE level below DEBUG for very verbose payload logging and resolves the
configured level from the environment. The level is registered with the standard
`logging` module, which is what makes `LOG_LEVEL=TRACE` resolvable by AWS Lambda
Powertools as well.
"""

import logging
import os
from typing import Any

TRACE_LEVEL = 5

# Register level name only once (idempotent)
if not hasattr(logging, "TRACE"):
    logging.addLevelName(TRACE_LEVEL, "TRACE")

    def trace(self: logging.Logger, message: str, *args: object, **kws: Any) -> None:  # noqa: ANN401
        """Log a message with TRACE level.

        Args:
            self: Logger instance.
            message: Log message format string.
            *args: Positional arguments for message formatting.
            **kws: Heterogeneous logging kwargs forwarded unchanged to `_log`.
        """
        if self.isEnabledFor(TRACE_LEVEL):
            self._log(TRACE_LEVEL, message, args, **kws)

    logging.Logger.trace = trace  # type: ignore[attr-defined]


def configured_log_level() -> str:
    """Read the log level requested through the environment.

    Returns:
        The upper-cased level name, defaulting to `INFO`.
    """
    return (os.environ.get("POWERTOOLS_LOG_LEVEL") or os.environ.get("LOG_LEVEL") or "INFO").strip().upper()


def resolve_log_level() -> tuple[int, str | None]:
    """Resolve the configured log level to a numeric logging level.

    Returns:
        Tuple of (level, rejected). `level` is the numeric level for the configured name, falling
        back to `logging.INFO` when the name is unknown; `rejected` is that unusable name, or
        `None` when the configured level resolved cleanly.
    """
    configured = configured_log_level()
    level = logging.getLevelName(configured)
    if isinstance(level, int):
        return level, None
    return logging.INFO, configured


__all__ = ["TRACE_LEVEL", "configured_log_level", "resolve_log_level"]
