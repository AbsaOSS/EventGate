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

"""Module providing reusable configuration directory resolution.

Resolution order:
1. CONF_DIR env var if it exists and points to a directory
2. <project_root>/conf
3. <this_module_dir>/conf (flattened deployment)
4. Fallback to <project_root>/conf even if missing (subsequent file operations will raise).
"""

import logging
import os
from pathlib import Path


def resolve_conf_dir(env_var: str = "CONF_DIR") -> tuple[str, str | None]:
    """Resolve the configuration directory path.

    Args:
        env_var: Name of the environment variable to check first (defaults to CONF_DIR).

    Returns:
        Tuple (conf_dir, invalid_env) where conf_dir is the chosen directory path and
        invalid_env is the rejected env var path if provided but invalid, else None.
    """
    current_dir = Path(__file__).absolute().parent
    # Normalize ".." lexically without resolving deployment symlinks.
    project_root = Path(os.path.abspath(__file__)).parents[2]  # noqa: PTH100

    # Scenario 1: Environment variable if it exists and points to a directory
    env_conf = os.environ.get(env_var)
    invalid_env = None
    conf_dir = None

    if env_conf:
        # Preserve lexical normalization without resolving symlinks in user-supplied paths.
        candidate = Path(os.path.abspath(env_conf))  # noqa: PTH100
        if candidate.is_dir():
            conf_dir = candidate
        else:
            invalid_env = str(candidate)

    # Scenario 2: Use <project_root>/conf if present and not already satisfied by env var
    if conf_dir is None:
        parent_conf = project_root / "conf"
        if parent_conf.is_dir():
            conf_dir = parent_conf

    # Scenario 3: Use <this_module_dir>/conf for flattened deployments.
    if conf_dir is None:
        current_conf = current_dir / "conf"
        if current_conf.is_dir():
            conf_dir = current_conf

    # Scenario 4: Final fallback to <project_root>/conf even if it does not exist.
    if conf_dir is None:
        conf_dir = project_root / "conf"

    return str(conf_dir), invalid_env


CONF_DIR, INVALID_CONF_ENV = resolve_conf_dir()


def log_configuration_source(target_logger: logging.Logger) -> None:
    """Report which configuration directory the service resolved.

    Args:
        target_logger: Logger of the calling entry point.
    """
    target_logger.debug("Using configuration directory.", extra={"conf_dir": CONF_DIR})
    if INVALID_CONF_ENV:
        target_logger.warning(
            "CONF_DIR env var points to a non-existent path; falling back.",
            extra={"invalid_conf_dir": INVALID_CONF_ENV, "conf_dir": CONF_DIR},
        )


__all__ = ["CONF_DIR", "INVALID_CONF_ENV", "log_configuration_source", "resolve_conf_dir"]
