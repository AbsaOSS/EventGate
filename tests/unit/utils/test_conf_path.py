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

import importlib.util
import os
import sys
import tempfile
from pathlib import Path

import src.utils.conf_path as conf_path_module


def test_env_var_valid_directory(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        custom_conf = Path(tmp) / "myconf"
        custom_conf.mkdir()
        monkeypatch.setenv("CONF_DIR", str(custom_conf))
        conf_dir, invalid = conf_path_module.resolve_conf_dir()
        assert conf_dir == str(custom_conf)
        assert invalid is None


def test_resolve_conf_dir_preserves_lexical_root(tmp_path, monkeypatch):
    project_root = tmp_path / "project"
    (project_root / "src" / "utils").mkdir(parents=True)
    (project_root / "conf").mkdir()
    linked_root = tmp_path / "linked_project"
    linked_root.symlink_to(project_root, target_is_directory=True)
    monkeypatch.delenv("CONF_DIR", raising=False)
    monkeypatch.setattr(
        conf_path_module,
        "__file__",
        str(linked_root / "src" / "utils" / ".." / "utils" / "conf_path.py"),
    )

    conf_dir, invalid = conf_path_module.resolve_conf_dir()

    assert str(linked_root / "conf") == conf_dir
    assert invalid is None


def test_env_var_invalid_directory_falls_back_parent(monkeypatch):
    missing_path = "/nonexistent/path/xyz_does_not_exist"
    monkeypatch.setenv("CONF_DIR", missing_path)
    conf_dir, invalid = conf_path_module.resolve_conf_dir()
    # Should fall back to repository conf directory /conf
    expected_root_conf = (Path(conf_path_module.__file__).resolve().parent.parent.parent / "conf").resolve()
    assert expected_root_conf == Path(conf_dir).resolve()
    assert invalid == os.path.abspath(missing_path)


def _load_isolated_conf_path(structure_builder):
    """Utility to create an isolated module instance of conf_path with custom directory layout.

    structure_builder receives base temp directory and returns path to module directory containing conf_path.py
    and the code to write (copied from original).
    """

    code = Path(conf_path_module.__file__).read_text(encoding="utf-8")
    tmp = tempfile.TemporaryDirectory()
    base = Path(tmp.name)
    module_dir = structure_builder(base, code)
    module_file = module_dir / "conf_path.py"
    assert module_file.exists()
    spec = importlib.util.spec_from_file_location(f"conf_path_isolated_{id(module_dir)}", module_file)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod  # ensure import works for dependencies
    spec.loader.exec_module(mod)  # type: ignore[attr-defined]
    # Attach tempdir for cleanup reference
    mod._tmp = tmp  # type: ignore[attr-defined]
    return mod


def test_current_dir_conf_used_when_parent_missing():
    def build(base: Path, code: str):
        module_dir = base / "pkg"
        module_dir.mkdir(parents=True)
        # Create conf inside module directory (current_dir/conf)
        (module_dir / "conf").mkdir()
        # Intentionally DO NOT create parent conf directory (base/conf)
        (module_dir / "conf_path.py").write_text(code, encoding="utf-8")
        return module_dir

    mod = _load_isolated_conf_path(build)
    try:
        conf_dir, invalid = mod.resolve_conf_dir()
        expected_current_conf = (Path(mod.__file__).resolve().parent / "conf").resolve()
        assert expected_current_conf == Path(conf_dir).resolve()  # current directory conf chosen
        assert invalid is None
    finally:
        mod._tmp.cleanup()  # type: ignore[attr-defined]


def test_fallback_parent_conf_even_if_missing():
    def build(base: Path, code: str):
        module_dir = base / "pkg2"
        module_dir.mkdir(parents=True)
        # No conf anywhere
        (module_dir / "conf_path.py").write_text(code, encoding="utf-8")
        return module_dir

    mod = _load_isolated_conf_path(build)
    try:
        conf_dir, invalid = mod.resolve_conf_dir()
        # Parent conf path returned even though it does not exist
        expected_root_conf = (Path(mod.__file__).resolve().parent.parent.parent / "conf").resolve()
        assert expected_root_conf == Path(conf_dir).resolve()
        assert invalid is None
    finally:
        mod._tmp.cleanup()  # type: ignore[attr-defined]


def test_invalid_env_uses_current_conf_when_parent_missing(monkeypatch):
    """Invalid CONF_DIR provided, parent/conf missing, current_dir/conf present -> choose current."""

    def build(base: Path, code: str):
        module_dir = base / "pkg_invalid_current"
        module_dir.mkdir(parents=True)
        (module_dir / "conf").mkdir()
        (module_dir / "conf_path.py").write_text(code, encoding="utf-8")
        return module_dir

    mod = _load_isolated_conf_path(build)
    try:
        bad_path = "/definitely/not/there/abc123"
        monkeypatch.setenv("CONF_DIR", bad_path)
        conf_dir, invalid = mod.resolve_conf_dir()
        expected_current_conf = (Path(mod.__file__).resolve().parent / "conf").resolve()
        assert expected_current_conf == Path(conf_dir).resolve()
        assert invalid == os.path.abspath(bad_path)
    finally:
        mod._tmp.cleanup()  # type: ignore[attr-defined]


def test_invalid_env_all_missing_fallback_parent(monkeypatch):
    """Invalid CONF_DIR provided, no parent/conf or current/conf -> fallback parent path returned."""

    def build(base: Path, code: str):
        module_dir = base / "pkg_invalid_all"
        module_dir.mkdir(parents=True)
        (module_dir / "conf_path.py").write_text(code, encoding="utf-8")
        return module_dir

    mod = _load_isolated_conf_path(build)
    try:
        bad_path = "/also/not/there/xyz987"
        monkeypatch.setenv("CONF_DIR", bad_path)
        conf_dir, invalid = mod.resolve_conf_dir()
        expected_root_conf = (Path(mod.__file__).resolve().parent.parent.parent / "conf").resolve()
        assert expected_root_conf == Path(conf_dir).resolve()
        assert invalid == os.path.abspath(bad_path)
    finally:
        mod._tmp.cleanup()  # type: ignore[attr-defined]


def test_module_level_constants_env_valid(monkeypatch):
    """Ensure module-level CONF_DIR/INVALID_CONF_ENV reflect a valid env path at import time."""
    with tempfile.TemporaryDirectory() as tmp:
        valid_conf = Path(tmp) / "conf"
        valid_conf.mkdir()
        monkeypatch.setenv("CONF_DIR", str(valid_conf))
        # Force fresh import under unique name
        spec = importlib.util.spec_from_file_location("conf_path_valid_mod", conf_path_module.__file__)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)  # type: ignore[attr-defined]
        assert mod.CONF_DIR == str(valid_conf)  # type: ignore[attr-defined]
        assert mod.INVALID_CONF_ENV is None  # type: ignore[attr-defined]


def test_module_level_constants_env_invalid(monkeypatch):
    """Ensure module-level INVALID_CONF_ENV is populated when invalid path provided at import."""
    bad_path = "/no/such/dir/abcXYZ123"
    monkeypatch.setenv("CONF_DIR", bad_path)
    spec = importlib.util.spec_from_file_location("conf_path_invalid_mod", conf_path_module.__file__)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)  # type: ignore[attr-defined]
    # Module constant should fall back to repository conf directory
    expected_root_conf = (Path(mod.__file__).resolve().parent.parent.parent / "conf").resolve()
    assert Path(mod.CONF_DIR).resolve() == expected_root_conf  # type: ignore[attr-defined]
    assert mod.INVALID_CONF_ENV == os.path.abspath(bad_path)  # type: ignore[attr-defined]
