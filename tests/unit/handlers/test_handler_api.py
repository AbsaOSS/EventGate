#
# Copyright 2026 ABSA Group Limited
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

import pytest
from unittest.mock import mock_open

import src.handlers.handler_api as handler_api_module
from src.handlers.handler_api import HandlerApi


def test_load_api_definition_success(mocker):
    """Test successful loading of API definition."""
    mock_content = "openapi: 3.0.0\ninfo:\n  title: Test API"
    mocker.patch("pathlib.Path.open", mock_open(read_data=mock_content))
    handler = HandlerApi().with_api_definition_loaded()
    assert handler.api_spec == mock_content


def test_load_api_definition_normalizes_module_path(tmp_path, monkeypatch):
    handlers_dir = tmp_path / "src" / "handlers"
    handlers_dir.mkdir(parents=True)
    spec = "openapi: 3.0.0\ninfo:\n  title: Test API"
    (tmp_path / "api.yaml").write_text(spec, encoding="utf-8")
    monkeypatch.setattr(
        handler_api_module,
        "__file__",
        str(handlers_dir / ".." / "handlers" / "handler_api.py"),
    )

    handler = HandlerApi().with_api_definition_loaded()

    assert spec == handler.api_spec


def test_load_api_definition_file_not_found(mocker):
    """Test that RuntimeError is raised when api.yaml doesn't exist."""
    mocker.patch("pathlib.Path.open", side_effect=FileNotFoundError("api.yaml not found"))
    handler = HandlerApi()
    with pytest.raises(RuntimeError, match="API specification initialization failed"):
        handler.with_api_definition_loaded()


def test_load_api_definition_empty_file_raises(mocker):
    """Test that RuntimeError is raised when api.yaml is empty."""
    mocker.patch("pathlib.Path.open", mock_open(read_data=""))
    handler = HandlerApi()
    with pytest.raises(RuntimeError, match="API specification initialization failed"):
        handler.with_api_definition_loaded()


def test_get_api_returns_correct_response(mocker):
    """Test get_api returns correct response structure."""
    mock_content = "openapi: 3.0.0"
    mocker.patch("pathlib.Path.open", mock_open(read_data=mock_content))
    handler = HandlerApi().with_api_definition_loaded()
    response = handler.get_api()

    assert 200 == response["statusCode"]
    assert "application/yaml" == response["headers"]["Content-Type"]
    assert mock_content == response["body"]


def test_get_docs_returns_200(mocker):
    """Test get_docs returns status code 200."""
    mocker.patch("pathlib.Path.open", mock_open(read_data="openapi: 3.0.0"))
    handler = HandlerApi().with_api_definition_loaded()
    response = handler.get_docs()

    assert 200 == response["statusCode"]


def test_get_docs_returns_html_content_type(mocker):
    """Test get_docs returns text/html content type."""
    mocker.patch("pathlib.Path.open", mock_open(read_data="openapi: 3.0.0"))
    handler = HandlerApi().with_api_definition_loaded()
    response = handler.get_docs()

    assert "text/html" == response["headers"]["Content-Type"]


def test_get_docs_body_contains_swagger_ui_markers(mocker):
    """Test get_docs body contains Swagger UI markers and references ./api."""
    mocker.patch("pathlib.Path.open", mock_open(read_data="openapi: 3.0.0"))
    handler = HandlerApi().with_api_definition_loaded()
    response = handler.get_docs()

    body = response["body"]
    assert "swagger-ui" in body
    assert "SwaggerUIBundle" in body
    assert "./api" in body
