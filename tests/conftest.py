"""Fixtures shared by every test module."""

import pytest


@pytest.fixture()
def db(tmp_path):
    """Path to a fresh, empty DuckDB file for one test."""
    return str(tmp_path / "test.duckdb")
