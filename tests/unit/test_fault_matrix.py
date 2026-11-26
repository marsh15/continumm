from __future__ import annotations

import pytest
from sqlalchemy.exc import ArgumentError

from scripts.fault_matrix import _group_database_url

DATABASE = "continuum_t22_test"
BASE_URL = "postgresql+psycopg://test:test@[::1]:55449/postgres"
GROUP_URL = f"postgresql://test:test@127.0.0.1:55449/{DATABASE}"


def test_fault_matrix_uses_explicit_database_url_before_base() -> None:
    assert _group_database_url(GROUP_URL, BASE_URL, DATABASE) == GROUP_URL


def test_fault_matrix_derives_only_the_expected_database_from_base() -> None:
    assert _group_database_url(None, BASE_URL, DATABASE) == (
        f"postgresql+psycopg://test:test@[::1]:55449/{DATABASE}"
    )


@pytest.mark.parametrize(
    ("value", "base"),
    [
        (None, None),
        ("postgresql://test:test@127.0.0.1:55449/postgres", None),
        (f"mysql://test:test@127.0.0.1/{DATABASE}", None),
        (f"postgresql://test:test@example.invalid/{DATABASE}", None),
        (f"{GROUP_URL}?host=example.invalid", BASE_URL),
        (None, f"{BASE_URL}?host=example.invalid"),
    ],
)
def test_fault_matrix_rejects_unexpected_database_or_routing(
    value: str | None, base: str | None
) -> None:
    with pytest.raises((ArgumentError, ValueError)):
        _group_database_url(value, base, DATABASE)
