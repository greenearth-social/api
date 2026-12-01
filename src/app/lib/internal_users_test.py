"""Tests for the checked-in team account list."""

import json

import pytest

from . import internal_users


@pytest.fixture
def list_file(tmp_path, monkeypatch):
    path = tmp_path / "internal_users.json"
    monkeypatch.setattr(internal_users, "INTERNAL_USERS_FILE", path)
    internal_users.internal_dids.cache_clear()
    yield path
    internal_users.internal_dids.cache_clear()


def test_checked_in_list_is_valid():
    internal_users.internal_dids.cache_clear()
    dids = internal_users.internal_dids()
    assert "did:plc:s4tl2ajfsnstzuxtegl7r33g" in dids  # caterpie-internal
    assert all(did.startswith("did:plc:") for did in dids)


def test_is_internal():
    assert internal_users.is_internal("did:plc:s4tl2ajfsnstzuxtegl7r33g")
    assert not internal_users.is_internal("did:plc:someone-else")
    assert not internal_users.is_internal(None)


@pytest.mark.parametrize(
    "users",
    [
        [{"handle": "a.test", "did": "a.test"}],
        [{"handle": "a.test", "did": "did:plc:a"}, {"handle": "b.test", "did": "did:plc:a"}],
    ],
)
def test_malformed_list_fails_loudly(list_file, users):
    list_file.write_text(json.dumps({"users": users}))
    with pytest.raises(ValueError):
        internal_users.internal_dids()
