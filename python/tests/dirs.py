"""Data directories for tests: made as provisioning would make them (python -m raft_kv init)."""

from __future__ import annotations

from raft_kv.storage import StorageError, init_directory


def ready(path: str, node: int, sync_mode: str = "fsync") -> str:
    """`path`, initialized for server `node` unless it is already (or holds data): what an operator
    does once, before a server first starts. Tests that delete a directory and start the server
    again so model an operator initializing it again, which only its peers can catch."""
    try:
        init_directory(path, node, sync_mode)
    except StorageError:
        pass
    return path
