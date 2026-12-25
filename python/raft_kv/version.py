"""The version of this package, which pyproject.toml reads, and which a server says in its status (README.md, "Versions and support"). It ends in
".dev0" in every commit but a release's own, so what was never released does not pass for what was (but fcd25bc, b87b8c0 and 671fa38 said "0.1.0"). It says nothing of who can talk to whom: that is
raft_kv.transport.HELLO_VERSION, and for a data directory raft_kv.storage.FORMAT."""

__version__ = "0.1.0.dev0"
