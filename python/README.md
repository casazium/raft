# raft (Python)

A port of the TypeScript core in `../src` (`types.ts`, `rng.ts`, `node.ts`): one Raft server as a
pure state machine, with no I/O, clock or randomness of its own; and a server that runs it over TCP
with a log on disk (below). Standard library only. Tested on Python 3.11 and 3.15.

```bash
cd python
python3 -m unittest discover -s tests -t .      # or: npm run test:python, from the root
python3 -m raft.replay ../recordings           # replay recordings made by `npm run record`
```

## Use

```python
from raft import RaftConfig, RaftNode, apply_record

node = RaftNode(my_id, cluster, host, RaftConfig(random=random.random), stored_state)
node.start()
# then: node.on_message(frm, msg), node.on_timer(kind), node.propose(cmd), node.read(token),
# node.change_config(voters), node.add_server(id), node.transfer_leadership(id),
# and node.end_batch() after each batch of inputs when RaftConfig.batch is on.
```

`host` implements `raft.Host`: `send`, `now`, `set_timer`, `persist`, `sync`, `apply`, `snapshot`,
`restore`, `read_ready`. Messages, log entries, snapshots and storage records are plain dicts in the
TypeScript wire format (camelCase keys, JSON-ready), so a recording's bytes are the same in both
languages; `apply_record` folds storage records into the state a restarting node is built from.
## Server

`raft.server.Server` is that host, on asyncio: TCP between servers (`raft.transport`, messages
checked against their shapes by `raft.wire`), a log and checkpoints on disk (`raft.storage`), timers
on the event loop's monotonic clock, and your state machine.

```python
from raft.server import Server

class Counter:                                   # deterministic; JSON-ready snapshots
    def __init__(self): self.n = 0
    def apply(self, command): self.n += command["add"]; return self.n
    def snapshot(self): return {"n": self.n}
    def restore(self, data): self.n = data["n"]

addresses = {1: ("10.0.0.1", 7001), 2: ("10.0.0.2", 7001), 3: ("10.0.0.3", 7001)}
server = Server(1, addresses, "/var/lib/raft/1", Counter())
await server.start()
await server.propose({"add": 2})                 # the state machine's return value, once committed
await server.read(lambda sm: sm.n)               # linearizable
```

`propose` and `read` raise `NotLeader` (with the leader's id and address when known),
`ProposalLost`, `OutcomeUnknown`, `ReadAborted` or `ServerStopped`. They are for code in the same
process: a client protocol, sessions and a client that finds the leader are phase 6 of
`PYTHON_PORT.md`. Things to know:

- **Never restart a server under its id with an empty or older data directory.** Raft assumes
  persisted state survives: such a server can vote twice in a term, and the leader will not catch
  it up. A replaced machine joins under a new id (`add_server`), and the old id is removed.
- Snapshots and commands go through JSON: dict keys become strings, tuples become lists.
- `sync_mode="full"` (default) uses `F_FULLFSYNC` where the OS has it (macOS); `"fsync"` is much
  faster there and does not survive the drive losing power with data in its cache.
- No authentication or encryption between servers: run them on a network only they can reach.
- A snapshot larger than the transport's `max_frame` (64 MiB) cannot be sent; chunking is not
  implemented.

Design, tests and measurements: `DECISIONS.md`, "Python host".

## How it is tested

Not by its own simulator. The TypeScript simulator records each node at its boundary, and
`raft.replay` feeds a recording's inputs into this node, answers its questions from the recording,
and requires every call it makes, and every return value, to be the recorded line byte for byte.
`tests/fixtures` holds one recording per fault profile and one per planted bug; larger runs are
replayed from `npm run record` and `RECORD_DIR=... npm run test:replay` output. Results are in
`DECISIONS.md`, "Python core".

`raft/jsjson.py` writes JSON as JavaScript does (`150`, not `150.0`; JavaScript's exponent
thresholds), so the comparison is on bytes rather than on parsed values.
