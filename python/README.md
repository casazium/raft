# raft (Python)

A port of the TypeScript core in `../src` (`types.ts`, `rng.ts`, `node.ts`): one Raft server as a
pure state machine, with no I/O, clock or randomness of its own. Standard library only. Tested on
Python 3.11 and 3.15.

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
There is no transport, storage, timer loop or state machine here yet (`PYTHON_PORT.md` phases
5 and 6).

## How it is tested

Not by its own simulator. The TypeScript simulator records each node at its boundary, and
`raft.replay` feeds a recording's inputs into this node, answers its questions from the recording,
and requires every call it makes, and every return value, to be the recorded line byte for byte.
`tests/fixtures` holds one recording per fault profile and one per planted bug; larger runs are
replayed from `npm run record` and `RECORD_DIR=... npm run test:replay` output. Results are in
`DECISIONS.md`, "Python core".

`raft/jsjson.py` writes JSON as JavaScript does (`150`, not `150.0`; JavaScript's exponent
thresholds), so the comparison is on bytes rather than on parsed values.
