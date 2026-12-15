# Operations

How to run duraq: the commands, their messages and exit codes, the rules of a leader and a follower, and the Docker image. Everything runs from the repository root with `python3 -m duraq` (Python 3.10 or later, macOS or Linux); there is nothing to install. `python3 -m duraq COMMAND --help` describes each command.

## Commands

| Command | What it does |
|---|---|
| `python3 -m duraq serve --dir DIR --port PORT [--host HOST] [--max-attempts N]` | Recover `DIR` and serve it. `--port 0` picks a free port; the first line names it. `--host` defaults to 127.0.0.1 (a container needs 0.0.0.0). `--max-attempts` (default 5) is the number of leases before a job is dead |
| `python3 -m duraq serve --dir DIR --port PORT --follow HOST:PORT` | Serve `DIR` as the follower of the leader at `HOST:PORT` |
| `python3 -m duraq promote --dir DIR` | On a stopped node: start a new epoch, so that `DIR` can serve as a leader that replies alone |
| `python3 -m duraq inspect --dir DIR` | List each file, run recovery on a copy, print the counts and the SHA-256 of the canonical state. `DIR` is never changed |

`DIR` must exist. `serve` and `promote` take an exclusive lock on `DIR/LOCK` before they touch anything, so a second process on the same directory exits with 2 and changes nothing; the lock ends with the process, also after SIGKILL. `serve` stops on SIGTERM or Ctrl-C (SIGINT). On a disk error while serving it sends no reply and exits with 70; a restart recovers.

The first line of `serve` is `duraq: serving on 127.0.0.1:7711, last LSN 0`, and on a follower it ends with `, following HOST:PORT`. Errors and a follower's state go to stderr. Every line that `serve` and `promote` print starts with `duraq:`.

## Exit codes

| Code | `serve` | `promote` | `inspect` |
|---|---|---|---|
| 0 | stopped by SIGTERM or SIGINT | promoted | the directory recovers |
| 1 | recovery refuses to start (damage, with the file and offset) | `DIR` is not in sync (`UNSYNCED`) or does not recover | recovery would refuse to start |
| 2 | `DIR` cannot be read, another process serves it, the port cannot be bound or is outside 0 to 65535, or `DIR` holds `UNSYNCED` and `--follow` is missing; also a bad option | `DIR` cannot be read or another process serves it | `DIR` cannot be read |
| 3 | stale leader: a follower with a higher epoch connected, so another node was promoted. Start this directory with `--follow` | | |
| 4 | this follower's log diverged from its leader's (`DIVERGED`); nothing on its disk was changed | | |
| 70 | an I/O error while serving | | |

## Inspect

On the directory of the quick start, after the server stopped:

```
$ python3 -m duraq inspect --dir /tmp/duraq-data
LOCK  0 bytes  lock file of serve and promote
seg-00000000000000000001.log  171 bytes  segment, LSN 1..3
verify: ok, last LSN 3, epoch 0, paired 0, 0 jobs (0 ready, 0 leased, 0 dead), 1 keys
state sha256 ec3a7258fee823c847a52e4cdaaa8d715b445b023d86d28beca294650a839e42
```

One line per file: segments with their LSN range, snapshots with the jobs they hold, `UNSYNCED`, a snapshot in progress (`.tmp`, which recovery removes), and any other file as "not a duraq file" (recovery leaves it alone). Then the verdict: the last LSN, the **epoch** and whether the node is **paired** (it has had a follower), the jobs by state and the remembered keys. Two directories with the same state print the same hash. If recovery would refuse to start, the verdict names the file and the reason, and `inspect` exits with 1.

## A leader and a follower

```
mkdir -p /tmp/duraq-a /tmp/duraq-b
python3 -m duraq serve --dir /tmp/duraq-a --port 7711                           # the leader
python3 -m duraq serve --dir /tmp/duraq-b --port 7712 --follow 127.0.0.1:7711   # the follower
```

On two scratch directories the follower printed `duraq: serving on 127.0.0.1:7712, last LSN 0, following 127.0.0.1:7711` and then `duraq: in sync with the leader`. A client of the follower gets `('NOT_LEADER', '127.0.0.1:7711')`. The leader writes one EPOCH record when a follower first attaches, so the first job had id 2.

- **The follower** answers every client request with `NOT_LEADER` and the leader's address. It writes, syncs and applies every batch the leader sends, then acks. It prints one line when its state changes: `in sync with the leader`, `the leader closed the link`, `cannot reach the leader: ERROR`, or `bad frame from the leader: ...` (for example when `--follow` names another follower). It connects again every 100 ms, and closes a link on which it heard nothing for 3 s, so a half-open link does not hold the pair.
- **The leader** repeats its welcome every second on an idle link. Both nodes use elapsed time for the link, so adjusting the wall clock does not change the heartbeat or silence interval. Once a follower has attached it is **paired**, which is written in its log: it releases a reply only when its own sync and the follower's ack both cover it, also after a restart. While the follower is missing, or has not acked for 3 s, it grants no lease and holds every reply that writes ([README](../README.md#guarantees-and-what-a-reply-means)). While a follower acks, a second `serve --follow` toward the same leader is refused; it stays `UNSYNCED`.
- **Catch-up.** A follower that lags gets what it lacks from the leader's segments, or a snapshot if a compaction removed it. The leader still reads whole segments and clients can wait during a read. On the same connection it resumes decoding at the next batch when the segment and LSN match. A reconnect scans afresh ([DESIGN.md 11.6 items 36 and 51](../DESIGN.md#116-m6-as-built-changed-decisions-and-precisions)).

### UNSYNCED

A follower keeps a file `UNSYNCED` in its directory while it may lack acknowledged records:

- it creates it at every start, once recovery has succeeded, and before it wipes its files or installs a snapshot;
- it creates it again when a leader of another epoch welcomes it (its leader was promoted, perhaps to reply alone), before it writes anything of that epoch;
- it removes it and prints `in sync with the leader` once it has the epoch from the latest welcome, has reached that welcome's durable LSN and has synced the pairing. An earlier epoch can have an equally long log.

`promote` refuses a directory with `UNSYNCED` (exit 1), and `serve` without `--follow` refuses it (exit 2). A follower out of sync whose directory does not recover removes its files and starts empty; one in sync refuses to start (exit 1), because it may hold the only copy. A leader's directory that was started with `--follow` by mistake and never reached a leader can be served again after deleting `DIR/UNSYNCED`. If it did attach to a leader, it now holds that leader's copy: do not do this.

### Epochs, promote and DIVERGED

`promote` recovers `DIR`, appends an EPOCH record with the next epoch, syncs and exits, printing for example `duraq: promoted to epoch 1 at LSN 3 (from epoch 0); start it with serve`. The node then replies alone until a follower attaches. The failover procedure, and the rule that keeps it safe (promote only a follower without `UNSYNCED` whose epoch is the one the last `promote` printed), are in the [README](../README.md#failover-by-hand).

When a follower connects, the leader compares the follower's log with its own:

- the follower's log is a prefix of the leader's: the leader streams from where it is;
- the follower is behind by one epoch and its log ends before the new epoch began: the same;
- the follower's last batch cannot be compared (the leader compacted past it, or the follower's log ends with a snapshot), or it is further behind: the follower gets a snapshot;
- the logs differ at the follower's last batch, or the follower is ahead in the same epoch: `DIVERGED`. The leader prints `duraq: DIVERGED: the follower's log (epoch E, LSN N) is not a prefix of this one` and keeps running; the follower prints `duraq: DIVERGED, exiting: ...` and exits with 4, and changes nothing on its disk. The operator decides which directory keeps its log; duraq has no tool to merge two logs;
- the follower has a higher epoch: the leader is stale, prints `duraq: stale leader, exiting: ...` and exits with 3. Start its directory with `--follow`.

## The client

`duraq.client.Client(host="127.0.0.1", port=7711, timeout=5.0)` is blocking and uses one connection. Its calls are `enqueue(payload, key=...)`, `lease(n, lease_ms)`, `ack(job_id, attempt)`, `nack(job_id, attempt)`, `dead_list()`, `dead_drop(job_id)` and `stats()`, each returning `(status, value)`; `pipeline()` sends several requests per round trip. A lease returns `(job_id, attempt, deadline, payload)` per job, with the deadline on the server's clock. If a call gets no reply within the timeout, or the connection breaks, the client closes the connection and raises `Unknown`: the request may or may not have run. A call that cannot connect at all raises the socket's own `OSError` (for example `ConnectionRefusedError`), and nothing was sent. `e.op` and `e.args` name the call, so `c.call(e.op, *e.args)` retries it, and `e.replies` holds the replies of a pipeline that arrived before the missing one. Retrying is safe for an enqueue with a key (`DUP` with the same id), an ack and a nack (`STALE` or `GONE` if it already ran); a lost lease reply uses up one attempt. Statuses and fields are in [DESIGN.md sections 4.3 and 6](../DESIGN.md#6-client-visible-semantics).

## Connections and limits

- The server does not accept connections while it is inside a commit, so a burst of new connections larger than the listen queue can be refused or reset. It asks for a backlog of 1,024; macOS caps it at `kern.ipc.somaxconn` (128 on the test machine). There the client's first call on such a connection raises `Unknown`, and a retry with the same key is safe.
- It keeps at most its soft descriptor limit minus 64 connections and closes the others at once, so that a roll or a compaction finds a free descriptor. On macOS the soft limit can be above the kernel's per-process cap: on the test machine the soft limit was 1,048,576 and `kern.maxfilesperproc` 184,320, so very many connections can still use up the descriptors and end the server with exit 70. At a soft limit of 64 or less the server accepts no client.
- A client that stops reading is dropped once its unsent replies have not moved for 10 s. A batch takes at most 4,096 records or 1 MiB; the rest waits for the next loop iteration.
- Defaults of the engine: 100,000 live jobs, 64 MiB of live payload and keys, 10,000 leased jobs, payloads of at most 64 KiB, keys of at most 64 bytes, 65,536 remembered keys, 16 MiB segments, and a backoff that starts at 1 s and doubles up to 300 s. Only `--max-attempts` is an option of `serve`; the others are constants of `duraq/engine.py` and `duraq/state.py` ([DESIGN.md 7.7](../DESIGN.md#77-limits-and-admission)).

## The Docker image

`chaos/Dockerfile` builds the server for the outside checker: `python:3.14-slim` pinned by digest, the `duraq/` package only, a user that is not root, data in `/data`, and `STOPSIGNAL SIGKILL` so that `docker restart` is a crash. Its command is `python -m duraq serve --dir /data --host 0.0.0.0 --port 7711 --max-attempts 1000` (the harness counts a dead job as lost). Build it from the repository root with `docker build -t duraq:chaos -f chaos/Dockerfile .`. It is built and smoke-tested only by the chaos workflow in CI.
