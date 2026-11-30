# Replication, Stale Reads & Convergence

A small replicated inventory system in Python (standard library only). It has one **Primary** replica, one **Secondary** replica, and a **client** that can read from either. Writes go to the Primary and are copied to the Secondary **asynchronously**. A pause switch on the Primary delays replication, so you can watch a stale read happen and then watch the replicas converge again.

## Running it

Requires **Python 3.8+**. There are no third-party dependencies.

### One command (recommended)

```bash
python3 demo.py
```

This command:
1. starts the Secondary on `127.0.0.1:8002` and the Primary on `127.0.0.1:8001`,
2. runs Test 1 (replication), Test 2 (stale read) and Test 3 (recovery and convergence), checking each with PASS/FAIL,
3. stops both servers and saves evidence to `evidence/`:
   - `demo_output.txt`: the client-side output shown below
   - `primary.log`, `secondary.log`: each replica's server log

The exit code is `0` only if every check passes.

### Manually, in separate terminals

```bash
# Terminal 1: Secondary
python3 replica.py --role secondary --port 8002

# Terminal 2: Primary (pushes updates to the Secondary after a 1s simulated lag)
python3 replica.py --role primary --port 8001 --secondary http://127.0.0.1:8002 --lag 1.0

# Terminal 3: client
python3 client.py write 10          # write goes to the Primary
python3 client.py read primary
python3 client.py read secondary    # may still show the old value for ~1s

python3 client.py pause             # delay replication to the Secondary
python3 client.py write 9
python3 client.py read primary      # 9
python3 client.py read secondary    # 10  <- stale read
python3 client.py status            # {'paused': True, 'pending': 1}

python3 client.py resume            # replication resumes
python3 client.py read secondary    # 9 after ~1s: converged
```

## Architecture

```
                         writes (POST /stock)
        ┌────────┐  ───────────────────────────────►  ┌──────────────────────┐
        │        │                                     │   PRIMARY  :8001     │
        │        │  ◄───────── reads (GET /stock) ───  │   stock, version     │
        │ client │                                     │                      │
        │        │      POST /admin/pause | resume ──► │  replication queue   │
        │        │                                     │  + background thread │
        │        │                                     └──────────┬───────────┘
        │        │                                                │ async push
        │        │                                                │ POST /replicate
        │        │                                                │ {stock, version}
        │        │                                                │ (1s simulated lag;
        │        │                                                │  held while paused)
        │        │                                                ▼
        │        │                                     ┌──────────────────────┐
        │        │  ◄───────── reads (GET /stock) ───  │  SECONDARY :8002     │
        └────────┘                                     │  stock, version      │
                                                       │ (applies only if     │
                                                       │  version is newer)   │
                                                       └──────────────────────┘
```

| File | Role |
|---|---|
| `replica.py` | HTTP server that runs as either the Primary or the Secondary. The Primary applies each write locally, acknowledges it right away, and puts it on a replication queue. A background `Replicator` thread waits out the simulated lag and pushes each queued update to the Secondary, retrying if the push fails. `pause`/`resume` hold or release that queue. |
| `client.py` | Reads from `primary` or `secondary`, writes to the Primary, and controls pause/resume. |
| `demo.py` | Starts both replicas, runs the three tests with assertions, and writes the evidence files. |

Every write increments a **version** number. The Secondary applies an update only when its version is newer than the one it holds, so duplicate or reordered pushes can't roll it back to an older value.

## Evidence

The output below is from `python3 demo.py` (copied from [`evidence/demo_output.txt`](evidence/demo_output.txt)). `t+` is the time since the demo started. Both replicas start empty (`stock=0`).

### 1. Replication

```
[t+ 0.14s] TEST 1: Replication (write stock=10 to Primary)
[t+ 0.14s]   client WRITE primary   -> stock=10
[t+ 0.14s]   client READ primary   -> stock=10  (version=1)
[t+ 0.14s]   [PASS] Primary has the new value immediately
[t+ 0.14s]   Secondary right after the write (replication still in flight):
[t+ 0.14s]   client READ secondary -> stock=0  (version=0)
[t+ 0.14s]   Polling Secondary until it receives the update...
[t+ 0.15s]   client READ secondary -> stock=0  (version=0)
[t+ 0.55s]   client READ secondary -> stock=0  (version=0)
[t+ 0.95s]   client READ secondary -> stock=0  (version=0)
[t+ 1.36s]   client READ secondary -> stock=10  (version=1)
[t+ 1.36s]   [PASS] Secondary eventually received stock=10
[t+ 1.36s]   client READ primary   -> stock=10  (version=1)
[t+ 1.36s]   client READ secondary -> stock=10  (version=1)
[t+ 1.36s]   [PASS] Both replicas agree: primary=10, secondary=10
```

The Primary has the new value as soon as the write returns. The Secondary gets it about 1.2s later, after which both replicas return `10`.

### 2. Stale read

```
[t+ 1.36s] TEST 2: Stale read (replication to Secondary paused)
[t+ 1.37s]   client PAUSE replication -> {'paused': True, 'pending': 0}
[t+ 1.37s]   client WRITE primary   -> stock=9
[t+ 1.37s]   replication status        -> {'paused': True, 'pending': 1}
[t+ 1.37s]   client READ primary   -> stock=9  (version=2)
[t+ 1.37s]   client READ secondary -> stock=10  (version=1)
[t+ 2.37s]   client READ primary   -> stock=9  (version=2)
[t+ 2.38s]   client READ secondary -> stock=10  (version=1)
[t+ 3.38s]   client READ primary   -> stock=9  (version=2)
[t+ 3.38s]   client READ secondary -> stock=10  (version=1)
[t+ 4.38s]   [PASS] Primary returns 9
[t+ 4.38s]   [PASS] Secondary still returns 10 for 3+ seconds -> STALE READ
```

While replication is paused, the update `version=2, stock=9` stays in the Primary's queue (`pending: 1`). The Primary returns `9`, but the Secondary keeps returning the old value `10`. Any client reading from the Secondary during this window gets a **stale read**.

### 3. Recovery and convergence

```
[t+ 4.38s] TEST 3: Recovery and convergence (replication resumed)
[t+ 4.39s]   client RESUME replication -> {'paused': False, 'pending': 1}
[t+ 4.39s]   Polling Secondary until it catches up...
[t+ 4.39s]   client READ secondary -> stock=10  (version=1)
[t+ 4.79s]   client READ secondary -> stock=10  (version=1)
[t+ 5.20s]   client READ secondary -> stock=10  (version=1)
[t+ 5.61s]   client READ secondary -> stock=9  (version=2)
[t+ 5.61s]   [PASS] Secondary eventually updated to 9
[t+ 5.61s]   replication status        -> {'paused': False, 'pending': 0}
[t+ 5.61s]   client READ primary   -> stock=9  (version=2)
[t+ 5.61s]   client READ secondary -> stock=9  (version=2)
[t+ 5.61s]   [PASS] Replicas converged: primary=9, secondary=9

[t+ 5.61s] ALL TESTS PASSED
```

Once replication resumes, the queued update is sent. The Secondary moves to `9` (version 2), the queue drains to `pending: 0`, and both replicas return the same value again.

### Server-side logs

These are annotated excerpts of the same run, seen from each replica ([`evidence/primary.log`](evidence/primary.log), [`evidence/secondary.log`](evidence/secondary.log)).

**Primary**
```
13:00:03.263 [Primary  ] WRITE stock 0 -> 10 (version=1)
13:00:03.263 [Primary  ] queued replication of version=1 stock=10 (pending=1, paused=False)
13:00:04.288 [Primary  ] replicated version=1 stock=10 -> Secondary (200)
13:00:04.483 [Primary  ] replication to Secondary PAUSED
13:00:04.486 [Primary  ] WRITE stock 10 -> 9 (version=2)
13:00:04.486 [Primary  ] queued replication of version=2 stock=9 (pending=1, paused=True)
13:00:04.488 [Primary  ] READ  -> stock=9 (version=2)
13:00:05.491 [Primary  ] READ  -> stock=9 (version=2)
13:00:06.498 [Primary  ] READ  -> stock=9 (version=2)
13:00:07.503 [Primary  ] replication to Secondary RESUMED (pending=1)
13:00:08.506 [Primary  ] replicated version=2 stock=9 -> Secondary (200)
```

**Secondary**
```
13:00:04.287 [Secondary] APPLY replicated update: stock 0 -> 10 (version=1)
13:00:04.489 [Secondary] READ  -> stock=10 (version=1)    <- stale (Primary already has 9)
13:00:05.494 [Secondary] READ  -> stock=10 (version=1)    <- stale
13:00:06.499 [Secondary] READ  -> stock=10 (version=1)    <- stale
13:00:08.506 [Secondary] APPLY replicated update: stock 10 -> 9 (version=2)
13:00:08.724 [Secondary] READ  -> stock=9 (version=2)     <- converged
```

## Reflection

Reading from the Secondary is quick and takes work off the Primary, but this lab showed me the catch pretty clearly: the Secondary only knows what has been sent to it so far. When I paused replication, it kept saying `stock=10` for several seconds after the Primary already had 9, so anyone reading from it would have seen an item that was already sold. The only ways to always get the latest value are to read from the Primary or to make every write wait until all replicas confirm it, and both of those make things slower and mean one slow or unreachable server can hold everyone up. So it comes down to speed and availability on one side and always-correct reads on the other. For an inventory system I'd mix the two: a slightly stale count on a product page is fine, but the actual checkout should read from the Primary.
