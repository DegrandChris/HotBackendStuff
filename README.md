# Hot Backend Stuff

This is an modification of HotStuff to include an additional backend server that is also distributed and fault-tolerant.
It is part of a project in the class _Fault and Intrusion Tolerant Systems_ at the University of Luxembourg.

It contains:
- a reference HotStuff implementation for a single replica group,
- a two-group extension in which a backend group executes requests, and
- a harness that compares the two protocol modes of the extension.

## Repository overview

```text
common/       Shared HotStuff core: nodes, QCs, messages, crypto, certificates
HotStuff/     Reference single-group implementation and tests
HotBackend/   Frontend/backend implementation, tests, demo, benchmark
```

Both implementations share the `common/` core; its data structures and
helpers are re-exported under `HotStuff/src/`.

## The implementations compared

| | Reference HotStuff | Hot Backend |
|---|---|---|
| Replica groups | one | two: A (frontend) and B (backend) |
| Request path | Client -> group -> client | Client -> A -> B -> A -> client |
| Consensus | four-phase HotStuff, then result certification | normal HotStuff in A1; optionally reduced HotStuff in B and A2 |
| Cross-group traffic | none | all-to-all (naive) or leader-only (optimized) |
| Fault model | `f` crashes, `n = 3f + 1` | `f` crashes per group, `n = 3f + 1` per group |

The reference implementation is plain HotStuff: a client sends a request, one
group reaches consensus, replicas execute it, and the leader returns a result
certificate. The extension splits the work between two groups and connects
request ordering to answer certification across the group boundary.

## Two-group protocol

Each group has `n = 3f + 1` replicas (four by default, so `f = 1`). Requests
are handled one at a time.

```text
Client   -> all A replicas:  request
A        -> normal HotStuff ordering
A leader -> all B replicas:  ordered request
B        -> reduced HotStuff and execution
B leader -> all A replicas:  certified result
A        -> reduced HotStuff over the result
A leader -> client:          final certificate
```

### A1: order the request

1. The client sends the request to all A replicas.
2. A runs normal HotStuff: `PREPARE -> PRECOMMIT -> COMMIT -> DECIDE`.
3. A does not execute the request yet; it caches the committed request and
   commit QC.
4. The A leader sends `BACKEND_REQUEST` to all B replicas. It contains the
   request, A's commit QC, the sequence number, and the previous finalized
   sequence number.

If the leader fails, a view change elects a new one, which retransmits the
request.

### B: execute

B verifies the request, A's commit QC, and the sequence numbers, then runs
reduced HotStuff:

```text
PREPARE -> COMMIT -> DECIDE
```

Skipping PRECOMMIT saves one round. After execution, B replicas send signed
result votes to the B leader. The leader builds a `B_ResultQC` and sends
`BACKEND_REPLY` to all A replicas. Replies are cached so a request is never
executed twice.

### A2: certify the answer

A verifies B's certificate and runs the same reduced HotStuff over the
result. The A leader builds the final `A_ResultQC`, embeds B's certificate,
and sends exactly one answer to the client.

A1 and A2 use separate branches, QCs, and locks, so certifying the answer
cannot disturb request ordering.

## Certificates

All certificates are threshold-signed and verified by the receiving group.

- **A1 commit QC**: A ordered the request.
- **B ResultQC**: a B quorum agreed on the result. It binds the result, B's
  commit QC, and A's commit QC.
- **A2 commit QC**: A accepted B's result.
- **Final A ResultQC**: signs the result and embeds the `B_ResultQC`; the
  client verifies both groups' certificates.

## Fault tolerance

- Each group has its own view number and independent leader rotation.
- `NEW_VIEW` messages carry the highest QC and a sequence watermark. A new
  leader adopts the highest watermark, so replicas can safely skip requests
  they missed.
- A replica may jump to a higher view advertised by a valid leader message.
  Without this, one dropped view-change message could stall quorum formation.
- A retransmits `BACKEND_REQUEST`; after repeated failures, a view change
  moves retransmission to the new leader.
- B resends its cached `BACKEND_REPLY` while waiting for a new request.
- A2 reproposes the cached B answer after a view change.
- The client retries if the final answer is lost; A returns the cached
  certificate without re-execution.
- Old sequence numbers are rejected as replays; duplicates return the cached
  result. If a certificate is missing, the leader asks members to resend
  their cached result votes.

The protocol assumes temporary network errors: messages can be lost, duplicated, or delayed, and timeouts plus retransmissions recover from them.
Cryptography is a deterministic test stand-in.

## Comparing naive and optimized modes

`ProtocolMode` has two switches:

- `cross_group_all_to_all`: all A replicas send to all B replicas and vice
  versa (`True`), or only the A leader sends to B and only the B leader
  replies (`False`).
- `reduced_phases`: normal HotStuff
  (`PREPARE -> PRECOMMIT -> COMMIT -> DECIDE`) on B and A2 (`False`), or
  reduced HotStuff (`PREPARE -> COMMIT -> DECIDE`) on both (`True`).

For four replicas per group and one request:

| mode | cross-group messages | PRECOMMIT messages |
|---|---:|---:|
| naive | 32 | 24 |
| optimized | 8 | 8 |

On the default 20-request benchmark with five seeds:

```text
mode           messages      cross  precommit
naive            3612.0      640.0      480.0
optimized        2812.0      160.0      160.0
```

The optimized mode sends 22.1% fewer messages overall and 75.0% fewer
cross-group messages at zero loss. It wins by removing all-to-all cross-group
traffic and the two reduced PRECOMMIT phases.

## Running

```bash
# all tests
uv run --with pytest pytest HotStuff/test HotBackend/test

# end-to-end demo (add --logging to print protocol messages)
python3 HotBackend/demo.py --mode optimized
python3 HotBackend/demo.py --mode naive

# naive-vs-optimized benchmark
python3 HotBackend/benchmark.py --requests 20
python3 HotBackend/benchmark.py --requests 20 --seeds 5 --fail-rate 0.02
```

The benchmark reports total messages, cross-group messages, PRECOMMIT
messages, simulated ticks, and the savings of the optimized mode.

## Implementation notes

- Both implementations use in-memory simulated networks with no real
  sockets. The two-group harness advances time in ticks, which keeps fault
  injection and comparisons deterministic.
- In the two-group simulator, message envelopes are shallow-copied;
  payloads (nodes, QCs, certificates) are treated as immutable after
  creation.
- Replica IDs are globally unique: A uses `0 .. n_A-1`, B uses
  `n_A .. n_A+n_B-1`.
- `DumbCryptoProvider` is a deterministic SHA-256 stand-in for threshold
  signatures, intended for testing only.
- The reduced variant handles one request at a time; the separate A1/A2
  branches and sequence watermarks prevent interference between the answer
  phase and request ordering.

## AI Disclosure

AI was used throughout the development of this project.
