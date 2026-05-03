# Worker-Coordinator + Snapshot Design Document

![Architecture Diagram](Prime%20App%20%2B%20Snapshot/Architecture_Diagram.png)


## 1) Introduction

In this document, we describe the distributed prime-processing design along with the snapshot + recovery mechanism. Our main points of discussion will include:
- heartbeat protocol,
- file assignment and resume strategy,
- snapshot and recovery behavior,
- results aggregation into `results.txt` via PrimeFS,
- key design decisions and workflow.


## 2) System Components

1. **Coordinator** 
	- As suggested in the design doc, we are using a coordinator - workers type of architecture.
	- The coordinator servers as a Central scheduler and state owner.
	- It receives worker heartbeats over gRPC.
	- Based on this, it then assigns files, tracks progress, detects dead workers, and initiates termination.
	- Also, it periodically snapshots system state, which will help in recovery and saves the Unique Prime numbers in results file.

2. **Workers** 
	- Compute prime numbers for assigned dataset files (that are assigned by the coordinator).
	- Read input files via PrimeFS client stub.
	- Send periodic progress heartbeats.

3. **PrimeFS service** 
	- It stores datasets and `results.txt`.
	- Provides open/read/write/close semantics with client-side cache as described in P1 design document.

4. **Protocol contract** 
	- It defines `HeartbeatRequest` and `HeartbeatResponse`.

## 3) Data and State Model

### Coordinator state
- `next_index`: next candidate dataset index (as it was specified on canvas that input file names is `input_dataset{i}.txt`).
- `processed_indices`: completed dataset indices, stored as a set.
- `assigned`: map `worker_id -> filename`.
- `worker_states`: per-worker heartbeat snapshot (`current_file`, `processed_count`, `primes`, `last_seen`).
- `pending_resumes`: map `filename -> (resume_from, primes)` recovered from dead workers.
- `terminate_initiated`: global termination flag.

### Worker state
- `current_file`: assigned dataset filename.
- `processed_count`: number of processed lines.
- `primes`: local set of discovered primes.
- `work_completed`: completion marker consumed by coordinator in heartbeat.


## 4) Heartbeat Protocol

Workers send heartbeat every 1 second (we can configure this) with:
- `worker_id`, `current_file`, `processed_count`, `primes`, `is_idle`, `work_completed`.

Coordinator responds with:
- `assign_filename`: new file, empty string, or `__END__`.
- `resume_from`: 0-based resume line index.
- `primes`: prior prime set for resumed work.

This protocol is implemented as generic unary-unary serialised JSON payloads over gRPC.

## 5) Assignment Strategy

A worker announces itself to be idle if it has completed the given file or if it has just started.

When a worker is idle, the coordinator assigns it work in the following priority order:
1. **Priority 1: Resumed work (from dead workers)**
	- Pick from `pending_resumes` first.
	- Prefer lower dataset index when parsable.
	- Skip files already processed or currently assigned.
2. **Priority 2: fresh work**
	- Find next existing `input_dataset_i.txt` not processed/assigned.
3. If none found and no pending/assigned work remains, send `__END__`.

This ensures crash-recovery work is completed before new files.

## 6) Worker Processing Logic

1. First, the workers open assigned dataset via PrimeFS (`mode='r'`).
2. They read cached local file lines.
3. After that, they resume from `processed_count`.
4. For each number:
	- primality check,
	- add prime to set,
	- increment `processed_count`.
5. Close handle and mark `work_completed=True`.
6. In every 1s, they package their current state and send that to the coordinator over gRPC.

Here, the processed count is the line number (that is the number of numbers processed so far as we store one number per line). Also, if the filename is empty, they proceed with whatever their current state is.

## 7) Primality Tesing
We have implemented two methods for primality tesing:
- For small numbers: trial division sieve-style check.
- For large numbers (`>= 10^6`): deterministic Miller-Rabin.

## 8) Snapshot and Recovery

Coordinator background loop runs every 2s:
1. It pickles and saves the `coordinator_state_<timestamp>.pkl`.
2. Update `results.txt` from union of worker prime sets.
3. Prunes old snapshots (keep latest).
4. Also performs detection of dead workers.
5. Check termination conditions.

If the coordinator crashed, then the startup supports `--snapshot` to restore from the last saved snapshot which restored the state of `next_index`, `processed_indices`, `assigned`, `worker_states`, `pending_resumes`. So, optimistically speaking, it is a `single point of recovery`.


## 9) Dead Worker Detection and Reassignment

A worker considered dead when the current time exceeds the last seen time by a set threshold. Current default threshold is $2 \times 5 = 10$ seconds.

On detection:
- The coordinator extracts dead worker file/progress/primes.
- Then, it places best-known progress into `pending_resumes` (max resume kept).
- It also removes stale assignment and removes active worker state from its state.

## 10) Results Aggregation Design

Coordinator periodically writes unique sorted primes to `results.txt` in PrimeFS:
1. It creates file if absent,
2. reads existing values,
3. performs union with in-memory worker primes,
4. overwrite full file on close.

This guarantees duplicate-free results under normal parse/read conditions.


## 11) Termination Conditions

Coordinator terminates when all of the following conditions are met:
- No remaining dataset indices,
- No active assignments,
- No pending resumes.

Then coordinator sets `terminate_initiated=True` and workers receive `__END__` on heartbeat. On receiving this signal, the workers initiate their own termination. 

## 12) End-to-End Workflow

1. Start PrimeFS server.
2. Start coordinator (`--num-workers`, optional `--snapshot` in recovery phase).
3. Start worker processes.
4. Workers send heartbeat with idle state.
5. Coordinator assigns file or resumed work.
6. Worker processes lines, updates local state, keeps heartbeats flowing.
7. Coordinator records progress, updates `results.txt`, snapshots state.
8. If worker dies, coordinator reassigns from latest known progress.
9. If coordinator dies, it can be restarted from the latest snapshot. The workers can then contact that coordinator.
10. On file completion, worker reports `work_completed`; coordinator marks index done.
11. When no work remains, coordinator sends `__END__`; workers exit.

