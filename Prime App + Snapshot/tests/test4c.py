from pathlib import Path
import subprocess
import time
import shutil
import os
import signal
from collections import Counter
import argparse


def is_prime(n):
    # Deterministic Miller-Rabin primality test method. Refernce: cp-algorithms
    if n < 2:
        return False

    d = n - 1
    s = 0
    while d % 2 == 0:
        d //= 2
        s += 1

    bases = (2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37)

    def check(a):
        x = pow(a, d, n)
        if x == 1 or x == n - 1:
            return True
        for _ in range(s - 1):
            x = (x * x) % n
            if x == n - 1:
                return True
        return False

    for a in bases:
        if n == a:
            return True
        if not check(a):
            return False
    return True


def load_results(path):
    if not path.exists():
        raise FileNotFoundError(f"{path} not found")
    nums = []
    with path.open("r", encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                nums.append(int(line))
            except ValueError:
                raise ValueError(f"Invalid integer on line {i}: {line}")
    return nums


def cleanup(base_dir):
    shutil.rmtree(base_dir / "server_data", ignore_errors=True)
    try:
        (base_dir / "results.txt").unlink(missing_ok=True)
    except Exception:
        pass
    for p in base_dir.glob("coordinator_state_*.pkl"):
        try:
            p.unlink()
        except Exception:
            pass


def terminate_process(proc):
    try:
        if proc:
            proc.terminate()
            time.sleep(0.2)
    except Exception:
        print(f"Failed to terminate process {proc.pid if proc else 'N/A'}")
        pass


def main():
    parser = argparse.ArgumentParser(description="Multiple worker failure/recovery test")
    parser.add_argument("--workers", type=int, default=5, help="Total workers to run (default: 5)")
    parser.add_argument("--kill-delay", type=float, default=3.0, help="Seconds before killing majority (default: 3)")
    parser.add_argument("--detect-wait", type=float, default=15.0, help="Seconds to wait for dead-worker detection before restart (default: 15)")
    parser.add_argument("--timeout", type=float, default=120.0, help="Coordinator wait timeout seconds (default: 120)")
    args = parser.parse_args()

    if args.workers < 3:
        # I want atleast 3 workers to test majority failure (2 out of 3 can fail, but not all)
        raise ValueError("Use at least 3 workers for a majority-failure test")

    base_dir = Path(__file__).resolve().parent.parent
    majority = (args.workers // 2) + 1 # We will terminare majority of workers to test recovery from global snapshot

    # I will first perform the cleanup 
    print("Cleaning workspace and generating data...")
    cleanup(base_dir)

    # Then, I will generate a large dataset to ensure the test runs long enough to observe the crash and recovery
    make_data = subprocess.run(["python3", "datamaker.py", "--total", "1000000", "--per-file", "100000", "--out-dir", "server_data"], cwd=base_dir)
    if make_data.returncode != 0:
        print("Failed to generate data")
        return

    # Now, I will start the coordinator with "args.workers" workers
    print(f"Starting coordinator expecting {args.workers} workers...")
    coord_log = open(base_dir / "coordinator_test4c.log", "wb")
    coord_proc = subprocess.Popen(["python3", "coordinator.py", "--num-workers", str(args.workers)], cwd=base_dir, stdout=coord_log, stderr=coord_log)
    time.sleep(0.6)

    # We will now start the workers directly so we can control them
    print(f"Starting workers: Number of Workers = {args.workers}...")
    worker_procs = {}
    for wid in range(1, args.workers + 1):
        proc = subprocess.Popen(["python3", "worker.py", str(wid)], cwd=base_dir)
        worker_procs[wid] = proc
        print(f"Started worker {wid} with pid {proc.pid}")

    # We will wait for kill delay seconds
    time.sleep(args.kill_delay)

    # Now, We will Kill majority workers
    to_kill = list(range(2, 2 + majority))
    print(f"Killing majority workers: {to_kill}")
    for wid in to_kill:
        proc = worker_procs.get(wid)
        if proc is None:
            continue
        try:
            os.kill(proc.pid, signal.SIGTERM)
        except Exception:
            print(f"Failed to kill worker {wid} with pid {proc.pid}")
            pass

    # We will again wait for some time and let coordinator detect dead workers and keep pending tasks
    print(f"Waiting {args.detect_wait}s for dead-worker detection and global snapshot updates...")
    time.sleep(args.detect_wait)

    # We will now restart the dead workers
    print("Restarting all workers to resume from snapshots...")
    for wid in range(1, args.workers + 1):
        proc = worker_procs.get(wid)
        if proc is not None and proc.poll() is None:
            continue
        new_proc = subprocess.Popen(["python3", "worker.py", str(wid)], cwd=base_dir)
        worker_procs[wid] = new_proc

    # We will now wait for coordinator to exit (it should exit when done)
    print(f"Waiting for coordinator to finish (timeout {int(args.timeout)}s)...")
    try:
        coord_proc.wait(timeout=args.timeout)
    except subprocess.TimeoutExpired:
        print("Coordinator timed out; terminating")
        terminate_process(coord_proc)

    time.sleep(0.5)

    # and stop any remaining workers
    for wid in list(worker_procs.keys()):
        terminate_process(worker_procs[wid])

    try:
        coord_log.close()
    except Exception:
        pass

    # Now, we will have to check results for Primeness and Uniqueness
    results_path = base_dir / "results.txt"
    if not results_path.exists():
        # Maybe results stored under server_data/results.txt
        alt = base_dir / "server_data" / "results.txt"
        if alt.exists():
            results_path = alt

    if not results_path.exists():
        print("results.txt not found; test failed")
        return

    nums = load_results(results_path)
    total = len(nums)
    counts = Counter(nums)
    unique = len(counts)
    duplicates = [n for n, c in counts.items() if c > 1]
    non_primes = [n for n in counts.keys() if not is_prime(n)]

    print(f"Loaded {total} numbers from {results_path}")
    print(f"Unique numbers: {unique}")
    if duplicates:
        print(f"Duplicates found ({len(duplicates)} distinct values): {duplicates}")
    else:
        print("No duplicates found")

    if non_primes:
        print(f"Non-prime values found ({len(non_primes)}): {non_primes}")
    else:
        print("All values are prime")

    if len(duplicates) > 0:
        print("FAIL: Duplicates detected in results after worker crash/restart.")
    else:
        print("PASS: No duplicates detected in results after worker crash/restart.")
        ok_unique = True
    if len(non_primes) > 0:
        print("FAIL: Non-prime values detected in results after worker crash/restart.")
    else:
        print("PASS: All values are prime in results after worker crash/restart.")
        ok_prime = True

    print("\nTest summary:")
    print(f" - All unique: {'YES' if ok_unique else 'NO'}")
    print(f" - All prime:  {'YES' if ok_prime else 'NO'}")




if __name__ == "__main__":
    main()
