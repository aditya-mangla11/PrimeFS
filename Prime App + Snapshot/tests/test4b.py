from pathlib import Path
import subprocess
import time
import shutil
import os
import signal
from collections import Counter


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


def main():
    base_dir = Path(__file__).resolve().parent.parent
    # I first want to clean the workspace
    cleanup(base_dir)
    # We then will create a large dataset to ensure the test runs long enough to observe the crash and recovery
    r = subprocess.run(["python3", "datamaker.py", "--total", "1000000", "--per-file", "100000"], cwd=base_dir)
    if r.returncode != 0:
        print("Failed to generate test data")
        return

    # After that, we will start the coordinator with 2 workers in a controlled manner to simulate the crash and recovery
    print("Starting coordinator (2 workers)...")
    coord_log = open(base_dir / "coordinator_test4b.log", "wb")
    coord_proc = subprocess.Popen(["python3", "coordinator.py", "--num-workers", "2"], cwd=base_dir, stdout=coord_log, stderr=coord_log)
    time.sleep(0.5)

    # start two workers directly so we can control them
    print("Starting worker 1 and worker 2...")
    w1 = subprocess.Popen(["python3", "worker.py", "1"], cwd=base_dir)
    w2 = subprocess.Popen(["python3", "worker.py", "2"], cwd=base_dir)

    # We will let them run for a few seconds to ensure they are processing data and the coordinator has had time to snapshot at least once
    time.sleep(3.0)
    print(f"Killing worker 2 (pid {w2.pid}) to simulate crash...")
    try:
        os.kill(w2.pid, signal.SIGTERM)
    except Exception:
        pass

    # Now, we will let only one worker run for some time for coordinator to detect
    time.sleep(15.0)

    # Then, we will restart worker 2
    print("Restarting worker 2 to recover from snapshot...")
    w2 = subprocess.Popen(["python3", "worker.py", "2"], cwd=base_dir)

    # We will now wait for coordinator to exit (it should exit when done)
    try:
        print("Waiting for coordinator to finish (timeout 120s)...")
        coord_proc.wait(timeout=120)
    except subprocess.TimeoutExpired:
        print("Coordinator did not finish in time; terminating processes")
        try:
            coord_proc.terminate()
        except Exception:
            pass

    # We will also give a moment for workers to exit
    time.sleep(0.5)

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
