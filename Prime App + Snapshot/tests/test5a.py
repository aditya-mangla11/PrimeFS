import subprocess
import time
import shutil
from pathlib import Path
import matplotlib.pyplot as plt
import argparse
import os

def clean_workspace(base_dir):
    (base_dir / "server_data").mkdir(exist_ok=True)
    shutil.rmtree(base_dir / "server_data", ignore_errors=True)
    try:
        (base_dir / "results.txt").unlink(missing_ok=True)
    except Exception:
        print("Could not delete results.txt")
        pass
    for p in base_dir.glob("coordinator_state_*.pkl"):
        try:
            p.unlink()
        except Exception:
            print(f"Could not delete {p}")
            pass


def run_experiment(base_dir, workers):
    # First, I will clean the base dir
    clean_workspace(base_dir)

    # Now, I will generate the data for the experiment
    print(f"Generating data for workers={workers}...")
    r = subprocess.run(["make", "data"], cwd=base_dir)
    if r.returncode != 0:
        raise RuntimeError("make data failed")



    # Then, we will wait and give coordinator a moment to startup
    time.sleep(0.5)

    # Then, I will start the workers
    print(f"Starting {workers} worker(s)...")
    worker_processes = []
    for i in range(workers):
        p = subprocess.Popen(["python3", "worker.py", f"{i+1}"], cwd=base_dir)
        worker_processes.append(p)

    # I will also initialize the logging
    coord_log = base_dir / f"coordinator_{workers}.log"
    # Now, I will start coordinator in background, and log to file
    start = time.time()
    coord_f = open(coord_log, "wb")
    coord_proc = subprocess.Popen(["python3", "coordinator.py", "--num-workers",  f"{workers}"], cwd=base_dir, stdout=coord_f, stderr=coord_f)

    # We will now wait for the time required for the time results.txt size does not change for 3 seconds, which indicates that coordinator has finished processing and writing results.
    results_file = base_dir / "server_data/results.txt"
    last_size = -1
    stable_count = 0
    while stable_count < 5:
        if results_file.exists():
            size = results_file.stat().st_size
            if size == last_size:
                stable_count += 1
            else:
                stable_count = 0
                last_size = size
        else:
            last_size = -1
            stable_count = 0
        time.sleep(1)
    print("Results.txt has stabilized for 3 seconds, assuming coordinator has finished processing")

    # Once we have detected that results.txt has stabilized, we will kill coordinator and workers.
    try:
        coord_proc.kill()
        print(f"Killed coordinator process {coord_proc.pid}")
    except Exception:
        print(f"Could not kill coordinator process {coord_proc.pid}")
        os.exit(1)

    for p in worker_processes:
        try:
            p.kill()
            print(f"Killed worker process {p.pid}")
        except Exception:
            print(f"Could not kill worker process {p.pid}")
            os.exit(1)

    # We will now end the timer and return the elapsed time
    elapsed = time.time() - start - 5
    coord_f.close()

    # Now, we will kill the worker processes
    for p in worker_processes:
        try:
            p.kill()
            print(f"Killed worker process {p.pid}")
        except Exception:
            print(f"Could not kill worker process {p.pid}")
            pass

    print(f"Workers={workers} elapsed: {elapsed:.2f}s")
    return elapsed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=str, default="1,2,4,8", help="Comma-separated list of worker counts to test (default: 1,2,4,8)")
    parser.add_argument("--out", type=str, default="worker_scaling.png", help="Output plot file")
    args = parser.parse_args()

    base_dir = Path(__file__).resolve().parent.parent
    # We will parse the workers list from the command line argument, which is a comma-separated string of integers
    workers_list = [int(x) for x in args.workers.split(",") if x.strip()]

    # Now, we will run the experiments for each worker count and collect the times
    times = []
    for w in workers_list:
        t = run_experiment(base_dir, w)
        times.append(t)

    # Finally, we will plot the results
    plt.figure()
    plt.plot(workers_list, times, marker="o")
    plt.xlabel("Number of workers")
    plt.ylabel("Time (s)")
    plt.title("Coordinator+Workers runtime vs number of workers")
    plt.grid(True)
    out_path = base_dir / args.out
    plt.savefig(out_path)
    print(f"Saved plot to {out_path}")
    try:
        plt.show()
    except Exception:
        pass


if __name__ == "__main__":
    main()