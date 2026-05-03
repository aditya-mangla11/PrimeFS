import grpc
from concurrent import futures
import threading
import time
import json
import os
from pathlib import Path
import pickle
from datetime import datetime
from client_stub import PrimeFSClientStub
import argparse
import sys
import signal

PORT = 50052
SERVER_DATA_DIR = Path(__file__).resolve().parent / "server_data"
RESULTS_FILE = "results.txt"
SNAPSHOT_DIR = Path(__file__).resolve().parent
WORKER_DEATH_THRESHOLD = 5 # Number of snapshot intervals to consider a worker dead
MAX_NUM_FILES = 10**6 # safety cap to prevent infinite loops in _find_next_available
MAX_READ_LENGTH = 10_000_000 # max bytes to read from results file to prevent memory issues. if results exceed this, we will read partial and still attempt to update with union of existing and new primes, but some old primes may be missed in the worst case

def json_deserializer(x):
    if not x:
        return {}
    return json.loads(x.decode("utf-8"))


def json_serializer(obj):
    return json.dumps(obj).encode("utf-8")


class CoordinatorServicer:
    # We will first initialize a coordinator class that maintains the state of the system, 
    # including which files have been processed, which workers are assigned to which files, and the results collected so far.
    def __init__(self, num_workers=4):
        self.num_workers = num_workers
        self.lock = threading.Lock()
        self.fs_client = PrimeFSClientStub()
        self.next_index = 1 # This is the next index of the fresh file to assign. we will increment this as we assign new files. 
        self.processed_indices = set() # Here we will track the indices of files that have been fully processed and completed by workers. 
        self.assigned = {}  # We will store worker_id -> filename
        self.worker_states = {}  # We will store worker_id -> state dict
        self.terminate_initiated = False

        # We will also init the snapshot and dead-worker detection settings
        self.snapshot_interval = 2  # seconds per cycle
        # pending resumes: filename -> (resume_from, primes) tuple; this will store the progress of files being processed by workers that are detected as dead, so we can prioritize reassigning them to other workers
        self.pending_resumes = {}
        # track workers already declared dead to avoid repeated handling
        self.dead_workers = set()

        # Now, we will start snapshot thread as a background thread
        self._stop = False
        self.snapshot_thread = threading.Thread(target=self._snapshot_loop, daemon=True)
        self.snapshot_thread.start()

    def _snapshot_loop(self):
        while not self._stop:
            time.sleep(self.snapshot_interval)
            # We will first save the snapshot, and 
            # then update results via PrimeFS close semantics, 
            # and remove old snapshots
            new_path = self.save_snapshot()
            # Now, we will update results file (this will open, write and close via PrimeFS client)
            with self.lock:
                self._update_results_file_locked()
            # Now, we will remove older snapshots, and keep only the newest based on modification time. 
            # We will keep the newest one in case we need to resume again, but we will remove older ones to save space.
            try:
                snaps = sorted(SNAPSHOT_DIR.glob("coordinator_state_*.pkl"), key=lambda p: p.stat().st_mtime)
                if snaps:
                    for s in snaps[:-1]:
                        try:
                            s.unlink()
                        except Exception:
                            pass
            except Exception:
                pass

            # If we have no more files, we will initiate termination sequence
            try:
                # first, I check for dead workers and reassign their work
                try:
                    self._check_dead_workers()
                except Exception:
                    pass

                if self._check_termination():
                    if not self.terminate_initiated:
                        print("NO MORE FILES FOUND")
                    self.terminate_initiated = True
            except Exception:
                pass

    def stop(self):
        # We will set the stop flag to end the snapshot loop and join the thread to clean up before exiting.
        self._stop = True
        self.snapshot_thread.join(timeout=1)

    def save_snapshot(self):
        # Here, we will save the coordinator's state to a .pkl file in the snapshot directory.
        with self.lock:
            data = {"timestamp": time.time(), "next_index": self.next_index, "processed_indices": list(self.processed_indices), "assigned": dict(self.assigned), "worker_states": dict(self.worker_states), "pending_resumes": dict(self.pending_resumes)}
        fname = SNAPSHOT_DIR / f"coordinator_state_{int(time.time())}.pkl"
        # We will dump this to pkl file
        try:
            with open(fname, "wb") as f:
                pickle.dump(data, f)
            return fname
        except Exception as e:
            print("Failed to save snapshot:", e)
            return None

    def load_snapshot(self, path):
        # We should also load the snapshot and restore the state.
        with open(path, "rb") as f:
            data = pickle.load(f)
        with self.lock:
            self.next_index = data.get("next_index", 1)
            self.processed_indices = set(data.get("processed_indices", []))
            self.assigned = data.get("assigned", {})
            self.worker_states = data.get("worker_states", {})
            self.pending_resumes = data.get("pending_resumes", {})
        print(f"Loaded snapshot from {path}")

    def _find_next_available(self):
        # find next file index that exists and is not processed or assigned
        while True:
            candidate = f"input_dataset_{self.next_index}.txt"
            path = SERVER_DATA_DIR / candidate
            if not path.exists():
                # advance pointer and continue; if file missing, move on
                self.next_index += 1
                # If next_index gets too large, we return None
                if self.next_index > MAX_NUM_FILES:
                    return (None, 0)
                continue
            idx = self.next_index
            if idx in self.processed_indices or any(v == candidate for v in self.assigned.values()):
                self.next_index += 1
                continue
            # reserve a fresh file; pending-resume files are handled with priority in heartbeat path
            self.assigned_candidate = candidate
            return (candidate, 0)
        return (None, 0)

    def _check_termination(self):
        # We check for termination also when there are no fresh files left to assign. 
        files = []
        try:
            for p in SERVER_DATA_DIR.glob("input_dataset_*.txt"):
                name = p.name
                try:
                    idx = int(name.split("_")[-1].split(".")[0])
                    files.append(idx)
                except Exception:
                    pass
        except Exception:
            files = []

        remaining = set(files) - set(self.processed_indices)
        # also remove those currently assigned
        for v in self.assigned.values():
            try:
                idx = int(v.split("_")[-1].split(".")[0])
                if idx in remaining:
                    remaining.discard(idx)
            except Exception:
                pass

        return len(remaining) == 0 and len(self.assigned) == 0 and len(self.pending_resumes) == 0

    def _check_dead_workers(self):
        now = time.time()
        threshold = self.snapshot_interval * WORKER_DEATH_THRESHOLD
        dead = []
        # We will scan through all the workers and check their last seen time. 
        # If it exceeds the threshold, we will consider them dead and reassign their work.
        with self.lock:
            for wid, state in list(self.worker_states.items()):
                last = state.get("last_seen", 0)
                if now - last > threshold:
                    if wid in self.dead_workers:
                        continue
                    self.dead_workers.add(wid)
                    dead.append((wid, state))

            for wid, state in dead:
                # For the dead workers, we will get their filename and state.
                try:
                    fname = state.get("current_file")
                    resume = int(state.get("processed_count", 0))
                    primes = state.get("primes", [])
                    if fname:
                        # We will only reassign if file not already marked processed
                        try:
                            idx = int(fname.split("_")[-1].split(".")[0])
                            if idx not in self.processed_indices:
                                existing = self.pending_resumes.get(fname)
                                if existing is None or resume > existing[0]:
                                    self.pending_resumes[fname] = (resume, primes)
                                # We then remove any stale existing assignment mapping to this file
                                for w, v in list(self.assigned.items()):
                                    if v == fname:
                                        self.assigned.pop(w, None)
                        except Exception:
                            # if parsing fails, still record pending resume and restart from 0, but we won't be able to prioritize based on index
                            existing = self.pending_resumes.get(fname)
                            if existing is None or resume > existing[0]:
                                resume = 0
                                primes = []
                                print(f"Warning: failed to parse index from filename {fname} for dead worker {wid}; will reassign with resume 0 and no primes")
                                self.pending_resumes[fname] = (resume, primes)
                    # We also remove worker state so it won't be considered again
                    try:
                        self.worker_states.pop(wid, None)
                    except Exception:
                        pass
                    print(f"Detected dead worker {wid}, reassigned {fname} with resume {self.pending_resumes.get(fname)}")
                except Exception:
                    pass

    def handle_heartbeat(self, request_dict):
        # Now, we will handle heartbeats from workers. 
        # This is the main logic where we will update worker states, check for completed work, assign new work, and return the assignment to the worker.
        # We get the request_dict which contains worker_id, current_file, processed_count, primes (list), is_idle, work_completed
        worker_id = request_dict.get("worker_id")
        print(f"Received heartbeat from worker {worker_id}: {request_dict}")

        # if termination is already initiated, I immediately tell worker to end
        if self.terminate_initiated:
            return {"assign_filename": "__END__", "resume_from": 0, "primes": []}

        with self.lock:
            # We now will update worker state in our coordinator state
            # We will first store pid if present
            pid = None
            try:
                pid = int(request_dict.get("pid")) if request_dict.get("pid") else None
            except Exception:
                pid = None

            # Now, we will store the worker state including pid, current file, processed count, primes, and last seen time. 
            # This will help us track progress and detect dead workers.
            self.worker_states[worker_id] = {"pid": pid, "current_file": request_dict.get("current_file"), "processed_count": int(request_dict.get("processed_count", 0)), "primes": list(map(int, request_dict.get("primes", []))), "last_seen": time.time()}
            
            # We also want to do debug print for progress
            wf = request_dict.get("current_file") or "<idle>"
            primes_len = len(request_dict.get("primes", [])) if request_dict.get("primes") is not None else 0
            print(f"Heartbeat from {worker_id}: file {wf}, processed {request_dict.get('processed_count',0)}, primes {primes_len}")

            # Now, if any worker reports work_completed, we mark file processed and remove assignment
            if request_dict.get("work_completed"):
                fname = request_dict.get("current_file")
                if fname:
                    # We will extract the index and mark that as completed 
                    try:
                        idx = int(fname.split("_")[-1].split(".")[0])
                        self.processed_indices.add(idx)
                    except Exception:
                        print(f"Warning: failed to parse index from filename {fname} for completed work from worker {worker_id}; marking as processed without index")
                        pass
                    # Now, we remove assignment
                    self.assigned.pop(worker_id, None)

                    # Also, if completed, any pending resumes for this file is no longer needed
                    try:
                        self.pending_resumes.pop(fname, None)
                    except Exception:
                        pass

            # Now, we will update results file with union of primes seen so far
            self._update_results_file_locked()

            assign_filename = ""
            resume_from = 0
            primes = []

            # If any worker is idle, we try to assign new work
            if request_dict.get("is_idle"):
                candidate = None
                # Priority 1 is given to assigning pending work recovered from dead workers
                if self.pending_resumes:
                    pending_items = []
                    for fname, resume_and_primes in self.pending_resumes.items():
                        try:
                            idx = int(fname.split("_")[-1].split(".")[0])
                        except Exception:
                            idx = float("inf")
                            print(f"Warning: failed to parse index from pending resume filename {fname}; will deprioritize in assignment")
                        pending_items.append((idx, fname, resume_and_primes))
                    # We will prioritize pending resumes based on index order, so that we attempt to complete lower-index files first. 
                    # If index parsing fails, those files will be deprioritized but still considered.
                    pending_items.sort(key=lambda x: x[0])

                    for idx, fname, resume_and_primes in pending_items:
                        # Now, we will check if this pending file is already processed. if so, we skip. 
                        if idx in self.processed_indices:
                            self.pending_resumes.pop(fname, None)
                            continue
                        # If not, we will check if it's already assigned to another "alive" worker; if so, we skip. 
                        if any(v == fname for v in self.assigned.values()):
                            continue
                        # Otherwise, this is a good candidate for assignment to the idle worker.
                        candidate = fname
                        resume_from, primes = resume_and_primes
                        self.pending_resumes.pop(fname, None)
                        break

                if candidate:
                    assign_filename = candidate
                    self.assigned[worker_id] = candidate
                    print(f"Assigning pending file {candidate} to worker {worker_id} (resume {resume_from} with {len(primes)} primes)")
                else:
                    # Then, we give Priority 2 to assigning new work using next_index
                    candidate, resume = self._find_next_available()
                    if candidate:
                        assign_filename = candidate
                        resume_from = resume
                        primes = []
                        self.assigned[worker_id] = candidate
                        print(f"Giving file name {candidate} to worker {worker_id} (resume {resume_from} with {len(primes)} primes)")
                        self.next_index += 1
                    else:
                        # No candidate is found if truly no remaining files are there. 
                        # So, I signal end to worker
                        if self._check_termination():
                            print("Assigning end signal to worker as no more files found")
                            assign_filename = "__END__"

                            # We initiate termination and attempt to kill workers strictly
                            if not self.terminate_initiated:
                                print("NO MORE FILES FOUND")
                            self.terminate_initiated = True

                            # I want to give time for workers to exit
                            time.sleep(self.snapshot_interval)

                        else:
                            assign_filename = ""
                            print(f"ASSIGN NO FILE TO WORKER {worker_id} AS NO AVAILABLE FILES TO ASSIGN, BUT TERMINATION CONDITIONS NOT MET")
            else:
                # If a worker is busy, I do nothing
                pass
        

        print(f"Responding to worker {worker_id} with assignment {assign_filename}, resume_from {resume_from}, primes {len(primes)}")
        return {"assign_filename": assign_filename, "resume_from": resume_from, "primes": primes}

    def _update_results_file_locked(self):
        # Now, I will gather all primes from worker_states
        primes_set = set()
        for s in self.worker_states.values():
            primes_set.update(s.get("primes", []))


        try:
            # Then, I want to write unique sorted primes via PrimeFS client
            # If the results file doesn't exist, I create if missing
            try:
                # I first test version to see if file exists
                print(f"Testing existence of results file {RESULTS_FILE} on PrimeFS...")
                self.fs_client.test_version_number(RESULTS_FILE)
            except Exception:
                try:
                    self.fs_client.create(RESULTS_FILE)
                    print(f"Created results file {RESULTS_FILE} on PrimeFS")
                except Exception as e:
                    print("Failed to create results.txt on PrimeFS:", e)

            # Now, I will read the existing primes by a read handle
            existing = set()
            try:
                rhandle = self.fs_client.open(RESULTS_FILE, mode="r")
                try:
                    data = self.fs_client.read(rhandle, 0, MAX_READ_LENGTH)
                    if data:
                        try:
                            text = data.decode("utf-8")
                        except Exception:
                            text = str(data)
                        for line in text.splitlines():
                            line = line.strip()
                            if line:
                                try:
                                    existing.add(int(line))
                                except Exception:
                                    print(f"Warning: failed to parse integer from line in results file: {line}")
                                    pass
                except Exception as e:
                    print("Failed to read existing results from results.txt via PrimeFS client:", e)
                    pass
                try:
                    self.fs_client.close(rhandle)
                except Exception as e:
                    print("Failed to close read handle for results.txt via PrimeFS client:", e)
                    pass
            except Exception as e:
                print("Failed to open results.txt for reading via PrimeFS client:", e)
                existing = set()

            # We take the union of existing and current worker primes
            union = existing.union(primes_set)
            added = len(union) - len(existing)

            # Now, I want to open for write and replace contents; update happens on close
            handle = self.fs_client.open(RESULTS_FILE, mode="w")
            content = "\n".join(str(p) for p in sorted(union)) + ("\n" if union else "")
            try:
                self.fs_client.write(handle, 0, content)
            except Exception as e:
                print("Failed to write updated results to results.txt via PrimeFS client:", e)
                pass
            try:
                self.fs_client.close(handle)
            except Exception as e:
                print("Failed to close results.txt via PrimeFS client:", e)

            # Now, we will print the debug info
            try:
                print(f"added and committed {added} to results.txt")
                # Now, we try to report size of cached file
                cache_info = self.fs_client.cache_metadata.get(RESULTS_FILE)
                if cache_info:
                    path = cache_info.get("path")
                    try:
                        size = os.path.getsize(path)
                        print(f"results.txt size {size} bytes")
                    except Exception as e:
                        print("Failed to get size of cached results.txt:", e)
            except Exception as e:
                print("Failed to print debug info for results.txt:", e)
        except Exception as e:
            print("Failed updating results file via PrimeFS client:", e)




def serve():
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", type=str, default=None, help="Path to snapshot .pkl to resume from")
    parser.add_argument("--num-workers", type=int, default=4, help="Number of workers to expect (default: 4)")
    args = parser.parse_args()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))

    servicer = CoordinatorServicer()
    if args.snapshot:
        try:
            servicer.load_snapshot(args.snapshot)
        except Exception as e:
            print(f"Failed loading snapshot {args.snapshot}: {e}")

    if args.num_workers:
        servicer.num_workers = args.num_workers

    # We create generic handler for the Heartbeat method
    # We first create a unary unary rpc method handler
    method_heartbeat = grpc.unary_unary_rpc_method_handler(lambda request, context: json_serializer(servicer.handle_heartbeat(request)), request_deserializer=json_deserializer, response_serializer=lambda x: x)
    # Then, we create a generic handler for the coordinator service and add the heartbeat method handler to it
    generic_handler = grpc.method_handlers_generic_handler("coordinator.Coordinator", {"Heartbeat": method_heartbeat})
    server.add_generic_rpc_handlers((generic_handler,))
    server.add_insecure_port(f"[::]:{PORT}")

    # Now, we start the server.
    server.start()
    print(f"Coordinator listening on port {PORT}...")

    try:
        while True:
            time.sleep(1)
            # if termination was initiated, shut down coordinator after allowing workers to receive end signal
            if servicer.terminate_initiated:
                print("Coordinator terminating now.")
                # give workers a moment to receive the end signal
                time.sleep(servicer.snapshot_interval)
                servicer.stop()
                server.stop(0)
                print("Coordinator exiting.")
                sys.exit(0)

    except KeyboardInterrupt:
        print("Shutting down...")
        servicer.stop()
        server.stop(0)


if __name__ == "__main__":
    serve()
