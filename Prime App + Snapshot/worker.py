import grpc
import time
import json
import threading
import uuid
import sys
import os

from client_stub import PrimeFSClientStub

COORDINATOR_ADDR = "localhost:50052"
HEARTBEAT_RATE = 1.0  # seconds
MRP_THRESHOLD = 10**6  # above this, I want to use Miller-Rabin primality test instead of simple sieve

def json_serializer(obj): 
    return json.dumps(obj).encode("utf-8")

def json_deserializer(x):
    if not x:
        return {}
    return json.loads(x.decode("utf-8"))


class Worker:
    # I will first create a worker class that maintains its state and communicates with the coordinator via gRPC heartbeats.
    # The worker will process files assigned by the coordinator, read numbers, check for primes, and report results back in the heartbeat.
    def __init__(self, worker_id=None,):
        # We should have a unique ID, a PrimeFS client instance, and state variables for current file, progress, and results.
        self.worker_id = worker_id or str(uuid.uuid4())
        self.client = PrimeFSClientStub()
        self.current_file = ""
        self.processed_count = 0
        self.primes = set()
        self.work_completed = False
        self.completed_file = None
        self.lock = threading.Lock()
        self.stop_event = threading.Event()

        # Then, we will create a gRPC channel to the coordinator and prepare for sending heartbeats. 
        # We will use a generic unary_unary call to send JSON serialised data.
        self.channel = grpc.insecure_channel(COORDINATOR_ADDR)
        self.stub = self.channel

    def start(self):
        # We will start a background thread for sending heartbeats to the coordinator at regular intervals. 
        # Our main thread will handle file processing when assigned.
        self.heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
        self.heartbeat_thread.start()
        try:
            while not self.stop_event.is_set():
                time.sleep(HEARTBEAT_RATE * 0.1)  # main loop sleeps briefly to reduce CPU usage
                # If assigned a file, process it
                with self.lock:
                    fname = self.current_file
                if fname:
                    self._process_file(fname)
                    # after processing, we do not immediately clear. heartbeat will notify coordinator and then we clear

        except KeyboardInterrupt:
            self.stop_event.set()

    def _process_file(self, fname):
        # We will process the fname file. So, first we open via PrimeFS client
        try:
            handle = self.client.open(fname, mode="r")
        except Exception as e:
            print("Failed to open file via PrimeFS:", e)
            return

        # Then, we get cached path from active_handles
        handle_info = self.client.active_handles.get(handle)
        if not handle_info:
            print("No active handle info")
            return
        path = handle_info["path"]

        # After this, we read lines
        try:
            with open(path, "r") as f:
                lines = [l.strip() for l in f.readlines() if l.strip()]
        except Exception as e:
            print("Failed reading cached file:", e)
            return

        # Then, we start processing lines and also update progress and primes found. 
        # We will yield periodically to allow heartbeats to be sent.
        with self.lock:
            start_from = int(self.processed_count)

        for idx, line in enumerate(lines[start_from:], start=start_from):
            n = int(line)
            if self._is_prime(n):
                with self.lock:
                    self.primes.add(n)
            with self.lock:
                self.processed_count = idx + 1
            time.sleep(0)  # yield to heartbeat thread

        # Once done, we will close handle
        try:
            self.client.close(handle)
        except Exception:
            print("Failed to close handle")
            pass

        # Then, we mark completion and print summary
        with self.lock:
            self.work_completed = True
            self.completed_file = fname
            completed_count = len(self.primes)
        print(f"Worker {self.worker_id} completed file {fname} with {completed_count} prime numbers")

    def _is_prime_sieve(self, n):
        if n < 2:
            return False
        if n % 2 == 0:
            return n == 2
        r = int(n ** 0.5)
        f = 3
        while f <= r:
            if n % f == 0:
                return False
            f += 2
        return True
    
    def _is_prime_mrp(self, n):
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

    def _is_prime(self, n):
        # For performance, we can use the sieve method for small numbers and Miller-Rabin for larger ones.
        if n < MRP_THRESHOLD:
            return self._is_prime_sieve(n)
        else:
            return self._is_prime_mrp(n)

    def _send_heartbeat(self):
        # We will compose a heartbeat message as a Dict containing worker_id, current_file, progress, primes found, and completion status.
        with self.lock:
            current_file = self.current_file
            processed_count = int(self.processed_count)
            primes = list(self.primes)
            work_completed = bool(self.work_completed)
            is_idle = ((current_file == "") or work_completed)

        request = {
            "worker_id": self.worker_id,
            "pid": os.getpid(),
            "current_file": current_file,
            "processed_count": processed_count,
            "primes": primes,
            "is_idle": is_idle,
            "work_completed": work_completed
        }
        try:
            # Now, I want to send this heartbeat to the coordinator and wait for a response. 
            # The response may contain a new file assignment or an end signal.
            # I will send the heartbeat using the generic unary_unary call on the gRPC channel, with JSON serialization. 
            # I will also set a timeout to avoid hanging if coordinator is down.
            method = "/coordinator.Coordinator/Heartbeat"
            unary = self.channel.unary_unary(method, request_serializer=json_serializer, response_deserializer=json_deserializer)
            resp = unary(request, timeout=10)
            return resp
        except grpc.RpcError as e:
            # If the RPC failed due to a deadline (timeout), exit the worker immediately.
            try:
                code = e.code()
            except Exception:
                code = None
            if code == grpc.StatusCode.DEADLINE_EXCEEDED:
                print(f"Heartbeat timed out (deadline exceeded). Worker {self.worker_id} exiting")
                try:
                    os._exit(1)
                finally:
                    os.kill(os.getpid(), 9)
            # For other RPC errors (coordinator down/unavailable), return an empty assignment and retry later.
            print("Heartbeat RPC error:", e)
            return {"assign_filename": "", "resume_from": 0, "primes": []}
        except Exception as e:
            # Non-gRPC errors: log and retry next heartbeat.
            print("Heartbeat send failed:", e)
            return {"assign_filename": "", "resume_from": 0, "primes": []}

    def _heartbeat_loop(self):
        # We will continuously send heartbeats at the defined interval. 
        # If we receive a new file assignment, we will update our state to start processing that file.
        # If receive stop event, we will break the loop and exit.
        if self.stop_event.is_set():
            print(f"Worker {self.worker_id} stopping heartbeat loop and Killing itself")
            return
        while not self.stop_event.is_set():
            # We will send heartbeat and check for assignment
            resp = self._send_heartbeat()
            # We will check if we got an assignment. If so, we will update our current file and reset progress.
            assign = resp.get("assign_filename") if resp else ""
            resume_from = resp.get("resume_from", 0) if resp else 0
            primes = resp.get("primes", []) if resp else []
            if assign:
                # If we get a termination signal from coordinator, we will exit immediately. 
                # This is to ensure we do not continue processing if coordinator has decided to stop us.
                if assign == "__END__":
                    self.stop_event.set()
                    print(f"Worker {self.worker_id} received end-of-work signal, exiting")
                    try:
                        os._exit(0)
                        # Also kill itself
                        os.kill(os.getpid(), 9)
                    finally:
                        break
                # Otherwise, given that a new assignment is not empty
                # We will update our state to start processing the new file
                # and if it was in the middle of processing a previous file
                # we will just restart from the resume point.
                with self.lock:
                    print(f"Worker {self.worker_id} received assignment for file {assign} with resume_from {resume_from} and primes {primes}")
                    self.current_file = assign
                    self.processed_count = resume_from
                    self.primes = set(primes)
                    self.work_completed = False
                    self.completed_file = None
                print(f"Worker {self.worker_id} received file {assign}")
            else:
                # if we had just completed work and no new assignment, clear local state
                with self.lock:
                    if self.work_completed:
                        # we've already printed completion in _process_file. now we will clear state
                        self.current_file = ""
                        self.processed_count = 0
                        self.primes = set()
                        self.work_completed = False
                        self.completed_file = None
            time.sleep(HEARTBEAT_RATE)


if __name__ == "__main__":
    wid = None
    if len(sys.argv) > 1:
        wid = sys.argv[1]
    w = Worker(worker_id=wid)
    print("Worker starting with id", w.worker_id)
    w.start()
