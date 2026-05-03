PYTHON ?= python3
WORKERS ?= 4

.PHONY: all proto install-deps run-server run-client \
	run-coordinator run-worker data clean help

all: help

proto:
	$(PYTHON) -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. fs.proto
	$(PYTHON) -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. coordinator.proto

install-deps:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install grpcio grpcio-tools

run-server:
	$(PYTHON) server.py


run-coordinator:
	$(PYTHON) coordinator.py --num-workers $(WORKERS)


run-worker:
	@echo "Starting $(WORKERS) worker(s)..."
	@i=1; \
	while [ $$i -le $(WORKERS) ]; do \
		$(PYTHON) worker.py $$i & \
		i=$$((i+1)); \
	done; \
	wait


data:
	$(PYTHON) datamaker.py --total 100000 --per-file 1000 --out-dir server_data

run-client:
	$(PYTHON) client.py

clean:
	rm -f fs_pb2.py fs_pb2_grpc.py
	rm -f coordinator_pb2.py coordinator_pb2_grpc.py
	rm -rf __pycache__
	rm -rf server_data temp_cache_files snapshots worker_cache_* coordinator_state_*.pkl *.log
help:
	@echo "Makefile targets:"
	@echo "  make proto        Generate gRPC python files from fs.proto and coordinator.proto"
	@echo "  make install-deps Install Python dependencies (grpc)"
	@echo "  make run-server   Start the gRPC server (blocks)"
	@echo "  make run-client   Run sample client script (connects to server)"
	@echo "  make clean        Remove generated files and caches"
	@echo "  make run-coordinator  Start the coordinator (blocks)"
	@echo "  make run-worker       Start N workers (set WORKERS=N)"
	@echo "  make data             Generate dataset files (runs datamaker.py)"
