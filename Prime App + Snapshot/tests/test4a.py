print("Instructions for the Test 4a Running:")
print("1. Run the server: make run-server")
print("2. Generate test data: make data")
print("3. Run the coordinator: make run-coordinator WORKERS=4")
print("4. Run the workers: make run-worker WORKERS=4")

print("After some 4-5s, kill the coordinator")

print("Again start the coordinator: python3 coordinator.py --num-workers 4 --snapshot coordinator_state_(Some Timestamp).pkl")
