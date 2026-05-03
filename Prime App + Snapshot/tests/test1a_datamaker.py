from pathlib import Path

file_nums = [2, 4, 5, 9, 11, 15, 17, 21, 23, 25]

out_dir = "server_data"
base_dir = Path(__file__).resolve().parent.parent
target_dir = base_dir / out_dir
target_dir.mkdir(parents=True, exist_ok=True)

file_path = target_dir / f"input_dataset_1.txt"
with file_path.open("w", encoding="utf-8") as f:
    for num in file_nums:
        f.write(f"{num}\n")

print(f"Created {len(file_nums)} files in {target_dir}.")

print("Instructions for the Test 1a Running:")
print("1. Run the server: make run-server")
print("2. Run the coordinator: make run-coordinator WORKERS=1")
print("3. Run the workers: make run-worker WORKERS=1")