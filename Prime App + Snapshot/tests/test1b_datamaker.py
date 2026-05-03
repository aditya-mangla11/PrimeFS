from pathlib import Path

files = {1: [2, 3, 4, 5, 6, 7, 11, 13, 17, 19, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80], 2: [3, 5, 8, 9, 10, 13, 17, 19, 23, 29, 83, 84, 85, 86, 87, 88, 89, 90], 3: [2, 19, 23, 24, 25, 29, 31, 32, 37, 41, 97, 98, 99, 100, 101, 102, 103, 104]}

out_dir = "server_data"
base_dir = Path(__file__).resolve().parent.parent
target_dir = base_dir / out_dir
target_dir.mkdir(parents=True, exist_ok=True)

for idx in sorted(files.keys()):
    file_path = target_dir / f"input_dataset_{idx}.txt"
    with file_path.open("w", encoding="utf-8") as f:
        for num in files[idx]:
            f.write(f"{num}\n")

print(f"Created {len(files)} files in {target_dir}.")

print("Instructions for the Test 1b Running:")
print("1. Run the server: make run-server")
print("2. Run the coordinator: make run-coordinator WORKERS=3")
print("3. Run the workers: make run-worker WORKERS=3")
