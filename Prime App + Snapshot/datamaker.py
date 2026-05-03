#!/usr/bin/env python3
"""Generate server input dataset files with random 4-digit numbers."""

from pathlib import Path
import random
import argparse


def make_dataset(total_numbers: int = 20000, numbers_per_file: int = 100, out_dir: str = "server_data") -> None:
    if total_numbers <= 0:
        raise ValueError("total_numbers must be > 0")
    if numbers_per_file <= 0:
        raise ValueError("numbers_per_file must be > 0")
    if total_numbers % numbers_per_file != 0:
        raise ValueError("total_numbers must be divisible by numbers_per_file")

    base_dir = Path(__file__).resolve().parent
    target_dir = base_dir / out_dir
    target_dir.mkdir(parents=True, exist_ok=True)

    total_files = total_numbers // numbers_per_file

    for i in range(1, total_files + 1):
        file_path = target_dir / f"input_dataset_{i}.txt"
        with file_path.open("w", encoding="utf-8") as f:
            for _ in range(numbers_per_file):
                f.write(f"{random.randint(1000, 9999)}\n")

    print(
        f"Created {total_files} files in {target_dir} "
        f"with {numbers_per_file} random 4-digit numbers each."
    )


def parse_args():
    p = argparse.ArgumentParser(description="Generate server input dataset files with random 4-digit numbers.")
    p.add_argument("--total", type=int, default=20000, help="Total numbers to generate (default: 20000)")
    p.add_argument("--per-file", type=int, default=100, help="Numbers per file (default: 100)")
    p.add_argument("--out-dir", type=str, default="server_data", help="Output directory under the script folder")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    make_dataset(total_numbers=args.total, numbers_per_file=args.per_file, out_dir=args.out_dir)
