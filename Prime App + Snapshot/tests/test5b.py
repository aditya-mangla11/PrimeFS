from pathlib import Path
import argparse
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


def main():
    project_root = Path(__file__).resolve().parent.parent
    p = argparse.ArgumentParser(description="Verify primes and uniqueness in results file.")
    p.add_argument("--file", type=str, default=str(project_root / "server_data" / "results.txt"), help="Path to results file (default: <project_root>/server_data/results.txt)")
    args = p.parse_args()

    path = Path(args.file)
    try:
        nums = load_results(path)
    except Exception as e:
        print("Error:", e)
        return

    # We will have to check results for Primeness and Uniqueness
    total = len(nums)
    counts = Counter(nums)
    unique = len(counts)
    duplicates = [n for n, c in counts.items() if c > 1]
    non_primes = [n for n in counts.keys() if not is_prime(n)]

    print(f"Total numbers: {total}")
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