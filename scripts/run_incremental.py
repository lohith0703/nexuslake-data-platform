import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run_module(module, *args):
    result = subprocess.run(
        [sys.executable, "-m", module, *args],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )

    print(result.stdout, flush=True)

    if result.stderr:
        print(result.stderr, file=sys.stderr, flush=True)

    result.check_returncode()
    return result.stdout


def main():
    output = run_module("src.ingestion.incremental_ingestion")

    if "No new or updated orders found" in output:
        print("Incremental pipeline complete: no source changes")
        return

    match = re.search(r"Batch ID:\s*([a-f0-9]{16})", output)

    if not match:
        raise RuntimeError("Incremental extraction did not return a batch ID")

    batch_id = match.group(1)

    run_module(
        "src.transformations.incremental_silver",
        "--batch-id",
        batch_id,
    )

    print(f"Incremental batch {batch_id} processed successfully")


if __name__ == "__main__":
    main()
