import os
import runpy
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT))
os.environ["NEXUSLAKE_MODE"] = "demo"

runpy.run_path(
    str(ROOT / "dashboard" / "app.py"),
    run_name="__main__",
)
