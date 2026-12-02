import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEMO_DIR = ROOT / "dashboard" / "assets" / "demo"

APP_MODE = os.getenv("NEXUSLAKE_MODE", "local").strip().lower()

if APP_MODE not in {"local", "demo"}:
    raise ValueError(f"Unsupported application mode: {APP_MODE}")

IS_DEMO = APP_MODE == "demo"
