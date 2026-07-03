from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "dados"
DELIVERIES = ROOT / "entregas"


def require_file(path: Path) -> Path:
    assert path.exists(), f"Missing expected file: {path}"
    return path
