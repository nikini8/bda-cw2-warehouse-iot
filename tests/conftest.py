import sys
from pathlib import Path

# Make the phase4_mlops scripts importable in the tests
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase4_mlops"))
