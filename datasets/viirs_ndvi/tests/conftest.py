import sys
from pathlib import Path

# the flow's modules (grid, tiles, ...) sit one level up
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
