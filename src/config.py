from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parent.parent

# load the config file
def load():
    with open(ROOT / "config.yaml", "r") as f:
        cfg = yaml.safe_load(f)
    # convert the raw_path and mart_path to Path objects
    cfg["raw_path"] = ROOT / cfg["raw_path"]
    cfg["mart_path"] = ROOT / cfg["mart_path"]
    return cfg