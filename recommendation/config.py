"""Load versioned recommendation configuration without implicit overrides."""
import hashlib
import json
from pathlib import Path


DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "configs" / "recommendation.yaml"


def load_config(path=DEFAULT_CONFIG):
    import yaml

    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    if config["schema_version"] != 1 or config["clock"]["timezone"] != "UTC":
        raise ValueError("Unsupported recommendation schema or timezone")
    return config


def config_hash(config):
    payload = json.dumps(config, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()
