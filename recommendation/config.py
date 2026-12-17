"""Load versioned recommendation configuration without implicit overrides."""
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import quote


DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "configs" / "recommendation.yaml"


def kafka_bootstrap():
    """Kafka address for the Python recommendation code.

    ECOMMERCE_BOOTSTRAP_SERVERS is the name shared with the scripts and
    .env.example. KAFKA_BOOTSTRAP_SERVERS is still honoured so that setups
    written before the names were unified keep working.
    """
    return (os.environ.get("ECOMMERCE_BOOTSTRAP_SERVERS")
            or os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
            or "localhost:9092")


def postgres_dsn():
    """PostgreSQL DSN for the host-side recommendation code.

    RECO_POSTGRES_DSN wins when set. Otherwise the DSN is built for the Compose
    database, taking the password from ECOMMERCE_POSTGRES_PASSWORD and the host
    port from ECOMMERCE_POSTGRES_PORT (default 5433) so each is defined once.
    """
    explicit = os.environ.get("RECO_POSTGRES_DSN")
    if explicit:
        return explicit
    password = os.environ.get("ECOMMERCE_POSTGRES_PASSWORD", "ecommerce_dev_password")
    port = int(os.environ.get("ECOMMERCE_POSTGRES_PORT", "5433"))
    return f"postgresql://ecommerce:{quote(password, safe='')}@localhost:{port}/ecommerce"


def load_config(path=DEFAULT_CONFIG):
    import yaml

    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    if config["schema_version"] != 1 or config["clock"]["timezone"] != "UTC":
        raise ValueError("Unsupported recommendation schema or timezone")
    if os.environ.get("RECO_SEMANTIC_ENABLED") == "1":
        config["candidates"]["semantic_enabled"] = True
        snapshot = os.environ.get("RECO_SEMANTIC_SNAPSHOT", "")
        version = Path(snapshot).stem.rsplit("-", 1)[-1]
        if not snapshot or len(version) != 16 or any(ch not in "0123456789abcdef" for ch in version):
            raise ValueError("RECO_SEMANTIC_SNAPSHOT must point to a versioned semantic snapshot")
        config["candidates"]["semantic_index_version"] = version
    return config


def config_hash(config):
    payload = json.dumps(config, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()
