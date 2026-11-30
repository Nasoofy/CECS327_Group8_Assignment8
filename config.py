"""Loads config.json and the database URLs from the environment (.env)."""
import json
import os
from pathlib import Path

from timeutil import UTC, parse_iso

try:  # optional: python-dotenv
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


def load_config(path=None) -> dict:
    path = path or os.environ.get("IOT_CONFIG", "config.json")
    cfg = json.loads(Path(path).read_text())
    cfg["sharing_start_utc"] = parse_iso(cfg["sharing_start"]).astimezone(UTC)
    return cfg


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Missing environment variable {name}. Copy .env.example to .env and fill it in.")
    return value
