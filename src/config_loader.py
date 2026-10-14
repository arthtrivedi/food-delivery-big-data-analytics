"""Central, project-relative configuration loading utilities."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SETTINGS_PATH = PROJECT_ROOT / "config" / "settings.json"


def load_settings(settings_path: Path | None = None) -> dict[str, Any]:
    """Load the committed non-secret project settings."""
    path = settings_path or DEFAULT_SETTINGS_PATH
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def project_path(relative_path: str) -> Path:
    """Resolve a configured project-relative path and reject path traversal."""
    resolved = (PROJECT_ROOT / relative_path).resolve()
    if not resolved.is_relative_to(PROJECT_ROOT):
        raise ValueError(f"Path escapes project root: {relative_path}")
    return resolved


def configured_path(settings: dict[str, Any], key: str) -> Path:
    """Resolve a named path from the settings file."""
    return project_path(settings["paths"][key])
