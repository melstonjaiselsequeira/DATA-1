"""YAML configuration discovery, strict Pydantic validation, and topological sorting."""

from __future__ import annotations

from collections import deque
from pathlib import Path
from typing import TypeVar

import yaml
from pydantic import BaseModel, ValidationError

from src.common.exceptions import ConfigurationError
from src.config_engine.models import BronzeConfig, GoldConfig, SilverConfig

T = TypeVar("T", bound=BaseModel)


def _load_yaml_file(path: Path) -> dict:
    if not path.exists():
        raise ConfigurationError(f"Configuration file not found: {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigurationError(f"Invalid YAML syntax in {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigurationError(
            f"Configuration file {path} must contain a YAML mapping at root level."
        )
    return raw


def _parse_model(path: Path, model_cls: type[T]) -> T:
    data = _load_yaml_file(path)
    try:
        return model_cls.model_validate(data)
    except ValidationError as exc:
        details = "; ".join(
            f"{'.'.join(str(loc) for loc in err['loc'])}: {err['msg']}"
            for err in exc.errors()
        )
        raise ConfigurationError(
            f"Validation failed for {path} ({model_cls.__name__}): {details}"
        ) from exc


def load_bronze_config(path: Path) -> BronzeConfig:
    return _parse_model(path, BronzeConfig)


def load_silver_config(path: Path) -> SilverConfig:
    return _parse_model(path, SilverConfig)


def load_gold_config(path: Path) -> GoldConfig:
    return _parse_model(path, GoldConfig)


def _iter_yaml_files(directory: Path) -> list[Path]:
    if not directory.exists():
        raise ConfigurationError(f"Configuration directory does not exist: {directory}")
    files = sorted(
        p for p in directory.iterdir() if p.is_file() and p.suffix.lower() in {".yml", ".yaml"}
    )
    if not files:
        raise ConfigurationError(f"No YAML configuration files found in: {directory}")
    return files


def _check_unique_table_names(names: list[str], layer: str) -> None:
    seen: set[str] = set()
    dupes: list[str] = []
    for name in names:
        if name in seen:
            dupes.append(name)
        seen.add(name)
    if dupes:
        raise ConfigurationError(
            f"Duplicate table_name(s) in {layer} configurations: {sorted(set(dupes))}"
        )


def load_all_bronze_configs(config_dir: Path) -> list[BronzeConfig]:
    configs = [load_bronze_config(p) for p in _iter_yaml_files(config_dir / "bronze")]
    _check_unique_table_names([c.table_name for c in configs], "bronze")
    return configs


def load_all_silver_configs(config_dir: Path) -> list[SilverConfig]:
    configs = [load_silver_config(p) for p in _iter_yaml_files(config_dir / "silver")]
    _check_unique_table_names([c.table_name for c in configs], "silver")
    return sort_silver_configs(configs)


def load_all_gold_configs(config_dir: Path) -> list[GoldConfig]:
    configs = [load_gold_config(p) for p in _iter_yaml_files(config_dir / "gold")]
    _check_unique_table_names([c.table_name for c in configs], "gold")
    return configs


def sort_silver_configs(configs: list[SilverConfig]) -> list[SilverConfig]:
    """Topologically sort Silver configs so parent tables always execute before children."""
    by_name = {c.table_name: c for c in configs}
    in_degree: dict[str, int] = {c.table_name: 0 for c in configs}
    dependents: dict[str, list[str]] = {c.table_name: [] for c in configs}

    for cfg in configs:
        deps = set(cfg.depends_on) | {rel.parent_table for rel in cfg.parent_relationships}
        deps.discard(cfg.table_name)
        for dep in deps:
            if dep not in by_name:
                raise ConfigurationError(
                    f"Silver config '{cfg.table_name}' depends on unknown Silver table '{dep}'."
                )
            dependents[dep].append(cfg.table_name)
            in_degree[cfg.table_name] += 1

    queue = deque(sorted(name for name, deg in in_degree.items() if deg == 0))
    ordered: list[SilverConfig] = []

    while queue:
        current = queue.popleft()
        ordered.append(by_name[current])
        for child in sorted(dependents[current]):
            in_degree[child] -= 1
            if in_degree[child] == 0:
                queue.append(child)

    if len(ordered) != len(configs):
        raise ConfigurationError("Circular dependency detected among Silver configurations.")
    return ordered
