"""Validate development configuration without contacting hardware."""

import argparse
import json
import tomllib
from pathlib import Path


def load_config(path: Path) -> dict:
    with path.open("rb") as stream:
        config = tomllib.load(stream)
    if config.get("schema_version") != "1.0":
        raise ValueError("Unsupported configuration schema_version")
    if config.get("mode") != "mock":
        raise ValueError("Only mock configuration validation is implemented")
    return config


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    try:
        config = load_config(args.config)
    except (OSError, ValueError) as error:
        parser.exit(2, f"Configuration error: {error}\n")
    print(json.dumps({"status": "configuration_valid", "mode": config["mode"]}))


if __name__ == "__main__":
    main()
