"""Install the built wheel in a clean environment and exercise its command."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
wheels = list((root / "dist").glob("*.whl"))
if len(wheels) != 1:
    raise SystemExit("Expected exactly one wheel; remove stale dist files first")
with tempfile.TemporaryDirectory() as directory:
    env = Path(directory) / "env"
    subprocess.run(["uv", "venv", "--python", sys.executable, str(env)], check=True)
    bindir = env / ("Scripts" if os.name == "nt" else "bin")
    python = bindir / ("python.exe" if os.name == "nt" else "python")
    command = bindir / ("agent-scheduler.exe" if os.name == "nt" else "agent-scheduler")
    subprocess.run(
        ["uv", "pip", "install", "--python", str(python), "--no-deps", str(wheels[0])], check=True
    )
    result = subprocess.run(
        [str(command), "--config", str(root / "configs/development.toml")],
        cwd=directory,
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(result.stdout)["status"] == "configuration_valid"
    assert result.stderr == ""
    for scenario, flags in [("normal", []), ("unknown", ["--unknown"])]:
        output = Path(directory) / scenario
        for arguments in (["simulate", str(output), *flags], ["validate", str(output)]):
            result = subprocess.run(
                [str(python), "-m", "agent_scheduler.measurement", *arguments],
                cwd=directory,
                capture_output=True,
                text=True,
                check=True,
            )
            assert json.loads(result.stdout)["status"] == "passed_checks"
            assert result.stderr == ""
    subprocess.run(
        [
            str(python),
            "-c",
            (
                "from importlib.resources import files; "
                "from agent_scheduler.hardware import hardware_schema; "
                "assert hardware_schema()['$defs']; "
                "assert '资源' in files('agent_scheduler.measurement')"
                ".joinpath('dashboard.html').read_text()"
            ),
        ],
        cwd=directory,
        check=True,
    )
print(
    "Wheel entry points, hardware contracts, dashboard asset and measurement schema "
    "OK outside source checkout"
)
