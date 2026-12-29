"""Check tracked paths; allow only the reviewed architecture assets."""

import subprocess
from pathlib import PurePosixPath

FORBIDDEN_DIRS = {"local-only", "diagrams", "models", "runs", "artifacts", ".venv"}
FORBIDDEN_SUFFIXES = {
    ".docx",
    ".pdf",
    ".drawio",
    ".puml",
    ".plantuml",
    ".mmd",
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".svg",
    ".webp",
    ".excalidraw",
}


def forbidden(name: str) -> bool:
    if name in {
        "docs/assets/architecture.svg",
        "docs/assets/architecture.puml",
        "docs/assets/agent-interface.svg",
        "docs/assets/agent-interface.puml",
    }:
        return False
    path = PurePosixPath(name)
    return bool(
        FORBIDDEN_DIRS.intersection(part.lower() for part in path.parts)
        or path.suffix.lower() in FORBIDDEN_SUFFIXES
        or path.name == ".env"
        or (path.name.startswith(".env.") and path.name != ".env.example")
        or name.startswith("configs/local/")
    )


def main() -> None:
    tracked = subprocess.check_output(["git", "ls-files", "-z"]).decode().split("\0")
    violations = [name for name in tracked if name and forbidden(name)]
    if violations:
        raise SystemExit("Files must remain outside Git: " + ", ".join(violations))
    print("Repository paths OK; review text for embedded diagrams and credentials.")


if __name__ == "__main__":
    main()
