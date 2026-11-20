"""Reject architecture graphics, original documents and private artifacts."""

import subprocess
from pathlib import PurePosixPath

tracked = subprocess.check_output(["git", "ls-files", "-z"]).decode().split("\0")
forbidden_dirs = {"local-only", "diagrams", "models", "runs", "artifacts", ".venv"}
forbidden_suffixes = {".docx", ".pdf", ".drawio", ".puml", ".plantuml", ".mmd"}
violations = []
for name in filter(None, tracked):
    path = PurePosixPath(name)
    if (
        forbidden_dirs.intersection(path.parts)
        or path.suffix.lower() in forbidden_suffixes
        or path.name == ".env"
        or (path.name.startswith(".env.") and path.name != ".env.example")
        or name.startswith("configs/local/")
    ):
        violations.append(name)
if violations:
    raise SystemExit("Files must remain outside the repository: " + ", ".join(violations))
print("Repository boundaries OK; reviewers must also check embedded images and secrets.")
