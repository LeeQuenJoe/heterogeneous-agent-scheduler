"""Standalone isolated worker for admitted CPU workloads."""

import hashlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import cast


def parse_document(text: str) -> dict[str, object]:
    if not text.strip() or len(text.encode()) > 12000:
        raise ValueError("expected a nonempty UTF-8 document up to 12000 bytes")
    ends: list[int] = []
    start = 0
    while start < len(text):
        end = min(start + 480, len(text))
        if end < len(text):
            for delimiter in ("\n\n", "\n", "。", ". ", " "):
                stop = text.rfind(delimiter, start + 180, end)
                if stop >= 0:
                    end = stop + len(delimiter)
                    break
        ends.append(end)
        start = end
    if len(ends) > 8:
        raise ValueError("document exceeds one reduction level")
    return dict(ends=ends, sha256=hashlib.sha256(text.encode()).hexdigest())


def related_passages(text: str, ends: list[int], corpus: str) -> list[dict[str, object]]:
    """Find the best contiguous text matches outside the source documents."""
    import re
    from difflib import SequenceMatcher

    def normalize(s: str) -> str:
        return re.sub(r"[^a-z0-9\u4e00-\u9fff]+", "", s.lower())

    candidates = []
    for name, body in json.loads(corpus).items():
        for i, line in enumerate(body.splitlines(), 1):
            cleaned = normalize(line)
            if len(cleaned) >= 24:
                candidates.append((name, i, cleaned[:480], line.strip()[:480]))
    if not candidates:
        raise ValueError("empty reference index")

    def alignment(a: str, b: str) -> int:
        # Local alignment with match +2, insertion, deletion or substitution -1.
        previous = [0] * (1 + len(b))
        high = 0
        for x in a:
            row = [0]
            for j, y in enumerate(b, 1):
                value = max(
                    0, previous[j - 1] + (2 if x == y else -1), previous[j] - 1, row[-1] - 1
                )
                row.append(value)
                if value > high:
                    high = value
            previous = row
        return high

    results: list[dict[str, object]] = []
    for start, end in zip([0, *ends], ends):
        query = normalize(text[start:end])
        matcher: SequenceMatcher[str] = SequenceMatcher(None, "", query, autojunk=False)
        ranking = []
        result: dict[str, object] = {"match": None}
        for file, lineno, candidate, passage in candidates:
            matcher.set_seq1(candidate)
            blocks = [b.size for b in matcher.get_matching_blocks() if b.size >= 3]
            score = sum(size**2 for size in blocks)
            if score:
                ranking.append((score, file, lineno, candidate, passage))
        best = 0
        for _, file, lineno, candidate, passage in sorted(ranking, reverse=True)[:48]:
            score = alignment(query, candidate)
            if score > best:
                best = score
                result = dict(match=passage, file=file, line=lineno, score=score)
        results.append(result)
    return results


def execute(work: str) -> dict[str, object]:
    if work == "document":
        raw = json.loads(sys.stdin.readline())
        if isinstance(raw, str):
            return parse_document(raw)
        text = raw["document"]
        parsed = parse_document(text)
        parsed["related"] = related_passages(text, cast(list[int], parsed["ends"]), raw["corpus"])
        return parsed
    if work == "parse":
        data = "\n".join(
            json.dumps(dict(page=i, text="resource scheduling " * 24)) for i in range(1500)
        )
        pages = [json.loads(line) for line in data.splitlines()]
        count = sum(page["text"].count("scheduling") for page in pages)
        if count != 1500 * 24:
            raise ValueError("parse fixture mismatch")
        return {"pages": len(pages), "scheduling_count": count}
    if work == "compile_test":
        with tempfile.TemporaryDirectory(prefix="joint-tool-") as temp:
            source = Path(temp) / "fixture.c"
            source.write_text("""
#include <assert.h>
static unsigned fib(unsigned n) {
    unsigned a=0,b=1;
    while(n--){unsigned t=a+b; a=b; b=t;}
    return a;
}
int main(void){assert(fib(0)==0);assert(fib(10)==55);assert(fib(20)==6765);return 0;}
""")
            executable = Path(temp) / "fixture"
            subprocess.run(
                ["gcc", "-O1", "-Wall", "-Werror", str(source), "-o", str(executable)],
                check=True,
                timeout=5,
            )
            subprocess.run([str(executable)], check=True, timeout=1)
        return {"assertions_passed": 3}
    if work != "bounded_loop":
        raise ValueError("unknown workload")
    deadline = time.process_time_ns() + 80_000_000
    while time.process_time_ns() < deadline:
        sum(range(500))
    return {}


def receipt(phase: str, **fields: object) -> None:
    print(
        json.dumps(dict(phase=phase, pid=os.getpid(), t_ns=time.monotonic_ns(), **fields)),
        flush=True,
    )


def cancelled(signum: int, frame: object) -> None:
    receipt("sigterm_received")
    if sys.stdin.readline() != "finish\n":
        sys.exit(5)
    sys.exit(42)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, cancelled)
    receipt("attached")
    if sys.stdin.readline() != "go\n":
        sys.exit(4)
    receipt("running")
    if sys.argv[1] == "cancel":
        signal.pause()
        sys.exit(6)
    receipt("computed", work_result=execute(sys.argv[2]))
    if sys.stdin.readline() != "finish\n":
        sys.exit(5)
    sys.exit(int(sys.argv[1]))
