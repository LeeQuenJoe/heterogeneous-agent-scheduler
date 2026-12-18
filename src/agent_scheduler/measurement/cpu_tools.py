"""Standalone isolated worker for admitted CPU workloads."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def execute(work: str) -> dict[str, int]:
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
