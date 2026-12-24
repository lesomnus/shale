#!/usr/bin/env python3
"""Print the -test.run pattern of one shard of a compiled Go test binary.

    go test -c -o /tmp/e2e.test ./internal/e2e
    run=$(python3 .github/scripts/e2e_shard.py 1/4 /tmp/e2e.test)
    cd internal/e2e && /tmp/e2e.test -test.run "$run"

Shard K of N is every Nth test the binary lists, from the Kth. The binary
lists them in the order of their source, where the tests of one file, which
cost about the same, stand together: dealing them out in turn spreads the
long ones, where an order by name puts pairs of them in the same shard. A
test that is added falls into a shard by itself.

It asks the binary and not `go test -list`, which would link one of its own
only to list it, and without the caller's -race would compile everything a
second time.
"""
import re
import subprocess
import sys


def shard(tests, k, n):
    if not 1 <= k <= n:
        raise ValueError(f"no shard {k} of {n}")
    picked = tests[k - 1::n]
    if not picked:
        # -test.run with nothing to match passes, having run nothing.
        raise ValueError(f"shard {k}/{n} of {len(tests)} tests is empty")
    return picked


def main(argv):
    m = re.fullmatch(r"(\d+)/(\d+)", argv[1]) if len(argv) == 3 else None
    if m is None:
        sys.exit("usage: e2e_shard.py K/N test-binary")
    out = subprocess.run([argv[2], "-test.list", "."], check=True, stdout=subprocess.PIPE, text=True).stdout
    # What -test.run selects from: benchmarks are listed too, but not run by it.
    tests = [name for name in out.split() if re.match("Test|Example|Fuzz", name)]
    try:
        picked = shard(tests, int(m[1]), int(m[2]))
    except ValueError as err:
        sys.exit(f"e2e_shard.py: {err}")
    print(f"^({'|'.join(picked)})$")


if __name__ == "__main__":
    main(sys.argv)
