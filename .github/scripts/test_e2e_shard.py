#!/usr/bin/env python3
"""Hold the shards to running every test exactly once."""
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent


class ShardTest(unittest.TestCase):
    def pattern(self, part, names):
        with tempfile.TemporaryDirectory(prefix="shale-ci-shard-") as temp:
            # Answers -test.list as a compiled test binary does.
            binary = Path(temp) / "e2e.test"
            binary.write_text("#!/bin/sh\ncat <<'EOF'\n" + "".join(n + "\n" for n in names) + "EOF\n")
            binary.chmod(0o755)
            return subprocess.run([sys.executable, str(HERE / "e2e_shard.py"), part, str(binary)],
                                  capture_output=True, text=True, timeout=20)

    def test_every_test_is_in_exactly_one_shard(self):
        # Names that are prefixes of others: the pattern must be anchored.
        names = ["TestLive", "TestLiveWall", "TestLiveAlways", "TestWall", "TestA", "FuzzA", "ExampleA"]
        for n in range(1, len(names) + 1):
            ran = []
            for k in range(1, n + 1):
                result = self.pattern(f"{k}/{n}", names + ["BenchmarkA"])
                self.assertEqual(result.returncode, 0, result.stderr)
                ran += [x for x in names if re.search(result.stdout.strip(), x)]
            self.assertEqual(sorted(ran), sorted(names), f"{n} shards")

    def test_a_shard_without_tests_fails(self):
        for part, names in (("3/3", ["TestA", "TestB"]), ("1/1", []), ("1/1", ["BenchmarkA"]),
                            ("0/2", ["TestA", "TestB"]), ("3/2", ["TestA", "TestB"]), ("1", ["TestA"])):
            result = self.pattern(part, names)
            self.assertNotEqual(result.returncode, 0, part)
            self.assertEqual(result.stdout, "", part)

    def test_ci_runs_every_shard(self):
        # A matrix that lost an entry, or was given a new N in only some of
        # them, would drop tests and stay green.
        ci = (HERE.parent / "workflows" / "ci.yml").read_text()
        matrices = re.findall(r"^\s*part: \[packages, (.*)\]$", ci, re.M)
        self.assertEqual(len(matrices), len(re.findall(r"^\s*part:", ci, re.M)))
        self.assertEqual(len(matrices), 3, "test, postgres and race")
        for parts in matrices:
            n = parts.count(",") + 1
            self.assertEqual(parts, ", ".join(f"{k}/{n}" for k in range(1, n + 1)))


if __name__ == "__main__":
    unittest.main()
