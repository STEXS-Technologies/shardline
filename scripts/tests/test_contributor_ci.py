"""Exercise the actual contributor gate runner without compiling Rust."""

import os
from pathlib import Path
import subprocess
import tempfile
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[2]


class ContributorCI(unittest.TestCase):
    def run_checks(self, *failures):
        with (ROOT / "Makefile.toml").open("rb") as source:
            tasks = tomllib.load(source)["tasks"]
        ci = tasks["ci"]
        with tempfile.TemporaryDirectory() as directory:
            cargo = Path(directory) / "cargo"
            cargo.write_text(
                "#!/bin/sh\n"
                'test "$1" = make || exit 2\n'
                'echo "$2"\n'
                'case " $FAILURES " in *" $2 "*) exit 1 ;; esac\n'
            )
            cargo.chmod(0o755)
            result = subprocess.run(
                [ci["command"], *ci["args"]],
                cwd=directory,
                env=dict(os.environ, PATH=directory + os.pathsep + os.environ["PATH"],
                         FAILURES=" ".join(failures)),
                text=True,
                capture_output=True,
                timeout=10,
            )
        observed = result.stdout.splitlines()
        self.assertCountEqual(observed, [
            "format-check", "clippy", "check-dependency-exceptions", "deny",
            "deny-e2e", "test", "test-reliability-contracts",
            "test-maintenance-contracts", "verify-release-binary", "check-migration-sync",
        ])
        for name in observed:
            self.assertIn(name, tasks)
        return result

    def test_all_pass(self):
        result = self.run_checks()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_each_gate_can_fail_the_run(self):
        for name in self.run_checks().stdout.splitlines():
            with self.subTest(gate=name):
                result = self.run_checks(name)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(name, result.stderr)

    def test_both_policy_failures_are_reported(self):
        result = self.run_checks("deny", "deny-e2e")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Failed contributor checks: deny deny-e2e", result.stderr)
