"""Plays the tests of a module side by side, each in a process of its own.

A test waits for TLC, which takes one processor: as many tests at a time as
there are processors. With arguments, ``unittest`` plays what they name, one
test after the other.
"""

from __future__ import annotations

import io
import os
import sys
import time
import unittest
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path


def _tests(suite: unittest.TestSuite) -> Iterator[str]:
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            yield from _tests(test)
        else:
            yield test.id()


def _played(name: str) -> tuple[bool, float, str]:
    said, started = io.StringIO(), time.monotonic()
    suite = unittest.defaultTestLoader.loadTestsFromName(name)
    result = unittest.TextTestRunner(said).run(suite)
    ok = result.testsRun == 1 and result.wasSuccessful() and not result.skipped
    return ok, time.monotonic() - started, said.getvalue()


def main(file: str) -> None:
    """Plays every test of ``file``, a module of this directory, and exits."""
    if len(sys.argv) > 1:
        unittest.main(module="__main__")
    loader = unittest.TestLoader()
    names = list(_tests(loader.loadTestsFromName(Path(file).stem)))
    if loader.errors or not names:
        sys.exit("\n".join(loader.errors) or "no test")
    failed = 0
    with ProcessPoolExecutor(os.cpu_count()) as pool:
        for name, (ok, seconds, said) in zip(names, pool.map(_played, names), strict=True):
            print(f"{'ok' if ok else 'FAIL':<4} {seconds:7.1f} s  {name}", flush=True)
            if not ok:
                failed += 1
                print(said, flush=True)
    print(f"{len(names)} tests, {failed} not ok")
    sys.exit(failed != 0)
