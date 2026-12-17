"""Repo-relative paths for the script tests, so they run from any clone on any OS.

    REPO   the repository root;  TESTS  this tests/ folder;  OUT  tests/.out (git-ignored scratch output)
"""
import os

TESTS = os.path.dirname(os.path.abspath(__file__)).replace("\\", "/")
REPO = os.path.dirname(TESTS)
OUT = TESTS + "/.out"
DATA = TESTS + "/.data"
os.makedirs(OUT, exist_ok=True)
