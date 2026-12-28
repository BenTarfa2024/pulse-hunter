#!/usr/bin/env python3
"""ghq.py — quiet gh CLI wrapper: runs gh with CREATE_NO_WINDOW (no console window flash).

Usage:  python ghq.py run list -R BenTarfa2024/pulse-hunter --limit 10
"""
import subprocess
import sys

GH = r"C:\Program Files\GitHub CLI\gh.exe"


def main():
    r = subprocess.run([GH] + sys.argv[1:], capture_output=True, text=True,
                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    sys.stdout.write(r.stdout or "")
    sys.stderr.write(r.stderr or "")
    return r.returncode


if __name__ == "__main__":
    sys.exit(main())
