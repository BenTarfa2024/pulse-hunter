#!/usr/bin/env python3
"""cloud_trigger.py — guaranteed dispatcher for GitHub Actions workflows.

GitHub's native `schedule` cron can be delayed or silent (observed: 0 schedule runs).
This daemon checks every 30s, and for each workflow whose last run is older than its
interval, calls `gh workflow run <wf>.yml`. Zero local compute (~1 gh CLI call/min).

Usage:
  python cloud_trigger.py            # daemon loop
  python cloud_trigger.py --once     # one pass (for Task Scheduler)
  python cloud_trigger.py --repo BenTarfa2024/hunter-ops-b
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

GH = r"C:\Program Files\GitHub CLI\gh.exe"
BASE = os.path.dirname(os.path.abspath(__file__))
LOG = os.path.join(BASE, "cloud_trigger.log")
STATE = os.path.join(BASE, "cloud_trigger_state.json")

REPO = "BenTarfa2024/pulse-hunter"
# workflow file name -> interval minutes
SCHED = {"pulse.yml": 5, "newpools.yml": 5, "arb.yml": 5, "watch.yml": 5, "hacks.yml": 10}

for i, a in enumerate(sys.argv):
    if a == "--repo" and i + 1 < len(sys.argv):
        REPO = sys.argv[i + 1]


def log(msg):
    line = "[%s] %s" % (datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), msg)
    try:
        print(line, flush=True)
    except Exception:
        pass
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def gh(args, timeout=60):
    try:
        r = subprocess.run([GH] + args, capture_output=True, text=True, timeout=timeout,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        return r.returncode, (r.stdout or "").strip()
    except Exception as e:
        return 1, str(e)[:120]


def last_run_epoch(wf):
    rc, out = gh(["run", "list", "-R", REPO, "--workflow", wf, "--limit", "3",
                  "--json", "createdAt,status", "--jq", ".[0]"])
    if rc != 0 or not out:
        return None
    try:
        j = json.loads(out)
        s = j.get("createdAt")
        if not s:
            return None
        # 2026-12-28T12:37:28Z
        dt = datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def pass_once():
    now = time.time()
    for wf, mins in SCHED.items():
        t = last_run_epoch(wf)
        if t is not None and (now - t) < (mins * 60 - 20):
            continue
        rc, out = gh(["workflow", "run", wf, "-R", REPO])
        if rc == 0:
            log("DISPATCH %s" % wf)
        else:
            log("ERR dispatch %s: %s" % (wf, out[:200]))


def main():
    once = "--once" in sys.argv
    log("cloud_trigger start repo=%s once=%s" % (REPO, once))
    while True:
        try:
            pass_once()
        except Exception as e:
            log("ERR loop %s" % str(e)[:200])
        if once:
            break
        time.sleep(30)


if __name__ == "__main__":
    main()
