#!/usr/bin/env python3
"""cloud_watch.py — always-on watcher for the cloud (GitHub Actions) fleet.

Every INTERVAL seconds: `gh run list` for BenTarfa2024/pulse-hunter.
- new failure -> fetches the failed log tail, appends a record to cloud_alerts.jsonl + log line
- new success -> log line only
State (seen run ids) in cloud_watch_state.json. Read-only, tiny footprint (~1 call/2 min).
"""
import json
import os
import subprocess
import time
from datetime import datetime, timezone

GH = r"C:\Program Files\GitHub CLI\gh.exe"
REPO = "BenTarfa2024/pulse-hunter"
BASE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(BASE, "cloud_watch_state.json")
LOG = os.path.join(BASE, "cloud_watch.log")
ALERTS = os.path.join(BASE, "cloud_alerts.jsonl")
INTERVAL = 120


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def log(msg):
    line = "[%s] %s" % (now(), msg)
    try:
        print(line, flush=True)
    except Exception:
        pass
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def load():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:
        return {"seen": {}}


def save(st):
    try:
        json.dump(st, open(STATE, "w", encoding="utf-8"))
    except Exception:
        pass


def gh(args, timeout=90):
    try:
        r = subprocess.run([GH] + args, capture_output=True, text=True, timeout=timeout,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        return r.stdout or ""
    except Exception as e:
        return ""


def main():
    st = load()
    seen = st.setdefault("seen", {})
    log("cloud_watch start (repo=%s interval=%ss)" % (REPO, INTERVAL))
    while True:
        try:
            out = gh(["run", "list", "-R", REPO, "--limit", "30", "--json",
                      "databaseId,name,displayTitle,workflowName,status,conclusion,createdAt,event"])
            runs = json.loads(out or "[]")
            ALLOW = {"pulse", "newpools", "arb", "hacks", "watch"}  # session A only (B lives in hunter-ops-b)
            runs = [x for x in runs if (x.get("workflowName") or x.get("name")) in ALLOW]
        except Exception as e:
            log("ERR run-list %s" % str(e)[:120])
            time.sleep(INTERVAL)
            continue
        fresh = [x for x in runs if str(x.get("databaseId")) not in seen]
        for x in fresh:
            rid = str(x.get("databaseId"))
            wf = x.get("workflowName") or x.get("name") or "?"
            concl = x.get("conclusion")
            seen[rid] = {"wf": wf, "concl": concl, "at": x.get("createdAt")}
            if x.get("status") != "completed":
                continue
            if concl == "failure":
                tail_txt = gh(["run", "view", rid, "-R", REPO, "--log-failed"], timeout=120)
                tail = " | ".join([l.strip()[:200] for l in (tail_txt or "").splitlines()[-6:]])[:900]
                rec = {"ts": now(), "type": "FAILURE", "run": rid, "workflow": wf, "title": x.get("displayTitle"), "tail": tail}
                with open(ALERTS, "a", encoding="utf-8") as f:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                log("FAILURE %s run %s :: %s" % (wf, rid, tail[:200]))
            else:
                log("ok %s run %s (%s)" % (wf, rid, concl))
        save(st)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
