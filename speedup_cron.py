# -*- coding: utf-8 -*-
import os
import re

base = r"C:\tmp\opencode\work\remote_ci\.github\workflows"
setmap = {
    "pulse.yml": "*/5 * * * *",
    "newpools.yml": "*/5 * * * *",
    "arb.yml": "*/5 * * * *",
    "watch.yml": "*/5 * * * *",
    "hacks.yml": "*/10 * * * *",
}
for f, cr in setmap.items():
    p = os.path.join(base, f)
    s = open(p, encoding="utf-8").read()
    s2 = re.sub(r'(cron:\s*)"[^"]+"', lambda m: m.group(1) + '"' + cr + '"', s, count=1)
    open(p, "w", encoding="utf-8").write(s2)
    print(f, "->", cr if s2 != s else "nochange")
