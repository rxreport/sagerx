"""Proof for the HTTP 429 backoff the rxclass DAG relies on.

    python3 airflow/dags/rxclass/test_backoff.py

CI finds it by its test_*.py name (.github/workflows/ci.yml) and a non-zero
exit blocks the PR. Standard library only. It loads the fetch helpers out of
`sagerx.py` with `ast` (importing it needs airflow and pandas), and replaces
`fetch_json` with a scripted stub that raises the HTTPError urlopen raises,
headers included. Everything at module level is a definition: the scheduler's
DAG processor must not run anything by importing this file.
"""

import ast
import io
import sys
import threading
import types
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from urllib.error import HTTPError

HERE = Path(__file__).resolve().parent
SAGERX_PY = HERE.parent / "sagerx.py"
LOADED = (
    "_API_KEY_IN_URL", "redact_url", "RetiredConcept", "_http_error_body",
    "_rate_limit_delay", "concurrent_api_calls", "_FETCH_CHUNK",
    "_iter_concurrent_api_results", "stream_concurrent_api_results_to_jsonl",
)
URL = "https://rxnav.nlm.nih.gov/REST/rxclass/class/byRxcui.json?rxcui=1"


class Rec:
    def __init__(self):
        self.lock = threading.Lock()
        self.sleeps = []
        self.lines = []

    def sleep(self, s):
        with self.lock:
            self.sleeps.append(s)

    def _l(self, m):
        with self.lock:
            self.lines.append(str(m))

    info = warning = error = _l


class Stub:
    """Each URL answers its script in order, then repeats the last entry.
    An entry is "ok", 429, ("429", retry_after_header) or 503."""

    def __init__(self, script):
        self.script = script
        self.calls = {}
        self.active = 0
        self.peak = 0
        self.lock = threading.Lock()

    def __call__(self, url):
        with self.lock:
            n = self.calls.get(url, 0)
            self.calls[url] = n + 1
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            steps = self.script[url] if isinstance(self.script, dict) else self.script
            step = steps[min(n, len(steps) - 1)]
            if step == "ok":
                return {"rxclassDrugInfoList": {}}
            if isinstance(step, tuple):
                raise HTTPError(url, 429, "x", {"Retry-After": step[1]}, io.BytesIO(b""))
            raise HTTPError(url, step, "x", {}, io.BytesIO(b""))
        finally:
            with self.lock:
                self.active -= 1


def load(rec, stub):
    tree = ast.parse(SAGERX_PY.read_text())
    body = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in LOADED:
            body.append(node)
        elif isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") in LOADED:
            body.append(node)
    got = {getattr(n, "name", None) or n.targets[0].id for n in body}
    if set(LOADED) - got:
        raise SystemExit("sagerx.py no longer defines %s: this proof tests nothing" % sorted(set(LOADED) - got))
    import json
    import os
    import re
    ns = {
        "re": re, "json": json, "os": os, "HTTPError": HTTPError,
        "URLError": __import__("urllib.error").error.URLError,
        "ThreadPoolExecutor": ThreadPoolExecutor, "partial": partial,
        "logging": rec, "time": types.SimpleNamespace(sleep=rec.sleep),
        "fetch_json": stub,
    }
    exec(compile(ast.Module(body=body, type_ignores=[]), str(SAGERX_PY), "exec"), ns)
    return ns


def main():
    passed, failed = [], []

    def check(name, ok, detail=""):
        (passed if ok else failed).append(name if ok else "%s: %s" % (name, detail))

    def one(script, **kw):
        rec, stub = Rec(), Stub({URL: script})
        ns = load(rec, stub)
        r = ns["concurrent_api_calls"](URL, **kw)
        return r, rec, stub.calls.get(URL, 0)

    # 1. a 429 budget of 8 is spent in full, then the concept is skipped (None)
    r, rec, calls = one([429], rate_limit_attempts=8)
    check("01 sustained 429 is tried exactly 8 times, then skipped", r is None and calls == 8, "%r calls=%d" % (r, calls))
    check("02 it sleeps between tries only (7 waits)", len(rec.sleeps) == 7, repr(rec.sleeps))

    # 2. exponential with jitter: wait n lies in [base/2, base], base = 2**n
    ok = all((2 ** i) / 2.0 <= s <= 2 ** i for i, s in enumerate(rec.sleeps))
    check("03 waits grow exponentially, each inside its jitter band", ok, repr(rec.sleeps))

    # 3. jitter is real: two runs do not wait identically
    r2, rec2, _ = one([429], rate_limit_attempts=8)
    check("04 jitter: two runs wait differently", rec.sleeps != rec2.sleeps)

    # 4. recovers
    r, rec, calls = one([429, 429, "ok"], rate_limit_attempts=8)
    check("05 429, 429, 200 succeeds on the third call", isinstance(r, dict) and calls == 3, "%r calls=%d" % (r, calls))

    # 5. Retry-After is a floor the jitter cannot undercut, and is capped
    r, rec, calls = one([("429", "30"), "ok"], rate_limit_attempts=8)
    check("06 Retry-After: 30 is honoured as a floor", isinstance(r, dict) and rec.sleeps and rec.sleeps[0] >= 30, repr(rec.sleeps))
    r, rec, calls = one([("429", "99999"), "ok"], rate_limit_attempts=8)
    check("07 an absurd Retry-After is capped at 120 s", rec.sleeps and rec.sleeps[0] == 120, repr(rec.sleeps))
    r, rec, calls = one([("429", "not a date"), "ok"], rate_limit_attempts=8)
    check("08 an unparseable Retry-After falls back to the backoff", isinstance(r, dict) and 0.5 <= rec.sleeps[0] <= 1, repr(rec.sleeps))

    # 6. the larger budget is for 429 ONLY
    r, rec, calls = one([503], rate_limit_attempts=8)
    check("09 a sustained 503 still gets only 3 attempts", r is None and calls == 3, "calls=%d" % calls)
    r, rec, calls = one([429])
    check("10 without the opt-in a 429 keeps the 3-attempt default", r is None and calls == 3, "calls=%d" % calls)

    # 7. 429s do not eat the 5xx budget
    r, rec, calls = one([429, 429, 503, 503, "ok"], rate_limit_attempts=8)
    check("11 429s are counted apart from 5xx attempts", isinstance(r, dict) and calls == 5, "%r calls=%d" % (r, calls))

    # 8. fail-on-partial survives: one concept still limited fails the run and
    #    the last good file is left untouched
    import tempfile
    tmp = Path(tempfile.mkdtemp())
    good = tmp / "data.jsonl"
    good.write_text("GOOD\n")
    urls = ["https://x/%d" % i for i in range(6)]
    script = {u: ["ok"] for u in urls}
    script[urls[3]] = [429]
    rec, stub = Rec(), Stub(script)
    ns = load(rec, stub)
    raised = None
    try:
        ns["stream_concurrent_api_results_to_jsonl"](urls, str(good), max_workers=2, rate_limit_attempts=4)
    except RuntimeError as e:
        raised = e
    check("12 one concept still 429 after the budget fails the run", raised is not None and "1 of 6" in str(raised), repr(raised))
    check("13 the last good extract is untouched and no .partial is left",
          good.read_text() == "GOOD\n" and not (tmp / "data.jsonl.partial").exists())

    # 9. concurrency is bounded by max_workers
    urls = ["https://x/%d" % i for i in range(40)]
    rec, stub = Rec(), Stub(["ok"])
    ns = load(rec, stub)
    ns["stream_concurrent_api_results_to_jsonl"](urls, str(tmp / "ok.jsonl"), max_workers=3)
    check("14 at most max_workers calls are in flight", stub.peak <= 3, "peak=%d" % stub.peak)
    check("15 a clean run writes every result", len((tmp / "ok.jsonl").read_text().splitlines()) == 40)

    # 10. the DAG actually opts in
    src = (HERE / "dag_tasks.py").read_text()
    check("16 rxclass passes both knobs to the streaming fetch",
          "max_workers=RXCLASS_MAX_WORKERS" in src and "rate_limit_attempts=RXCLASS_RATE_LIMIT_ATTEMPTS" in src
          and "RXCLASS_MAX_WORKERS = 4" in src and "RXCLASS_RATE_LIMIT_ATTEMPTS = 8" in src)

    # 11. the monthly and a manual run can never overlap (they share RxNav's rate limit)
    dag_src = (HERE / "dag.py").read_text()
    check("17 the rxclass DAG allows ONE active run at a time", "max_active_runs=1" in dag_src)

    total = len(passed) + len(failed)
    if failed:
        print("FAIL %d of %d:" % (len(failed), total))
        for f in failed:
            print("  " + f)
        return 1
    print("PASS %d/%d" % (total, total))
    return 0


if __name__ == "__main__":
    sys.exit(main())
