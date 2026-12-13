"""Proof for the nber_fips_crosswalk outage skip: `python3 test_outage_skip.py`.

CI runs this on every pull request (.github/workflows/ci.yml, inside the Airflow image), finding
it by its test_*.py name. It loads `outage_reason` and `fetch_or_skip` out of dag.py with `ast`
instead of importing the module, because importing it pulls in airflow and the scheduler's paths.

Cases (the health row's 7-day rule is proved in warehouse/ops/airflow-health.sh --self-test):
  1 reachable            -> the fetched path comes back, nothing skipped
  2 connect timeout      -> AirflowSkipException with a reason, not a failure
  3 read timeout         -> skipped
  4 connection refused   -> skipped
  5 HTTP 500 / 503       -> skipped
  6 HTTP 404 / 403       -> RAISES (the file moved: a real error)
  7 parse / corrupt file -> RAISES (ValueError, BadZipFile)
  8 the skip reason names the source and the 7 day rule
  9 the DAG carries the tag the health check keys on

Mutants verified RED: `return None` always from outage_reason (case 2-5), treating every
Exception as an outage (6, 7), `>= 400` instead of `>= 500` (6), dropping the tag (9).
"""
import ast, sys, zipfile


class SkipException(Exception):
    pass


def main():
    import requests

    src = open(__file__.replace("test_outage_skip.py", "dag.py")).read()
    tree = ast.parse(src)
    wanted = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ("outage_reason", "fetch_or_skip")]
    assert len(wanted) == 2, "outage_reason / fetch_or_skip not found in dag.py"
    ns = {"AirflowSkipException": SkipException}
    exec(compile(ast.Module(body=wanted, type_ignores=[]), "<x>", "exec"), ns)
    run = ns["fetch_or_skip"]

    failures = []

    def check(name, ok, detail=""):
        print(("ok    " if ok else "FAIL  ") + name + ("" if ok else "  " + detail))
        if not ok:
            failures.append(name)

    def raiser(exc):
        def f():
            raise exc
        return f

    def http(code):
        r = requests.Response()
        r.status_code = code
        return requests.exceptions.HTTPError(f"{code} Error", response=r)

    def outcome(fetch):
        try:
            return ("returned", run(fetch, "data.nber.org"))
        except SkipException as e:
            return ("skipped", str(e))
        except Exception as e:
            return ("raised", type(e).__name__)

    check("1 reachable: the path comes back", outcome(lambda: "/opt/airflow/data/x.csv") == ("returned", "/opt/airflow/data/x.csv"))
    for n, exc in (
        ("2 connect timeout", requests.exceptions.ConnectTimeout("t")),
        ("3 read timeout", requests.exceptions.ReadTimeout("t")),
        ("4 connection refused", requests.exceptions.ConnectionError("refused")),
        ("5a HTTP 500", http(500)),
        ("5b HTTP 503", http(503)),
    ):
        o = outcome(raiser(exc))
        check(f"{n} is SKIPPED, not failed", o[0] == "skipped", str(o))
    for n, exc in (
        ("6a HTTP 404", http(404)),
        ("6b HTTP 403", http(403)),
        ("7a parse error", ValueError("bad csv")),
        ("7b corrupt zip", zipfile.BadZipFile("bad")),
        ("7c HTTPError with no response", requests.exceptions.HTTPError("no response")),
    ):
        o = outcome(raiser(exc))
        check(f"{n} FAILS (raises)", o[0] == "raised", str(o))
    o = outcome(raiser(requests.exceptions.ConnectionError("refused")))
    check("8 the skip reason names the source and the 7 day rule", "data.nber.org" in o[1] and "7 days" in o[1], o[1])
    check("9 the DAG carries the rx-skip-on-outage tag", 'SKIP_TAG = "rx-skip-on-outage"' in src and "tags=[SKIP_TAG]" in src)

    print(f"\n{len(failures)} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
