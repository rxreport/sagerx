"""Proof that a blocked or changed WHO site cannot empty or shrink atc_ddd.

    python3 airflow/dags/atcddd/test_no_empty_replace.py

CI finds it by its test_*.py name (.github/workflows/ci.yml) and a non-zero
exit blocks the PR. Standard library only, no network and no database:
pandas, numpy, bs4, requests, urllib3, airflow and sagerx are all replaced by
stubs before `dag_tasks.py` is loaded. `load_df_to_pg` is read out of
`sagerx.py` with `ast`. Everything at module level is a definition: the
scheduler's DAG processor must not run anything by importing this file.
"""

import ast
import importlib.util
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent


class RequestException(Exception):
    pass


class Frame:
    """Only what the code under test asks of a DataFrame."""

    def __init__(self, rows=None, columns=()):
        self.rows = list(rows or [])
        self.columns = Columns(columns)
        self.dropped = None

    def __len__(self):
        return len(self.rows)

    @property
    def empty(self):
        return not self.rows

    def to_dict(self, orient):
        return self.rows

    def rename(self, columns):
        return self

    def to_sql(self, *args, **kwargs):
        WORLD["written"].append(len(self))


class Columns(list):
    @property
    def str(self):
        return self

    def lower(self):
        return self

    def strip(self):
        return self

    def tolist(self):
        return list(self)


class Cell:
    def __init__(self, value):
        self.iloc = [value]


class Page:
    """What BeautifulSoup gives back: `html` is a set of selectors that match."""

    def __init__(self, html, parser=None):
        self.found = set(html.split())

    def select_one(self, selector):
        if selector == "#content":
            return "content" if "content" in self.found else None
        if "table" in selector:
            return "<table>" if "table" in self.found else None
        return None

    def select(self, selector):
        return []


class Response:
    def __init__(self, text, status):
        self.text, self.status = text, status

    def raise_for_status(self):
        if self.status >= 400:
            raise RequestException("HTTP {}".format(self.status))


WORLD = {}


def stub(name, **attrs):
    module = types.ModuleType(name)
    module.__dict__.update(attrs)
    sys.modules[name] = module
    return module


def run_query_to_df(query):
    if "to_regclass" in query:
        return {"present": Cell(WORLD["current"] is not None)}
    return {"n": Cell(WORLD["current"])}


def load_dag_tasks():
    def session():
        s = types.SimpleNamespace(headers={})
        s.mount = lambda prefix, adapter: None
        return s

    requests = stub(
        "requests",
        Session=session,
        exceptions=types.SimpleNamespace(RequestException=RequestException),
    )
    requests.adapters = stub("requests.adapters", HTTPAdapter=lambda **kw: None)
    stub("urllib3")
    stub("urllib3.util")
    stub("urllib3.util.retry", Retry=lambda **kw: None)
    stub("bs4", BeautifulSoup=Page)
    stub("numpy", nan=None)
    stub("pandas", DataFrame=Frame, read_html=lambda *a, **kw: WORLD["read_html"]())
    stub("airflow")
    stub("airflow.decorators", task=lambda fn: fn)
    stub(
        "sagerx",
        read_json_file=lambda path: WORLD["results"],
        write_json_file=None,
        create_path=None,
        run_query_to_df=run_query_to_df,
        load_df_to_pg=lambda df, *a, **kw: WORLD["written"].append(len(df)),
    )
    stub("common_dag_tasks", get_data_folder=None)
    spec = importlib.util.spec_from_file_location("atc_tasks", str(HERE / "dag_tasks.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def shared_loader():
    source = (HERE.parent / "sagerx.py").read_text()
    node = next(
        n for n in ast.parse(source).body
        if isinstance(n, ast.FunctionDef) and n.name == "load_df_to_pg"
    )
    engine = types.SimpleNamespace(execute=lambda sql: WORLD["sql"].append(sql))
    stub("airflow.hooks")
    stub(
        "airflow.hooks.postgres_hook",
        PostgresHook=lambda **kw: types.SimpleNamespace(get_sqlalchemy_engine=lambda: engine),
    )
    stub("sqlalchemy")
    namespace = {}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "sagerx.py", "exec")
         if sys.version_info >= (3, 8)
         else compile(ast.Module(body=[node]), "sagerx.py", "exec"), namespace)
    return namespace["load_df_to_pg"]


def main():
    tasks = load_dag_tasks()
    failures = []

    def case(name, fn, raises=None):
        WORLD.clear()
        WORLD.update(written=[], sql=[], current=5000, results=[])
        try:
            fn()
        except Exception as error:  # the case says which error it wants
            if raises and raises in str(error):
                print("ok    " + name)
                return
            failures.append(name)
            print("FAIL  {}: {!r}".format(name, error))
            return
        if raises:
            failures.append(name)
            print("FAIL  {}: nothing was raised".format(name))
        else:
            print("ok    " + name)

    def scraper(text="", status=200, error=None):
        s = tasks.ATCScraper()

        def get(url, timeout):
            if error:
                raise error
            return Response(text, status)

        s.session.get = get
        return s

    def loading(rows, current):
        def fn():
            WORLD.update(results=[{}] * rows, current=current)
            tasks.load("data.json")
            assert WORLD["written"] == [rows], "wrote {}".format(WORLD["written"])
        return fn

    def never_wrote(fn):
        def wrapped():
            try:
                fn()
            finally:
                assert not WORLD["written"], "the table was replaced"
        return wrapped

    case("a request that fails raises", lambda: scraper(error=RequestException("down")).fetch_page("A"),
         "request failed for A")
    case("an HTTP 403 raises", lambda: scraper("x", 403).fetch_page("A"), "request failed for A")
    case("an empty 200 raises", lambda: scraper("").fetch_page("A"), "empty response")
    case("one failed page fails the whole scrape",
         lambda: scraper(error=RequestException("down")).scrape_all(max_workers=2), "request failed")
    case("a 200 block page (no #content) raises on a group page",
         lambda: scraper().parse_subcodes("captcha", "A"), "no #content")
    case("a 200 block page (no #content) raises on a table page",
         lambda: scraper().parse_ddd_table("captcha", "A01AA"), "no #content")
    case("a root that lists no groups fails the scrape",
         lambda: scraper("content").scrape_code_iterative("A"), "lists no groups")

    def broken_table():
        def read_html():
            raise ValueError("unreadable table")
        WORLD["read_html"] = read_html
        scraper().parse_ddd_table("content table", "A01AA")

    def wrong_columns():
        WORLD["read_html"] = lambda: [Frame([1], columns=["something"])]
        scraper().parse_ddd_table("content table", "A01AA")

    case("a table that cannot be parsed raises", broken_table, "unreadable table")
    case("a table with no atc code column raises", wrong_columns, "no 'atc_code' column")
    case("a level 4 page with no table is just empty",
         lambda: scraper().parse_ddd_table("content", "A01AA"))

    case("an empty result never replaces the table", never_wrote(loading(0, 5000)), "0 ATC DDD rows")
    case("an empty result is refused on a first load too", never_wrote(loading(0, None)), "0 ATC DDD rows")
    case("a result under 90% of the table is refused", never_wrote(loading(4499, 5000)), "fewer than 90%")
    case("exactly 90% is loaded", loading(4500, 5000))
    case("a first load has no floor", loading(10, None))

    shared = shared_loader()

    def shared_empty():
        try:
            shared(Frame(), "sagerx_lake", "t", "replace")
        finally:
            assert not WORLD["sql"] and not WORLD["written"], "the table was dropped"

    def shared_rows():
        shared(Frame([1]), "sagerx_lake", "t", "replace")
        assert WORLD["written"] == [1] and "drop table" in WORLD["sql"][0]

    def shared_append():
        shared(Frame(), "sagerx_lake", "t", "append")
        assert WORLD["written"] == [0] and not WORLD["sql"]

    case("load_df_to_pg refuses an empty replace before dropping", shared_empty,
         "with an empty table")
    case("load_df_to_pg still replaces with rows", shared_rows)
    case("load_df_to_pg still appends an empty frame", shared_append)

    if failures:
        print("{} case(s) failed".format(len(failures)))
        return 1
    print("all cases passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
