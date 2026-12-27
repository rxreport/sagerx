import os
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import pandas as pd
import time
import re
import json
import logging
import threading
import pendulum

from time import sleep
from functools import partial
from concurrent.futures import ThreadPoolExecutor
from urllib.request import urlopen
from urllib.error import HTTPError, URLError
from pathlib import Path
import shutil
from airflow.contrib.operators.slack_webhook_operator import SlackWebhookOperator
from airflow.models import Variable
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from pandas import json_normalize

# Filesystem functions
def create_path(*args):
    """creates and returns folder path object if it does not exist"""

    p = Path.cwd().joinpath(*args)
    if not p.exists():
        p.mkdir(parents=True)
    return p

def read_sql_file(sql_path: str):
    """reads a sql file and returns the string when given a path
    sql_path = path as string to sql file"""
    
    fd = open(sql_path, "r")
    sql_string = fd.read()
    fd.close()
    return sql_string

def read_json_file(json_path:str):
    with open(json_path, 'r') as f:
        json_object = json.load(f)
    return json_object

def write_json_file(json_path:str, data):
    with open(json_path, 'w') as f:
        json.dump(data, f)

# ── Streaming variants, for a payload too big to hold twice ──────────────────
#
# read_json_file/write_json_file above build the WHOLE structure in memory. That
# is fine for most DAGs here and is deliberately left alone — mccpd, umls and
# fda_enforcement all use them and their formats must not change under them.
#
# It is not fine for rxclass. Measured 2026-09-15: its intermediate file is
# 883 MB of JSON, and `json.load` needs roughly five to ten times a file's size
# in object overhead, so reading it back wants 4.5-9 GB on a box with 7.9 GB.
# The `load` task was OOM-killed (Negsignal.SIGKILL) sixty seconds in, having
# done nothing but open the file — and the kernel log shows the same kill taking
# the `extract` task at 6.0 GB on 2026-09-08.
#
# JSON Lines fixes it without a parser dependency: one object per line means the
# writer never holds more than one record and the reader never holds more than
# one line. The format is INTERNAL to a DAG — whoever writes it reads it — so
# nothing outside needs to agree.
#
# MEASURED, on 361 MB of rxclass-shaped records, same row count from both:
#
#   json.load on the array   1855 MB peak RSS   (5.1x the file)
#   iter_json_lines          12 MB peak RSS     (155x less)
#
# ⚠ The 12 MB only holds while the caller does not materialise the generator.
# `list(iter_json_lines(...))` puts every byte back and is worse than what this
# replaced, because it pays for the objects AND the line parsing.
#
# ⚠ A record containing a literal newline would corrupt the file. `json.dumps`
# escapes newlines inside strings by default (ensure_ascii aside, it never emits
# a raw \n within a JSON string), so this holds for any JSON-serialisable value.
def write_json_lines(json_path:str, records):
    """Write an iterable of JSON-serialisable records, one per line."""
    with open(json_path, 'w') as f:
        for record in records:
            f.write(json.dumps(record))
            f.write('\n')

def iter_json_lines(json_path:str):
    """Yield one record per line. A GENERATOR — the caller must not list() it,
    or the memory this exists to save comes straight back."""
    with open(json_path, 'r') as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)

# Web functions

# Several federal data hosts sit behind a bot-management WAF (FDA/accessdata is on
# Akamai Bot Manager) that refuses the default `python-requests/x.y` User-Agent.
# The refusal is NOT an honest 404/403 for the resource: FDA answers a request for a
# file that plainly exists with **HTTP 404 and a ~420-byte "excessive requests"
# apology page**, which is indistinguishable from "this month was never published"
# unless you look at the body. Verified 2026-08-12 from inside the airflow container
# against a file confirmed present in FDA's own download index:
#   default UA -> 404 (418-byte text/html)   browser UA -> 200 (476,652-byte csv)
# Every outbound fetch in this repo must therefore send a browser User-Agent. This is
# the same header `download_dataset` has always sent; it is defined here so probe
# code (which historically forgot it) can share the one definition.
BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
)


def browser_headers() -> dict:
    """Headers every outbound dataset request should carry. See BROWSER_USER_AGENT."""
    return {"User-Agent": BROWSER_USER_AGENT}


def download_dataset(url: str, dest: Path = Path.cwd(), file_name: str = None):
    """Downloads a data set file from provided Url via a requests steam

    url = url to send request to
    dest = path to save downloaded file to
    filename = name to call file, if None last segement of url is used"""
    import requests
    import re

    headers = browser_headers()

    with requests.get(url, stream=True, allow_redirects=True, headers=headers) as r:
        r.raise_for_status()

        if file_name == None:
            try:
                content_disposition_list = r.headers["Content-Disposition"].split(";")

                compiled_regex = re.compile(
                    r"""
                    # the filename directive keyword
                    filename=
                    # 0 or 1 quote
                    (?:"|')?
                    # capture the filename itself
                    (?P<filename>.+)
                    # a quote or end of string
                    # if not proceded by a quote
                    (?:"|'|(?<!(?:"|'))$)
                    """,
                    re.VERBOSE,
                )

                # get the only element of the content_disposition_list
                # after filtering based on regex pattern
                # NOTE: if 0 or >1 elements after filtering, will return ValueError
                [filename_directive] = list(
                    filter(compiled_regex.search, content_disposition_list)
                )

                match = compiled_regex.search(filename_directive)

                file_name = match.group("filename")

            except:
                file_name = url.split("/")[-1]

        dest_path = create_path(dest) / file_name

        with open(dest_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)
    return dest_path


# Airflow DAG Functions
def get_dataset(ds_url, data_folder, ti=None, file_name=None):
    """retreives a dataset from the web and passes the filepath to airflow xcom
    if file is a zip, it extracts the contents and deletes zip

    ds_url = url to download dataset file from
    data_folder = path to save dataset to
    ti = airflow parameter to store task instance for xcoms"""
    import zipfile
    import logging

    file_path = download_dataset(url=ds_url, dest=data_folder)
    logging.info(f"requested url: {ds_url}")
    if file_path.suffix.lower() == ".zip":
        with zipfile.ZipFile(file_path, "r") as zip_ref:
            zip_ref.extractall(file_path.with_suffix(""))
        Path.unlink(file_path)
        file_path = file_path.with_suffix("")

    # change name of file/directory if one is provided
    if file_name is not None:
        dest = file_path.with_name(file_name)
        if dest.exists():
            shutil.rmtree(dest) if dest.is_dir() else dest.unlink()
        file_path.rename(dest)
        file_path = dest

    file_path_str = file_path.resolve().as_posix()
    if ti != None:
        ti.xcom_push(key="file_path", value=file_path_str)
    logging.info(f"created dataset at path: {file_path}")
    return file_path_str


def get_sql_list(pre_str: str = "", ds_path: Path = Path.cwd()) -> list:
    """When given a folder path returns all .sql files in it as a list

    pre_str = determines what sql files to grab by matching str at start of name
    ds_path = folder path to grab sqls from"""

    sql_file_list = [path.name for path in ds_path.glob(pre_str + "*.sql")]
    return sql_file_list


# Slack webhook function
def alert_slack_channel(context):
    slack_api = Variable.get("slack_api", default_var=None)
    if not slack_api:
        logging.info("Variable 'slack_api' is not set; skipping Slack failure alert")
        return
    msg = """
            :red_circle: Task Failed
            *Task*: {task}  
            *Dag*: {dag} 
            *Execution Time*: {exec_date}  
            *Log Url*: {log_url} 
            """.format(
        task=context.get("task_instance").task_id,
        dag=context.get("task_instance").dag_id,
        ti=context.get("task_instance"),
        exec_date=context.get("execution_date"),
        log_url=context.get("task_instance").log_url,
    )

    SlackWebhookOperator(
        task_id="alert_slack_channel",
        http_conn_id="slack",
        message=msg,
    ).execute(context=None)

def load_df_to_pg(df,schema_name:str,table_name:str,if_exists:str,dtype_name:str="",index:bool=True, 
                  create_index: bool = False, index_columns: list = None) -> None:
    from airflow.hooks.postgres_hook import PostgresHook
    import sqlalchemy

    # A replace drops the table first, so an empty result would wipe it and the
    # DAG would still succeed. Refuse before anything is dropped.
    if if_exists == 'replace' and len(df) == 0:
        raise ValueError(
            f"refusing to replace {schema_name}.{table_name} with an empty table"
        )

    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    engine = pg_hook.get_sqlalchemy_engine()

    if dtype_name:
        dtype = {dtype_name:sqlalchemy.types.JSON}
    else:
        dtype = {}
    
    # trying it this way to prevent wiping tables that actually need to append
    if if_exists == 'replace':
        engine.execute(f'drop table if exists {schema_name}.{table_name} cascade')
        if_exists = 'append'

    df.to_sql(
        table_name,
        con=engine,
        schema=schema_name,
        if_exists=if_exists,
        dtype=dtype,
        index=index
    )

    if create_index and index_columns:
        columns_str = ', '.join(index_columns)
        engine.execute(f'CREATE INDEX IF NOT EXISTS idx_{table_name}_{"_".join(index_columns)} ON {schema_name}.{table_name} ({columns_str})')

def run_query_to_df(query:str) -> pd.DataFrame:
    from airflow.hooks.postgres_hook import PostgresHook

    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    engine = pg_hook.get_sqlalchemy_engine()
    df = pd.read_sql(query, con=engine)
    
    return df

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class RateLimiter:
    """
    Restrict calls to a maximum of `max_calls` within `period` seconds.
    Ensures we don't exceed API rate limits.
    """
    def __init__(self, max_calls, period):
        self.max_calls = max_calls
        self.period = period
        self.calls = []
        self.lock = threading.Lock()

    def __call__(self, f):
        def wrapped(*args, **kwargs):
            with self.lock:
                now = time.time()
                # Remove calls that fell outside the time window
                self.calls = [c for c in self.calls if now - c < self.period]
                # If we've reached the limit, sleep until we're allowed to call again
                if len(self.calls) >= self.max_calls:
                    sleep_time = self.period - (now - self.calls[0])
                    #logging.info(f"Rate limit reached. Sleeping for {sleep_time:.2f} seconds.")
                    time.sleep(sleep_time)
                self.calls.append(time.time())
            return f(*args, **kwargs)
        return wrapped


@RateLimiter(max_calls=20, period=1)  # Limit to 20 calls/second
def fetch_json(url):
    """
    Fetch JSON from a URL, respecting the rate limit.
    """
    with urlopen(url) as response:
        data = json.loads(response.read())

    # If the body says "Too Many Requests" even though status is 200, treat it like a 429 and retry
    if isinstance(data, dict) and data.get("error") == "Too Many Requests":
        raise HTTPError(url, 429, "Too Many Requests (from response body)", None, None)

    return data


# UMLS (uts-ws.nlm.nih.gov) takes its API key in the QUERY STRING, so every URL
# the umls DAG builds carries the key, and every log line below that names a URL
# used to write it into the Airflow task log in clear (2026-10-15: 27 lines
# across the three attempts of one failed run). Every URL a log line or an
# exception message names goes through this first.
_API_KEY_IN_URL = re.compile(r"(?i)(apiKey=)[^&#\s]*")


def redact_url(text):
    """`text` with every apiKey query value replaced by ***."""
    return _API_KEY_IN_URL.sub(r"\1***", str(text))


class RetiredConcept:
    """What `concurrent_api_calls` returns for a 404 the caller's `is_retired`
    accepted: the source says this concept does not exist in its current
    release. Not a result (there is nothing to load for it) and not a failure
    (no retry will ever bring it back). Counted and named, never yielded."""

    __slots__ = ("url",)

    def __init__(self, url):
        self.url = url


def _http_error_body(e):
    """The body of an HTTPError, or b"" when there is none to read."""
    try:
        body = e.read()
    except Exception:
        return b""
    return body if isinstance(body, bytes) else b""


def _rate_limit_delay(e, n, initial_delay=1, max_delay=120):
    """Seconds to wait after the n-th (0-based) HTTP 429.

    Exponential backoff with jitter: a base of `initial_delay * 2**n` capped at
    `max_delay`, then a random point in the upper half of it, so workers that
    were limited together do not retry together. The server's own `Retry-After`
    (delta-seconds or an HTTP date) is a FLOOR, never shortened by the jitter,
    and is itself capped at `max_delay` so one bad header cannot park a worker
    for an hour. A 429 read from a 200 body (see `fetch_json`) has no headers.
    """
    import random
    base = min(initial_delay * (2 ** n), max_delay)
    delay = random.uniform(base / 2.0, base)
    headers = getattr(e, "headers", None)
    value = None
    try:
        value = headers.get("Retry-After") if headers is not None else None
    except Exception:
        value = None
    if value:
        asked = None
        try:
            asked = float(str(value).strip())
        except ValueError:
            try:
                import email.utils
                import datetime
                when = email.utils.parsedate_to_datetime(str(value))
                if when.tzinfo is None:
                    when = when.replace(tzinfo=datetime.timezone.utc)
                asked = (when - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
            except Exception:
                asked = None
        if asked is not None and asked > 0:
            delay = max(delay, min(asked, max_delay))
    return delay


def concurrent_api_calls(url, max_retries=3, initial_delay=1, is_retired=None,
                         rate_limit_attempts=None):
    """
    Call the API for one URL, retrying on rate limits, server errors and
    transport errors. Returns {"url", "response"} on success, a
    `RetiredConcept` for a 404 that `is_retired(url, body)` accepts, or None
    for a concept that could not be fetched.

    `is_retired` is OPT-IN, per caller: without it (rxclass,
    rxnorm_historical) a 404 is a failure exactly as before. Only the umls DAG
    passes one, and it accepts only UTS's own not-found answer on the endpoints
    where a missing concept means "no data" (see `umls/uts.py`). A 404 it does
    not accept is a failure, and its body is logged (first 200 bytes) so the
    next reader sees what the source actually said.

    5xx IS RETRIED (2026-10-15). It used to be skipped on the FIRST answer, like
    any other non-429 HTTP error, so one 502 from an upstream that was healthy a
    second later failed the whole run: the umls run of 2026-10-15 died that way
    twice (1 and 3 crosswalk 502s), and its third attempt, the one that got
    past the crosswalk, still had 4 relations 502s among its 23 skips. A 5xx now
    gets the same backed-off attempts as a transport error, and a source that is
    still failing after them still fails the run.

    EVERY ERROR PATH HERE RAISED `NameError: name 'rxcui' is not defined`.
    Five log lines interpolated `rxcui`, which is neither a parameter nor
    otherwise in scope — a leftover from when this took a concept dict rather
    than a URL (the old docstring still said it did).

    That was not a cosmetic logging bug. A NameError raised INSIDE an `except`
    block propagates out of the whole `try`, so the first 429 killed the task
    instead of backing off: the retry this function exists for had never run,
    not once.

    Found 2026-09-15 by the Airflow DAG health check. rxclass had failed three
    consecutive weekly runs (09-01, 09-08, 09-15), last success 08-25, each
    time after ~5000 API calls — i.e. each time on the first rate limit. The
    traceback read as a Python scope error, so the actual cause (HTTP 429 from
    RxNav) sat one layer underneath it and nobody saw it.

    THE HANDLER ORDER WAS WRONG TOO, and silently. `except Exception` sat ABOVE
    `except URLError`, `except (KeyError, TypeError)` and a SECOND
    `except Exception`; Python takes the first compatible clause, so all three
    lower branches were unreachable — and Python does not warn about an
    unreachable except. Specific before general now, and the duplicate is gone.

    ⚠ Every URL logged here goes through `redact_url`: the UMLS key rides in
    the query string.

    HTTP 429 HAS ITS OWN BUDGET (2026-12-15). `rate_limit_attempts` (default:
    `max_retries`) is how many times a rate-limited URL is tried, counted
    apart from the 5xx / transport attempts, and each wait is
    `_rate_limit_delay`: exponential backoff with jitter, floored by the
    server's `Retry-After`. rxclass passes a larger budget, because 420 of
    125,375 calls were still 429 after three tries on 2026-12-15 and a single
    skip fails the whole run (see `_iter_concurrent_api_results`).
    """
    shown = redact_url(url)
    rate_budget = max_retries if rate_limit_attempts is None else rate_limit_attempts
    rate_hits = 0
    attempt = 0
    while attempt < max_retries:
        try:
            response = fetch_json(url)
            return {"url": url, "response": response}

        except HTTPError as e:
            if e.code == 429:
                # Backoff with jitter, honouring Retry-After, for a rate limit
                # or for "Too Many Requests" returned inside a 200 body (see
                # fetch_json). Counted against its own budget, not `attempt`.
                rate_hits += 1
                if rate_hits >= rate_budget:
                    logging.error(
                        f"Rate limit (429) at {shown}. "
                        f"Max retries reached ({rate_budget}). Skipping to the next concept."
                    )
                    return None
                delay = _rate_limit_delay(e, rate_hits - 1, initial_delay)
                logging.warning(
                    f"Rate limit (429) at {shown}. "
                    f"Retrying in {delay:.1f} seconds... (Attempt {rate_hits}/{rate_budget})"
                )
                time.sleep(delay)
                continue
            elif 500 <= e.code <= 599:
                # A server error is usually transient: retry, like a transport
                # failure, and give up (fail the concept) only when it persists.
                if attempt < max_retries - 1:
                    delay = initial_delay * (2 ** attempt)
                    logging.warning(
                        f"HTTP {e.code} at {shown}. "
                        f"Retrying in {delay} seconds... (Attempt {attempt+1}/{max_retries})"
                    )
                    time.sleep(delay)
                else:
                    logging.error(
                        f"HTTP {e.code} at {shown}. "
                        f"Max retries reached. Skipping to the next concept."
                    )
                    return None
            elif e.code == 404 and is_retired is not None:
                body = _http_error_body(e)
                if is_retired(url, body):
                    logging.info(
                        f"Not in the source's current release (404 not-found): "
                        f"{shown}. Retired: no data for this concept."
                    )
                    return RetiredConcept(url)
                sample = redact_url(body[:200].decode("utf-8", "replace")).replace("\n", " ")
                logging.error(
                    f"HTTP error 404 for {shown}, and the answer is not a "
                    f"recognised retirement (body: {sample!r}). Will skip to "
                    f"the next concept."
                )
                return None
            else:
                # Skip for other HTTP errors
                logging.error(
                    f"HTTP error {e.code} for {shown}. Will skip to the next concept."
                )
                return None

        except URLError as e:
            # Transport-level failure: usually transient, so retry.
            if attempt < max_retries - 1:
                delay = initial_delay * (2 ** attempt)
                logging.warning(
                    f"URLError at {shown}: {redact_url(e.reason)}. "
                    f"Retrying in {delay} seconds... (Attempt {attempt+1}/{max_retries})"
                )
                time.sleep(delay)
            else:
                logging.error(
                    f"URLError at {shown}: {redact_url(e.reason)}. "
                    f"Max retries reached. Skipping to the next concept."
                )
                return None

        except (KeyError, TypeError) as e:
            logging.error(
                f"Data structure error for {shown}: {redact_url(e)}. Skipping to the next concept."
            )
            return None

        except Exception as e:
            logging.error(
                f"Unexpected error for {shown}: {redact_url(e)}. Skipping to the next concept."
            )
            return None

        attempt += 1

    # If we exhaust all retries, return None (concept failed)
    logging.error(f"Max retries reached for {shown}. Skipping to the next concept.")
    return None

# At most this many fetched results can be held in memory at once while
# streaming. Sized to the existing 500-call progress log; with max_workers=10
# it keeps 50 URLs per worker queued, so concurrency is not throttled.
_FETCH_CHUNK = 500


def _iter_concurrent_api_results(url_list: list, is_retired=None,
                                 max_retired_fraction=None, retired_urls=None,
                                 max_workers=10, rate_limit_attempts=None):
    """
    Fetch every URL concurrently and YIELD each result as it arrives.

    The single home of the fetch-and-refuse-a-partial-set rule, shared by the
    list-returning and the streaming callers below so the two cannot drift.
    A second hand-written copy of "count the skips and raise" is exactly the
    shape that ends with one caller quietly loading half a dataset.

    `concurrent_api_calls` returns None for a concept it could not fetch. Those
    are dropped rather than yielded, the skip count is always logged, and any
    skip raises -- AFTER every good result has been yielded, so a consumer that
    wrote them must treat the raise as "discard what you wrote".

    Why a skip raises at all: the retry in `concurrent_api_calls` already
    absorbs transience with three backed-off attempts, so a concept still
    unfetched after that means the source is refusing us. Loading anyway would
    publish a hole that nothing downstream can tell from a drug that genuinely
    has no class. This used to be `results.append(result)` unconditionally,
    which returned the Nones AS DATA and printed a full-looking count; it never
    mattered while the 429 path raised NameError on the first rate limit, and
    repairing that retry is exactly what made it matter.

    RETIRED CONCEPTS (only when `is_retired` is given; umls is the one caller).
    A `RetiredConcept` is neither yielded nor a skip: it is counted, appended to
    `retired_urls` when the caller passed a list, and allowed -- up to
    `max_retired_fraction` of the round. More than that raises: a source that
    answers "not found" for that share of what we asked about is being asked
    the wrong question (a wrong source, version or path 404s EVERY concept),
    and that must never load as an empty-but-green round.
    """
    if is_retired is not None and max_retired_fraction is None:
        raise ValueError("is_retired needs a max_retired_fraction: the bound is the half of the rule no single answer can check")
    skipped = 0
    fetched = 0
    retired = 0
    done = 0
    requested = len(url_list)
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        process_func = partial(concurrent_api_calls, is_retired=is_retired,
                               rate_limit_attempts=rate_limit_attempts)
        # ⚠ SUBMITTED IN CHUNKS, not in one executor.map over the whole list.
        #
        # executor.map submits EVERY future up front and has no back-pressure:
        # a completed future holds its result until the consumer reaches it.
        # So streaming each yielded result to disk did NOT bound memory on its
        # own -- measured with a stub that answers instantly, streaming 40,000
        # results peaked at 1,128 MB, identical to building the list, because
        # all 40,000 results sat in their futures before the first was written.
        #
        # Production is paced by the network and would usually hide that, but
        # memory safety that depends on the source being SLOW is not safety:
        # a warm cache or a faster link puts rxclass straight back over the
        # 7.8 GB, no-swap warehouse's ceiling. Chunking bounds what can ever be
        # in flight to CHUNK results, whatever the producer's speed, and keeps
        # input order both within and across chunks.
        for start in range(0, requested, _FETCH_CHUNK):
            chunk = url_list[start:start + _FETCH_CHUNK]
            for result in executor.map(process_func, chunk):
                done += 1
                if result is None:
                    skipped += 1
                elif isinstance(result, RetiredConcept):
                    retired += 1
                    if retired_urls is not None:
                        retired_urls.append(result.url)
                else:
                    fetched += 1
                    yield result
                if done % 500 == 0:  # Log every 500 concepts
                    logging.info(f"Made {done} API calls so far...")

    retired_part = f"{retired} retired (not in the source's current release), " if is_retired is not None else ""
    logging.info(
        f"Concurrent API calls: {fetched} fetched of {requested} requested, "
        f"{retired_part}{skipped} skipped."
    )

    problems = []
    if skipped:
        problems.append(
            f"{skipped} of {requested} concepts could not be fetched after retries "
            f"(most often a sustained HTTP 429 or 5xx from the source)"
        )
    if is_retired is not None and retired > max_retired_fraction * requested:
        problems.append(
            f"{retired} of {requested} concepts ({retired / requested:.1%}) answered "
            f"404 not-found, more than the {max_retired_fraction:.0%} a release "
            f"retires: that is a broken request (a wrong source, version or path "
            f"404s every concept), not retirements"
        )
    if problems:
        raise RuntimeError(
            "; ".join(problems) + ". Failing rather than loading a partial set -- "
            "a missing class is indistinguishable downstream from a drug that has none."
        )


def get_concurrent_api_results(url_list: list):
    """
    Every result as a LIST. Used by rxnorm_historical, whose volume fits in
    memory (umls uses the retired-aware variant below).

    ⚠ Do not use this for rxclass. It holds every response at once, and for
    rxclass that is ~125k responses: the extract task peaked at 5,235 MB
    against 5,886 MB available on the 7.8 GB, no-swap warehouse box, having
    already been OOM-killed there at anon-rss 3.3 GB when the box was busier.
    Use `stream_concurrent_api_results_to_jsonl` instead.
    """
    return list(_iter_concurrent_api_results(url_list))


def get_concurrent_api_results_allowing_retired(url_list: list, is_retired, max_retired_fraction):
    """
    `get_concurrent_api_results`, except that a 404 `is_retired(url, body)`
    accepts is a RETIRED concept rather than a failure, up to
    `max_retired_fraction` of `url_list` (see `_iter_concurrent_api_results`).

    Returns `(results, retired_urls)`. ⚠ The URLs are the requested ones, so
    for UMLS they carry the API key: turn them into concept ids before they go
    anywhere a person reads (`umls/uts.py#summarize_retired`).
    """
    retired_urls = []
    results = list(_iter_concurrent_api_results(
        url_list,
        is_retired=is_retired,
        max_retired_fraction=max_retired_fraction,
        retired_urls=retired_urls,
    ))
    return results, retired_urls


def stream_concurrent_api_results_to_jsonl(url_list: list, jsonl_path: str,
                                           max_workers: int = 10,
                                           rate_limit_attempts=None) -> int:
    """
    Fetch concurrently and write each result to `jsonl_path` as it arrives.

    Memory stays flat: a result is serialised and dropped the moment it is
    yielded, instead of joining a list of every response. The line format is
    identical to `write_json_lines`, so `iter_json_lines` reads it unchanged.

    ⚠ ATOMIC, because a partial file here is worse than no file. Writes go to
    `<path>.partial` and are renamed over `jsonl_path` only after the fetch has
    finished WITHOUT a skip. If anything raises -- a skipped concept, a network
    failure, the task being killed -- the partial is removed and the previous
    good `jsonl_path` is left exactly as it was. Nothing downstream can ever
    read a half-written extract, and a failed run cannot destroy the last good
    one.

    Returns the number of results written.
    """
    partial_path = f"{jsonl_path}.partial"
    written = 0
    try:
        with open(partial_path, 'w') as f:
            for result in _iter_concurrent_api_results(
                    url_list, max_workers=max_workers,
                    rate_limit_attempts=rate_limit_attempts):
                f.write(json.dumps(result))
                f.write('\n')
                written += 1
        # Only reached when the generator finished without raising.
        os.replace(partial_path, jsonl_path)
    except BaseException:
        # BaseException, not Exception: Airflow cancels a task with a signal
        # that surfaces as a non-Exception, and a half-written .partial must
        # not survive that either.
        try:
            os.remove(partial_path)
        except OSError:
            pass
        raise
    return written

def get_rxcuis(ttys:list, active_only:bool = False) -> list:
    settings = ''
    if active_only:
        settings += " and suppress = 'N'"
        
    from airflow.hooks.postgres_hook import PostgresHook

    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    engine = pg_hook.get_sqlalchemy_engine()

    ttys_str = ', '.join(f"'{item}'" for item in ttys)
    df = pd.read_sql(
            f"select distinct rxcui from sagerx_lake.rxnorm_rxnconso where tty in ({ttys_str}) and sab = 'RXNORM'{settings}",
            con=engine
        )
    rxcuis = list(df['rxcui'])

    print(f"Number of RXCUIs: {len(rxcuis)}")
    return rxcuis

def get_rxcuis_from_rxnorm_api(ttys:list) -> list:
    ttys_str = '+'.join(ttys)

    # NOTE: this API seems to only return ACTIVE RXCUIs
    # this is important to note for things like RxNorm Historical
    # which probably requires more than just currently active RXCUIs
    base_url = f"https://rxnav.nlm.nih.gov/REST/allconcepts.json?tty={ttys_str}"

    json = fetch_json(base_url)
    concepts = json['minConceptGroup']['minConcept']
    rxcuis = [concept['rxcui'] for concept in concepts]

    print(f"Number of RxCUIs: {len(rxcuis)}")
    return rxcuis

# Function to convert camelCase to snake_case
def camel_to_snake(name):
    return re.sub(r'(?<!^)(?=[A-Z])', '_', name).lower()

# Function to convert free-text column names into snake_case
def free_text_to_snake(name: str) -> str:
    """Convert free-text column names into snake_case."""
    if name is None:
        return ""
    name = str(name).strip()
    name = re.sub(r"\s+", "_", name)
    name = re.sub(r"[^0-9a-zA-Z_]", "_", name)
    name = re.sub(r"_+", "_", name)
    return name.lower().strip("_")


# ── HTTP with retries and a TIMEOUT ──────────────────────────────────────────
#
# WHY: a bare `requests.get` has NO timeout and NO retry, so one dropped
# connection kills a whole DAG run. Measured 2026-09-08: the `vsac` DAG failed
# with `ConnectionResetError(104, 'Connection reset by peer')` from
# cts.nlm.nih.gov part-way through its OID loop — and it had failed the same way
# on 08-26 and 08-28 while succeeding in between. That is the shape of a DAG that
# loops over hundreds of requests: the chance that AT LEAST ONE is reset grows
# with the loop, so the run flaps rather than failing honestly. Since the
# warehouse DAG-health beat now pages on a red DAG, a flapping run is not just
# noise — it is what teaches people to ignore the alarm.
#
# ⚠ NO method restriction is passed. urllib3 renamed `method_whitelist` to
# `allowed_methods` in 1.26, so naming either one pins this file to a urllib3
# version (the image is on 1.26.14 today); the default already retries idempotent
# methods, which is every call here.
#
# ⚠ A timeout is NOT optional. Without one a hung peer blocks the worker slot
# until Airflow's own dagrun_timeout (8h) fires — a stall that looks like a slow
# source rather than a dead one.
DEFAULT_HTTP_TIMEOUT = 60

def http_session(total: int = 5, backoff_factor: float = 1.0) -> requests.Session:
    """A requests Session that retries connection errors and 429/5xx with
    exponential backoff. Use it for any external API a DAG loops over."""
    session = requests.Session()
    retry = Retry(
        total=total,
        connect=total,
        read=total,
        status=total,
        backoff_factor=backoff_factor,
        status_forcelist=(429, 500, 502, 503, 504),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session
