#!/usr/bin/env python
# coding: utf-8

# # NiCE CXone: hourly call pull (metadata + call detail + transcript
# when present)
#
# One run covers the prior hour. For every call (ACD Call ID) in the
# window it writes one JSON file with the call's metadata, its call
# detail and segments, and a transcript where one exists. Most calls will
# have none, and they still get a file.
#
# Files are written per cycle to `OUTPUT_DIR/<YYYY-MM-DD>/<HH>/`, where
# the date and hour (UTC) are when the window starts, e.g. a 17:00 to
# 18:00 window goes to `2026-12-02/17/`:
# - `metadata_<cycle>.csv`: raw metadata extract for the window (one row
#    per segment, untouched)
# - `call_<cycle>_<acd_call_id>.json`: one per call (structure in the
#    last cell)
# - `manifest_<cycle>.csv`: one row per call with status and counts
#
# Sources: Data Extraction (metadata), Media Playback (call detail and
# segment list), Interaction Analytics (transcript, one request per
# segment; a JSON 404 means that segment has no transcript).

import fcntl
import getpass
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Logging: all progress messages go through this logger at INFO level.
# (Under Airflow the root logger is already configured, so basicConfig
# is a harmless no-op there.)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("nice_cxone_hourly_pull")

NICE_ACCESS_KEY_ID = os.getenv("NICE_ACCESS_KEY_ID")
NICE_ACCESS_KEY_SECRET = os.getenv("NICE_ACCESS_KEY_SECRET")

# ## 1. Parameters
OUTPUT_DIR = "/data/datasets/nice_transcripts"

# login, Data Extraction, Media Playback
AUTH_BASE_URL = "https://na1.nice-incontact.com"

# Interaction Analytics (confirmed by the endpoint test)
IA_API_BASE_URL = "https://api-na1.niceincontact.com"

IA_TRANSCRIPT_PATH = "/interaction-analytics-gateway/v2/segments/{segment_id}/analyzed-transcript"

# Window (UTC). Default: the last full clock hour that ended at least
# INGEST_LAG_MINUTES ago.
# Airflow: set END_TIME_UTC to the end of the data hour (with a UTC offset)
# for repeatable retries.
LOOKBACK_HOURS = 1
INGEST_LAG_MINUTES = 30
ALIGN_TO_HOUR = True
_end_time_utc = os.getenv("END_TIME_UTC")
END_TIME_UTC = None
if _end_time_utc:
    _parsed_end_time = datetime.fromisoformat(_end_time_utc)
    if _parsed_end_time.tzinfo is None:
        raise ValueError("END_TIME_UTC must include a UTC offset")
    END_TIME_UTC = _parsed_end_time.astimezone(timezone.utc).replace(tzinfo=None)
METADATA_ENTITY = "recording-interaction-metadata"
METADATA_VERSION = "12"
# matching key for customers and prospects
ID_COLUMN_NAME = "ACD Call ID (e.g. Master Contact ID)"

# None = all calls in the window; set a small number for test runs
MAX_CALLS = None

# Media Playback default limit is 150 requests per 5 minutes
PLAYBACK_PAUSE_SECONDS = 2.1

IA_PAUSE_SECONDS = 0.5

# annotation types removed from saved transcripts ([] keeps everything)
DROP_ANNOTATIONS = ["keywordAnnotation"]

# log a one-line trace for the first few calls
TRACE_FIRST_CALLS = 3

# raise at the end if any call hit an error (so Airflow marks the task failed)
FAIL_ON_ERRORS = True

# **Credentials:** set `NICE_ACCESS_KEY_ID` and `NICE_ACCESS_KEY_SECRET`
# as environment variables (Airflow: Connection or secrets backend). If
# unset you are prompted, with hidden input. They are never logged or
# written to files.


out_dir = Path(OUTPUT_DIR).expanduser().resolve()
out_dir.mkdir(parents=True, exist_ok=True)


def write_atomic(path, data):
    """Write data through a unique temporary file in the same directory."""
    tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        if isinstance(data, bytes):
            tmp.write_bytes(data)
        else:
            tmp.write_text(data, encoding="utf-8")
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


session = requests.Session()
session.mount(
    "https://",
    HTTPAdapter(
        max_retries=Retry(
            total=3, backoff_factor=2, status_forcelist=[500, 502, 503, 504]
        )
    ),
)

_creds, _token = {}, {"value": None}


def authenticate():
    if not _creds:
        _creds["id"] = NICE_ACCESS_KEY_ID or getpass.getpass("Access Key ID: ")
        _creds["secret"] = NICE_ACCESS_KEY_SECRET or getpass.getpass(
            "Access Key Secret: "
        )
    r = session.post(
        f"{AUTH_BASE_URL}/authentication/v1/token/access-key",
        json={
            "accessKeyId": _creds["id"],
            "accessKeySecret": _creds["secret"],
        },
        timeout=30,
    )
    if r.status_code != 200:
        raise RuntimeError(f"Auth failed: HTTP {r.status_code} {r.text[:300]}")
    _token["value"] = r.json()["access_token"]


def api(method, path, base=None, _retry=True, **kw):
    if not _token["value"]:
        authenticate()
    r = session.request(
        method,
        f"{base or AUTH_BASE_URL}{path}",
        headers={"Authorization": f"Bearer {_token['value']}"},
        **kw,
    )
    # token expired: log in again once
    if r.status_code == 401 and _retry:
        authenticate()
        return api(method, path, base=base, _retry=False, **kw)
    return r


authenticate()
logger.info("Auth OK. Output folder: %s", out_dir)


# ## 2. Window
#
# Data Extraction allows one active call per tenant at a time, at least
# 30 seconds between calls, and (from Nov 17, 2026) a 15-day maximum
# range.
end = END_TIME_UTC or (
    datetime.now(timezone.utc).replace(tzinfo=None)
    - timedelta(minutes=INGEST_LAG_MINUTES)
)
end = (
    end.replace(minute=0, second=0, microsecond=0)
    if ALIGN_TO_HOUR
    else end.replace(microsecond=0)
)
start = end - timedelta(hours=LOOKBACK_HOURS)
CYCLE_ID = end.strftime("%Y%m%dT%H%M%SZ")

# <OUTPUT_DIR>/<day>/<hour the data starts>
run_dir = out_dir / start.strftime("%Y-%m-%d") / start.strftime("%H")
run_dir.mkdir(parents=True, exist_ok=True)
logger.info("Window (UTC): %s -> %s | cycle: %s", start, end, CYCLE_ID)
logger.info("Writing to: %s", run_dir)


# ## 3. Metadata (one file per cycle)
def find_url(o):
    if isinstance(o, str) and o.startswith("http"):
        return o
    for v in (
        o.values() if isinstance(o, dict) else o if isinstance(o, list) else []
    ):
        u = find_url(v)
        if u:
            return u


def find_key(o, names):
    if isinstance(o, dict):
        for k, v in o.items():
            if k.lower() in names and isinstance(v, (str, int)):
                return v
        o = list(o.values())
    if isinstance(o, list):
        for v in o:
            f = find_key(v, names)
            if f:
                return f


def extract_metadata(start, end, poll_every=30, timeout_s=1800):
    fmt = "%Y-%m-%d %H:%M:%S"
    r = api(
        "POST",
        "/data-extraction/v1/jobs",
        timeout=120,
        json={
            "entityName": METADATA_ENTITY,
            "version": METADATA_VERSION,
            "startDate": start.strftime(fmt),
            "endDate": end.strftime(fmt),
        },
    )
    if r.status_code not in (200, 201, 202):
        raise RuntimeError(
            f"Metadata job failed to start: HTTP {r.status_code} {r.text[:500]}"
        )
    try:
        resp = r.json()
    except ValueError:
        resp = r.text
    job_id = (
        resp.strip().strip('"')
        if isinstance(resp, str)
        else find_key(resp, {"jobid", "id"})
    )
    if not job_id:
        raise RuntimeError(f"No job id in response: {str(resp)[:300]}")
    logger.info("Metadata job started: %s", job_id)
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        time.sleep(poll_every)
        jr = api("GET", f"/data-extraction/v1/jobs/{job_id}", timeout=60)
        if jr.status_code != 200:
            raise RuntimeError(
                f"Job poll failed: HTTP {jr.status_code} {jr.text[:300]}"
            )
        jb = jr.json()
        status = str(find_key(jb, {"status", "state"}) or "").lower()
        logger.info("  job status: %s", status)
        if any(w in status for w in ("fail", "cancel", "expire")):
            raise RuntimeError(f"Job ended: {status}")
        url = find_url(jb)
        if url and any(w in status for w in ("succ", "complete", "done")):
            # presigned link, no bearer token, valid ~30 s
            d = session.get(url, timeout=300)
            d.raise_for_status()
            return d.content
    raise TimeoutError("Metadata job did not finish in time")


meta_path = run_dir / f"metadata_{CYCLE_ID}.csv"
# Only the Data Extraction stage needs serialization. Other runs can
# process calls and transcripts concurrently after this lock is released.
with (out_dir / ".data_extraction.lock").open("a") as lock_file:
    logger.info("Waiting for the NiCE Data Extraction slot")
    fcntl.flock(lock_file, fcntl.LOCK_EX)
    try:
        write_atomic(meta_path, extract_metadata(start, end))
    finally:
        # NiCE also requires at least 30 seconds between extraction requests.
        time.sleep(30)
        fcntl.flock(lock_file, fcntl.LOCK_UN)
meta = pd.read_csv(meta_path, dtype=str, keep_default_na=False)
logger.info(
    "Saved %s: %d segment rows, %d columns",
    meta_path.name,
    len(meta),
    len(meta.columns),
)

norm = lambda c: re.sub(r"[^a-z0-9]", "", c.lower())
by_norm = {norm(c): c for c in meta.columns}
ID_COLUMN = by_norm.get(norm(ID_COLUMN_NAME)) or next(
    (c for n, c in by_norm.items() if n.startswith("acdcallid")), None
)
SEG_COLUMN = by_norm.get("segmentid")
assert (
    ID_COLUMN
), "ACD Call ID column not found: set ID_COLUMN_NAME to its exact header"
logger.info("Key column: %s | segment column: %s", ID_COLUMN, SEG_COLUMN)


# ## 4. One JSON per call
#
# For each call: Media Playback gives the call detail and the full
# segment list (a transferred call has several segments), then each
# segment is asked for a transcript. A JSON 404 from Interaction
# Analytics means "no transcript for that segment" and is recorded as such.
# Short-lived signed media links are removed from the saved detail.
def scrub(o):
    """Drop signed URLs (short-lived credentials) from anything we
    save."""
    if isinstance(o, dict):
        return {
            k: scrub(v)
            for k, v in o.items()
            if not (isinstance(v, str) and re.search(r"X-Amz-|Signature=", v))
        }
    if isinstance(o, list):
        return [scrub(v) for v in o]
    return o


def drop_annotations(o, names=None):
    """Remove annotation entries named in DROP_ANNOTATIONS: dict keys, or
    list items whose key or type field matches."""
    names = {n.lower() for n in (DROP_ANNOTATIONS if names is None else names)}
    if not names:
        return o
    hit = lambda v: isinstance(v, str) and v.lower() in names
    if isinstance(o, dict):
        return {
            k: drop_annotations(v, names) for k, v in o.items() if not hit(k)
        }
    if isinstance(o, list):
        keep = [
            x
            for x in o
            if not (
                isinstance(x, dict)
                and (
                    any(hit(k) for k in x)
                    or any(
                        hit(x.get(f))
                        for f in (
                            "type",
                            "annotationType",
                            "@type",
                            "kind",
                            "name",
                        )
                    )
                )
            )
        ]
        return [drop_annotations(x, names) for x in keep]
    return o


def with_429_retry(fn, *a):
    r = fn(*a)
    if r.status_code == 429:
        time.sleep(60)
        r = fn(*a)
    return r


def fetch_playback(call_id):
    return api(
        "GET",
        "/media-playback/v1/contacts",
        timeout=60,
        params={
            "acd-call-id": call_id,
            "media-type": "all",
            "exclude-waveforms": "true",
        },
    )


def fetch_transcript(segment_id):
    return api(
        "GET",
        IA_TRANSCRIPT_PATH.format(segment_id=segment_id),
        base=IA_API_BASE_URL,
        timeout=60,
    )


def segments_from_playback(pb):
    # participantDataList[].segmentId is null by design; the real ids are in segmentsDataList.
    keep = (
        "segmentId",
        "startTime",
        "endTime",
        "openReasonType",
        "closeReasonType",
        "directionType",
    )
    segs = [
        {k: s.get(k) for k in keep}
        for i in (pb.get("interactions") or [])
        for s in ((i.get("data") or {}).get("segmentsDataList") or [])
        if s.get("segmentId")
    ]
    return sorted(segs, key=lambda s: s.get("startTime") or "")


def transcript_status(r):
    if r.status_code == 200:
        return "found"
    if r.status_code == 404:
        return "wrong_endpoint" if r.text.lstrip().startswith("<") else "none"
    if r.status_code in (401, 403):
        return "forbidden"
    return f"error_{r.status_code}"


def meta_rows_by_call():
    rows = {}
    for rec in meta.to_dict("records"):
        cid = rec.get(ID_COLUMN)
        if cid:
            rows.setdefault(cid, []).append(
                {k: v for k, v in rec.items() if v != ""}
            )  # drop empty columns
    return rows


by_call = meta_rows_by_call()
call_ids = list(by_call)[:MAX_CALLS] if MAX_CALLS else list(by_call)
logger.info("%d calls in window", len(call_ids))

# Preflight: any HTTP answer (even 401/404) proves the transcript host is
# reachable; a connection error means a firewall/DNS block.
try:
    pf = fetch_transcript("00000000-0000-0000-0000-000000000000")
    logger.info(
        "Transcript host reachable: HTTP %s from %s",
        pf.status_code,
        IA_API_BASE_URL,
    )
except requests.exceptions.RequestException as e:
    raise RuntimeError(
        f"Cannot connect to {IA_API_BASE_URL} from this machine ({type(e).__name__}). "
        "Ask the network team to allowlist that host on port 443, then re-run."
    ) from e

manifest = []
for n, call_id in enumerate(call_ids, 1):
    fpath = run_dir / f"call_{CYCLE_ID}_{call_id}.json"
    if fpath.exists():
        try:
            saved_status = json.loads(fpath.read_text(encoding="utf-8")).get(
                "processing_status"
            )
        except (OSError, ValueError):
            saved_status = None
        if saved_status == "ok":
            manifest.append(
                {
                    "acd_call_id": call_id,
                    "status": "already_written",
                    "file": fpath.name,
                }
            )
            continue
    rec = {
        "cycle_id": CYCLE_ID,
        "window_start_utc": start.isoformat(),
        "window_end_utc": end.isoformat(),
        "acd_call_id": call_id,
        "metadata": by_call[call_id],
        "call_detail": None,
        "segments": [],
        "transcript_lines": [],
        "has_transcript": False,
    }
    row = {
        "acd_call_id": call_id,
        "status": "ok",
        "playback_http": "",
        "segments": 0,
        "transcribed": 0,
        "text_lines": 0,
        "detail": "",
    }
    try:
        segs = []
        r = with_429_retry(fetch_playback, call_id)
        row["playback_http"] = r.status_code
        if r.status_code == 200:
            pb = r.json()
            rec["call_detail"] = scrub(pb)
            segs = segments_from_playback(pb)
        else:
            row["status"], row["detail"] = "playback_error", r.text[
                :150
            ].replace("\n", " ")
        time.sleep(PLAYBACK_PAUSE_SECONDS)
        known = {s["segmentId"] for s in segs}
        if SEG_COLUMN:  # also try segment ids listed in the metadata
            segs += [
                {"segmentId": m[SEG_COLUMN]}
                for m in by_call[call_id]
                if m.get(SEG_COLUMN) and m[SEG_COLUMN] not in known
            ]

        for seg in segs:
            try:
                r = with_429_retry(fetch_transcript, seg["segmentId"])
                st = transcript_status(r)
            except requests.exceptions.RequestException as e:
                r = None
                st = "unreachable"
                row["status"], row["detail"] = (
                    "transcript_unreachable",
                    f"{type(e).__name__}: {str(e)[:120]}",
                )
            out = {**seg, "transcript_status": st, "transcript": None}
            if st == "found":
                ia = drop_annotations(r.json())
                out["transcript"] = ia
                blocks = sorted(
                    ia.get("transcriptBlocks") or [],
                    key=lambda b: b.get("blockId", 0),
                )
                lines = [
                    {
                        "segment_id": seg["segmentId"],
                        "speaker": b.get("userType")
                        or b.get("channelName", ""),
                        "text": b["text"].strip(),
                    }
                    for b in blocks
                    if b.get("text")
                ]
                rec["transcript_lines"] += lines
                row["text_lines"] += len(lines)
                row["transcribed"] += 1
            elif st not in ("none", "unreachable"):
                row["status"] = f"transcript_{st}"
                row["detail"] = r.text[:150].replace("\n", " ")
            rec["segments"].append(out)
            time.sleep(IA_PAUSE_SECONDS)
        row["segments"] = len(segs)
        rec["has_transcript"] = row["transcribed"] > 0
        # a call with no segments means the lookups returned nothing: not "ok"
        if not segs and row["status"] == "ok":
            row["status"], row["detail"] = (
                "no_segments",
                "Media Playback returned no segments and metadata has no Segment ID",
            )
        if n <= TRACE_FIRST_CALLS:
            logger.info(
                "trace call %s: playback HTTP %s, segments %d, "
                "transcript statuses %s",
                call_id,
                row["playback_http"],
                len(segs),
                [x["transcript_status"] for x in rec["segments"]],
            )
        rec["processing_status"] = row["status"]
        write_atomic(fpath, json.dumps(rec, indent=2))
        row["file"] = fpath.name
    except Exception as e:
        row["status"], row["detail"] = (
            "exception",
            f"{type(e).__name__}: {str(e)[:150]}",
        )
    manifest.append(row)
    if n % 25 == 0 or n == len(call_ids):
        logger.info("[%d/%d] calls processed", n, len(call_ids))

man = pd.DataFrame(
    manifest,
    columns=[
        "acd_call_id",
        "status",
        "playback_http",
        "segments",
        "transcribed",
        "text_lines",
        "detail",
        "file",
    ],
)
write_atomic(run_dir / f"manifest_{CYCLE_ID}.csv", man.to_csv(index=False))
logger.info("Status counts:\n%s", man["status"].value_counts().to_string())
if "transcribed" in man:
    logger.info(
        "Calls with a transcript: %d of %d",
        int((man["transcribed"].fillna(0) > 0).sum()),
        len(man),
    )


for p in sorted(run_dir.glob(f"*{CYCLE_ID}*"))[:10]:
    logger.info("%10s  %s", f"{p.stat().st_size:,}", p.name)

bad = man[~man["status"].isin(["ok", "already_written"])] if len(man) else man
if len(bad):
    logger.info("Problems (first of each kind):")
    for st, g in bad.groupby("status"):
        logger.info("  %s x%d: %s", st, len(g), g["detail"].iloc[0])
    if FAIL_ON_ERRORS:
        raise RuntimeError(
            f"{len(bad)} call(s) had errors; see manifest_{CYCLE_ID}.csv"
        )


# ## Output structure: `call_<cycle>_<acd_call_id>.json`
#
# ```
# cycle_id, window_start_utc, window_end_utc, acd_call_id, has_transcript
# metadata:         [ one object per segment row, non-empty metadata
#                     columns only ]
# call_detail:      Media Playback response (signed media links removed)
# segments:         [ { segmentId, startTime, endTime, openReasonType,
#                       closeReasonType, directionType,
#                       transcript_status: found | none,
#                       transcript: full Interaction Analytics response
#                                   (transcriptBlocks, annotations,
#                                    summary) or null } ]
# transcript_lines: [ { segment_id, speaker (AGENT/CLIENT), text } ]
#                   flat, in order; empty when no transcript
# ```
#
# `transcript_status` values other than `found` or `none`
# (`wrong_endpoint`, `forbidden`, `unreachable`, `error_<code>`) mean the
# lookup itself failed. Those calls are flagged in the manifest, and the
# task fails when `FAIL_ON_ERRORS` is True.
#
# ## Airflow notes
# - Schedule `30 * * * *`. Pass data_interval_end minus 30 minutes
#   as `END_TIME_UTC` for repeatable retries. Existing call files are skipped.
# - NiCE allows one active Data Extraction call per tenant and requires
#   30 seconds between extraction calls. A shared file lock serializes only
#   metadata extraction; later call and transcript work can overlap.
# - The IA host must be allowlisted on the worker, along with the
#   login/Data Extraction host and the NiCE S3 bucket the metadata CSV
#   downloads from.
# - Credentials: Airflow Connection or secrets backend.