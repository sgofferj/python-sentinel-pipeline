#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# search.py from https://github.com/sgofferj/python-sentinel-pipeline
#
# Copyright Stefan Gofferje
#
# Licensed under the Gnu General Public License Version 3 or higher (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at https://www.gnu.org/licenses/gpl-3.0.en.html
#

"""
Satellite product search and logging module.
Handles OData queries for Sentinel-1, Sentinel-2, and Sentinel-3 and maintains local search logs.
"""

import json
import os
from typing import Any, Dict, List, Tuple, Optional

import constants as c
import copernicus as cop
import functions as func

# Connect to Copernicus CDSE
USERNAME: str = os.getenv("COPERNICUS_USERNAME", "")
PASSWORD: str = os.getenv("COPERNICUS_PASSWORD", "")
mycop: Any = cop.connect(USERNAME, PASSWORD)

USE_LOG: bool = os.getenv("USE_LOG", "true").lower() == "true"

# Even when the search watermark is stale (no new products for weeks), never
# look back further than this. Otherwise a stale `*_last.json` `time` lets old
# products re-enter the search window and get re-downloaded/re-processed.
MAX_LOOKBACK_DAYS: int = int(os.getenv("SEARCH_MAX_LOOKBACK_DAYS", "7"))


def _bounded_start(start_date: str) -> str:
    """Clamp a log-derived start date so a stale watermark cannot resurrect old products."""
    floor = func.offset_timestamp(func.this_moment(), hours=MAX_LOOKBACK_DAYS * 24)
    return floor if start_date < floor else start_date


def load_log(sat: str) -> Optional[Dict[str, Any]]:
    """Loads the last search log for a satellite."""
    log_path: str = os.path.join(c.DIRS["DL"], f"{sat}_last.json")
    if os.path.exists(log_path):
        try:
            with open(log_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, IOError):
            return None
    return None


def _file_title(feat: Dict[str, Any]) -> Optional[str]:
    """Return the product title (filename) from a search feature, if present."""
    props = feat.get("properties")
    if isinstance(props, dict):
        return props.get("title")
    return None


def update_last_run(sat: str, processed_files: List[Dict[str, Any]]) -> None:
    """
    Updates the JSON log by APPENDING newly processed files to the existing list.
    Ensures that files are only added to the 'already handled' list after successful processing.

    Deduplicates by both catalog ID and title. Title matching is what lets a
    `--downloaded` run (which only has locally-scanned directories, not catalog
    IDs) suppress a later full search from re-downloading the same products.
    The write is atomic so a crash cannot corrupt the resume watermark.
    """
    if not USE_LOG:
        return

    existing_log = load_log(sat) or {"time": "", "files": []}
    existing_files = existing_log.get("files", [])
    existing_ids = {f["id"] for f in existing_files if f.get("id")}
    existing_titles = {_file_title(f) for f in existing_files if _file_title(f)}

    # Only add truly new files to the log
    new_entries = []
    for f in processed_files:
        file_id = f.get("id")
        title = _file_title(f)
        if (file_id and file_id in existing_ids) or (title and title in existing_titles):
            continue
        new_entries.append(f)
        if file_id:
            existing_ids.add(file_id)
        if title:
            existing_titles.add(title)

    combined_files = existing_files + new_entries

    log_data: Dict[str, Any] = {
        "time": func.this_moment(),
        "files": combined_files,
    }

    log_path: str = os.path.join(c.DIRS["DL"], f"{sat}_last.json")
    tmp_path: str = log_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f_out:
        json.dump(log_data, f_out, indent=4)
    os.replace(tmp_path, log_path)

    print(
        f"Updated {sat} log: added {len(new_entries)} new files (Total handled: {len(combined_files)}).",
        flush=True,
    )


def search_s1(boxes: List[str]) -> Tuple[int, Dict[str, List[Dict[str, Any]]]]:
    """Searches for Sentinel-1 products. Returns (num_files, results_per_box)."""
    num_files: int = 0
    search_result: Dict[str, List[Dict[str, Any]]] = {}
    seen_ids = set()

    product_type: str = os.getenv("S1_PRODUCTTYPE", "GRD")
    sensor_mode: str = os.getenv("S1_SENSORMODE", "IW")
    max_records: int = int(os.getenv("S1_MAXRECORDS", "5"))
    sort_param: str = os.getenv("S1_SORTPARAM", "startDate")
    sort_order: str = os.getenv("S1_SORTORDER", "descending")

    # Start date logic: fallback to yesterday, but honor search log if USE_LOG is true
    start_date: str = os.getenv("S1_STARTDATE", func.yesterday())
    last_ids: List[str] = []
    last_titles: set = set()

    if USE_LOG:
        log = load_log("s1")
        if log:
            if not os.getenv("S1_STARTDATE"):
                # Apply a 24-hour look-back to account for cataloging delays
                log_time = log.get("time", start_date)
                start_date = _bounded_start(func.offset_timestamp(log_time, hours=24))
            last_ids = [f["id"] for f in log.get("files", []) if "id" in f]
            last_titles = {
                t for f in log.get("files", []) if (t := _file_title(f))
            }

    print(
        f"Searching S1 ({product_type}/{sensor_mode}) from {start_date} (Watermark: {log.get('time') if 'log' in locals() and log else 'N/A'})...",
        flush=True,
    )

    for box in boxes:
        status, result = mycop.productSearch(
            "Sentinel1",
            productType=product_type,
            sensorMode=sensor_mode,
            startDate=start_date,
            box=box,
            maxRecords=max_records,
            sortParam=sort_param,
            sortOrder=sort_order,
        )
        if status == 200:
            box_files: List[Dict[str, Any]] = []
            for feat in result["features"]:
                if file_id := feat.get("id"):
                    title = _file_title(feat)
                    if file_id in seen_ids:
                        continue
                    if USE_LOG and (
                        file_id in last_ids or (title and title in last_titles)
                    ):
                        continue
                    box_files.append(feat)
                    seen_ids.add(file_id)
                    num_files += 1
            search_result[box] = box_files

    print(
        f"Search complete. Found {num_files} unique new products across {len(boxes)} areas.",
        flush=True,
    )
    return num_files, search_result


def search_s2(boxes: List[str]) -> Tuple[int, Dict[str, List[Dict[str, Any]]]]:
    """Searches for Sentinel-2 products. Returns (num_files, results_per_box)."""
    num_files: int = 0
    search_result: Dict[str, List[Dict[str, Any]]] = {}
    seen_ids = set()

    product_type: str = os.getenv("S2_PRODUCTTYPE", "S2MSI2A")
    cloud_cover: int = int(os.getenv("S2_CLOUDCOVER", "5"))
    max_records: int = int(os.getenv("S2_MAXRECORDS", "5"))
    sort_param: str = os.getenv("S2_SORTPARAM", "startDate")
    sort_order: str = os.getenv("S2_SORTORDER", "descending")

    start_date: str = os.getenv("S2_STARTDATE", func.yesterday())
    last_ids: List[str] = []
    last_titles: set = set()

    if USE_LOG:
        log = load_log("s2")
        if log:
            if not os.getenv("S2_STARTDATE"):
                # 48h look-back (was 24h) — S2 L2A PublicationDate is typically
                # 3-6h after sensing (e.g. 2026-09-07T09:41 -> 15:23Z, 2026-09-07T09:30 -> 12:15Z)
                # but CDSE ingestion can be later and pipeline runs are ~24h apart.
                # 24h was enough to recover on next run, but caused split posting
                # across two evenings (see 2026-09-07 R136 09:30 vs R036 09:41).
                # 48h matches S3 and guarantees delayed products stay in window
                # even if runs are 36h apart.
                log_time = log.get("time", start_date)
                start_date = _bounded_start(func.offset_timestamp(log_time, hours=48))
            last_ids = [f["id"] for f in log.get("files", []) if "id" in f]
            last_titles = {
                t for f in log.get("files", []) if (t := _file_title(f))
            }

    # S2 search area is the union of all BBOXes (Suomenlahti + MK1 + home = ~800km wide).
    # With maxRecords=10 the CDSE $top is per-box but still too small when the box is
    # large and the most recent 10 that pass cloudCover are all from one orbit.
    # Fetch a larger window and trim to maxRecords after deduplication, like S3.
    fetch_limit = max(50, max_records * 5)

    print(
        f"Searching S2 ({product_type}, Cloud < {cloud_cover}%) from {start_date} (fetch_limit={fetch_limit}, want {max_records}/box, Watermark: {log.get('time') if 'log' in locals() and log else 'N/A'})...",
        flush=True,
    )

    for box in boxes:
        status, result = mycop.productSearch(
            "Sentinel2",
            productType=product_type,
            startDate=start_date,
            box=box,
            cloudCover=cloud_cover,
            maxRecords=fetch_limit,
            sortParam=sort_param,
            sortOrder=sort_order,
        )
        if status == 200:
            # Collect all new candidates for this box (dedup globally via seen_ids,
            # filter already-handled via last_ids) without yet polluting seen_ids.
            box_candidates: List[Dict[str, Any]] = []
            for feat in result["features"]:
                if file_id := feat.get("id"):
                    title = _file_title(feat)
                    if file_id in seen_ids:
                        continue
                    if USE_LOG and (
                        file_id in last_ids or (title and title in last_titles)
                    ):
                        continue
                    box_candidates.append(feat)

            # Per-box quota: when running incrementally (USE_LOG with history),
            # keep *all* new candidates within the time window — trimming would
            # discard valid low-cloud tiles when a day has two orbits (e.g.
            # 2026-09-07 R136 09:30 =12 tiles + R036 09:41 =11 tiles =23 total,
            # but Suomi+MK1 boxes each yield 10+10=20 with old trimming, losing 3-8).
            # Only enforce max_records on initial backfill (no log) to bound history.
            has_history = bool(USE_LOG and last_ids)
            if has_history:
                trimmed = box_candidates
            else:
                trimmed = box_candidates[:max_records]

            # Now commit to global dedup and counts.
            for feat in trimmed:
                seen_ids.add(feat["id"])
            search_result[box] = trimmed
            num_files += len(trimmed)

    print(
        f"S2 search complete. Found {num_files} unique new products across {len(boxes)} areas.",
        flush=True,
    )
    return num_files, search_result


def search_s3(boxes: List[str]) -> Tuple[int, Dict[str, List[Dict[str, Any]]]]:
    """Searches for Sentinel-3 products. Returns (num_files, results_per_box)."""
    num_files: int = 0
    search_result: Dict[str, List[Dict[str, Any]]] = {}
    seen_ids = set()

    product_type: str = os.getenv("S3_PRODUCTTYPE", "SL_1_RBT___")
    sensor_mode: str = os.getenv("S3_SENSORMODE", "NT")
    max_records: int = int(os.getenv("S3_MAXRECORDS", "5"))
    sort_param: str = os.getenv("S3_SORTPARAM", "startDate")
    sort_order: str = os.getenv("S3_SORTORDER", "descending")

    start_date: str = os.getenv("S3_STARTDATE", func.yesterday())
    last_ids: List[str] = []
    last_titles: set = set()

    if USE_LOG:
        log = load_log("s3")
        if log:
            if not os.getenv("S3_STARTDATE"):
                log_time = log.get("time", start_date)
                start_date = _bounded_start(func.offset_timestamp(log_time, hours=48))
            last_ids = [f["id"] for f in log.get("files", []) if "id" in f]
            last_titles = {
                t for f in log.get("files", []) if (t := _file_title(f))
            }

    # CDSE returns mixed product types — RBT is only ~15% of results, so fetch a
    # generous sample to reliably get max_records RBT products after filtering
    fetch_limit = max(100, max_records * 10)

    mode_filter = sensor_mode.upper()
    print(
        f"Searching S3 ({product_type}/{sensor_mode}) from {start_date} (fetch_limit={fetch_limit})...",
        flush=True,
    )

    for box in boxes:
        # S3 OData doesn't support productType/sensorMode as attribute filters
        # Filter by filename pattern instead
        status, result = mycop.productSearch(
            "Sentinel3",
            startDate=start_date,
            box=box,
            maxRecords=fetch_limit,
            sortParam=sort_param,
            sortOrder=sort_order,
        )
        if status == 200:
            box_candidates: List[Dict[str, Any]] = []
            for feat in result["features"]:
                title = feat.get("properties", {}).get("title", "")
                # Filter by product type in filename
                if product_type not in title:
                    continue
                # Filter by sensor mode: _NR_ = NRT, _NT_ = NTC
                if mode_filter == "NRT" and "_NR_" not in title:
                    continue
                if mode_filter == "NT" and "_NT_" not in title:
                    continue
                if file_id := feat.get("id"):
                    if file_id in seen_ids:
                        continue
                    if USE_LOG and (
                        file_id in last_ids or (title and title in last_titles)
                    ):
                        continue
                    box_candidates.append(feat)

            # Same trimming fix as S2: keep all new candidates incrementally,
            # only enforce per-box quota on initial backfill.
            has_history = bool(USE_LOG and last_ids)
            if has_history:
                trimmed = box_candidates
            else:
                trimmed = box_candidates[:max_records]

            for feat in trimmed:
                seen_ids.add(feat["id"])
            search_result[box] = trimmed
            num_files += len(trimmed)

    print(
        f"S3 search complete. Found {num_files} unique new products across {len(boxes)} areas.",
        flush=True,
    )
    return num_files, search_result
