#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# cog_finalizer.py from https://github.com/sgofferj/python-sentinel-pipeline
#
# Copyright Stefan Gofferje
#
# Licensed under the Gnu General Public License Version 3 or higher (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at https://www.gnu.org/licenses/gpl-3.0.en.html
#

"""
Finalizer module for converting tiled GeoTIFFs to Cloud Optimized GeoTIFF (COG).
"""

import json
import os
from typing import Dict, List

import rasterio as rio
from osgeo import gdal

import constants as c
import functions as func


COG_TAG = "COG_FINALIZED"


def _overviews_readable(path: str) -> bool:
    """Verify every band's smallest overview actually decodes.

    gdaladdo can fail part-way (for example when the disk fills up), leaving
    an overview directory that looks present but contains unreadable data.
    """
    try:
        ds = gdal.Open(path, gdal.GA_ReadOnly)
        if ds is None:
            return False
        for band_idx in range(1, ds.RasterCount + 1):
            band = ds.GetRasterBand(band_idx)
            if band is None or band.GetOverviewCount() <= 0:
                return False
            overview = band.GetOverview(band.GetOverviewCount() - 1)
            if overview is None or overview.ReadRaster(0, 0, 1, 1) is None:
                return False
        ds = None
        return True
    except Exception:
        return False


def is_cog(path: str) -> bool:
    """Check if a GeoTIFF was already finalized as a COG by our pipeline."""
    try:
        with rio.open(path) as src:
            # The COG_FINALIZED tag alone is not trusted: gdal.Warp copies
            # source metadata, so ROI crops inherit the tag from their
            # (converted) parent without being COGs themselves. Require
            # internal overviews as proof of finalization.
            if not src.overviews(1):
                return False
            if src.tags().get(COG_TAG) == "YES":
                return _overviews_readable(path)
            # Legacy COGs without our tag: require COG-default 512x512 blocks.
            # A raw render is tiled at 256, so it cannot pass just because a
            # failed conversion later added overviews to it.
            if src.block_shapes and all(
                shape == (512, 512) for shape in src.block_shapes
            ):
                return _overviews_readable(path)
    except Exception:
        return False
    return False


def needs_finalization(path: str) -> bool:
    """Check whether an existing output still needs COG conversion or a sidecar.

    Used on resume: a crashed run can leave a complete, readable TIF that was
    never converted to COG or never got its metadata sidecar. Such files must
    not be re-rendered, but they do need to be finalized.
    """
    if not os.path.exists(path):
        return False
    if not is_cog(path):
        return True
    sidecar_path: str = path.replace(".tif", ".json")
    try:
        with open(sidecar_path, "r", encoding="utf-8") as f:
            json.load(f)
        return False
    except (OSError, ValueError):
        return True


def outputs_are_complete(
    visual_paths: Dict[str, str], analytic_paths: Dict[str, str]
) -> bool:
    """True when every requested output is readable and fully finalized.

    Lets a resumed run skip the expensive calibration/warp/render phase for
    products that were already finished before a crash.
    """
    for path in visual_paths.values():
        if not func.output_exists(path):
            return False
        if needs_finalization(path + ".tif"):
            return False
    for path in analytic_paths.values():
        if not func.output_exists(path):
            return False
    return True


def verify_finalized(
    visual_tifs: List[str], analytic_paths: Dict[str, str]
) -> List[str]:
    """Return outputs that are missing, unreadable or not finalized.

    Used after the finalize stage to decide whether a product really succeeded.
    If anything is incomplete (for example a COG/sidecar write failed because
    the disk filled up), the source dataset must be kept for a retry.
    """
    incomplete: List[str] = []
    for tif_path in visual_tifs:
        if not func.raster_is_valid(tif_path) or needs_finalization(tif_path):
            incomplete.append(tif_path)
    for path in analytic_paths.values():
        if not func.output_exists(path):
            incomplete.append(path + ".tif")
    return incomplete


def has_overviews(path: str) -> bool:
    """Check if a GeoTIFF has internal overviews."""
    try:
        with rio.open(path) as src:
            return len(src.overviews(1)) > 0
    except Exception:
        return False


def convert_to_cog(path: str) -> bool:
    """
    Converts a TIF to a Cloud Optimized GeoTIFF (COG).
    Skips if the file is already a COG.

    Uses GDAL's Python bindings instead of the gdal_translate CLI so the
    pipeline does not depend on external GDAL binaries (a broken/partial
    system GDAL install previously made every conversion fail in 0.0s,
    leaving raw renders that later failed verify_finalized()).
    Returns True when the file is a finalized COG afterwards.
    """
    if not os.path.exists(path):
        return False

    if is_cog(path):
        return True

    func.perf_logger.start_step(f"COG Conversion: {os.path.basename(path)}")
    tmp_path: str = path + ".tmp.tif"

    num_threads = os.getenv("GDAL_NUM_THREADS", str(c.WORKERS))

    options: List[str] = [
        "-of",
        "COG",
        "-co",
        "BIGTIFF=YES",
        "-co",
        "COMPRESS=DEFLATE",
        "-co",
        "LEVEL=6",
        "-co",
        f"NUM_THREADS={num_threads}",
        # The COG driver only reuses existing overviews for AUTO; raw renders
        # have none, so force generation to keep is_cog()/ATK expectations.
        "-co",
        "OVERVIEWS=IGNORE_EXISTING",
        "-mo",
        f"{COG_TAG}=YES",
    ]

    success = False
    try:
        result = gdal.Translate(tmp_path, path, options=options)
        result = None
        if not os.path.exists(tmp_path):
            raise RuntimeError(gdal.GetLastErrorMsg() or "gdal.Translate failed")
        os.replace(tmp_path, path)
        success = True
        print(f"Converted to COG: {os.path.basename(path)}", flush=True)
    except Exception as e:  # pylint: disable=broad-exception-caught
        print(f"Error converting {path} to COG: {e}", flush=True)
        func.perf_logger.log_info(f"COG conversion failed for {path}: {e}")
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
    finally:
        func.perf_logger.end_step()

    return success


def ensure_overviews(path: str) -> bool:
    """Add overviews if the GeoTIFF does not already have them.

    Uses GDAL's Python bindings instead of gdaladdo for the same reason as
    convert_to_cog(): no dependency on external GDAL binaries.
    """
    if not os.path.exists(path):
        return False

    if has_overviews(path):
        return True

    # Small ROI crops cannot take the full 2..32 ladder (sub-tile overview
    # levels error out), so derive levels from raster size.
    try:
        with rio.open(path) as src:
            min_dim = min(src.width, src.height)
    except Exception:
        return False
    levels = [2**i for i in range(1, 6) if min_dim // (2**i) >= 128]
    if not levels:
        return False

    print(f"Building overviews for {os.path.basename(path)}...", flush=True)
    try:
        ds = gdal.Open(path, gdal.GA_Update)
        if ds is None:
            raise RuntimeError(gdal.GetLastErrorMsg() or "gdal.Open failed")
        ds.BuildOverviews("AVERAGE", levels)
        ds = None
        print(f"Overview build complete: {os.path.basename(path)}", flush=True)
        return True
    except Exception as e:  # pylint: disable=broad-exception-caught
        # COGs opened read-only/write-protected can reject updates; rebuilding
        # the COG from scratch is the safe fallback.
        print(f"Warning: overview build failed for {path}: {e}", flush=True)
        if convert_to_cog(path):
            return True
        func.perf_logger.log_info(f"Overview build failed for {path}: {e}")
        return False


if __name__ == "__main__":
    pass
