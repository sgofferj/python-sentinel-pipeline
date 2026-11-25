#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# constants.py from https://github.com/sgofferj/python-sentinel-pipeline
#
# Copyright Stefan Gofferje
#
# Licensed under the Gnu General Public License Version 3 or higher (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at https://www.gnu.org/licenses/gpl-3.0.en.html
#

"""
Global constants and configuration for the Sentinel pipeline.
"""

import os
from typing import Dict

import numpy as np
from dotenv import load_dotenv

load_dotenv()

BASE_DIR: str = os.path.dirname(os.path.abspath(__file__))
# DATA_DIR can be used to move both temp and output to another drive
DATA_DIR: str = os.getenv("DATA_DIR", BASE_DIR)

# TARGET_DIR still overrides the output location if provided
TARGET_DIR: str = os.getenv("TARGET_DIR", os.path.join(DATA_DIR, "output"))
OUT_BASE: str = TARGET_DIR

# Intermediates are several GB (S1 especially), so keep them OFF tmpfs: a
# RAM-backed /tmp exhausts the user quota and competes with system memory.
# Default: XDG cache dir on the main disk; override with TMP_DIR.
_CACHE_HOME: str = os.getenv(
    "XDG_CACHE_HOME", os.path.join(os.path.expanduser("~"), ".cache")
)
TMP_DIR: str = os.path.abspath(
    os.path.expanduser(
        os.getenv("TMP_DIR", os.path.join(_CACHE_HOME, "sentinel-pipeline", "tmp"))
    )
)

DIRS: Dict[str, str] = {
    "DL": os.path.join(DATA_DIR, "temp"),
    "TMP": TMP_DIR,
    "OUT": OUT_BASE,
    # --- VISUAL (8-bit RGBA for Leaflet) ---
    "VIS_S1_VV": os.path.join(OUT_BASE, "visual/s1/vv"),
    "VIS_S1_VH": os.path.join(OUT_BASE, "visual/s1/vh"),
    "VIS_S1_RATIO": os.path.join(OUT_BASE, "visual/s1/ratio"),
    "VIS_S2_TCI": os.path.join(OUT_BASE, "visual/s2/tci"),
    "VIS_S2_TCI_GF": os.path.join(OUT_BASE, "visual/s2/tci_gf"),
    "VIS_S2_NIRFC": os.path.join(OUT_BASE, "visual/s2/nirfc"),
    "VIS_S2_NIRFC_GF": os.path.join(OUT_BASE, "visual/s2/nirfc_gf"),
    "VIS_S2_AP_GF": os.path.join(OUT_BASE, "visual/s2/ap_gf"),
    "VIS_S2_NDVI": os.path.join(OUT_BASE, "visual/s2/ndvi"),
    "VIS_S2_NDRE": os.path.join(OUT_BASE, "visual/s2/ndre"),
    "VIS_S2_NDBI": os.path.join(OUT_BASE, "visual/s2/ndbi"),
    "VIS_S2_NDBI_CLEAN": os.path.join(OUT_BASE, "visual/s2/ndbi_clean"),
    "VIS_S2_NBR": os.path.join(OUT_BASE, "visual/s2/nbr"),
    "VIS_S2_CAMO": os.path.join(OUT_BASE, "visual/s2/camo"),
    "VIS_S2_AP": os.path.join(OUT_BASE, "visual/s2/ap"),
    "VIS_S3_BT": os.path.join(OUT_BASE, "visual/s3/bt"),
    "VIS_S3_FIRE": os.path.join(OUT_BASE, "visual/s3/fire"),
    "VIS_S1_DELTA": os.path.join(OUT_BASE, "visual/s1/delta"),
    "VIS_FUSED": os.path.join(OUT_BASE, "visual/fused"),
    "VIS_ROI": os.path.join(OUT_BASE, "visual/roi"),
    # --- ANALYTIC (Float32 for Change Detection) ---
    "ANA_S1_VV": os.path.join(OUT_BASE, "analytic/s1/vv"),
    "ANA_S1_VH": os.path.join(OUT_BASE, "analytic/s1/vh"),
    "ANA_S2_NDVI": os.path.join(OUT_BASE, "analytic/s2/ndvi"),
    "ANA_S2_NDRE": os.path.join(OUT_BASE, "analytic/s2/ndre"),
    "ANA_S2_NDBI": os.path.join(OUT_BASE, "analytic/s2/ndbi"),
    "ANA_S2_NBR": os.path.join(OUT_BASE, "analytic/s2/nbr"),
    "ANA_S3_BT": os.path.join(OUT_BASE, "analytic/s3/bt"),
    # --- System ---
    "S1S2_LEGENDS": os.path.join(OUT_BASE, "legends"),
    "S1S2_LOGS": os.path.join(OUT_BASE, "logs"),
}

# Create missing directories
for directory in DIRS.values():
    if not os.path.exists(directory):
        print(f"{directory} does not exist - creating...", flush=True)
        os.makedirs(directory, exist_ok=True)

# Point Python's tempfile and GDAL scratch space at the same user dir so no
# library silently falls back to the RAM-backed /tmp.
os.environ["TMPDIR"] = TMP_DIR
os.environ["CPL_TMPDIR"] = TMP_DIR

print(f"Using {TMP_DIR} for temporary files", flush=True)

# ----- Parallelism -------------------------------------------------
# Default to 2 workers for 16GB systems, overridable via env
WORKERS: int = int(os.getenv("PIPELINE_WORKERS", "2"))
# Macro-block size for GPU saturation (2048^2 = 4M pixels)
BLOCK_SIZE: int = 2048

# ----- Sentinel 2 Band Mapping ---------------------------
# Source: Sentinel-2 L2A Product Specification (via GDAL SENTINEL2 Driver)
# 10m Subdataset
BAND_RED: int = 1  # B04 (665nm)
BAND_GRN: int = 2  # B03 (560nm)
BAND_BLU: int = 3  # B02 (490nm)
BAND_NIR: int = 4  # B08 (842nm)

# 20m Subdataset
BAND_RE1: int = 1  # B05 (705nm)
BAND_SW1: int = 5  # B11 (1610nm)
BAND_SW2: int = 6  # B12 (2190nm)

# ----- Sentinel 1 subdatasets --------------------------------------
DS_VV: int = 1
DS_VH: int = 2

# ----- S1 Backscatter Visual Stretch (fixed dB, absolute) --------------
# Per-pol windows preserve cross-scene calibration while compressing NESZ
# floor to black. Gemini: VV [-25,0], VH [-30,-5] (≈10.2 levels/dB over 25 dB).
# Analytic Float32 (ANA_S1_*) remains unclipped; this only affects 8-bit PNG.
S1_VV_DB_MIN: float = float(os.getenv("S1_VV_DB_MIN", "-25.0"))
S1_VV_DB_MAX: float = float(os.getenv("S1_VV_DB_MAX", "0.0"))
S1_VH_DB_MIN: float = float(os.getenv("S1_VH_DB_MIN", "-30.0"))
S1_VH_DB_MAX: float = float(os.getenv("S1_VH_DB_MAX", "-5.0"))
# Legacy aliases — kept for external imports, map to VV window
S1_DB_MIN: float = S1_VV_DB_MIN
S1_DB_MAX: float = S1_VV_DB_MAX

S1_RATIO_MIN: float = 0.5
S1_RATIO_MAX: float = 5.0

S2_REF_MIN: int = 1000
S2_REF_MAX: int = 4000

# Multi-temporal Normalization percentiles
S2_PCT_MIN: int = 2
S2_PCT_MAX: int = 98

# ----- Guided Filter Configuration --------------------------------
GF_RADIUS: int = int(os.getenv("GF_RADIUS", "2"))
GF_EPSILON: float = float(os.getenv("GF_EPSILON", "0.01"))
GF_GUIDANCE: str = os.getenv("GF_GUIDANCE", "B08")
# Detail enhancement: 0 = unchanged, 1 = standard, -1 = base only (smoothing)
GF_DETAIL_STRENGTH: float = float(os.getenv("GF_DETAIL_STRENGTH", "2.0"))

# AP-GF: SWIR super-resolution via synthetic panchromatic guide.
# G = w_B02*B02 + w_B03*B03 + w_B04*B04 + w_B08*B08 (weights should sum ~1.0)
GF_AP_RADIUS: int = int(os.getenv("GF_AP_RADIUS", str(GF_RADIUS)))
GF_AP_EPSILON: float = float(os.getenv("GF_AP_EPSILON", "0.005"))
GF_AP_DETAIL_STRENGTH: float = float(
    os.getenv("GF_AP_DETAIL_STRENGTH", str(GF_DETAIL_STRENGTH))
)
GF_AP_W_B02: float = float(os.getenv("GF_AP_W_B02", "0.1"))
GF_AP_W_B03: float = float(os.getenv("GF_AP_W_B03", "0.1"))
GF_AP_W_B04: float = float(os.getenv("GF_AP_W_B04", "0.4"))
GF_AP_W_B08: float = float(os.getenv("GF_AP_W_B08", "0.4"))

# ----- Sentinel 3 SLSTR Band Indices --------------------------------
S3_BAND_S7: int = 1  # 3.74 µm (MIR, fire)
S3_BAND_S8: int = 2  # 10.85 µm (TIR, fire)
S3_BAND_S9: int = 3  # 12.0 µm (TIR)
S3_BAND_F1: int = 4  # 3.74 µm (fire band, high range)
S3_BAND_F2: int = 5  # 10.85 µm (fire band, high range)

# ----- S3 Rendering Constraints -------------------------------------
S3_BT_MIN: float = 250.0  # Kelvin
S3_BT_MAX: float = 350.0  # Kelvin
S3_FIRE_THRESHOLD: float = 300.0  # Kelvin - minimum S7 for fire detection
S3_CLOUD_TEMP_THRESHOLD: float = 275.0  # Kelvin - S8 temp below which = cold cloud (false fire)

# ----- S1 Delta Rendering Constraints --------------------------------
S1_DELTA_MIN: float = float(os.getenv("S1_DELTA_MIN", "-3.0"))
S1_DELTA_MAX: float = float(os.getenv("S1_DELTA_MAX", "3.0"))
S1_DELTA_DAYS: int = int(os.getenv("S1_DELTA_DAYS", "14"))
S1_DELTA_VH_THRESH: float = float(os.getenv("S1_DELTA_VH_THRESH", "-25.0"))
S1_DELTA_GATE_DB: float = float(os.getenv("S1_DELTA_GATE_DB", "2.0"))
S1_DELTA_PALETTE: str = os.getenv("S1_DELTA_PALETTE", "grey-red")  # turbo, viridis, rdylgn, grey-rdbu, grey-red (magnitude)

# ----- NDVI Integrated Palette (from ndvi2.txt) ---------------------
NDVI_PALETTE: Dict[str, np.ndarray] = {
    "values": np.array(
        [-1.0, -0.2, 0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0]
    ),
    "r": np.array([0, 165, 204, 255, 255, 255, 255, 217, 163, 105, 61, 38, 0]),
    "g": np.array([0, 0, 153, 255, 235, 190, 145, 230, 204, 179, 145, 115, 68]),
    "b": np.array([0, 38, 0, 204, 175, 115, 55, 115, 89, 64, 43, 26, 0]),
}
