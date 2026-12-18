"""GOES-East GLM lightning (L2 LCFA, 20-s files) gridded as rainscope's glm_density: a cosecha reaper like MRMSReaper.

    python reapers/glm.py latest --bbox 29.296 36.224 -101.225 -93.175 --out glm.nc
    python reapers/glm.py "2026-06-22 12:00Z" "2026-06-22 13:00Z" --out glm.zarr

reap() returns glm_density (event count) and glm_energy_density (J) per 5-min bin (time = bin start) on a fixed
0.1-degree grid (cell centres at edge + 0.05), as rainscope's training data. (start, end) bins every event in
[start, end), start floored to 5 min; "latest" is the last hour of bins ending at least 2 min ago, so their files
have landed. Low memory (for a Lambda): with a spatial_subset the grid is cropped before any file is read, and the
files are read one at a time, holding only their events. Requires cosecha.
"""

from __future__ import annotations

import argparse
import io
import re
import time
from datetime import timedelta
from typing import Any, Literal

import h5netcdf
import numpy as np
import pandas as pd
import s3fs
import xarray as xr
from cosecha._logging import logger
from cosecha._utils import apply_gridded_transformations, parse_date_range, wrap_errors
from cosecha.exceptions import APIError, ReaperError
from cosecha.reaping.base import GriddedReaper

PRODUCT = "GLM-L2-LCFA"
GOES19 = pd.Timestamp("2025-04-04", tz="UTC")      # GOES-19's GLM replaces GOES-16's
RES, LAT0, LAT1, LON0, LON1 = 0.1, 20.0, 55.0, -130.0, -60.0
BIN = pd.Timedelta(minutes=5)
FILE = pd.Timedelta(seconds=20)                    # each file holds 20 s of events
EVENT_VARS = ("event_time_offset", "event_lat", "event_lon", "event_energy")


def file_start(key: str) -> pd.Timestamp:
    """Start time in a GLM file name (..._sYYYYJJJHHMMSS..._e...)."""
    return pd.to_datetime(re.search(r"_s(\d{13})", key)[1], format="%Y%j%H%M%S", utc=True)


def centres(lo: float, hi: float, bounds: tuple[float, float] | None) -> np.ndarray:
    """Cell centres of one axis of the 0.1-degree grid, within `bounds` if given."""
    c = np.arange(lo, hi - 1e-9, RES) + RES / 2
    return c if bounds is None else c[(c >= bounds[0]) & (c <= bounds[1])]


def crop_offset(axis: np.ndarray, origin: float) -> int:
    """Index in the full grid (edge `origin`) of the first cell of a cropped axis of cell centres."""
    return round((axis[0] - RES / 2 - origin) / RES)


def add_events(density: np.ndarray, energy: np.ndarray, events: tuple[np.ndarray, ...], t0: np.datetime64,
               y0: int, x0: int) -> None:
    """Add one file's (times, lat, lon, energy) events in place to the (time, lat, lon) count and energy grids,
    whose first bin starts at t0 and whose crop starts at cell (y0, x0) of the full grid; other events are dropped."""
    t, la, lo, e = events
    idx = ((t - t0) // BIN.to_timedelta64(),
           np.floor((la - LAT0) / RES).astype("int64") - y0,
           np.floor((lo - LON0) / RES).astype("int64") - x0)
    ok = np.logical_and.reduce([(i >= 0) & (i < size) for i, size in zip(idx, density.shape)])
    idx = tuple(i[ok] for i in idx)
    np.add.at(density, idx, 1.0)
    np.add.at(energy, idx, e[ok])


class GLMReaper(GriddedReaper):
    """Reaper for GOES-East GLM events, gridded to 5-min, 0.1-degree counts and energy."""

    def __init__(self, dates: Literal["latest"] | tuple[str, str],
                 transformations: dict[str, Any] | None = None) -> None:
        """dates: "latest" or (start, end); transformations: cosecha's, e.g. a spatial_subset."""
        super().__init__()
        if dates == "latest":
            self.end_date = (pd.Timestamp.now(tz="UTC") - timedelta(minutes=2)).floor(BIN)
            self.start_date = self.end_date - timedelta(hours=1)
        else:
            start, self.end_date = parse_date_range(*dates)
            self.start_date = start.floor(BIN)
        self.transformations = transformations
        box = (transformations or {}).get("spatial_subset", {})
        self.lat = centres(LAT0, LAT1, box.get("lat_bounds"))
        self.lon = centres(LON0, LON1, box.get("lon_bounds"))
        self.aws = s3fs.S3FileSystem(anon=True, config_kwargs={"connect_timeout": 30, "read_timeout": 60})

    def _validate_params(self) -> None:
        """Dates are validated by parse_date_range at construction."""

    def list_files(self) -> list[str]:
        """Every GLM file currently on S3 that can hold events of the date range, by start (possibly empty)."""
        lo, hi = self.start_date - timedelta(minutes=1), self.end_date + timedelta(minutes=1)   # events straddle files
        files = []
        for h in pd.date_range(lo.floor("h"), hi, freq="h"):
            bucket = "noaa-goes19" if h >= GOES19 else "noaa-goes16"
            try:
                files += self.aws.ls(f"{bucket}/{PRODUCT}/{h:%Y/%j/%H}/", refresh=True)
            except FileNotFoundError:
                logger.debug(f"No GLM files for {h}, skipping.")
        return sorted(f for f in files if lo <= file_start(f) < hi)

    def landed_through(self) -> pd.Timestamp:
        """Time through which every GLM file of the date range has landed: files land in start order, so every file
        before the latest one listed is there."""
        files = self.list_files()
        if not files:
            raise APIError("No GLM files found for the requested times.")
        return file_start(files[-1])

    def _find_available_files(self) -> list[str]:
        files = self.list_files()
        if not files:
            raise APIError("No GLM files found for the requested times.")
        if file_start(files[-1]) < self.end_date:
            logger.warning(f"GLM files have landed only through {file_start(files[-1])}: "
                           f"bins up to {self.end_date} may be undercounted.")
        else:
            expected = (self.end_date - self.start_date + timedelta(minutes=1)) // FILE
            found = sum(file_start(f) < self.end_date for f in files)
            if found < expected:
                logger.warning(f"Found {found} of {expected} GLM files before {self.end_date}: counts may be low.")
        return files

    def _read(self, file: str) -> tuple[np.ndarray, ...] | None:
        """(event times, lat, lon, energy) of one file (~0.5 MB), retried; None if it cannot be read.

        Only the four event variables are decoded: opening the whole file with xarray is 12x slower.
        """
        for attempt in range(3):
            try:
                with h5netcdf.File(io.BytesIO(self.aws.cat_file(file)), "r") as f:
                    if "event_lat" not in f:
                        return None
                    ds = xr.decode_cf(xr.Dataset({v: xr.Variable(f[v].dimensions, f[v][...], dict(f[v].attrs))
                                                  for v in EVENT_VARS}))
                    return tuple(ds[v].values for v in EVENT_VARS)
            except Exception as e:  # noqa: BLE001 -- retried, then the file is skipped
                logger.warning(f"Attempt {attempt + 1} failed for {file}: {e}")
                time.sleep(2**attempt)
        return None

    def _reap(self) -> xr.Dataset:
        """Bin every event of the date range into 5-min counts and energy, one file at a time."""
        with wrap_errors(ReaperError, "GLM reaping failed"):
            n = int(np.ceil((self.end_date - self.start_date) / BIN))
            density = np.zeros((n, len(self.lat), len(self.lon)), "float32")
            energy = np.zeros_like(density)
            t0 = self.start_date.tz_convert(None).to_datetime64()
            y0, x0 = crop_offset(self.lat, LAT0), crop_offset(self.lon, LON0)
            for ev in map(self._read, self._find_available_files()):
                if ev is not None:
                    add_events(density, energy, ev, t0, y0, x0)
            logger.info(f"Reaped {int(density.sum())} GLM events in {n} bins")
            ds = xr.Dataset({"glm_density": (("time", "latitude", "longitude"), density),
                             "glm_energy_density": (("time", "latitude", "longitude"), energy)},
                            coords={"time": t0 + np.arange(n) * BIN.to_timedelta64(),
                                    "latitude": self.lat, "longitude": self.lon})
            return apply_gridded_transformations(ds, self.transformations)