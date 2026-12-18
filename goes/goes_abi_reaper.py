"""GOES-East ABI L2 MCMIPC bands (CONUS, every 5 min) from NOAA's S3 buckets: a cosecha reaper like MRMSReaper.

    python reapers/goes.py latest --bands C13 --bbox 30.5 35.0 -100.5 -94.0 --out goes.zarr
    python reapers/goes.py "2026-06-22 12:00Z" "2026-06-22 12:59Z" --bands C02 C13 --out goes.nc

reap() returns (time, y, x) float32 bands (C01-C06 reflectance, C07-C16 brightness temperature in K) with 2-D
latitude / longitude from the ABI fixed grid; time is the scan start. Low memory (for a Lambda): files are read one
at a time through a temporary file, and with a spatial_subset only the window of the fixed grid covering it is
decoded, so a 50 MB CONUS file costs little more than its crop. Transformations then apply per file.
For real-time use, nearest_scans() picks the scan starting nearest each target time and says whether a nearer one
could still land, and latest_target() finds the latest time whose pick is final. Requires cosecha and pyproj.
"""

from __future__ import annotations

import argparse
import re
import shutil
import tempfile
import time
from datetime import timedelta
from typing import Any, Literal, Sequence

import numpy as np
import pandas as pd
import s3fs
import xarray as xr
from cosecha._logging import logger
from cosecha._utils import apply_gridded_transformations, parse_date_range, wrap_errors
from cosecha.exceptions import APIError, ReaperError
from cosecha.reaping.base import GriddedReaper
from pyproj import CRS, Transformer

PRODUCT = "ABI-L2-MCMIPC"
GOES19 = pd.Timestamp("2025-04-08", tz="UTC")      # GOES-19 replaces GOES-16 as GOES-East


def scan_start(key: str) -> pd.Timestamp:
    """Scan start time in an ABI file name (..._sYYYYJJJHHMMSS..._e...)."""
    return pd.to_datetime(re.search(r"_s(\d{13})", key)[1], format="%Y%j%H%M%S", utc=True)


def nearest_scan(starts: Sequence[pd.Timestamp], target: pd.Timestamp,
                 tolerance: pd.Timedelta) -> tuple[pd.Timestamp | None, bool]:
    """The scan start nearest `target` within `tolerance` (the earlier on a tie), and whether that pick is final.

    Scans land on S3 in start order, so once a scan starting at or after target + d is listed, no scan nearer than d
    can still arrive. Until then the nearest scan *landed* may not be the nearest scan: e.g. the scan 3:43 before the
    target while the one 1:17 after it is still being processed.
    """
    if not starts:
        return None, False
    latest = max(starts)
    near = [s for s in starts if abs(s - target) <= tolerance]
    if not near:
        return None, latest >= target + tolerance
    best = min(near, key=lambda s: (abs(s - target), s))
    return best, latest >= target + abs(best - target)


def latest_final_target(starts: Sequence[pd.Timestamp], period: pd.Timedelta, offset: pd.Timedelta,
                        tolerance: pd.Timedelta) -> pd.Timestamp:
    """The latest multiple of `period` (e.g. 1 h) whose target, time + offset, has its final nearest scan."""
    if not starts:
        raise APIError("No GOES scans found.")
    candidate = (max(starts) + tolerance - offset).floor(period)
    while candidate + offset >= min(starts) - tolerance:
        scan, final = nearest_scan(starts, candidate + offset, tolerance)
        if scan is not None and final:
            return candidate
        candidate -= period
    raise APIError("No time has its final nearest GOES scan among the listed scans.")


def geos(nc: xr.Dataset) -> tuple[Transformer, float]:
    """Fixed-grid projection -> lon/lat, and the satellite height (m): projection x, y = scan angle * height."""
    p = nc.goes_imager_projection
    crs = CRS.from_cf(p.attrs)
    return Transformer.from_crs(crs, crs.geodetic_crs, always_xy=True), float(p.perspective_point_height)


def fixed_grid_latlon(nc: xr.Dataset) -> tuple[np.ndarray, np.ndarray]:
    """Latitude and longitude of every pixel."""
    t, h = geos(nc)
    lon, lat = t.transform(*np.meshgrid(nc.x.values * h, nc.y.values * h))
    return lat.astype("float32"), lon.astype("float32")


def window(nc: xr.Dataset, box: dict) -> dict[str, slice]:
    """Index slices of the fixed grid covering a lat/lon box, with a 3-pixel pad."""
    t, h = geos(nc)
    (la0, la1), (lo0, lo1) = box["lat_bounds"], box["lon_bounds"]
    x0, y0, x1, y1 = t.transform_bounds(lo0, la0, lo1, la1, densify_pts=100, direction="INVERSE")
    out = {}
    for d, lo, hi in (("x", x0, x1), ("y", y0, y1)):
        c = nc[d].values * h
        pad = 3 * abs(c[1] - c[0])
        i = np.flatnonzero((c >= lo - pad) & (c <= hi + pad))
        out[d] = slice(i.min(), i.max() + 1)
    return out


class GOESReaper(GriddedReaper):
    """Reaper for GOES-East ABI L2 MCMIPC bands."""

    def __init__(self, dates: Literal["latest"] | tuple[str, str], bands: list[str] | None = None,
                 transformations: dict[str, Any] | None = None, files: list[str] | None = None) -> None:
        """dates: "latest" or (start, end), every scan starting in the range; bands: e.g. ["C13"] (default all);
        files: explicit scan keys to read instead of every scan in the range (e.g. picked from list_files())."""
        super().__init__()
        self.is_latest = dates == "latest"
        if self.is_latest:
            self.end_date = pd.Timestamp.now(tz="UTC")
            self.start_date = self.end_date - timedelta(hours=1)
        else:
            self.start_date, self.end_date = parse_date_range(*dates)
        self.bands = bands or [f"C{i:02d}" for i in range(1, 17)]
        self.transformations = transformations
        self.files = files
        self.aws = s3fs.S3FileSystem(anon=True, config_kwargs={"connect_timeout": 30, "read_timeout": 60})

    def _validate_params(self) -> None:
        """Dates are validated by parse_date_range at construction."""

    def list_files(self) -> list[str]:
        """Every scan currently on S3 starting in the date range, by scan start (possibly empty)."""
        files = []
        for h in pd.date_range(self.start_date.floor("h"), self.end_date, freq="h"):
            bucket = "noaa-goes19" if h >= GOES19 else "noaa-goes16"
            try:
                files += self.aws.ls(f"{bucket}/{PRODUCT}/{h:%Y/%j/%H}/", refresh=True)
            except FileNotFoundError:
                logger.debug(f"No GOES files for {h}, skipping.")
        return sorted((f for f in files if self.start_date <= scan_start(f) <= self.end_date), key=scan_start)

    def nearest_scans(self, targets: Sequence[pd.Timestamp],
                      tolerance: pd.Timedelta) -> list[tuple[str | None, bool]]:
        """For each target, the file of the scan starting nearest it within `tolerance` (or None) and whether that
        pick is final (see nearest_scan). Only scans in the date range count: it should run from the first
        target - tolerance to past the last target + tolerance, so a later scan can show that a window is closed."""
        by_start = {scan_start(f): f for f in self.list_files()}
        picks = [nearest_scan(list(by_start), pd.Timestamp(t), tolerance) for t in targets]
        return [(by_start[s] if s is not None else None, final) for s, final in picks]

    def latest_target(self, period: pd.Timedelta, offset: pd.Timedelta, tolerance: pd.Timedelta) -> pd.Timestamp:
        """The latest multiple of `period` whose target, time + offset, already has its final nearest scan among the
        scans of the date range (see latest_final_target)."""
        return latest_final_target([scan_start(f) for f in self.list_files()], period, offset, tolerance)

    def _find_available_files(self) -> list[str]:
        if self.files is not None:
            return sorted(self.files, key=scan_start)
        files = self.list_files()
        if not files:
            raise APIError("No GOES files found for the requested times.")
        return files[-1:] if self.is_latest else files

    def _read(self, file: str) -> xr.Dataset:
        """One scan's bands: only the window covering the spatial_subset if there is one.

        The file is streamed to a temporary file 8 MB at a time (s3fs.cat_file holds ~4x the file in memory) and
        only the window's chunks are decoded from it.
        """
        box = (self.transformations or {}).get("spatial_subset")
        with tempfile.TemporaryFile() as tmp:
            with self.aws.open(file, "rb", cache_type="none") as f:
                shutil.copyfileobj(f, tmp, 8 * 2**20)
            tmp.seek(0)
            with xr.open_dataset(tmp, engine="h5netcdf") as nc:
                if box:
                    nc = nc.isel(window(nc, box))
                lat, lon = fixed_grid_latlon(nc)
                return xr.Dataset({b: (("y", "x"), nc[f"CMI_{b}"].values.astype("float32")) for b in self.bands},
                                  coords={"y": nc.y.values, "x": nc.x.values,
                                          "latitude": (("y", "x"), lat), "longitude": (("y", "x"), lon)})

    def _process_single_file(self, file: str) -> xr.Dataset | None:
        for attempt in range(3):
            try:
                ds = self._read(file)
                break
            except Exception as e:  # noqa: BLE001 -- retried, then the scan is skipped
                logger.warning(f"Attempt {attempt + 1} failed for {file}: {e}")
                time.sleep(2**attempt)
        else:
            return None
        ds = ds.expand_dims(time=[scan_start(file).tz_convert(None)])
        return apply_gridded_transformations(ds, self.transformations)    # the exact crop, inside the window

    def _reap(self) -> xr.Dataset:
        """Fetch every scan in the date range, one file at a time, joined along time."""
        with wrap_errors(ReaperError, "GOES reaping failed"):
            scans = [d for d in map(self._process_single_file, self._find_available_files()) if d is not None]
            if not scans:
                raise APIError("No GOES data could be fetched.")
            logger.info(f"Reaped {len(scans)} GOES scans")
            return xr.concat(scans, dim="time")