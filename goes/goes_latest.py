"""Real-time GOES-East ingest for rainscope, the 0-3 h DFW rain nowcast: ABI bands or GLM density as model frames.

For a forecast issue time T (on the hour, UTC) the model takes N_FRAMES frames F = T-50, T-40, ..., T. One invocation
writes those frames for one product to a NetCDF whose valid_time is F:

- product "abi": ABI L2 MCMIPC bands from GOESReaper. Frame F uses the scan whose START is nearest
  F + goes_scan_offset_min, within 7 min (the issue frame F = T uses goes_scan_offset_min_last, default the same).
- product "glm": glm_density from GLMReaper. Frame F is the sum of the 5-min bins starting F-10 and F-5, i.e. the
  events in [F-10, F).

Nothing waits for data: frames are built from what is on S3 when the Lambda runs (it is meant to be triggered when new
data lands). Without an explicit issue_time, T is the latest issue time whose inputs have landed: for ABI the latest
hour whose issue frame has its final scan (the nearest one, so not just the nearest landed so far), for GLM the latest
hour whose files have landed through T. Consecutive hourly issue times tile valid_time, so the consolidator can append
every run to Icechunk.
"""

from __future__ import annotations

from typing import Sequence

import numpy as np
import pandas as pd
import xarray as xr
from cosecha import configure_logger
from cosecha._logging import logger
from cosecha.exceptions import APIError

from glm_reaper import BIN as GLM_BIN, GLMReaper
from goes_abi_reaper import GOESReaper, scan_start
from shared.constants import REGION_BOUNDS
from shared.utils import generate_default_path, parse_tz_aware_time, save_netcdf_to_s3

configure_logger(level="INFO")

PRODUCTS = ("abi", "glm")
N_FRAMES = 6
FRAME_STEP = pd.Timedelta(minutes=10)
SCAN_TOLERANCE = pd.Timedelta(minutes=7)
ISSUE_PERIOD = pd.Timedelta(hours=1)
LATEST_LOOKBACK = pd.Timedelta(hours=3)

REFLECTANCE = {"standard_name": "toa_lambertian_equivalent_albedo_multiplied_by_cosine_solar_zenith_angle",
               "units": "1"}
BRIGHTNESS_TEMPERATURE = {"standard_name": "toa_brightness_temperature", "units": "K"}
# band: (long name, CF attrs)
ABI_BANDS = {
    "C01": ("ABI band 1 (0.47 um, blue) reflectance", REFLECTANCE),
    "C02": ("ABI band 2 (0.64 um, red) reflectance", REFLECTANCE),
    "C03": ("ABI band 3 (0.86 um, veggie) reflectance", REFLECTANCE),
    "C07": ("ABI band 7 (3.9 um, shortwave window) brightness temperature", BRIGHTNESS_TEMPERATURE),
    "C08": ("ABI band 8 (6.2 um, upper-level water vapor) brightness temperature", BRIGHTNESS_TEMPERATURE),
    "C09": ("ABI band 9 (6.9 um, mid-level water vapor) brightness temperature", BRIGHTNESS_TEMPERATURE),
    "C10": ("ABI band 10 (7.3 um, lower-level water vapor) brightness temperature", BRIGHTNESS_TEMPERATURE),
    "C13": ("ABI band 13 (10.3 um, clean longwave window) brightness temperature", BRIGHTNESS_TEMPERATURE),
}


def frame_times(issue_time: pd.Timestamp) -> pd.DatetimeIndex:
    """The model's frame times for an issue time: T-50, T-40, ..., T."""
    return pd.date_range(end=issue_time, periods=N_FRAMES, freq=FRAME_STEP)


def scan_targets(frames: pd.DatetimeIndex, offset_min: float, offset_last_min: float) -> pd.DatetimeIndex:
    """Target scan start time of each frame: F + offset, with its own offset for the issue (last) frame."""
    offsets = [offset_min] * (len(frames) - 1) + [offset_last_min]
    return frames + pd.to_timedelta(offsets, unit="min")


def latest_issue_time(product: str, offset_last_min: float) -> pd.Timestamp:
    """The latest issue time whose issue-frame inputs are on S3 now: for ABI the latest hour whose issue frame has
    its final scan, for GLM the latest hour through which the files have landed."""
    now = pd.Timestamp.now(tz="UTC")
    dates = (now - LATEST_LOOKBACK, now)
    if product == "abi":
        return GOESReaper(dates=dates).latest_target(ISSUE_PERIOD, pd.Timedelta(minutes=offset_last_min),
                                                     SCAN_TOLERANCE)
    return GLMReaper(dates=dates).landed_through().floor(ISSUE_PERIOD)


def abi_frames(scans: xr.Dataset, frames: pd.DatetimeIndex, picks: Sequence[pd.Timestamp | None]) -> xr.Dataset:
    """Label each frame's picked scan (scans' time = scan start) by its frame time; frames without one are NaN."""
    read = set(pd.DatetimeIndex(scans.time.values))
    keep = [(f.tz_convert(None), s.tz_convert(None)) for f, s in zip(frames, picks)
            if s is not None and s.tz_convert(None) in read]
    for f in sorted(set(frames.tz_convert(None)) - {f for f, _ in keep}):
        logger.warning(f"No GOES scan for frame {f}: the frame is NaN.")
    ds = scans.sel(time=[s for _, s in keep])
    ds = (ds.assign_coords(scan_start_time=("time", ds.time.values))
          .assign_coords(time=[f for f, _ in keep])
          .rename(time="valid_time"))
    return ds.reindex(valid_time=frames.tz_convert(None))


def glm_frames(bins: xr.Dataset, frames: pd.DatetimeIndex) -> xr.Dataset:
    """Frame F = sum of the 5-min bins (time = bin start) in [F-10, F), labelled by valid_time F."""
    naive = frames.tz_convert(None)
    density = bins["glm_density"]
    frame = sum(density.sel(time=naive - k * GLM_BIN).assign_coords(time=naive)
                for k in range(1, FRAME_STEP // GLM_BIN + 1))
    return frame.rename(time="valid_time").to_dataset(name="glm_density")


def fetch_abi(issue_time: pd.Timestamp, bands: list[str], transformations: dict, offset_min: float,
              offset_last_min: float) -> tuple[GOESReaper, xr.Dataset]:
    """Pick each frame's scan from the scans on S3 now, read only those scans, frame them."""
    frames = frame_times(issue_time)
    targets = scan_targets(frames, offset_min, offset_last_min)
    # The listing extends a tolerance past the last window, so a later scan can show that a window is closed.
    lister = GOESReaper(dates=(targets.min() - SCAN_TOLERANCE, targets.max() + 2 * SCAN_TOLERANCE))
    picks = lister.nearest_scans(targets, SCAN_TOLERANCE)
    for f, t, (key, final) in zip(frames, targets, picks):
        logger.info(f"Frame {f:%Y-%m-%d %H:%M}: target {t:%H:%M:%S}, scan {scan_start(key) if key else 'MISSING'}")
        if not final:
            logger.warning(f"Frame {f:%Y-%m-%d %H:%M}: a scan nearer {t:%H:%M:%S} may still land, "
                           "so this frame may not use the nearest scan.")
    files = [key for key, _ in picks]

    chosen = sorted({k for k in files if k}, key=scan_start)
    if not chosen:
        raise APIError(f"No GOES scan within {SCAN_TOLERANCE} of any frame of issue time {issue_time}.")
    reaper = GOESReaper(dates=(scan_start(chosen[0]), scan_start(chosen[-1])), bands=bands,
                        transformations=transformations, files=chosen)
    scans = reaper.reap()
    return reaper, abi_frames(scans, frames, [scan_start(k) if k else None for k in files])


def fetch_glm(issue_time: pd.Timestamp, transformations: dict) -> tuple[GLMReaper, xr.Dataset]:
    """Bin the events of every frame from the files on S3 now, then frame them."""
    frames = frame_times(issue_time)
    reaper = GLMReaper(dates=(frames[0] - FRAME_STEP, issue_time), transformations=transformations)
    return reaper, glm_frames(reaper.reap(), frames)


def time_attrs(ds: xr.Dataset, title: str, issue_time: pd.Timestamp) -> xr.Dataset:
    """CF metadata shared by both products."""
    ds["valid_time"].attrs.update({"standard_name": "time", "long_name": "model frame time"})
    ds["latitude"].attrs.update({"standard_name": "latitude", "units": "degrees_north"})
    ds["longitude"].attrs.update({"standard_name": "longitude", "units": "degrees_east"})
    ds.attrs = {"Conventions": "CF-1.9", "title": title, "source": "NOAA GOES-East",
                "issue_time": issue_time.strftime("%Y-%m-%dT%H:%M:%SZ")}
    return ds


def transform_abi(ds: xr.Dataset, issue_time: pd.Timestamp, offset_min: float, offset_last_min: float) -> xr.Dataset:
    """Add CF metadata to ABI frames."""
    for band in [b for b in ds.data_vars if b in ABI_BANDS]:
        long_name, cf = ABI_BANDS[band]
        ds[band].attrs = {**cf, "long_name": long_name}
    ds["scan_start_time"].attrs.update({"long_name": "start time of the ABI scan used for the frame"})
    for d in ("x", "y"):
        ds[d].attrs.update({"units": "rad", "long_name": f"GOES fixed grid projection {d}-coordinate"})
    ds = time_attrs(ds, "GOES-East ABI L2 Cloud and Moisture Imagery (MCMIPC) frames", issue_time)
    ds.attrs.update({"goes_scan_offset_min": float(offset_min), "goes_scan_offset_min_last": float(offset_last_min),
                     "frame_rule": f"scan whose start is nearest valid_time + offset, within {SCAN_TOLERANCE}"})
    return ds


def transform_glm(ds: xr.Dataset, issue_time: pd.Timestamp) -> xr.Dataset:
    """Add CF metadata to GLM frames."""
    ds = ds.drop_vars("glm_energy_density", errors="ignore")
    ds["glm_density"].attrs = {"units": "count", "grid_mapping": "crs", "cell_methods": "valid_time: sum",
                               "long_name": "GLM flash events per 0.1 degree cell in the 10 min ending at valid_time"}
    ds = ds.assign_coords(crs=xr.DataArray(np.int32(0), attrs={
        "grid_mapping_name": "latitude_longitude",
        "longitude_of_prime_meridian": 0.0,
        "semi_major_axis": 6378137.0,
        "inverse_flattening": 298.257223563,
        "crs_wkt": 'GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]]',
    }))
    ds = time_attrs(ds, "GOES-East GLM flash event density frames", issue_time)
    ds.attrs["frame_rule"] = "events in [valid_time - 10 min, valid_time)"
    return ds


def main(product: str, issue_time: pd.Timestamp, output_path: str, bbox: Sequence[float], bands: list[str],
         offset_min: float, offset_last_min: float) -> xr.Dataset:
    """Fetch, frame and save one product's frames for an issue time; returns the saved frames."""
    if not output_path.lower().endswith(".nc"):
        raise ValueError("Output path must end with '.nc'")

    transformations = {"spatial_subset": {"lat_bounds": (bbox[1], bbox[3]), "lon_bounds": (bbox[0], bbox[2])}}
    logger.info(f"Fetching GOES {product} frames for issue time {issue_time}...")
    if product == "abi":
        reaper, frames = fetch_abi(issue_time, bands, transformations, offset_min, offset_last_min)
        reaper.data = transform_abi(frames, issue_time, offset_min, offset_last_min)
    else:
        reaper, frames = fetch_glm(issue_time, transformations)
        reaper.data = transform_glm(frames, issue_time)

    save_netcdf_to_s3(reaper, output_path)
    logger.info("Operation complete")
    return reaper.data


def handler(event=None, context=None):
    """AWS Lambda handler. Extracts parameters from the event dict and runs the pipeline."""
    if event is None:
        event = {}

    product = event.get("product")
    if product not in PRODUCTS:
        raise ValueError(f"product must be one of {PRODUCTS}, got {product!r}.")

    bands = event.get("bands", list(ABI_BANDS))
    if unknown := set(bands) - set(ABI_BANDS):
        raise ValueError(f"Unsupported ABI bands {sorted(unknown)}; supported: {list(ABI_BANDS)}.")
    offset_min = float(event.get("goes_scan_offset_min", 0))
    offset_last_min = float(event.get("goes_scan_offset_min_last", offset_min))

    if event.get("issue_time"):
        issue_time = pd.Timestamp(parse_tz_aware_time(event["issue_time"]))
        if issue_time != issue_time.floor("h"):
            raise ValueError(f"issue_time must be on the hour, got {issue_time}.")
    else:
        issue_time = latest_issue_time(product, offset_last_min)

    output_path = event.get("output_path") or generate_default_path(f"goes/{product}", issue_time, "nc")

    ds = main(
        product=product,
        issue_time=issue_time,
        output_path=output_path,
        bbox=event.get("bbox", REGION_BOUNDS),
        bands=bands,
        offset_min=offset_min,
        offset_last_min=offset_last_min,
    )

    body = {
        "message": "Success",
        "output_path": output_path,
        "product": product,
        "issue_time": issue_time.isoformat(),
        "frames": [pd.Timestamp(t).isoformat() for t in ds.valid_time.values],
    }
    if product == "abi":
        body["scan_start_times"] = [None if pd.isna(t) else pd.Timestamp(t).isoformat()
                                    for t in ds.scan_start_time.values]
        body["goes_scan_offset_min"] = offset_min
        body["goes_scan_offset_min_last"] = offset_last_min
    return {"statusCode": 200, "body": body}
