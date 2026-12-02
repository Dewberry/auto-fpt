from cosecha.reaping.wpc import WPCQPFReaper
from cosecha import configure_logger
from datetime import datetime, timezone
import logging
import geopandas as gpd
import xarray as xr

from shared.utils import save_netcdf_to_s3, parse_tz_aware_time, generate_default_path

configure_logger(level="INFO")

DEFAULT_INIT_TIME = "latest"
DEFAULT_BOUNDARY = "s3://flood-warning/staging/payloads/metropolitan_planning_area.pq"
DEFAULT_BUFFER_DEG = 0.25
DEFAULT_FORECAST_HOURS = [6, 12, 18]

WPC_VARIABLE_MAPPING = {
    'tp': {'var_name': "qpf_6hr", 'attrs': {'standard_name': 'precipitation_amount', 'units': 'kg m-2', 'long_name': '6-hour Total Precipitation Forecast'}},
}


def get_boundary_bounds(boundary_path: str, buffer: float = DEFAULT_BUFFER_DEG) -> dict:
    """Read the boundary and return its buffered bounding box as a cosecha spatial_subset."""
    if boundary_path.endswith(".pq") or boundary_path.endswith(".parquet"):
        boundary = gpd.read_parquet(boundary_path)
    else:
        boundary = gpd.read_file(boundary_path)

    min_lon, min_lat, max_lon, max_lat = boundary.to_crs(4326).total_bounds
    return {
        'lat_bounds': (min_lat - buffer, max_lat + buffer),
        'lon_bounds': (min_lon - buffer, max_lon + buffer),
    }


def fetch_wpc_data(init_time: str, forecast_hours: list[int], bounds: dict) -> tuple[WPCQPFReaper, xr.Dataset]:
    """Fetch raw WPC QPF data for the given issuance (or 'latest') using Cosecha."""

    logging.info(f"Fetching WPC QPF data for init time {init_time}, forecast hours {forecast_hours}...")

    reaper = WPCQPFReaper(
        init_time=init_time,
        forecast_hours=forecast_hours,
        transformations={"spatial_subset": bounds},
    )

    return reaper, reaper.reap()


def transform(ds: xr.Dataset) -> xr.Dataset:
    """Apply transformations to the dataset, such as renaming variables and dropping unnecessary ones."""

    for var, attrs in WPC_VARIABLE_MAPPING.items():
        if var in ds.variables:
            ds[var].attrs = attrs['attrs']

    rename_mapping = {k: v['var_name'] for k, v in WPC_VARIABLE_MAPPING.items() if k in ds.variables}
    if rename_mapping:
        ds = ds.rename(rename_mapping)

    ds = ds.rename({"time": "init_time"})
    ds = ds.expand_dims({"init_time": [ds.init_time.values]})
    if "valid_time" in ds and "init_time" not in ds["valid_time"].dims:
        ds["valid_time"] = ds["valid_time"].expand_dims(init_time=ds.init_time)

    ds["init_time"].attrs = {
        "standard_name": "forecast_reference_time",
        "long_name": "initial time of forecast",
    }
    ds = ds.drop_vars(["surface", "level"], errors="ignore")

    ds.attrs = {
        "Conventions": "CF-1.9",
        "title": "WPC 6-hour Quantitative Precipitation Forecast (QPF)",
        }
    return ds


def main(init_time: str, output_path: str, forecast_hours: list[int], boundary_path: str) -> datetime:
    """Orchestrates the data extraction and saving for WPC QPF. Returns the resolved init time."""

    if not output_path.lower().endswith('.nc'):
        raise ValueError("Output path must end with '.nc'")

    bounds = get_boundary_bounds(boundary_path)
    logging.info(f"Clipping to buffered boundary bounds {bounds}")

    reaper, data = fetch_wpc_data(init_time, forecast_hours, bounds)
    if len(data.step) != len(forecast_hours):
        logging.warning(f"Expected {len(forecast_hours)} forecast steps but got {len(data.step)}.")

    reaper.data = transform(data)

    save_netcdf_to_s3(reaper, output_path)
    return reaper.init_time.to_pydatetime()


def handler(event = None, context = None):
    """AWS Lambda handler. Extracts parameters from the event dict and runs the pipeline."""
    if event is None:
        event = {}

    forecast_hours = event.get("forecast_hours", DEFAULT_FORECAST_HOURS)
    boundary_path = event.get("boundary_path", DEFAULT_BOUNDARY)

    init_time = event.get("init_time") or DEFAULT_INIT_TIME
    if init_time != "latest":
        init_time = parse_tz_aware_time(init_time).strftime("%Y-%m-%d %H:%M")

    dt_now = datetime.now(tz=timezone.utc)
    output_path = event.get("output_path", generate_default_path("wpc-qpf", dt_now, "nc"))

    init_time = main(
        init_time=init_time,
        output_path=output_path,
        forecast_hours=forecast_hours,
        boundary_path=boundary_path,
    )

    return {
        "statusCode": 200,
        "body": {
            "message": "WPC QPF data retrieval complete.",
            "output_path": output_path,
            "model": "wpc-qpf",
            "init_time": init_time.isoformat()
        }
    }