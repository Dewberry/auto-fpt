"""Test schema validation for GOES ABI and GLM frames using test datasets shaped like the reapers' output."""

import numpy as np
import pandas as pd
import xarray as xr
import jsonschema
import pytest

from goes_latest import ABI_BANDS, abi_frames, frame_times, glm_frames, transform_abi, transform_glm
from shared.utils import load_schema

ISSUE_TIME = pd.Timestamp("2026-11-18T16:00Z")


def abi_scans(starts: pd.DatetimeIndex) -> xr.Dataset:
    """Minimal GOESReaper output: (time, y, x) bands, time = scan start, 2-D latitude/longitude."""
    y, x = np.array([0.0974, 0.0973]), np.array([-0.0622, -0.0621, -0.0620])
    lat = np.array([[35.0, 35.0, 35.0], [34.98, 34.98, 34.98]], dtype="float32")
    lon = np.array([[-100.0, -99.98, -99.96]] * 2, dtype="float32")
    shape = (len(starts), len(y), len(x))
    bands = {b: (("time", "y", "x"), np.full(shape, 0.5 if b < "C07" else 250.0, "float32")) for b in ABI_BANDS}
    return xr.Dataset(bands, coords={"time": starts.tz_convert(None), "y": y, "x": x,
                                     "latitude": (("y", "x"), lat), "longitude": (("y", "x"), lon)})


def glm_bins() -> xr.Dataset:
    """Minimal GLMReaper output for an issue time: 5-min bins (time = bin start) from T-60 to T-5."""
    times = pd.date_range(ISSUE_TIME - pd.Timedelta(minutes=60), periods=12, freq="5min").tz_convert(None)
    data = np.random.poisson(2, (12, 2, 3)).astype("float32")
    return xr.Dataset({"glm_density": (("time", "latitude", "longitude"), data),
                       "glm_energy_density": (("time", "latitude", "longitude"), data * 1e-15)},
                      coords={"time": times, "latitude": [32.05, 32.15], "longitude": [-97.35, -97.25, -97.15]})


def validate_roundtrip(ds: xr.Dataset, schema_path: str, tmp_path) -> None:
    """Validate the dataset as the consolidator sees it: written to NetCDF and re-opened."""
    path = tmp_path / "frames.nc"
    ds.to_netcdf(path, engine="h5netcdf")
    with xr.open_dataset(path, engine="h5netcdf") as reopened:
        try:
            jsonschema.validate(reopened.to_dict(data=False), load_schema(schema_path))
        except jsonschema.ValidationError as e:
            pytest.fail(f"Schema validation failed: {e.message}\nDataset: {reopened.to_dict(data=False)}")


def test_abi_schema_validation_with_test_data(tmp_path):
    """ABI frames, including a frame with no scan, validate against goes-abi.json."""
    frames = frame_times(ISSUE_TIME)
    picks = list(frames + pd.Timedelta(minutes=1, seconds=17))
    picks[2] = None
    scans = abi_scans(pd.DatetimeIndex([p for p in picks if p is not None]))
    ds = transform_abi(abi_frames(scans, frames, picks), ISSUE_TIME, 0, -5)
    validate_roundtrip(ds, "./schemas/goes-abi.json", tmp_path)


def test_glm_schema_validation_with_test_data(tmp_path):
    """GLM frames validate against goes-glm.json."""
    ds = transform_glm(glm_frames(glm_bins(), frame_times(ISSUE_TIME)), ISSUE_TIME)
    assert list(ds.data_vars) == ["glm_density"]
    validate_roundtrip(ds, "./schemas/goes-glm.json", tmp_path)


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
