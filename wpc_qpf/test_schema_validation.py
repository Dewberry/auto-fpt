"""Test schema validation for WPC QPF data transformation using test dataset."""

import numpy as np
import xarray as xr
import jsonschema
import pytest

from wpc_qpf_latest import transform, DEFAULT_FORECAST_HOURS
from shared.utils import load_schema

SCHEMA_PATH = './schemas/gridded-forecast.json'


def get_test_data() -> xr.Dataset:
    """Create minimal test xarray dataset based on real WPC QPF (cfgrib) structure."""
    latitude = np.array([[32.0, 32.0], [33.5, 33.5]], dtype='float64')
    longitude = np.array([[-98.0, -96.0], [-98.0, -96.0]], dtype='float64')

    init_time = np.datetime64('2026-10-09T12:00:00')
    step = np.array(DEFAULT_FORECAST_HOURS, dtype='timedelta64[h]').astype('timedelta64[ns]')
    tp_data = np.random.uniform(0, 25, (len(step), 2, 2)).astype('float32')

    ds = xr.Dataset(
        data_vars={
            'tp': (['step', 'y', 'x'], tp_data, {'GRIB_units': 'kg m**-2', 'units': 'kg m**-2'}),
        },
        coords={
            'time': init_time,
            'step': step,
            'level': 0.0,
            'latitude': (['y', 'x'], latitude),
            'longitude': (['y', 'x'], longitude),
            'valid_time': ('step', init_time + step),
        }
    )

    ds.attrs.update({
        'GRIB_edition': 2,
        'GRIB_centre': 'kwbc',
        'GRIB_centreDescription': 'US National Weather Service - NCEP',
        'Conventions': 'CF-1.7',
        'institution': 'US National Weather Service - NCEP',
    })

    return ds


def test_wpc_qpf_schema_validation_with_test_data():
    """Test that transformed test data validates against gridded-forecast schema."""

    test_data = get_test_data()
    transformed = transform(test_data)

    ds_dict = transformed.to_dict(data=False)
    schema = load_schema(SCHEMA_PATH)

    try:
        jsonschema.validate(ds_dict, schema)
    except jsonschema.ValidationError as e:
        pytest.fail(f"Schema validation failed: {e.message}\nDataset: {ds_dict}")

    print(f"✓ Successfully validated WPC QPF data against schema")
    print(f"  Dimensions: {dict(transformed.dims)}")
    print(f"  Data variables: {list(transformed.data_vars.keys())}")
    assert "qpf_6hr" in transformed.data_vars, "Transformed data should contain qpf_6hr"
    assert transformed["qpf_6hr"].dims == ("init_time", "step", "y", "x")


if __name__ == '__main__':
    pytest.main([__file__, '-v', '-s'])
