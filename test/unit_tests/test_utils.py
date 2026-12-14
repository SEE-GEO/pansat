"""
Tests for the pansat.utils module.
==================================
"""
import numpy as np
from pyresample import SwathDefinition
import xarray as xr

from pansat.utils import resample_data, resample_unique


def test_resampling_1d():
    """
    Test resample for one-to-several and one-to-one scenarios for 1D data.
    """
    source = xr.Dataset({
        "longitude": (("samples",), np.array([-0.1, 0.1, 10.0])),
        "latitude": (("samples",), np.array([-0.1, 0.1, 10.0])),
        "precip_source": (("samples",), np.zeros(3)),
        "precip_profiles": (("samples", "levels"), np.zeros((3, 11)))
    })
    target = xr.Dataset({
        "longitude": (("samples",), np.array([-0.5, -0.5, 0.5, 0.5])),
        "latitude": (("samples",), np.array([-0.5, 0.5, 0.5, -0.5])),
    })

    source_swath = SwathDefinition(lons=source.longitude.data, lats=source.latitude.data)
    target_swath = SwathDefinition(lons=target.longitude.data, lats=target.latitude.data)

    source_r = resample_data(source, target_swath, radius_of_influence=200e3, new_dims=("samples",))
    assert np.all(np.isclose(source_r.precip_source.data, 0.0))
    assert source_r.precip_profiles.ndim == 2

    source_r = resample_data(source, target_swath, radius_of_influence=200e3, new_dims=("samples",), unique=True)
    assert np.isfinite(source_r.precip_source.data).sum() == 2
    assert source_r.precip_profiles.ndim == 2


def test_resampling_1d_to_2d():
    """
    Test resampling of 1D data to 2D data.
    """
    source = xr.Dataset({
        "longitude": (("samples",), np.array([-10.0, -0.1, 0.1, 10.0])),
        "latitude": (("samples",), np.array([-10.0, -0.1, 0.1, 10.0])),
        "precip_source": (("samples",), np.ones(4)),
        "precip_profile": (("samples", "levels"), np.ones((4, 11)))
    })
    target = xr.Dataset({
        "longitude": (("longitude",), np.array([-3.0, -0.5, 0.5])),
        "latitude": (("latitude",), np.array([-3.0, -0.5, 0.5])),
    })

    source_swath = SwathDefinition(lons=source.longitude.data, lats=source.latitude.data)
    lons, lats = np.meshgrid(target.longitude.data, target.latitude.data)
    target_swath = SwathDefinition(lons=lons, lats=lats)

    source_r = resample_data(source, target_swath, radius_of_influence=100e3)
    assert np.all(np.isclose(source_r.precip_source.data[1, 1], 1.0))
    assert source_r.precip_profile.ndim == 3

    source_r = resample_data(source, target_swath, radius_of_influence=100e3, unique=True)
    assert np.isfinite(source_r.precip_source.data).sum() == 2
    assert source_r.precip_profile.ndim == 3


def test_resampling_2d_to_2d():
    """
    Test resampling of 2D data from regular and irregular grids.
    """
    # Regular grid
    source = xr.Dataset({
        "longitude": (("longitude",), np.array([-0.1, 0.1])),
        "latitude": (("latitude",), np.array([-0.1, 0.1])),
        "precip_source": (("latitude", "longitude",), np.ones((2, 2))),
        "precip_profile": (("latitude", "longitude", "levels"), np.ones((2, 2, 11)))
    })
    target = xr.Dataset({
        "longitude": (("longitude",), np.array([-0.5, 0.5])),
        "latitude": (("latitude",), np.array([-0.5, 0.5])),
    })

    source_swath = SwathDefinition(lons=source.longitude.data, lats=source.latitude.data)
    lons, lats = np.meshgrid(target.longitude.data, target.latitude.data)
    target_swath = SwathDefinition(lons=lons, lats=lats)

    source_r = resample_data(source, target_swath, radius_of_influence=200e3)
    assert np.all(np.isclose(source_r.precip_source.data, 1.0))
    assert source_r.precip_profile.ndim == 3

    source_r = resample_data(source, target_swath, radius_of_influence=200e3, unique=True)
    assert np.isfinite(source_r.precip_source.data).sum() == 4
    assert source_r.precip_profile.ndim == 3


    # 2D swath
    source = xr.Dataset({
        "longitude": (("scans", "pixels",), np.array([[-0.1, 0.1], [-0.1, 0.1]])),
        "latitude": (("scans", "pixels",), np.array([[-0.1, -0.1], [0.1, 0.1]])),
        "precip_source": (("scans", "pixels",), np.ones((2, 2))),
        "precip_profile": (("scans", "pixels", "levels"), np.ones((2, 2, 11)))
    })
    target = xr.Dataset({
        "longitude": (("longitude",), np.array([-0.5, 0.5])),
        "latitude": (("latitude",), np.array([-0.5, 0.5])),
    })

    source_swath = SwathDefinition(lons=source.longitude.data, lats=source.latitude.data)
    lons, lats = np.meshgrid(target.longitude.data, target.latitude.data)
    target_swath = SwathDefinition(lons=lons, lats=lats)

    source_r = resample_data(source, target_swath, radius_of_influence=200e3)
    assert np.all(np.isclose(source_r.precip_source.data, 1.0))
    assert source_r.precip_profile.ndim == 3

    source_r = resample_data(source, target_swath, radius_of_influence=200e3, unique=True)
    assert np.isfinite(source_r.precip_source.data).sum() == 4
    assert source_r.precip_profile.ndim == 3


def _haversine(lon_1, lat_1, lon_2, lat_2):
    """Great-circle distance in meters."""
    lon_1, lat_1, lon_2, lat_2 = map(np.deg2rad, (lon_1, lat_1, lon_2, lat_2))
    hav = (
        np.sin((lat_2 - lat_1) / 2) ** 2
        + np.cos(lat_1) * np.cos(lat_2) * np.sin((lon_2 - lon_1) / 2) ** 2
    )
    return 2 * 6371e3 * np.arcsin(np.sqrt(hav))


def _expected_unique_assignment(lons, lats, lons_t, lats_t, maximum_distance):
    """
    Brute-force reference for resample_unique: maps the flat index of each filled
    target pixel to the flat index of the closest input sample whose nearest target
    pixel it is.
    """
    dists = _haversine(
        lons.ravel()[:, None], lats.ravel()[:, None], lons_t.ravel()[None], lats_t.ravel()[None]
    )
    nearest = dists.argmin(1)
    min_dists = dists.min(1)
    expected = {}
    for ind in np.flatnonzero(min_dists <= maximum_distance):
        target = nearest[ind]
        if target not in expected or min_dists[ind] < min_dists[expected[target]]:
            expected[target] = ind
    return expected


def test_resample_unique_grid_to_grid():
    """
    Resample a regular grid to coarser and finer regular grids and ensure that each
    input sample is used at most once and assigned to its nearest target pixel.
    """
    for n_in, n_out in [(51, 11), (11, 41)]:
        lats = np.linspace(40.0, 41.0, n_in)
        lons = np.linspace(-100.0, -99.0, n_in)
        source = xr.Dataset(
            {"index": (("latitude", "longitude"), np.arange(n_in**2, dtype=float).reshape(n_in, n_in))},
            coords={"latitude": lats, "longitude": lons},
        )
        lats_t, lons_t = np.meshgrid(
            np.linspace(39.9, 41.1, n_out), np.linspace(-100.1, -98.9, n_out), indexing="ij"
        )
        source_r = resample_unique(source, (lons_t, lats_t), maximum_distance=20e3)

        assert source_r.index.dims == ("latitude", "longitude")
        assert source_r.latitude.dims == ("latitude",)
        index = source_r.index.data
        filled = np.isfinite(index)
        _, counts = np.unique(index[filled], return_counts=True)
        assert (counts == 1).all()

        lons_in, lats_in = np.meshgrid(lons, lats)
        expected = _expected_unique_assignment(lons_in, lats_in, lons_t, lats_t, 20e3)
        assert expected == dict(zip(np.flatnonzero(filled), index[filled].astype(int)))


def test_resample_unique_track_to_swath():
    """
    Resample a 1D track of profiles to a 2D swath and ensure that each sample is
    used at most once, assigned to its nearest pixel, and that fill values match
    the data types.
    """
    n_rays = 200
    lats = np.linspace(39.5, 41.5, n_rays)
    lons = np.linspace(-100.5, -98.5, n_rays)
    source = xr.Dataset(
        {
            "index": (("rays",), np.arange(n_rays, dtype=float)),
            "profile": (("rays", "levels"), np.tile(np.arange(n_rays, dtype=float)[:, None], (1, 5))),
            "time": (("rays",), np.datetime64("2025-01-01") + np.arange(n_rays).astype("timedelta64[s]")),
            "htype": (("rays",), np.full(n_rays, 3, dtype=np.int8)),
            "levels_height": (("levels",), np.arange(5.0)),
        },
        coords={"latitude": (("rays",), lats), "longitude": (("rays",), lons)},
    )
    lats_t, lons_t = np.meshgrid(np.arange(39.0, 42.0, 0.1), np.arange(-101.0, -98.0, 0.1), indexing="ij")
    # Shear the swath so that it is not a regular grid.
    lons_t = lons_t + 0.02 * np.arange(lats_t.shape[0])[:, None]
    target = SwathDefinition(lons=lons_t, lats=lats_t)

    for maximum_distance in [5e3, 15e3]:
        source_r = resample_unique(
            source, target, maximum_distance=maximum_distance, new_dims=("scans", "pixels")
        )
        assert source_r.index.dims == ("scans", "pixels")
        assert source_r.profile.dims == ("scans", "pixels", "levels")
        assert source_r.levels_height.dims == ("levels",)

        index = source_r.index.data
        filled = np.isfinite(index)
        _, counts = np.unique(index[filled], return_counts=True)
        assert (counts == 1).all()
        expected = _expected_unique_assignment(lons, lats, lons_t, lats_t, maximum_distance)
        assert expected == dict(zip(np.flatnonzero(filled), index[filled].astype(int)))

        assert np.array_equal(source_r.profile.data[filled][:, 0], index[filled])
        assert np.isnat(source_r.time.data[~filled]).all()
        assert (source_r.htype.data[~filled] == -1).all()
        assert (source_r.htype.data[filled] == 3).all()
