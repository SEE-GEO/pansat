"""
pansat.utils
============

Miscellaneous utility functions.
"""
from math import ceil
from typing import Optional, Tuple

import numpy as np
from pyproj import CRS, Transformer
from pyresample import AreaDefinition, SwathDefinition
from pyresample import kd_tree
import xarray as xr

from pansat import geometry



def parse_polygon(
    lons: np.ndarray, lats: np.ndarray, n_points: int = 2
) -> geometry.Polygon:
    """
    Parse polygon from 2D longitude and latitude fields.

    This function assumes that lons and lats reprsent a continuous
    field of coordinates.

    Args:
        lons: A 2D numpy array containing longitude coordinates
        lats: A 2D numpy array containing latitude coordinates.
        n_points: The number of points to use along each edge of
            the array.

    Return:
        A pansat.geometry.Geometry object outlining the spatial coverage
        represented by the two coordinate arrays.
    """
    lons = lons.copy()
    lats = lats.copy()
    lons[lons == np.inf] = np.nan
    lons[lons == -np.inf] = np.nan
    lats[lats == np.inf] = np.nan
    lats[lats == -np.inf] = np.nan

    dataset = xr.Dataset({"lons": (("y", "x"), lons), "lats": (("y", "x"), lats)})
    dataset = dataset.ffill("x").ffill("y")
    dataset = dataset.bfill("x").ffill("y")

    lons = dataset.lons.data
    lats = dataset.lats.data

    lon_coords = []
    lat_coords = []

    inds = np.linspace(0, lons.shape[1] - 1, n_points).astype(np.int64)
    lon_coords += list(lons[0, inds])
    lat_coords += list(lats[0, inds])

    inds = np.linspace(0, lons.shape[0] - 1, n_points).astype(np.int64)
    lon_coords += list(lons[inds, -1])
    lat_coords += list(lats[inds, -1])

    inds = np.linspace(lons.shape[1] - 1, 0, n_points).astype(np.int64)
    lon_coords += list(lons[-1, inds])
    lat_coords += list(lats[-1, inds])

    inds = np.linspace(lons.shape[0] - 1, 0, n_points).astype(np.int64)
    lon_coords += list(lons[inds, 0])
    lat_coords += list(lats[inds, 0])

    coords = list(zip(lon_coords, lat_coords))

    polygon = geometry.Polygon(coords)
    return polygon


def get_equal_area_grid(
    longitude: float, latitude: float, resolution: float = 4e3, extent: float = 400e3
) -> AreaDefinition:
    """
    Get equal area grid center on a point.

    Args:
        longitude: The longitude coordinate of the point.
        latitude: The latitude coordinate of the point.
        resolution: The resolution of the grid.
        extent: The extent of the full grid.

    Return:
        A AreaDefinition object defining an equal area grid center on the
        given point.
    """
    width = ceil(extent / resolution)
    return AreaDefinition(
        "collocation_grid",
        "Equal-area grid for collocation",
        "colocation_grid",
        projection={
            "proj": "laea",
            "lon_0": longitude,
            "lat_0": latitude,
            "units": "m",
        },
        width=width,
        height=width,
        area_extent=(-extent / 2.0, -extent / 2.0, extent / 2.0, extent / 2.0),
    )


def get_latlon_area_grid(
    lon_min: float,
    lat_min: float,
    lon_max: float,
    lat_max: float,
    width: int,
    height: int,
    area_id="latlon",
    description="Regular lat-lon grid",
) -> AreaDefinition:
    """
    Create a pyresample AreaDefinition for a regular latitude–longitude grid.

    The resulting grid uses a geographic (EPSG:4326) coordinate reference system
    and is defined by evenly spaced longitude and latitude cell centers within
    the specified bounds.

    Args:
        lon_min (float): Western longitude bound in degrees.
        lon_max (float): Eastern longitude bound in degrees.
        lat_min (float): Southern latitude bound in degrees.
        lat_max (float): Northern latitude bound in degrees.
        width (int): Number of grid points in the longitudinal (x) direction.
        height (int): Number of grid points in the latitudinal (y) direction.
        area_id (str, optional): Identifier for the area definition.
            Defaults to "latlon".
        description (str, optional): Human-readable description of the area.
            Defaults to "Regular lat-lon grid".

    Returns:
        pyresample.geometry.AreaDefinition: Area definition describing the
        regular lat/lon grid.
    """
    # Geographic CRS (longitude/latitude in degrees)
    crs = CRS.from_epsg(4326)

    # Area extent is defined in projection coordinates:
    # (xmin, ymin, xmax, ymax)
    area_extent = (lon_min, lat_min, lon_max, lat_max)

    return AreaDefinition(
        area_id=area_id,
        description=description,
        proj_id="epsg4326",
        projection=crs,
        width=width,
        height=height,
        area_extent=area_extent,
    )

def get_resample_info(
        dataset: xr.Dataset,
        target_grid: AreaDefinition,
        radius_of_influence: float = 5e3,
        unique: bool = False,
):
    lons = dataset.longitude.data
    lats = dataset.latitude.data

    if ("latitude" in dataset.dims) and ("longitude" in dataset.dims):
        dataset = dataset.transpose("latitude", "longitude", ...)
        lons, lats = np.meshgrid(lons, lats)
    else:
        spatial_dims = dataset.latitude.dims
        dataset = dataset.transpose(*spatial_dims, ...)

    if isinstance(target_grid, tuple):
        lons_t, lats_t = target_grid
        shape = lons_t.shape
    else:
        lons_t, lats_t = target_grid.get_lonlats()
        shape = target_grid.shape

    lon_min = np.nanmin(lons) - radius_of_influence / 100e3
    lon_max = np.nanmax(lons) + radius_of_influence / 100e3
    lat_min = np.nanmin(lats) - radius_of_influence / 100e3
    lat_max = np.nanmax(lats) + radius_of_influence / 100e3
    valid_pixels_target = (
        (lon_min <= lons_t)
        * (lons_t <= lon_max)
        * (lat_min <= lats_t)
        * (lats_t <= lat_max)
    )

    lon_min_t = np.nanmin(lons_t) - radius_of_influence / 100e3
    lon_max_t = np.nanmax(lons_t) + radius_of_influence / 100e3
    lat_min_t = np.nanmin(lats_t) - radius_of_influence / 100e3
    lat_max_t = np.nanmax(lats_t) + radius_of_influence / 100e3
    valid_pixels_source = (
        (lon_min_t <= lons)
        * (lons <= lon_max_t)
        * (lat_min_t <= lats)
        * (lats <= lat_max_t)
    )
    n_valid_source = valid_pixels_source.sum()
    n_valid_target = valid_pixels_target.sum()

    swath = SwathDefinition(lons=lons[valid_pixels_source], lats=lats[valid_pixels_source])
    target = SwathDefinition(lons=lons_t[valid_pixels_target], lats=lats_t[valid_pixels_target])

    if unique:
        info = kd_tree.get_neighbour_info(
            target, swath, radius_of_influence=radius_of_influence, neighbours=1
        )
    else:
        info = kd_tree.get_neighbour_info(
            swath, target, radius_of_influence=radius_of_influence, neighbours=1
        )

    return info


def resample_data(
        dataset: xr.Dataset,
        target_grid: AreaDefinition,
        radius_of_influence: float = 5e3,
        new_dims: Tuple[str, str] = ("latitude", "longitude"),
        unique: bool = False,
        info: Optional[Tuple[np.ndarray]] = None
) -> xr.Dataset:
    """
    Resample xarray.Dataset data to a given target grid.

    Args:
        dataset: xr.Dataset containing data to resample to global grid.
        target_grid: A pyresample.AreaDefinition defining the global grid
            to which to resample the data.
        radius_of_influence: The maximum acceptable different between matched grid points.
        new_dims: Names of the new dimensions to use.
        unique: Enfore unique mapping of input points to output points.
        info: Optional precomputed resampling data.

    Return:
        An xarray.Dataset containing the give dataset resampled to
        the global grid.
    """
    if info is None:
        info = get_resample_info(
            dataset,
            target_grid,
            radius_of_influence,
            unique
        )

    lons = dataset.longitude.data
    lats = dataset.latitude.data

    if ("latitude" in dataset.dims) and ("longitude" in dataset.dims):
        dataset = dataset.transpose("latitude", "longitude", ...)
        lons, lats = np.meshgrid(lons, lats)
    else:
        spatial_dims = dataset.latitude.dims
        dataset = dataset.transpose(*spatial_dims, ...)

    if isinstance(target_grid, tuple):
        lons_t, lats_t = target_grid
        shape = lons_t.shape
    else:
        lons_t, lats_t = target_grid.get_lonlats()
        shape = target_grid.shape

    lon_min = np.nanmin(lons) - radius_of_influence / 100e3
    lon_max = np.nanmax(lons) + radius_of_influence / 100e3
    lat_min = np.nanmin(lats) - radius_of_influence / 100e3
    lat_max = np.nanmax(lats) + radius_of_influence / 100e3
    valid_pixels_target = (
        (lon_min <= lons_t)
        * (lons_t <= lon_max)
        * (lat_min <= lats_t)
        * (lats_t <= lat_max)
    )

    lon_min_t = np.nanmin(lons_t) - radius_of_influence / 100e3
    lon_max_t = np.nanmax(lons_t) + radius_of_influence / 100e3
    lat_min_t = np.nanmin(lats_t) - radius_of_influence / 100e3
    lat_max_t = np.nanmax(lats_t) + radius_of_influence / 100e3
    valid_pixels_source = (
        (lon_min_t <= lons)
        * (lons <= lon_max_t)
        * (lat_min_t <= lats)
        * (lats <= lat_max_t)
    )
    n_valid_source = valid_pixels_source.sum()
    n_valid_target = valid_pixels_target.sum()

    swath = SwathDefinition(lons=lons[valid_pixels_source], lats=lats[valid_pixels_source])
    target = SwathDefinition(lons=lons_t[valid_pixels_target], lats=lats_t[valid_pixels_target])
    ind_in, ind_out, inds, _ = info

    resampled = {}
    if lats_t.ndim > 1 and np.isclose(lats_t[:, 0], lats_t[:, 1]).all():
        resampled["latitude"] = (new_dims[0], lats_t[:, 0])
        resampled["longitude"] = (new_dims[1], lons_t[0, :])
    else:
        resampled["latitude"] = (new_dims, lats_t)
        resampled["longitude"] = (new_dims, lons_t)

    for var in dataset:
        if var in ["latitude", "longitude"]:
            continue
        data = dataset[var].data

        if data.ndim == 0:
            resampled[var] = data
            continue

        if data.ndim == 1 and lons.ndim > 1:
            data = np.broadcast_to(data[:, None], lons.shape)

        data = data[valid_pixels_source]

        dtype = data.dtype
        print(var, dtype)
        if np.issubdtype(dtype, np.datetime64):
            fill_value = np.datetime64("NaT", np.datetime_data(dtype)[0])
        elif dtype == np.int8:
            fill_value = -1
        elif np.issubdtype(dtype, np.integer):
            fill_value = -9999
        else:
            fill_value = np.nan

        target_shape = target.shape
        #if data.ndim > lons.ndim:
        #    target_shape = target_shape + data.shape[lons.ndim:]

        shape_orig = data.shape[1:]
        if data.ndim > 1:
            data_flat = data.reshape(n_valid_source, -1)
        else:
            data_flat = data

        if unique:
            data_r = np.zeros((n_valid_target,) + shape_orig, dtype=data.dtype)
            mask = inds < n_valid_target
            data_r[:] = fill_value
            data_r[inds[mask]] = data_flat[mask]
        else:
            data_r = kd_tree.get_sample_from_neighbour_info(
                "nn", target_shape, data_flat, ind_in, ind_out, inds, fill_value=fill_value
            )
        data_r = data_r.reshape((-1,) + shape_orig)

        data_full = np.zeros(shape + data.shape[1:], dtype=dtype)
        if np.issubdtype(dtype, np.floating):
            data_full = np.nan * data_full
        elif np.issubdtype(dtype, np.datetime64):
            data_full[:] = np.datetime64("NaT")
        elif dtype == np.int8:
            data_full[:] = -1
        else:
            data_full[:] = -9999

        data_full[valid_pixels_target] = data_r
        resampled[var] = (new_dims + dataset[var].dims[valid_pixels_source.ndim:], data_full)


    return xr.Dataset(resampled)


def resample_data_binned(
    dataset: xr.Dataset,
    target_grid: AreaDefinition,
    new_dims: Tuple[str, str] = ("latitude", "longitude"),
) -> xr.Dataset:
    """
    Resample data from a 2-D source grid to an AreaDefinition by binning.

    All source pixels whose centers fall inside a target-grid cell are
    aggregated by taking their mean. NaN values are ignored independently
    for each variable and trailing dimension.

    Args:
        dataset:
            Dataset containing 2-D ``latitude`` and ``longitude`` coordinates.
        target_grid:
            Pyresample AreaDefinition defining the target grid.
        new_dims:
            Names of the spatial dimensions in the returned dataset.

    Returns:
        Dataset containing the binned data on the target grid.
    """
    if "latitude" in dataset.dims and "longitude" in dataset.dims:
        if (
            dataset.latitude.ndim == 1
            and dataset.longitude.ndim == 1
        ):
            lons, lats = np.meshgrid(
                dataset.longitude.data,
                dataset.latitude.data,
            )

            dataset = dataset.copy()

            dataset = dataset.assign_coords(
                latitude=(("latitude", "longitude"), lats),
                longitude=(("latitude", "longitude"), lons),
            )

    lons = dataset.longitude.data
    lats = dataset.latitude.data

    spatial_dims = dataset.latitude.dims
    if dataset.longitude.dims != spatial_dims:
        raise ValueError(
            "latitude and longitude must have the same dimensions."
        )

    # Put spatial dimensions first.
    dataset = dataset.transpose(*spatial_dims, ...)

    #
    # Transform source coordinates to the target projection.
    #
    target_crs = CRS.from_user_input(target_grid.proj_dict)

    transformer = Transformer.from_crs(
        CRS.from_epsg(4326),
        target_crs,
        always_xy=True,
    )

    x, y = transformer.transform(lons, lats)

    #
    # Determine the target-grid pixel containing each source point.
    #
    x_min, y_min, x_max, y_max = target_grid.area_extent
    height, width = target_grid.shape

    dx = (x_max - x_min) / width
    dy = (y_max - y_min) / height

    # AreaDefinition rows normally run from north to south.
    cols = np.floor((x - x_min) / dx).astype(np.int64)
    rows = np.floor((y_max - y) / dy).astype(np.int64)

    valid_source = (
        np.isfinite(x)
        & np.isfinite(y)
        & (cols >= 0)
        & (cols < width)
        & (rows >= 0)
        & (rows < height)
    )

    # Flattened target-cell index.
    bin_indices = rows[valid_source] * width + cols[valid_source]
    n_bins = height * width

    #
    # Target coordinates.
    #
    lons_t, lats_t = target_grid.get_lonlats()

    resampled = {}

    # Preserve 1-D latitude/longitude coordinates when possible.
    if (
        lats_t.ndim == 2
        and np.allclose(lats_t, lats_t[:, :1], equal_nan=True)
        and np.allclose(lons_t, lons_t[:1, :], equal_nan=True)
    ):
        resampled["latitude"] = (new_dims[0], lats_t[:, 0])
        resampled["longitude"] = (new_dims[1], lons_t[0, :])
    else:
        resampled["latitude"] = (new_dims, lats_t)
        resampled["longitude"] = (new_dims, lons_t)

    #
    # Bin each variable.
    #
    for var in dataset.data_vars:

        data_array = dataset[var]

        if data_array.ndim == 0:
            resampled[var] = data_array.data
            continue

        # Only variables containing both spatial dimensions are resampled.
        if not all(dim in data_array.dims for dim in spatial_dims):
            resampled[var] = data_array
            continue

        # Make sure spatial dimensions are first.
        other_dims = tuple(
            dim for dim in data_array.dims if dim not in spatial_dims
        )
        data_array = data_array.transpose(*spatial_dims, *other_dims)

        data = data_array.data
        trailing_shape = data.shape[len(spatial_dims):]

        # Select only source pixels falling inside target area.
        data = data[valid_source]

        # Flatten trailing dimensions so each column can be aggregated
        # independently.
        if trailing_shape:
            data = data.reshape(data.shape[0], -1)
        else:
            data = data.reshape(-1, 1)

        #
        # Calculate mean for every target bin.
        #
        # Floating output is intentional because averaging integer-valued
        # variables generally produces non-integer results.
        #
        data = data.astype(np.float64, copy=False)

        n_features = data.shape[1]
        data_binned = np.full(
            (n_bins, n_features),
            np.nan,
            dtype=np.float64,
        )

        for ind in range(n_features):
            values = data[:, ind]
            valid = np.isfinite(values)

            sums = np.bincount(
                bin_indices[valid],
                weights=values[valid],
                minlength=n_bins,
            )

            counts = np.bincount(
                bin_indices[valid],
                minlength=n_bins,
            )

            has_data = counts > 0
            data_binned[has_data, ind] = (
                sums[has_data] / counts[has_data]
            )

        data_binned = data_binned.reshape(
            (height, width) + trailing_shape
        )

        resampled[var] = (
            new_dims + other_dims,
            data_binned,
        )

    return xr.Dataset(resampled)


def _get_fill_value(dtype: np.dtype):
    """
    Fill value for resampled data of a given type.
    """
    if np.issubdtype(dtype, np.floating) or np.issubdtype(dtype, np.complexfloating):
        return np.nan
    if np.issubdtype(dtype, np.datetime64) or np.issubdtype(dtype, np.timedelta64):
        return np.array("NaT", dtype=dtype)
    if dtype == np.bool_:
        return False
    if dtype == np.int8:
        return -1
    if np.issubdtype(dtype, np.signedinteger):
        return -9999
    if np.issubdtype(dtype, np.unsignedinteger):
        return np.iinfo(dtype).max
    raise ValueError(f"Resampling of data with dtype '{dtype}' is not supported.")


def resample_unique(
        dataset: xr.Dataset,
        target_grid,
        maximum_distance: float = 5e3,
        new_dims: Tuple[str, ...] = ("latitude", "longitude"),
) -> xr.Dataset:
    """
    Resample dataset to target grid but match each input sample to at most one grid
    position.

    Each input sample is assigned to its nearest target pixel if that pixel lies
    within 'maximum_distance'. If several input samples are assigned to the same
    target pixel, the pixel takes the values of the closest one. Each input sample
    thus appears at most once in the output, and target pixels without an assigned
    sample are set to the fill value of the variable's type: NaN for floating point,
    NaT for datetime and timedelta, -1 for int8, -9999 for other signed integers,
    the maximum value for unsigned integers, and False for booleans.

    Args:
        dataset: xr.Dataset containing the data to resample. It must contain
            'latitude' and 'longitude' variables either as coordinates of a
            regular grid (dimensions 'latitude' and 'longitude') or as variables
            sharing the spatial dimensions of the data (e.g. a swath or a track).
        target_grid: A pyresample.AreaDefinition or SwathDefinition defining the
            target grid, or a tuple (lons, lats) of arrays of target coordinates.
        maximum_distance: The maximum distance in meters between an input sample
            and the target pixel it is assigned to.
        new_dims: The names of the spatial dimensions of the resampled data. If the
            target is a regular latitude-longitude grid, the first one is used for
            latitude and the second one for longitude.

    Return:
        An xarray.Dataset containing the given dataset resampled to the target grid.
    """
    lons = dataset.longitude.data
    lats = dataset.latitude.data

    if ("latitude" in dataset.dims) and ("longitude" in dataset.dims):
        dataset = dataset.transpose("latitude", "longitude", ...)
        lons, lats = np.meshgrid(lons, lats)
        spatial_dims = ("latitude", "longitude")
    else:
        spatial_dims = dataset.latitude.dims
        dataset = dataset.transpose(*spatial_dims, ...)

    if isinstance(target_grid, tuple):
        lons_t, lats_t = target_grid
        lons_t = np.asarray(lons_t)
        lats_t = np.asarray(lats_t)
    else:
        lons_t, lats_t = target_grid.get_lonlats()
    shape = lons_t.shape

    # Restrict the search to target pixels in the bounding box of the input data,
    # extended by the maximum distance so that input samples near its edges are
    # assigned to their actual nearest target pixel.
    lat_min, lat_max = np.nanmin(lats), np.nanmax(lats)
    lon_min, lon_max = np.nanmin(lons), np.nanmax(lons)
    margin_lat = maximum_distance / 111e3
    max_abs_lat = min(max(abs(lat_min), abs(lat_max)) + margin_lat, 89.0)
    margin_lon = margin_lat / np.cos(np.deg2rad(max_abs_lat))
    valid_pixels = (lats_t >= lat_min - margin_lat) * (lats_t <= lat_max + margin_lat)
    # Skip the longitude restriction for data crossing the antimeridian.
    if lon_max - lon_min < 180.0:
        valid_pixels *= (lons_t >= lon_min - margin_lon) * (lons_t <= lon_max + margin_lon)
    valid_pixels &= np.isfinite(lons_t) & np.isfinite(lats_t)
    target_indices = np.flatnonzero(valid_pixels)

    # Find the nearest target pixel of each input sample: the target pixels act as
    # the source of the neighbor search, the input samples as its target.
    input_indices = np.zeros(0, dtype=np.int64)
    output_indices = np.zeros(0, dtype=np.int64)
    if target_indices.size > 0:
        swath = SwathDefinition(lons=lons, lats=lats)
        target = SwathDefinition(
            lons=lons_t.ravel()[target_indices], lats=lats_t.ravel()[target_indices]
        )
        valid_target, valid_input, neighbors, distances = kd_tree.get_neighbour_info(
            target, swath, radius_of_influence=maximum_distance, neighbours=1
        )
        target_indices = target_indices[valid_target]
        input_indices = np.flatnonzero(valid_input)
        neighbors = neighbors.ravel()[valid_input]
        distances = distances.ravel()[valid_input]

        # Input samples without a target pixel within the maximum distance have
        # the number of valid target pixels as index.
        found = neighbors < target_indices.size
        input_indices = input_indices[found]
        neighbors = neighbors[found]
        distances = distances[found]

        # For each target pixel keep only the closest input sample.
        order = np.argsort(distances, kind="stable")
        _, first = np.unique(neighbors[order], return_index=True)
        selected = order[first]
        input_indices = input_indices[selected]
        output_indices = target_indices[neighbors[selected]]

    resampled = {}
    regular = (
        lats_t.ndim == 2
        and np.allclose(lats_t, lats_t[:, :1], equal_nan=True)
        and np.allclose(lons_t, lons_t[:1, :], equal_nan=True)
    )
    if regular:
        resampled["latitude"] = (new_dims[0], lats_t[:, 0])
        resampled["longitude"] = (new_dims[1], lons_t[0, :])
    else:
        resampled["latitude"] = (new_dims, lats_t)
        resampled["longitude"] = (new_dims, lons_t)

    n_spatial = lons.ndim
    n_input = lons.size
    n_output = lons_t.size
    for var in dataset:
        if var in ["latitude", "longitude"]:
            continue
        dims = dataset[var].dims
        data = dataset[var].data

        if dims[:n_spatial] != tuple(spatial_dims):
            # Variables defined along the first spatial dimension only, such as a
            # scan time of a swath, are broadcast to the full spatial dimensions.
            if n_spatial > 1 and dims == spatial_dims[:1]:
                data = np.broadcast_to(data[:, None], lons.shape)
                dims = tuple(spatial_dims)
            else:
                # Variables without spatial dimensions are copied as is.
                resampled[var] = (dims, data)
                continue

        extra_shape = data.shape[n_spatial:]
        data_flat = data.reshape((n_input,) + extra_shape)
        data_r = np.full((n_output,) + extra_shape, _get_fill_value(data.dtype), dtype=data.dtype)
        data_r[output_indices] = data_flat[input_indices]
        resampled[var] = (
            tuple(new_dims) + dims[n_spatial:],
            data_r.reshape(shape + extra_shape),
        )

    return xr.Dataset(resampled)


def make_latlon_area(
    lon_min: float,
    lat_min: float,
    lon_max: float,
    lat_max: float,
    width: int,
    height: int,
) -> AreaDefinition:
    """Create a pyresample AreaDefinition for a regular latitude/longitude grid.

    Args:
        lon_min: Western longitude bound in degrees.
        lat_min: Southern latitude bound in degrees.
        lon_max: Eastern longitude bound in degrees.
        lat_max: Northern latitude bound in degrees.
        width: Number of pixels in the longitude direction.
        height: Number of pixels in the latitude direction.

    Returns:
        A pyresample AreaDefinition using an equirectangular/lat-lon projection.
    """
    proj_dict = {
        "proj": "longlat",
        "datum": "WGS84",
    }

    area_extent = (lon_min, lat_min, lon_max, lat_max)

    return AreaDefinition(
        area_id="latlongrid",
        description=f"Regular lat/lon grid",
        proj_id="latlon",
        projection=proj_dict,
        width=width,
        height=height,
        area_extent=area_extent,
    )
