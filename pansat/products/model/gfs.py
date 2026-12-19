"""
pansat.products.model.gfs
==========================

This module provides a product class for the 0.25 degree global forecast
grids produced by NOAA/NCEP's Global Forecast System (GFS).

.. note::

    GFS files are stored in grib2 format and therefore requires the cfgrib
    package so that they can be read using xarray.
"""
from datetime import datetime, timedelta
from pathlib import Path
import re
from typing import List, Optional

import xarray as xr

import pansat
from pansat.exceptions import MissingDependency
from pansat.file_record import FileRecord
from pansat.geometry import Geometry, LonLatRect
from pansat.products import Product, FilenameRegexpMixin
from pansat.time import TimeRange


# Forecast lead times (in hours) at which GFS output is produced: every
# 3 hours out to 240 h and every 12 hours out to 384 h.
FORECAST_STEPS = list(range(0, 241, 3)) + list(range(252, 385, 12))

# Default lead times to download: all available steps up to 96 h.
DEFAULT_STEPS = [step for step in FORECAST_STEPS if step <= 96]


class GFSForecast(FilenameRegexpMixin, Product):
    """
    Product class representing forecast fields from the NCEP Global Forecast
    System (GFS).

    Every GFS forecast cycle (issued every 6 hours at 00, 06, 12 and 18 UTC)
    produces one file per available lead time. A ``GFSForecast`` instance
    represents a selection of these lead times ('steps'); by default, all
    lead times up to 96 hours.
    """

    def __init__(
        self, steps: Optional[List[int]] = None, resolution: str = "0p25"
    ):
        """
        Args:
            steps: A list of forecast lead times in hours that this product
                represents. Defaults to all available lead times up to 96
                hours.
            resolution: String defining the horizontal resolution of the
                forecast grid.
        """
        if steps is None:
            steps = DEFAULT_STEPS
        invalid = sorted(set(steps) - set(FORECAST_STEPS))
        if invalid:
            raise ValueError(
                f"Invalid forecast steps {invalid}. All steps must be one "
                f"of {FORECAST_STEPS}."
            )
        self.steps = sorted(set(steps))
        self.resolution = resolution
        steps_pattern = "|".join(f"{step:03}" for step in self.steps)
        self.filename_regexp = re.compile(
            rf"gfs\.{resolution}\.(\d{{10}})\.f({steps_pattern})\.grib2"
        )
        super().__init__()

    @property
    def name(self) -> str:
        """
        The product name that uniquely identifies the product within pansat.
        """
        module = Path(__file__)
        root = Path(pansat.products.__file__).parent
        prefix = str(module.relative_to(root)).replace("/", ".")[:-3]
        return (
            prefix
            + f".forecast_{self.resolution}_f{self.steps[0]:03}_f{self.steps[-1]:03}"
        )

    @property
    def default_destination(self) -> Path:
        """
        GFS forecast files are stored in a folder called 'gfs'.
        """
        return Path("gfs")

    def get_filename(self, reference_time: datetime, step: int) -> str:
        """
        Get the filename of the forecast file for a given reference
        (initialization) time and lead time.

        Args:
            reference_time: The date and time at which the forecast run
                that produced the file was initialized.
            step: The forecast lead time in hours.

        Return:
            The filename of the corresponding GFS forecast file.
        """
        return (
            f"gfs.{self.resolution}."
            f"{reference_time.strftime('%Y%m%d%H')}.f{step:03}.grib2"
        )

    def _match(self, rec: FileRecord):
        if isinstance(rec, (str, Path)):
            rec = FileRecord(Path(rec))
        match = self.filename_regexp.match(rec.filename)
        if match is None:
            raise RuntimeError(
                f"The provided file record {rec} is not a GFS forecast file "
                f"matching the filename regexp {self.filename_regexp.pattern}."
            )
        return match

    def get_reference_time(self, rec: FileRecord) -> datetime:
        """
        Extract the reference (initialization) time of a forecast file.
        """
        return datetime.strptime(self._match(rec).group(1), "%Y%m%d%H")

    def get_step(self, rec: FileRecord) -> int:
        """
        Extract the forecast lead time in hours of a forecast file.
        """
        return int(self._match(rec).group(2))

    def get_valid_time(self, rec: FileRecord) -> datetime:
        """
        The time at which the forecast field contained in the given file is
        valid, i.e., the reference time plus the forecast lead time.
        """
        return self.get_reference_time(rec) + timedelta(hours=self.get_step(rec))

    def get_temporal_coverage(self, rec: FileRecord) -> TimeRange:
        """
        Implements interface to extract temporal coverage of file.

        The temporal coverage is anchored to the reference (initialization)
        time of the forecast run. Use 'get_valid_time' to determine the time
        for which the forecast fields in the file are valid.
        """
        reference_time = self.get_reference_time(rec)
        return TimeRange(reference_time, reference_time)

    def get_spatial_coverage(self, rec: FileRecord) -> Geometry:
        """
        Implements interface to extract spatial coverage of file.
        """
        return LonLatRect(-180, -90, 180, 90)

    def __str__(self):
        return self.name

    def open(
        self, rec: FileRecord, filter_by_keys: Optional[dict] = None
    ) -> xr.Dataset:
        """
        Open a GFS forecast grib2 file using xarray.

        A single GFS forecast file bundles many variables defined on
        different vertical levels (surface, isobaric, height above ground,
        ...), which cfgrib cannot combine into a single dataset. Use
        'filter_by_keys' to select the subset of fields to load, e.g.
        ``{"typeOfLevel": "surface"}``.

        Args:
            rec: A FileRecord whose local_path attribute points to a local
                GFS forecast file to open.
            filter_by_keys: An optional dictionary of grib keys, such as
                'typeOfLevel' or 'shortName', used to select a subset of the
                fields in the file that can be combined into a single
                dataset. If not given, all subsets found in the file are
                returned as a list of datasets.

        Return:
            If 'filter_by_keys' is given, an xarray.Dataset containing the
            selected fields. Otherwise, a list of xarray.Datasets, one for
            each subset of fields sharing a common grid found in the file.
        """
        try:
            import cfgrib
        except ImportError as err:
            raise MissingDependency(
                "Opening GFS grib2 files with xarray requires the cfgrib "
                "package to be installed and working but the following "
                f"error was encountered when trying to import the package: "
                f"{err}"
            )

        if isinstance(rec, (str, Path)):
            rec = FileRecord(rec, product=self)

        def fix_lons(dataset: xr.Dataset) -> xr.Dataset:
            lons = dataset.longitude.data.copy()
            lons[lons > 180] -= 360.0
            return dataset.assign_coords(longitude=lons).sortby("longitude")

        if filter_by_keys is not None:
            dataset = xr.load_dataset(
                rec.local_path,
                engine="cfgrib",
                backend_kwargs={"filter_by_keys": filter_by_keys},
            )
            return fix_lons(dataset)

        datasets = cfgrib.open_datasets(str(rec.local_path))
        return [fix_lons(dataset) for dataset in datasets]


analysis_0p25 = GFSForecast(steps=[0])
forecast_0p25 = GFSForecast()
