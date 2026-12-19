"""
pansat.products.satellite.nsidc
================================

This module defines the product class for NSIDC-0630, the "Calibrated
Enhanced-Resolution Passive Microwave Daily EASE-Grid 2.0 Brightness
Temperature ESDR" distributed by the NASA National Snow and Ice Data
Center (NSIDC), and instantiates all products for the available sensor,
frequency and EASE-Grid 2.0 sub-grid combinations.

Example filename::

    NSIDC0630_GRD_EASE2_N25km_GCOMW1_AMSR2_E_18V_20231231_2409031645_v2.0.nc

which decomposes into the gridded (25 km) data type, the EASE-Grid 2.0
northern-hemisphere sub-grid, the GCOM-W1/AMSR2 sensor, the 'evening'
overpass, the 18V (18 GHz, vertical polarization) channel and the date
of the observations.
"""
import re
from datetime import datetime, timedelta
from pathlib import Path

import xarray as xr

import pansat
from pansat import geometry
from pansat.file_record import FileRecord
from pansat.products import Product, FilenameRegexpMixin
from pansat.time import TimeRange


# The three EASE-Grid 2.0 sub grids and their approximate latitude
# coverage, as used by NSIDC-0630.
GRIDS = {
    "n": geometry.LonLatRect(-180.0, 0.0, 180.0, 90.0),
    "s": geometry.LonLatRect(-180.0, -90.0, 180.0, 0.0),
    "t": geometry.LonLatRect(-180.0, -90.0, 180.0, 90.0),
}


# Sensor name (lower case) mapped to the satellite platforms that carried
# the sensor, as encoded in NSIDC-0630 filenames. Several platforms can
# contribute to a single sensor's long-term brightness-temperature record.
PLATFORMS = {
    "smmr": ["NIMBUS7"],
    "ssmi": ["F08", "F10", "F11", "F13", "F14", "F15"],
    "ssmis": ["F16", "F17", "F18"],
    "amsre": ["AQUA"],
    "amsr2": ["GCOMW1"],
}


# Sensor name mapped to the frequency/polarization channels available for
# that sensor, as encoded in NSIDC-0630 filenames.
CHANNELS = {
    "smmr": ["06V", "06H", "10V", "10H", "18V", "18H", "21V", "21H", "37V", "37H"],
    "ssmi": ["19V", "19H", "22V", "37V", "37H", "85V", "85H"],
    "ssmis": ["19V", "19H", "22V", "37V", "37H", "91V", "91H"],
    "amsre": [
        "6.9V", "6.9H", "10.7V", "10.7H", "18V", "18H", "23V", "23H",
        "36V", "36H", "89V", "89H",
    ],
    "amsr2": [
        "6.9V", "6.9H", "10.7V", "10.7H", "18V", "18H", "23V", "23H",
        "36V", "36H", "89V", "89H",
    ],
}


def _channel_to_str(channel: str) -> str:
    """Turn a channel identifier, e.g. '6.9V', into a product-name fragment."""
    return channel.lower().replace(".", "p")


class NSIDC0630Product(FilenameRegexpMixin, Product):
    """
    Represents the daily, gridded brightness temperatures of a single
    sensor, frequency/polarization channel and EASE-Grid 2.0 sub-grid of
    the NSIDC-0630 product.
    """

    def __init__(self, sensor: str, channel: str, grid: str):
        """
        Args:
            sensor: The name of the sensor, must be a key of 'PLATFORMS'
                and 'CHANNELS', e.g. 'amsr2'.
            channel: The frequency and polarization of the channel to
                represent, e.g. '18V' or '6.9H'.
            grid: The EASE-Grid 2.0 sub-grid, i.e., 'n' (northern
                hemisphere), 's' (southern hemisphere), or 't' (global,
                non-polar).
        """
        sensor = sensor.lower()
        grid = grid.lower()
        if sensor not in CHANNELS:
            raise ValueError(
                f"Unknown sensor '{sensor}'. Must be one of {list(CHANNELS.keys())}."
            )
        if channel not in CHANNELS[sensor]:
            raise ValueError(
                f"Channel '{channel}' is not available for sensor '{sensor}'. "
                f"Available channels are {CHANNELS[sensor]}."
            )
        if grid not in GRIDS:
            raise ValueError(f"'grid' must be one of {list(GRIDS.keys())}.")

        self.sensor = sensor
        self.channel = channel.upper()
        self.grid = grid

        platforms = "(?:" + "|".join(PLATFORMS[self.sensor]) + ")"
        self.filename_regexp = re.compile(
            rf"NSIDC0630_GRD_EASE2_{self.grid.upper()}25km_{platforms}_"
            rf"{self.sensor.upper()}_[ADEM]_{re.escape(self.channel)}_"
            rf"(\d{{8}})_(\d+)_v([\d.]+)\.nc"
        )
        Product.__init__(self)

    @property
    def name(self) -> str:
        """
        The product name that uniquely identifies the product within pansat.
        """
        module = Path(__file__).with_suffix("")
        root = Path(pansat.products.__file__).parent
        prefix = str(module.relative_to(root)).replace("/", ".")
        name = f"nsidc0630_{self.sensor}_{_channel_to_str(self.channel)}_{self.grid}"
        return ".".join([prefix, name])

    @property
    def default_destination(self) -> Path:
        """
        NSIDC-0630 files are stored in 'nsidc0630/<sensor>'.
        """
        return Path("nsidc0630") / self.sensor

    def filename_to_date(self, filename) -> datetime:
        """
        Extract the observation date from an NSIDC-0630 filename.
        """
        match = self.filename_regexp.match(Path(filename).name)
        if match is None:
            raise ValueError(
                f"Filename '{filename}' does not match the filename pattern "
                f"of product '{self.name}'."
            )
        return datetime.strptime(match.group(1), "%Y%m%d")

    def get_temporal_coverage(self, rec: FileRecord) -> TimeRange:
        """
        Implements interface to extract the temporal coverage of a file.
        """
        if isinstance(rec, (str, Path)):
            rec = FileRecord(rec)
        start = self.filename_to_date(rec.filename)
        return TimeRange(start, start + timedelta(days=1))

    def get_spatial_coverage(self, rec: FileRecord) -> geometry.Geometry:
        """
        Implements interface to extract the spatial coverage of a file.

        The NSIDC-0630 EASE-Grid 2.0 sub-grids have fixed spatial extents
        so the coverage can be determined without opening the file.
        """
        return GRIDS[self.grid]

    def open(self, rec: FileRecord) -> xr.Dataset:
        """
        Load the data from a local NSIDC-0630 file.
        """
        if isinstance(rec, (str, Path)):
            rec = FileRecord(rec)
        return xr.open_dataset(rec.local_path)

    def __str__(self):
        return self.name


for _sensor, _channels in CHANNELS.items():
    for _channel in _channels:
        for _grid in GRIDS:
            _name = f"nsidc0630_{_sensor}_{_channel_to_str(_channel)}_{_grid}"
            globals()[_name] = NSIDC0630Product(_sensor, _channel, _grid)
