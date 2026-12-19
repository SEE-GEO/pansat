"""
pansat.products.satellite.gpm
=============================

This module defines the GPM product class, which is used to represent all
GPM products.
"""
import re
from calendar import monthrange
from datetime import datetime, timedelta
from itertools import dropwhile
from pathlib import Path
from traceback import print_exc
from typing import List, Optional
import warnings

import numpy as np
import pandas as pd
import xarray as xr

import pansat
from pansat import products
from pansat.file_record import FileRecord
from pansat.time import TimeRange, to_datetime64
from pansat.products import Granule
from pansat.products import Product, GranuleProduct, FilenameRegexpMixin
from pansat.products.product_description import ProductDescription
from pansat.exceptions import NoAvailableProvider
from pansat.formats.hdf5 import HDF5File
from pansat import geometry


class GPMProduct(FilenameRegexpMixin, GranuleProduct):
    """
    Base class representing GPM products.
    """

    def __init__(
        self,
        level: str,
        platform: str,
        sensor: str,
        algorithm: str,
        version: str,
        variant: str = "",
        description: str = "",
    ):
        """
        Args:
            level: The processing level of the product, i.e., 1A, 2A, ...
            platform: The name of the satellite platform that from which
                this product is derived.
            sensor: The name of the sensor that this product is derived
                from.
            variant: The variant of the product, i.e., R for resampled
                L1C product, or CLIM for the 2A climate products.
            description: An informative description of the product.
        """
        self.level = level.lower()
        self.platform = platform.lower()
        self.sensor = sensor.lower()
        self.algorithm = algorithm.lower()
        self.version = version.lower()
        self.variant = variant.lower()
        self._description = description
        if self.variant:
            variant = "-" + self.variant.upper()
        else:
            variant = ""

        level = level
        platform = platform
        sensor = sensor
        algorithm = algorithm

        self.filename_regexp = re.compile(
            rf"{level}{variant}\.{platform}\.{sensor}"
            rf"\.{algorithm}([\w-]*).(\d{{8}})-"
            rf"S(\d{{6}})-E(\d{{6}})\.(\w*)\.(V{version}\.)?(HDF5|h5|nc4|nc)"
        )
        GranuleProduct.__init__(self)

    @property
    def variables(self):
        return []

    @property
    def description(self):
        return self._description

    @property
    def name(self) -> str:
        """
        The product name that uniquely identifies the product within pansat.
        """
        module = Path(__file__).parent
        root = Path(pansat.products.__file__).parent
        prefix = str(module.relative_to(root)).replace("/", ".")
        algo = self.algorithm.replace("-", "")
        lvl = self.level
        sensor = self.sensor
        version = self.version
        pltfrm = self.platform

        if self.variant == "":
            name = f"l{lvl}_{algo}_{pltfrm}_{sensor}_v{version}"
        else:
            variant = self.variant
            name = f"l{lvl}_{variant}_{algo}_{pltfrm}_{sensor}_v{version}"
        return ".".join([prefix, name])

    def filename_to_date(self, filename):
        """
        Extract timestamp from filename.

        Args:
            filename(``str``): Filename of a GPM product.

        Returns:
            ``datetime`` object representing the timestamp of the
            filename.
        """
        path = Path(filename)
        match = self.filename_regexp.match(path.name)

        # Some files of course have to follow a different convention.
        if match is None:
            date_string = "20" + path.name.split("_")[2]
        else:
            date_string = match.group(2) + match.group(3)
        date = datetime.strptime(date_string, "%Y%m%d%H%M%S")

        return date

    def get_temporal_coverage(self, rec: FileRecord) -> TimeRange:
        """
        Implements interface to extract temporal coverage of file.
        """
        if isinstance(rec, (str, Path)):
            rec = FileRecord(rec)
        match = self.filename_regexp.match(rec.filename)
        if match is None:
            raise RuntimeError(
                f"Provided file record with filename {rec.filename} doest not "
                " match the products filename regexp "
                f"{self.filename_regexp.pattern}. "
            )
        date = match[2]
        start = match[3]
        end = match[4]
        fmt = "%Y%m%d%H%M%S"
        start = datetime.strptime(date + start, fmt)
        end = datetime.strptime(date + end, fmt)
        if self.variant.startswith("mo"):
            end += timedelta(days=monthrange(start.year, start.month)[-1] - 1)
        if end < start:
            end += timedelta(days=1)
        return TimeRange(start, end)

    def get_spatial_coverage(self, rec: FileRecord) -> geometry.Geometry:
        """
        Implements interface to extract spatial coverage of file.
        """
        if rec.local_path is None:
            raise ValueError(
                "This products reuqires a local file is to determine "
                " the spatial coverage."
            )

        with HDF5File(rec.local_path, "r") as file_handle:
            lons, lats = self.description.load_lonlats(file_handle, slice(0, None, 1))
        poly = geometry.parse_swath(lons, lats, m=10, n=1)
        return geometry.ShapelyGeometry(poly)

    @property
    def default_destination(self):
        """
        The default destination for GPM product is
        ``GPM/<product_name>``>
        """
        return Path("gpm") / self.level / self.platform / self.sensor

    def __str__(self):
        return self.name

    def open(self, rec: FileRecord, slcs: Optional[dict[str, slice]] = None):
        """
        Open file as xarray dataset.

        Args:
            rec: A FileRecord whose local_path attribute points to a local
                GPM file to open.
            slcs: An optional dictionary of slices to use to subset the
                data to load.

        Return:
            An xarray.Dataset containing the loaded data.
        """
        from pansat.formats.hdf5 import HDF5File

        if isinstance(rec, (str, Path)):
            rec = FileRecord(rec)

        with HDF5File(rec.local_path, "r") as file_handle:
            data = self.description.to_xarray_dataset(
                file_handle, context=globals(), slcs=slcs
            )
        return data


    def get_granules(self, rec):
        from pansat.formats.hdf5 import HDF5File

        if not isinstance(rec, FileRecord):
            rec = FileRecord(rec)

        granules = []
        with HDF5File(rec.local_path, "r") as file_handle:
            for granule_data in self.description.get_granule_data(
                file_handle, globals()
            ):
                granules.append(Granule(rec, *granule_data))
        return granules

    def open_granule(self, granule):
        from pansat.formats.hdf5 import HDF5File

        filename = granule.file_record.local_path
        with HDF5File(filename, "r") as file_handle:
            return self.description.to_xarray_dataset(
                file_handle, context=globals(), slcs=granule.get_slices()
            )


class GPMITEProduct(GPMProduct):
    """
    Specialization of GPM products for ITE formats produced by the
    PPS.
    """

    def __init__(
        self,
        level: str,
        platform: str,
        sensor: str,
        algorithm: str,
        ite_string: str,
        variant: str = "",
        description: str = "",
    ):
        """
        Args:
            level: The processing level of the GPM product (1b, 1c, etc.)
            platform: The name of the platform that the data is derived from.
            sensor: The name of the sensor that the data is derived from.
            algorithm: The name of the algorithm used to process the data.
            ite_string: String identifying the ITE product.
            description: Description of the product.
        """
        self.ite_string = ite_string
        super().__init__(level, platform, sensor, algorithm, "", variant, description)

        self.filename_regexp = re.compile(
            rf"{level}{variant}\.{platform}\.{sensor}"
            rf"\.{algorithm}([\w-]*).(\d{{8}})-"
            rf"S(\d{{6}})-E(\d{{6}})\.(\w*)\.({ite_string}\.)?(HDF5|h5|nc|nc4)"
        )
        GranuleProduct.__init__(self)

    @property
    def name(self) -> str:
        """
        The product name that uniquely identifies the product within pansat.
        """
        module = Path(__file__).parent
        root = Path(pansat.products.__file__).parent
        prefix = str(module.relative_to(root)).replace("/", ".")
        algo = self.algorithm.replace("-", "")
        lvl = self.level
        sensor = self.sensor
        ite_string = self.ite_string
        pltfrm = self.platform

        if self.variant == "":
            name = f"l{lvl}_{algo}_{pltfrm}_{sensor}_{ite_string}"
        else:
            variant = self.variant
            name = f"l{lvl}_{variant}_{algo}_{pltfrm}_{sensor}_{ite_string}"
        return ".".join([prefix, name])


class IMERGProduct(GPMProduct):
    """
    Specialization of GPM products for IMERG.
    """
    def get_granules(self, file_record: FileRecord) -> List[Granule]:
        return [Granule(
            file_record,
            self.get_temporal_coverage(file_record),
            geometry.LonLatRect(-180, -90, 180, 90)
        )]

def _extract_scantime(scantime_group, slcs=None):
    """
    Extract scan time as numpy object.

    This function is used to extract the scantime from GPM files as
    an array of numpy.datetime64 objects.

    Args:
         scantime_group: The HDF5 group containing the scantime data.

    Returns:
         numpy.datetime64 object representing the scantime.
    """
    if slcs is None:
        slcs = slice(0, None)
    years = scantime_group["Year"][slcs]
    months = scantime_group["Month"][slcs]
    days = scantime_group["DayOfMonth"][slcs]
    hours = scantime_group["Hour"][slcs]
    minutes = scantime_group["Minute"][slcs]
    seconds = np.minimum(scantime_group["Second"][slcs], 59)
    milli_seconds = scantime_group["MilliSecond"][slcs]

    n_dates = years.size
    dates = np.zeros(n_dates, dtype="datetime64[ns]")
    for i in range(n_dates):
        year = years[i]
        month = months[i]
        day = days[i]
        hour = hours[i]
        minute = minutes[i]
        second = seconds[i]
        milli_second = milli_seconds[i]
        dates[i] = np.datetime64(
            f"{year:04}-{month:02}-{day:02}"
            f"T{hour:02}:{minute:02}:{second:02}"
            f".{milli_second:03}"
        )
    return dates


def _parse_products():
    module_path = Path(__file__).parent
    for filename in module_path.iterdir():
        try:
            if filename.match("*.ini") and not filename.name.startswith("gprof"):
                description = ProductDescription(filename)
                python_name = description.properties.name
                level = description.properties["level"]
                platform = description.properties["platform"]
                sensor = description.properties["sensor"]
                algorithm = description.properties["algorithm"]
                variant = description.properties["variant"]

                if "ite" in description.properties:
                    ite_string = description.properties["ite"]
                    product = GPMITEProduct(
                        level,
                        platform,
                        sensor,
                        algorithm,
                        ite_string,
                        variant,
                        description,
                    )
                elif "imerg" in filename.name:
                    version = description.properties["version"]
                    product = IMERGProduct(
                        level,
                        platform,
                        sensor,
                        algorithm,
                        version,
                        variant,
                        description,
                    )
                else:
                    version = description.properties["version"]
                    product = GPMProduct(
                        level,
                        platform,
                        sensor,
                        algorithm,
                        version,
                        variant,
                        description,
                    )
                globals()[python_name] = product
                if "alias" in description.properties:
                    alias = description.properties["alias"]
                    globals()[alias] = product
        except Exception:
            warnings.warn(
                "Error encountered while trying to parse "
                f"the product file '{filename}': \n {print_exc()}",
            )


_parse_products()

################################################################################
# GPROF products
################################################################################


class GPROFProduct(GPMProduct):
    """
    Specialization of GPM product for GPROF products, which all have the same
    data format.
    """

    def __init__(self, gprof_algorithm, platform, sensor, version, variant=""):
        module_path = Path(__file__).parent
        description = ProductDescription(module_path / "gprof.ini")
        super().__init__(
            "2A", platform, sensor, gprof_algorithm, version, variant, description
        )

l2a_clim_gprof_gpm_gmi_v07a = GPROFProduct("GPROF2021v1", "GPM", "GMI", "07A", variant="CLIM")
l2a_gprof_gpm_gmi_v07a = GPROFProduct("GPROF2021v1", "GPM", "GMI", "07A")
l2a_clim_gprof_gpm_gmi_v07a = GPROFProduct("GPROF2021v1", "GPM", "GMI", "07A", variant="CLIM")
l2a_gprof_gpm_gmi_v07b = GPROFProduct("GPROF2021v1", "GPM", "GMI", "07B")
l2a_clim_gprof_gpm_gmi_v07b = GPROFProduct("GPROF2021v1", "GPM", "GMI", "07B", variant="CLIM")
l2a_gprof_gpm_gmi_v07c = GPROFProduct("GPROF2021v1", "GPM", "GMI", "07C")
l2a_clim_gprof_gpm_gmi_v07c = GPROFProduct("GPROF2021v1", "GPM", "GMI", "07C", variant="CLIM")
l2a_gprof_noaa18_mhs = GPROFProduct("GPROF2021v1", "NOAA18", "MHS", "07A")
l2a_gprof_noaa19_mhs = GPROFProduct("GPROF2021v1", "NOAA19", "MHS", "07A")
l2a_gprof_metopa_mhs = GPROFProduct("GPROF2021v1", "METOPA", "MHS", "07A")
l2a_gprof_metopb_mhs = GPROFProduct("GPROF2021v1", "METOPB", "MHS", "07A")
l2a_clim_gprof_metopb_mhs_v07a = GPROFProduct("GPROF2021v1", "METOPB", "MHS", "07A", variant="CLIM")
l2a_clim_gprof_metopb_mhs_v08a = GPROFProduct("GPROFNNv1", "METOPB", "MHS", "08A", variant="CLIM")
l2a_gprof_metopc_mhs_v07a = GPROFProduct("GPROF2021v1", "METOPC", "MHS", "07A", variant="CLIM")
l2a_clim_gprof_metopc_mhs_v08a = GPROFProduct("GPROFNNv1", "METOPC", "MHS",  "08A", variant="CLIM")
l2a_gprof_noaa20_atms = GPROFProduct("GPROF2021v1", "NOAA20", "ATMS", "07A")
l2a_clim_gprof_noaa19_mhs = GPROFProduct("GPROF2021v1", "NOAA19", "MHS", "07A", variant="CLIM")
l2a_clim_gprof_noaa20_atms = GPROFProduct("GPROF2021v1", "NOAA20", "ATMS", "07A", variant="CLIM")
l2a_clim_gprof_noaa20_atms_v07b = GPROFProduct("GPROF2021v1", "NOAA20", "ATMS", "07B", variant="CLIM")
l2a_clim_gprof_noaa20_atms_v08a = GPROFProduct("GPROFNNv1", "NOAA20", "ATMS", "08A", variant="CLIM")
l2a_clim_gprof_f16_ssmis_v07a = GPROFProduct("GPROF2021v1", "F16", "SSMIS", "07A", variant="CLIM")
l2a_clim_gprof_f17_ssmis_v07a = GPROFProduct("GPROF2021v1", "F17", "SSMIS", "07A", variant="CLIM")
l2a_clim_gprof_f17_ssmis_v07b = GPROFProduct("GPROF2021v1", "F17", "SSMIS", "07B", variant="CLIM")
l2a_clim_gprof_f17_ssmis_v08a = GPROFProduct("GPROFNNv1", "F17", "SSMIS", "08A", variant="CLIM")
l2a_clim_gprof_f18_ssmis_v07a = GPROFProduct("GPROF2021v1", "F18", "SSMIS", "07A", variant="CLIM")
l2a_clim_gprof_f18_ssmis_v08a = GPROFProduct("GPROFNNv1", "F18", "SSMIS", "08A", variant="CLIM")
l2a_gprof_npp_atms = GPROFProduct("GPROF2021v1", "NPP", "ATMS", "07A")
l2a_clim_gprof_npp_atms_v07a = GPROFProduct("GPROF2021v1", "NPP", "ATMS", "07A", variant="CLIM")
l2a_clim_gprof_npp_atms_v08a = GPROFProduct("GPROFNNv1", "NPP", "ATMS", "08A", variant="CLIM")
l2a_gprof_gcomw1_amsr2 = GPROFProduct("GPROF2021v1", "GCOMW1", "AMSR2", "07A")
l2a_gprof_gcomw1_amsr2_v07b = GPROFProduct("GPROF2021v1", "GCOMW1", "AMSR2", "07B")
l2a_gprof_gcomw1_amsr2_v08a = GPROFProduct("GPROFNNv1", "GCOMW1", "AMSR2", "08A")
l2a_clim_gprof_gcomw1_amsr2 = GPROFProduct("GPROF2021v1", "GCOMW1", "AMSR2", "07A", variant="CLIM")
l2a_clim_gprof_aqua_amsre = GPROFProduct("GPROF2021v1", "AQUA", "AMSRE", "07A", variant="CLIM")
l2a_clim_gprof_trmm_tmi = GPROFProduct("GPROF2021v1", "TRMM", "TMI", "07A", variant="CLIM")
l2a_clim_gprof_noaa15_amsub = GPROFProduct("GPROF2021v1", "NOAA15", "AMSUB", "07A", variant="CLIM")
l2a_clim_gprof_f13_ssmi = GPROFProduct("GPROF2021v1", "F13", "SSMI", "07A", variant="CLIM")
l2a_clim_gprof_f15_ssmi = GPROFProduct("GPROF2021v1", "F15", "SSMI", "07A", variant="CLIM")


class GPROFV08Product(GPMProduct):
    """
    Specialization of GPM product for GPROF products, which all have the same
    data format.
    """

    def __init__(self, gprof_algorithm, platform, sensor, version, variant=""):
        module_path = Path(__file__).parent
        description = ProductDescription(module_path / "gprof_v08.ini")
        super().__init__(
            "2A", platform, sensor, gprof_algorithm, version, variant, description
        )


l2a_gprof_gpm_gmi_v08a = GPROFV08Product("GPROFNNv1", "GPM", "GMI", "08A")
l2a_clim_gprof_gpm_gmi_v08a = GPROFV08Product("GPROFNNv1", "GPM", "GMI", "08A", variant="CLIM")
l2a_gprof_gcomw1_amsr2_v08a = GPROFV08Product("GPROFNNv1", "GCOMW1", "AMSR2", "08A")
l2a_clim_gprof_gcomw1_amsr2_v08a = GPROFV08Product("GPROFNNv1", "GCOMW1", "AMSR2", "08A", variant="CLIM")


################################################################################
# GPM merged IR
################################################################################


class GPMMergedIR(FilenameRegexpMixin, Product):
    """
    The GPM merged IR product.
    """

    def __init__(self):
        pattern = r"merg_(\d{10,10})_4km-pixel.nc4"
        self.filename_regexp = re.compile(pattern)
        Product.__init__(self)

    @property
    def name(self) -> str:
        return "satellite.gpm.merged_ir"

    def get_temporal_coverage(self, rec):
        """
        GPM merged IR files cover 1h.
        """
        match = self.filename_regexp.match(rec.filename)
        date = datetime.strptime(match.group(1), "%Y%m%d%H")
        start_time = date - timedelta(minutes=15)
        end_time = date + timedelta(minutes=45)
        return TimeRange(start_time, end_time)

    def get_spatial_coverage(self, *args):
        """
        The GPM merged IR product has fixed coverage covering all longitudes
        and latitude -60 to 60.
        """
        return geometry.LonLatRect(-180, -90, 180, 90)

    @property
    def default_destination(self):
        """
        The default destination for GPM products is
        ``GPM/<product_name>``>
        """
        return Path("gpm") / "merged_ir"

    def open(self, rec: FileRecord):
        """
        Open file as xarray dataset.

        Args:
            filename(``pathlib.Path`` or ``str``): The GPM file to open.
        """
        if isinstance(rec, FileRecord):
            path = rec.local_path
        else:
            path = rec
        return xr.load_dataset(path).rename({
            "lat": "latitude",
            "lon": "longitude"
        })


merged_ir = GPMMergedIR()


def _imerg_parse_time(seconds_since_1980, slices=None):
    """
    Helper function to convert time from IMERG HDF5 files to
    numpy datetime.
    """
    return (
        np.datetime64("1980-01-06T00:00:00") +
        seconds_since_1980[:].astype("timedelta64[s]")
    ).astype("datetime64[ns]")


def _gpm_l1c_parse_time(scan_time_group, slices=None):
    """
    Helper function to convert time from GPM L1C to
    numpy datetime.
    """
    year = scan_time_group["Year"][:]
    month = scan_time_group["Month"][:]
    day = scan_time_group["DayOfMonth"][:]
    hour = scan_time_group["Hour"][:]
    minute = scan_time_group["Minute"][:]
    second = scan_time_group["Second"][:]
    milli_second = scan_time_group["MilliSecond"][:]

    return pd.to_datetime(
        pd.DataFrame(
            {
                "year": year,
                "month": month,
                "day": day,
                "hour": hour,
                "minute": minute,
                "second": second,
            }
        )
    )
    return scan_time


def parse_l1c_header(dataset, file_handle):
    """
    Callback to parse header of GPM L1C file.

    Args:
        dataset: ``xarray.Dataset`` containing the data loaded from the file.
        file_handle: File handle to the ``h5py`` ``File`` object.
    """
    attrs = {}
    for attr in file_handle.attrs["FileHeader"].decode().split("\n"):
        try:
            key, value = attr.split("=")
            attrs[key] = value[:-1]
        # If we can't split it, it's not an attribute.
        except ValueError:
            pass
    dataset.attrs.update(attrs)


def parse_frequencies(field, *args):
    """
    Callback to parse frequencies from GPM L1C files.

    Args:
        field: The h5py variable containing the brightness temperatures.
    """
    lines = field.attrs["LongName"].decode().split()
    freqs = []
    c = 1
    c_name = f"{c})"

    for w1, w2 in zip(lines[:-1], lines[1:]):
        if w1 == c_name:
            freqs.append(float(w2.split("+")[0]))
            c += 1
            c_name = f"{c})"
    return np.array(freqs)


def parse_offsets(field, *args):
    """
    Callback to parse frequency-offsets from GPM L1C files.

    Args:
        field: The h5py variable containing the brightness temperatures.
    """
    lines = field.attrs["LongName"].decode().split()
    lines.append("x")
    lines.append("x")
    offs = []
    c = 1
    c_name = f"{c})"
    for w1, w2, w3, w4 in zip(lines[:-4], lines[1:-2], lines[2:-1], lines[3:]):
        if w1 == c_name:
            freq = w2.split("+")
            if len(freq) > 1:
                offs.append(float(freq[1][1:]))
            elif w3.startswith("+"):
                if w3 == "+/-":
                    offs.append(float(w4))
                elif w3.startswith("+/-"):
                    offs.append(float(w3[3:]))
                else:
                    offs.append(float(w3[1:]))
            else:
                offs.append(0.0)
            c += 1
            c_name = f"{c})"

    return np.array(offs)

################################################################################
# PRPS
################################################################################


def _prps_parse_time(dataset, slices=None):
    """
    Helper function to convert time from PRPS files to numpy datetime.
    """
    year = dataset["Year"][:]
    month = dataset["Month"][:]
    day = dataset["Day"][:]
    hour = dataset["Hour"][:]
    minute = dataset["Minute"][:]
    second = dataset["Second"][:]
    milli_second = dataset["Millisecond"][:]
    return pd.to_datetime(
        pd.DataFrame(
            {
                "year": year,
                "month": month,
                "day": day,
                "hour": hour,
                "minute": minute,
                "second": second,
            }
        )
    )


class PRPSProduct(FilenameRegexpMixin, Product):
    """
    PRPS Tropics precipitation retrieval data.
    """
    def __init__(
        self,
        platform: str,
        sensor: str,
        version: str,
    ):
        """
        Args:
            sensor: The sensor from which the retrieval are derived.
        """
        self.platform = platform
        self.sensor = sensor
        self.version = version
        sensor = sensor
        self.filename_regexp = re.compile(
            rf"{platform.upper()}\.PRPS\.L2B\.Orbit\d\d\d\d\d\.V{version.upper()}\."
            rf"ST(\d{{8}}-\d{{6}})\.ET(\d{{8}}-\d{{6}})\.CT\d{{8}}-\d{{6}}\.nc"
        )
        Product.__init__(self)

    @property
    def variables(self):
        return []

    @property
    def description(self):
        return self._description

    @property
    def name(self) -> str:
        """
        The product name that uniquely identifies the product within pansat.
        """
        module = Path(__file__).parent
        root = Path(pansat.products.__file__).parent
        prefix = str(module.relative_to(root)).replace("/", ".")

        sensor = self.sensor
        version = self.version.replace("-", "")
        platform = self.platform
        name = f"l2b_prps_{platform}_{sensor}_v{version}"

        return ".".join([prefix, name])

    def filename_to_date(self, filename):
        """
        Extract timestamp from filename.

        Args:
            filename(``str``): Filename of a GPM product.

        Returns:
            ``datetime`` object representing the timestamp of the
            filename.
        """
        path = Path(filename)
        match = self.filename_regexp.match(path.name)
        start = datetime.strptime(match.groups(1), "%Y%m%d-%H%M%S")
        end = datetime.strptime(match.groups(2), "%Y%m%d-%H%M%S")
        return start + 0.5 * (end - start)

    def get_temporal_coverage(self, rec: FileRecord) -> TimeRange:
        """
        Implements interface to extract temporal coverage of file.
        """
        if isinstance(rec, (str, Path)):
            rec = FileRecord(rec)
        match = self.filename_regexp.match(rec.filename)
        if match is None:
            raise RuntimeError(
                f"Provided file record with filename {rec.filename} doest not "
                " match the products filename regexp "
                f"{self.filename_regexp.pattern}. "
            )
        start = datetime.strptime(match.group(1), "%Y%m%d-%H%M%S")
        end = datetime.strptime(match.group(2), "%Y%m%d-%H%M%S")
        return TimeRange(start, end)

    def get_spatial_coverage(self, rec: FileRecord) -> geometry.Geometry:
        """
        Implements interface to extract spatial coverage of file.
        """
        if rec.local_path is None:
            raise ValueError(
                "This products reuqires a local file is to determine "
                " the spatial coverage."
            )

        with xr.open_dataset(rec.local_path, decode_times=False) as data:
            lons = data.losLon.data
            lats = data.losLat.data
        poly = geometry.parse_swath(lons, lats, m=10)
        return geometry.ShapelyGeometry(poly)

    @property
    def default_destination(self):
        """
        The default destination for GPM product is
        ``GPM/<product_name>``>
        """
        return Path("gpm") / "2b" / self.platform / self.sensor

    def __str__(self):
        return self.name

    def open(self, rec: FileRecord, slcs: Optional[dict[str, slice]] = None):
        """
        Open file as xarray dataset.

        Args:
            rec: A FileRecord whose local_path attribute points to a local
                GPM file to open.
            slcs: An optional dictionary of slices to use to subset the
                data to load.

        Return:
            An xarray.Dataset containing the loaded data.
        """
        if slcs is None:
            data = xr.load_dataset(rec.local_path, decode_times=False)
            time = _prps_parse_time(data)
            data["scan_time"] = (("scans",), time)

        with xr.open_dataset(rec.local_path, decode_times=False) as data:
            if slcs is not None:
                data = data[slcs].compute()
            time = _prps_parse_time(data)
            data["scan_time"] = (("scans",), time)
        return data


l2b_prps_tropics03_tms_v0402 = PRPSProduct("tropics03", "tms", "04-02")
l2b_prps_tropics06_tms_v0402 = PRPSProduct("tropics06", "tms", "04-02")
