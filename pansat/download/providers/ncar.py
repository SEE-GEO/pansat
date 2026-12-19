"""
pansat.download.providers.ncar
==============================

Provider to download data from the NSF NCAR Geoscience Data Exchange (GDEX,
https://gdex.ucar.edu), formerly known as the NCAR Research Data Archive
(RDA).

Currently, this provider supports the GFS 0.25 degree global forecast grids
(dataset `d084001 <https://gdex.ucar.edu/datasets/d084001/>`_).
"""
from copy import copy
from datetime import timedelta
from pathlib import Path
from typing import List, Optional

import requests

from pansat import FileRecord, Geometry, TimeRange
from pansat.download.providers.data_provider import DataProvider
from pansat.time import to_datetime


GDEX_BASE_URL = "https://data.gdex.ucar.edu"

GFS_DATASET_ID = "d084001"

# GFS forecasts are issued every 6 hours.
GFS_CYCLE_STEP = timedelta(hours=6)


class GDEXProvider(DataProvider):
    """
    Data provider for datasets available from the NSF NCAR GDEX archive.
    """

    def provides(self, product: "pansat.Product") -> bool:
        """
        Returns True for GFS forecast products.
        """
        return product.name.startswith("model.gfs.")

    def download(
        self, rec: FileRecord, destination: Optional[Path] = None
    ) -> FileRecord:
        """
        Download a product file to a given destination.

        Args:
            rec: A FileRecord identifying the file to download.
            destination: An optional path pointing to a file or folder
                to which to download the file.

        Return:
            An updated file record whose 'local_path' attribute points
            to the downloaded file.
        """
        if destination is None:
            destination = rec.product.default_destination
            destination.mkdir(exist_ok=True, parents=True)
        else:
            destination = Path(destination)

        if destination.is_dir():
            destination = destination / rec.filename

        response = requests.get(rec.remote_path, stream=True)
        response.raise_for_status()

        with open(destination, "wb") as output:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    output.write(chunk)

        new_rec = copy(rec)
        new_rec.local_path = destination
        return new_rec

    def find_files(
        self, product: "pansat.Product", time_range: TimeRange, roi: Optional[Geometry] = None
    ) -> List[FileRecord]:
        """
        Find available files within a given time range and optional geographic
        region.

        Args:
            product: A 'pansat.Product' object representing the product to
                download.
            time_range: A 'pansat.time.TimeRange' object representing the time
                range within which to look for available files.
            roi: An optional region of interest (roi) restricting the search
                to a given geographical area. GFS is a global product, so
                this argument is ignored.

        Return:
            A list of 'pansat.FileRecords' specifying the available
            files.
        """
        start = to_datetime(time_range.start)
        end = to_datetime(time_range.end)

        cycle = start.replace(
            hour=(start.hour // 6) * 6, minute=0, second=0, microsecond=0
        )

        recs = []
        while cycle <= end:
            for step in product.steps:
                filename = product.get_filename(cycle, step)
                url = (
                    f"{GDEX_BASE_URL}/{GFS_DATASET_ID}/{cycle.year}/"
                    f"{cycle.strftime('%Y%m%d')}/{filename}"
                )
                rec = FileRecord.from_remote(product, self, url, filename)
                if rec.temporal_coverage.covers(time_range):
                    recs.append(rec)
            cycle += GFS_CYCLE_STEP

        return recs


gdex_provider = GDEXProvider()
