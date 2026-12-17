"""A year's per-pixel mean of monthly NDVI rasters, ignoring NaN months."""

from contextlib import ExitStack

import numpy as np
import rasterio
from rasterio.windows import Window

STRIP_ROWS = 512


def yearly_mean(month_paths, dst, strip_rows=STRIP_ROWS) -> None:
    with ExitStack() as stack:
        srcs = [stack.enter_context(rasterio.open(p)) for p in month_paths]
        first = srcs[0]
        for s in srcs[1:]:
            if s.shape != first.shape or not s.transform.almost_equals(first.transform):
                raise ValueError(f"{s.name} is not on the same grid as {first.name}")
        # Built from scratch rather than copying first.profile: the inputs may be COGs,
        # whose profile carries layout keys that don't belong on this GTiff.
        profile = dict(
            driver="GTiff", width=first.width, height=first.height, count=1,
            dtype="float32", crs=first.crs, transform=first.transform, nodata=np.nan,
            tiled=True, blockxsize=512, blockysize=512, compress="LZW", predictor=3,
            BIGTIFF="IF_SAFER",
        )
        with rasterio.open(dst, "w", **profile) as out:
            for row in range(0, first.height, strip_rows):
                window = Window(0, row, first.width, min(strip_rows, first.height - row))
                stack_ = np.stack([s.read(1, window=window) for s in srcs]).astype("float32", copy=False)
                count = (~np.isnan(stack_)).sum(axis=0)
                total = np.nansum(stack_, axis=0, dtype="float32")
                del stack_
                mean = np.full(count.shape, np.nan, dtype="float32")
                np.divide(total, count, out=mean, where=count > 0)
                out.write(mean, 1, window=window)
