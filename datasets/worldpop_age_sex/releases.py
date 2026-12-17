"""
The two WorldPop age/sex releases this flow handles, shared by main.py and
make_group_ingest.py.

Each release is downloaded as one global 1km raster per sex, age band and
year, and becomes one GeoQuery dataset group with one member per sex and age
band (each member a yearly time series).
"""

from dataclasses import dataclass
from typing import Callable, List

SEXES = {"f": "Female", "m": "Male"}


@dataclass(frozen=True)
class Release:
    key: str
    title: str
    years: range
    # Lower bound of each age band in years; the last band is open-ended
    ages: List[int]
    # The age as written in source file names
    age_code: Callable[[int], str]
    # Source URL; {SEX}, {AGE} (age_code) and {YEAR} are filled in
    url_template: str
    source_url: str
    citation: str
    description: str
    # The matching all-ages population count raster, for the totals check;
    # {YEAR} is filled in and the name is looked up in the config's count_dir
    count_file_template: str

    def age_label(self, age: int) -> str:
        """'0–1', '1–4', '5–9', ..., '80+'."""
        i = self.ages.index(age)
        if i == len(self.ages) - 1:
            return f"{age}+"
        return f"{age}–{self.ages[i + 1] - 1}" if age else "0–1"

    def member_key(self, sex: str, age: int) -> str:
        """Directory and name part, e.g. 'f_15' (ages unpadded)."""
        return f"{sex}_{age}"

    def output_name(self, sex: str, age: int, year: int) -> str:
        return f"worldpop_{self.key}_{self.member_key(sex, age)}_{year}.tif"

    def url(self, sex: str, age: int, year: int) -> str:
        return self.url_template.format(SEX=sex, AGE=self.age_code(age), YEAR=year)


GLOBAL1 = Release(
    key="global1",
    title="WorldPop Population by Age and Sex, 2000–2020 (Global1, unconstrained)",
    years=range(2000, 2021),
    ages=[0, 1] + list(range(5, 85, 5)),
    age_code=str,
    url_template=(
        "https://data.worldpop.org/GIS/AgeSex_structures/Global_2000_2020/{YEAR}/"
        "0_Mosaicked/global_mosaic_1km/global_{SEX}_{AGE}_{YEAR}_1km.tif"
    ),
    source_url="https://hub.worldpop.org/geodata/listing?id=65",
    citation=(
        "WorldPop (www.worldpop.org - School of Geography and Environmental Science, "
        "University of Southampton; Department of Geography and Geosciences, University "
        "of Louisville; Departement de Geographie, Universite de Namur) and Center for "
        "International Earth Science Information Network (CIESIN), Columbia University "
        "(2018). Global High Resolution Population Denominators Project - Funded by The "
        "Bill and Melinda Gates Foundation (OPP1134076). "
        "https://dx.doi.org/10.5258/SOTON/WP00646"
    ),
    description=(
        "Estimated number of people per 1km pixel by sex and age band, 2000–2020, from "
        "WorldPop's Global1 unconstrained global mosaics. Unconstrained estimates spread "
        "population over all land, including areas with no mapped settlement. Age bands "
        "run from under 1 year to 80 and over. For 2015 onwards, the R2025A group is the "
        "newer release: it is constrained to mapped settlements and extends to 2030, so "
        "the two series differ where they overlap and should not be mixed."
    ),
    count_file_template="ppp_{YEAR}_1km_Aggregated.tif",
)

R2025A = Release(
    key="r2025a",
    title="WorldPop Population by Age and Sex, 2015–2030 (R2025A)",
    years=range(2015, 2031),
    ages=[0, 1] + list(range(5, 95, 5)),
    age_code=lambda age: f"{age:02d}",
    # TODO(confirm): folder and suffix not yet checked against a directory
    # listing (data.worldpop.org doesn't answer from outside the cluster).
    # The hub's per-year zip is under 1km_ua/ (UN-adjusted); this assumes
    # the unadjusted files sit under 1km/constrained/ like the R2025A counts.
    url_template=(
        "https://data.worldpop.org/GIS/AgeSex_structures/Global_2015_2030/R2025A/{YEAR}/"
        "0_Mosaicked/v1/1km/constrained/global_{SEX}_{AGE}_{YEAR}_CN_1km_R2025A_v1.tif"
    ),
    source_url="https://hub.worldpop.org/geodata/listing?id=140",
    citation=(
        "Bondarenko M., Priyatikanto R., Tejedor-Garavito N., Zhang W., McKeen T., "
        "Cunningham A., Woods T., Hilton J., Cihan D., Nosatiuk B., Brinkhoff T., Tatem A., "
        "Sorichetta A. (2025). The spatial distribution of population broken down by "
        "gender and age groupings in 2015-2030 at a resolution of 30 arc (approximately "
        "1km at the equator) R2025A version v1. Global Demographic Data Project - Funded "
        "by The Bill and Melinda Gates Foundation (INV-045237). WorldPop - School of "
        "Geography and Environmental Science, University of Southampton. "
        "https://dx.doi.org/10.5258/SOTON/WP00846"
    ),
    description=(
        "Estimated number of people per 1km pixel by sex and age band, 2015–2030, from "
        "WorldPop's R2025A global mosaics. Estimates are constrained to mapped "
        "settlements, and years past the release date (2025) are projections. Age bands "
        "run from under 1 year to 90 and over. The Global1 group covers 2000–2020 with "
        "an older, unconstrained method, so the two series differ where they overlap "
        "and should not be mixed."
    ),
    count_file_template="global_pop_{YEAR}_CN_1km_R2025A_v1.tif",
)

RELEASES = {r.key: r for r in (GLOBAL1, R2025A)}
