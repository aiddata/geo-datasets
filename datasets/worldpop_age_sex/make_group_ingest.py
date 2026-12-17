"""
Write the GeoQuery group ingest JSON for each release:
global1_group_ingest.json and r2025a_group_ingest.json, next to this file.

    python make_group_ingest.py

Each file is a "dataset_group" (see GeoQuery's ingest_dataset): one member
dataset per sex and age band, with the group's dimensions Sex and Age band.
"""

import json
from pathlib import Path

from releases import RELEASES, SEXES, Release

HERE = Path(__file__).resolve().parent

# GeoQuery's path to output_dir in config.toml
DATA_PATH = "/data/datasets/worldpop/population_age_sex"

PROCESSING_OPTIONS = [
    {
        "function": "rasterstats_default_sum",
        "short_name": "sum",
        "description": "Total population {{{The people in this sex and age band, added up over the whole feature.}}}",
        "kwargs": {},
        "active": True,
        "public": True,
        "result_type": "float",
    },
    {
        "function": "rasterstats_default_mean",
        "short_name": "mean",
        "description": "Mean people per pixel {{{The average number of people in this sex and age band per 1km pixel in the feature.}}}",
        "kwargs": {},
        "active": True,
        "public": False,
        "result_type": "float",
    },
]


def group_ingest(release: Release) -> dict:
    members = [
        {
            "name": f"worldpop_agesex_{release.key}_{release.member_key(sex, age)}",
            "path": f"{DATA_PATH}/{release.key}/{release.member_key(sex, age)}",
            "file_mask": release.output_name(sex, age, "YYYY"),
            "dimensions": {"Sex": label, "Age band": release.age_label(age)},
        }
        for sex, label in SEXES.items()
        for age in release.ages
    ]
    return {
        "type": "dataset_group",
        "group": {
            "name": f"worldpop_age_sex_{release.key}",
            "title": release.title,
            "description": release.description,
            "order": {
                "Sex": list(SEXES.values()),
                "Age band": [release.age_label(a) for a in release.ages],
            },
        },
        "defaults": {
            "active": True,
            "public": True,
            "is_global": True,
            "type": "raster",
            "file_extension": ".tif",
            "description": release.description,
            "details": "Raw data converted to Cloud Optimized GeoTIFFs; values are unchanged from the source data.",
            "processing_class": "zonal_stats",
            "processing_options": PROCESSING_OPTIONS,
            "other": {"resolution": 0.00833},
            "variable_factor": 1,
            "variable_description": "number of people",
            "mapped": False,
            "mappings": {},
            "citation": release.citation,
            "source_url": release.source_url,
            "source_name": "WorldPop",
            "license": "CC-BY-4.0",
            "license_url": "https://hub.worldpop.org/data/licence.txt",
            "tags": ["population", "count", "worldpop", "age", "sex", "demographics"],
            "ingest_src": None,
            "coverage_dependency": None,
        },
        "members": members,
    }


if __name__ == "__main__":
    for release in RELEASES.values():
        out = HERE / f"{release.key}_group_ingest.json"
        data = group_ingest(release)
        out.write_text(json.dumps(data, indent=4, ensure_ascii=False) + "\n")
        print(f"Wrote {out.name}: {len(data['members'])} members")
