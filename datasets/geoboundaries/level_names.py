"""Clean English names for geoBoundaries administrative levels.

geoBoundaries describes each country's level with a boundaryCanonical value,
which is often blank, in a local language, plural, or wrong ("wuleswali",
"Departamentos", "People's Republic of China"). This turns those into one
consistent English name per country and level ("District", "Department",
"Province"), using three tables in level_names_data/:

    crosswalk.csv   boundaryCanonical value -> name, for every value seen so far
    overrides.csv   iso3 + level -> name, with a source, where the canonical value
                    is missing or wrong for that country (a blank name leaves the
                    level unnamed). unit_count is the number of units the name was
                    checked against; a release with a different count is reported.
    flags.csv       iso3 + level -> a note, with a source, on a level whose data
                    doesn't match the country's real hierarchy (a blank flag clears
                    an automatic one). Reported like overrides on a count change.

ADM0 is always "Country". A sub-national level whose canonical value is just
the country's name is left unnamed, unless overridden. Levels with the same
number of units as the level above, or fewer, get an automatic (unconfirmed)
flag.

The geoBoundaries flow calls build() and adds each level's name to its
metadata. Run this file to write the whole lookup as a CSV for review:

    python level_names.py [SOURCE] [-o OUT.csv]

SOURCE is a geoBoundaries API index (default: gb80 gbOpen) or a snapshot
manifest.json, as a URL or a local path. Canonical values missing from
crosswalk.csv are listed and the script exits with status 1: add them to
crosswalk.csv and run it again.
"""

import argparse
import csv
import json
import sys
import unicodedata
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parent / "level_names_data"
DEFAULT_SOURCE = "https://www.geoboundaries.org/api/gb80/gbOpen/ALL/ALL/"

# boundaryCanonical values that name nothing ("gbOpen" is filler for a missing value)
NOT_A_NAME = {"", "unknown", "gbopen", "nan", "none"}


@dataclass
class Tables:
    crosswalk: dict  # canonical value -> name
    overrides: dict  # (iso3, level) -> row
    flags: dict  # (iso3, level) -> row


@dataclass
class Result:
    rows: dict = field(default_factory=dict)  # (iso3, level) -> lookup row
    unmapped: dict = field(default_factory=dict)  # canonical value -> ["ISO ADMn", ...]
    recount: list = field(default_factory=list)  # overrides/flags whose unit count changed


def load_tables(data_dir=DATA_DIR):
    def read(name):
        with open(Path(data_dir) / name, encoding="utf-8") as f:
            return list(csv.DictReader(f))

    return Tables(
        crosswalk={r["gb_canonical"]: r["name"] for r in read("crosswalk.csv")},
        overrides={(r["iso3"], r["level"]): r for r in read("overrides.csv")},
        flags={(r["iso3"], r["level"]): r for r in read("flags.csv")},
    )


def norm(text):
    """For comparing names: Unicode-normalised, straight quotes, lower case, no leading "the"."""
    text = unicodedata.normalize("NFKC", text).replace("’", "'").strip().lower()
    return text.removeprefix("the ").strip()


def canonical_of(item):
    return str(item.get("boundaryCanonical") or "").strip()


def structure_flags(items):
    """Notes on levels whose unit counts don't fit the level above them."""
    by_country = {}
    for item in items:
        by_country.setdefault(item["boundaryISO"], {})[int(item["boundaryType"][3:])] = int(item["admUnitCount"])
    notes = {}
    for iso, counts in by_country.items():
        levels = sorted(counts)
        for above, level in zip(levels, levels[1:]):
            if above == 0:
                continue
            here, there = counts[level], counts[above]
            if here == there:
                note = (f"Possible duplicate: the same number of units ({here}) as ADM{above}, "
                        f"so this level may repeat the one above instead of subdividing it.")
            elif here < there:
                note = (f"Inconsistent: fewer units ({here}) than ADM{above} ({there}), "
                        f"so this level can't be a subdivision of the one above.")
            else:
                continue
            notes[(iso, f"ADM{level}")] = note
    return notes


def build(items, tables, label="geoBoundaries boundaryCanonical"):
    """Name every level in items, a list of geoBoundaries metadata records.

    label is the source recorded for names that come from the crosswalk, e.g.
    "geoBoundaries 8.0 boundaryCanonical".
    """
    level_words = {norm(k) for k in tables.crosswalk}

    # The formal country name from ADM0, unless ADM0's canonical is itself a level word
    formal = {}
    for item in items:
        canonical = canonical_of(item)
        if item["boundaryType"] == "ADM0" and norm(canonical) not in NOT_A_NAME | level_words:
            formal[item["boundaryISO"]] = norm(canonical)

    auto_flags = structure_flags(items)
    result = Result()
    for item in items:
        iso, level, country = item["boundaryISO"], item["boundaryType"], item["boundaryName"]
        canonical = canonical_of(item)
        units = str(item.get("admUnitCount", ""))
        source = label
        if level == "ADM0":
            name, status, source = "Country", "adm0", "ADM0 is always Country"
        elif (iso, level) in tables.overrides:
            override = tables.overrides[(iso, level)]
            name, status, source = override["name"], "override", override["source"]
            if override.get("unit_count") and override["unit_count"] != units:
                result.recount.append(f"{iso} {level}: {override['unit_count']} units in overrides.csv, {units} now")
        elif canonical.lower() in NOT_A_NAME:
            name, status, source = "", "no name", ""
        elif norm(canonical) in {norm(country), formal.get(iso)}:
            name, status, source = "", "country name", ""
        elif canonical in tables.crosswalk:
            name, status = tables.crosswalk[canonical], "mapped"
        else:
            name, status, source = "", "unmapped", ""
            result.unmapped.setdefault(canonical, []).append(f"{iso} {level}")

        flag, flag_source = auto_flags.get((iso, level), ""), ""
        if (iso, level) in tables.flags:
            noted = tables.flags[(iso, level)]
            flag, flag_source = noted["flag"], noted["source"]
            if noted.get("unit_count") and noted["unit_count"] != units:
                result.recount.append(f"{iso} {level}: {noted['unit_count']} units in flags.csv, {units} now")
        elif flag:
            flag_source = "automatic check of unit counts (unconfirmed)"

        result.rows[(iso, level)] = {
            "iso3": iso, "country": country, "level": level, "name": name,
            "gb_canonical": canonical, "status": status, "source": source,
            "units": units, "flag": flag, "flag_source": flag_source,
        }
    return result


def load_items(where):
    """geoBoundaries metadata records from an API index or a snapshot manifest (URL or path)."""
    if where.startswith(("http://", "https://")):
        request = urllib.request.Request(where, headers={"User-Agent": "geo-datasets"})
        with urllib.request.urlopen(request, timeout=120) as response:
            data = json.load(response)
    else:
        data = json.loads(Path(where).read_text(encoding="utf-8"))
    if isinstance(data, dict) and "entries" in data:
        release = data.get("release", {})
        return [e["metadata"] for e in data["entries"].values()], release.get("version")
    return data, None


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source", nargs="?", default=DEFAULT_SOURCE,
                        help="API index or snapshot manifest, URL or path (default: gb80 gbOpen)")
    parser.add_argument("-o", "--out", default="adm_level_lookup.csv", help="output CSV (default: %(default)s)")
    parser.add_argument("--version", help="release version for the source label, e.g. 8.0 (read from a manifest)")
    args = parser.parse_args()

    items, version = load_items(args.source)
    version = args.version or version
    label = f"geoBoundaries {version} boundaryCanonical" if version else "geoBoundaries boundaryCanonical"
    result = build(items, load_tables(), label)

    rows = sorted(result.rows.values(), key=lambda r: (r["iso3"], r["level"]))
    with open(args.out, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    counts = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    print(f"{len(rows)} levels in {len({r['iso3'] for r in rows})} countries -> {args.out}")
    print("  " + ", ".join(f"{k}: {v}" for k, v in sorted(counts.items())))
    print(f"  flagged: {sum(1 for r in rows if r['flag'])}")
    for r in rows:
        if r["status"] == "country name":
            print(f"  left unnamed, canonical is the country name: {r['iso3']} {r['level']} {r['gb_canonical']!r}")
    if result.recount:
        print(f"\n{len(result.recount)} overrides or flags were checked against a different number of units; "
              "confirm they still apply:")
        for line in result.recount:
            print("  " + line)
    if result.unmapped:
        print(f"\n{len(result.unmapped)} canonical values not in crosswalk.csv:", file=sys.stderr)
        for canonical, where in sorted(result.unmapped.items(), key=lambda kv: kv[0].lower()):
            print(f"  {canonical!r}: {', '.join(where)}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
