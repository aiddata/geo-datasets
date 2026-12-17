import numpy as np
import pytest
import shapely

import segments
from conftest import make_nc, s1, storm


def test_chars_decodes_2d_and_3d():
    assert segments.chars(s1(["main", "spur-split"], 19)).tolist() == ["main", "spur-split"]
    assert segments.chars(s1([["NA", "EP"], ["", "WP"]], 2)).tolist() == [["NA", "EP"], ["", "WP"]]


def test_wrap_lon():
    np.testing.assert_allclose(segments.wrap_lon([266.9, 180, -180, 10]), [-93.1, -180, -180, 10], atol=1e-4)


@pytest.mark.parametrize("lon0,lon1,expected", [
    (179, -179, [[(179, 10), (180, 11)], [(-180, 11), (-179, 12)]]),
    (-179, 179, [[(-179, 10), (-180, 11)], [(180, 11), (179, 12)]]),
])
def test_segment_geometry_splits_at_antimeridian(lon0, lon1, expected):
    g = segments.segment_geometry(lon0, 10, lon1, 12)
    assert g.geom_type == "MultiLineString"
    assert [list(p.coords) for p in g.geoms] == [[(float(x), float(y)) for x, y in part] for part in expected]


def test_segment_geometry_plain():
    assert segments.segment_geometry(10, 0, 12, 1).equals(shapely.LineString([(10, 0), (12, 1)]))


@pytest.mark.parametrize("lon0,lon1,coords", [
    (179, -180, [(179.0, 10.0), (180.0, 12.0)]),   # end point was exactly 180, wrapped to -180
    (-180, 179, [(180.0, 10.0), (179.0, 12.0)]),   # start point was exactly 180
])
def test_segment_geometry_point_on_antimeridian(lon0, lon1, coords):
    g = segments.segment_geometry(lon0, 10, lon1, 12)
    assert g.geom_type == "LineString" and list(g.coords) == coords


def test_storm_segments_properties():
    s = segments.as_points(storm(
        n=3,
        iso_time=["2004-12-31 21:00:00", "2005-01-01 00:00:00", "2005-01-01 04:30:00"],
        basin=["SI", "SP", "SP"], nature=["TS", "ET", "ET"],
        usa_wind=[-9999, -9999, 80], wmo_wind=[45, -9999, 85],
        usa_sshs=[-15, 1, 2],
    ))
    rows = segments.storm_segments(s)
    assert len(rows) == 2
    a, b = rows
    assert (a["year"], a["month"], a["basin"], a["nature"]) == (2004, 12, "SI", "TS")
    assert (b["year"], b["month"], b["basin"], b["nature"]) == (2005, 1, "SP", "ET")
    assert (a["hours"], b["hours"]) == (3.0, 4.5)
    assert (a["wind_kt"], b["wind_kt"]) == (45, None)
    assert (a["category"], b["category"]) == (-5, 1)
    assert a["max_category_storm"] == b["max_category_storm"] == 2
    assert (a["sid"], a["name"], a["season"]) == ("2005236N23285", "KATRINA", 2005)


def test_storm_with_one_point_has_no_segments():
    assert segments.storm_segments(segments.as_points(storm(n=1))) == []


def test_build_segments_schema():
    gdf = segments.build_segments([segments.as_points(storm(n=3, usa_wind=[50, -9999, 60]))])
    assert list(gdf.columns) == ["sid", "name", "season", "year", "month", "basin", "nature",
                                 "wind_kt", "category", "hours", "max_category_storm", "geometry"]
    assert gdf.crs.to_epsg() == 4326
    assert str(gdf["wind_kt"].dtype) == "Int32"
    assert gdf["wind_kt"].isna().tolist() == [False, True]


def test_read_storms_filters(tmp_path):
    path = tmp_path / "ib.nc"
    make_nc(path, [
        storm(sid="A", season=2005, n=3, lon0=266.0),
        storm(sid="OLD", season=1979, n=3),
        storm(sid="SPUR", season=2005, track_type="spur-split", n=3),
        storm(sid="PROV", season=2026, track_type="PROVISIONAL", n=3),
        storm(sid="B", season=1980, n=2),
    ])
    got = list(segments.read_storms(path, start_season=1980))
    assert [s["sid"] for s in got] == ["A", "B"]
    a = got[0]
    assert len(a["lat"]) == 3                           # fill points dropped
    assert a["time"].dtype == np.dtype("datetime64[s]")
    assert a["basin"].tolist() == ["NA"] * 3
    np.testing.assert_allclose(a["lon"], [266.0, 267.0, 268.0])   # raw; wrapping happens per segment
