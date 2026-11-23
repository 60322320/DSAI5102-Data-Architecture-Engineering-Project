"""Unit tests: anchor values (computed independently) + Stull's published 20 C / 50% example."""
import pytest

from wbgt.formulas import wbgt, wbgt_daytime, wbgt_shade, wet_bulb_stull

ANCHORS = [  # T, RH, Tw (Stull), WBGT daytime, WBGT shade
    (20, 50, 13.70, 19.86, 15.59),
    (35, 50, 26.60, 34.79, 29.12),
    (38, 60, 31.18, 41.05, 33.23),
    (42, 30, 27.43, 37.38, 31.80),
]


@pytest.mark.parametrize("t,rh,tw,day,shade", ANCHORS)
def test_anchor_values(t, rh, tw, day, shade):
    assert wet_bulb_stull(t, rh) == pytest.approx(tw, abs=0.01)
    assert wbgt_daytime(t, rh) == pytest.approx(day, abs=0.01)
    assert wbgt_shade(t, rh) == pytest.approx(shade, abs=0.01)


def test_stull_published_example():
    assert wet_bulb_stull(20, 50) == pytest.approx(13.7, abs=0.05)


def test_primary_wbgt_is_shade_formula():
    # primary measure ignores radiation (conservative lower bound)
    assert wbgt(38, 60, 500) == pytest.approx(wbgt_shade(38, 60))
    assert wbgt(38, 60, 0) == pytest.approx(wbgt_shade(38, 60))


def test_primary_wbgt_never_exceeds_air_temperature():
    for t in (5, 25, 35, 45):
        for rh in (5, 40, 80, 100):
            assert wbgt(t, rh) <= t + 1e-9


def test_wet_bulb_below_air_temperature():
    for t in (25, 35, 45):
        for rh in (10, 40, 80):
            assert wet_bulb_stull(t, rh) <= t
