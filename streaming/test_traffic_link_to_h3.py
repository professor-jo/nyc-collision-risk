import h3
import pytest

from consumer_lambda import traffic_link_to_h3


def test_maps_first_link_point_to_resolution_9():
    link_points = "40.7500,-73.9900 40.7510,-73.9890"
    expected = h3.latlng_to_cell(40.7500, -73.9900, 9)

    assert traffic_link_to_h3(link_points) == expected


@pytest.mark.parametrize(
    "link_points",
    [None, "", "   ", "bad-point", "91,-73.9900", "40.7500,-181"],
)
def test_returns_none_for_missing_or_invalid_geometry(link_points):
    assert traffic_link_to_h3(link_points) is None