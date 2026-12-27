import datetime as dt

import pytest
from pyspark.sql import Row
from pyspark.sql.types import StructField, StructType

from model.etl.usgs_earthquake_etl import UsgsEarthquakeEtl
from model.plain.usgs_earthquake import UsgsEarthquake
from single_etl.usgs_earthquake_etl import UsgsEarthquakeEtlScript, _magnitude
from utils.schema_converter import pydantic_to_spark_schema

_SCRIPT = UsgsEarthquakeEtlScript()


def _source_row(**overrides):
    row = {
        "time": dt.datetime(2026, 9, 1, 23, 58, 46, 50000),
        "latitude": 33.704166666667,
        "longitude": -116.80866666667,
        "depth": 15.95,
        "mag": 4.5,
        "mag_type": "ml",
        "nst": 15,
        "gap": 149,
        "dmin": 0.07908,
        "rms": 0.08,
        "net": "ci",
        "event_id": "ci41540448",
        "updated": dt.datetime(2026, 9, 4, 19, 13, 3, 582000),
        "place": "9 km WSW of Idyllwild, CA",
        "event_type": "earthquake",
        "horizontal_error": 0.29,
        "depth_error": 0.48,
        "mag_error": 0.077,
        "mag_nst": 6,
        "status": "reviewed",
        "location_source": "ci",
        "mag_source": "ci",
        "geocode_country": None,
        "geocode_state": None,
        "file_date": "2026-09-01",
    }
    row.update(overrides)
    return Row(**row)


def _source_df(spark, *rows):
    schema = StructType(
        [StructField(f.name, f.dataType, True) for f in pydantic_to_spark_schema(UsgsEarthquake).fields]
    )
    return spark.createDataFrame(list(rows), schema=schema)


def _convert(spark, *rows):
    return _SCRIPT._convert(_source_df(spark, *rows)).collect()


def _standardized_magnitude(spark, *rows):
    value, unit = _magnitude()
    return _source_df(spark, *rows).select(value.alias("metric_value"), unit.alias("metric_unit")).collect()


class TestConvert:
    def test_column_order_matches_the_model(self, spark_session):
        df = _SCRIPT._convert(_source_df(spark_session, _source_row()))
        assert df.columns == list(UsgsEarthquakeEtl.model_fields)

    def test_event_mapping(self, spark_session):
        (row,) = _convert(spark_session, _source_row())

        assert row.source_name == "USGS_EARTHQUAKE"
        assert row.subsource_name == "ci"
        assert row.event_name == "Earthquake - United States"
        assert row.event_category == "earthquake"
        assert row.event_subcategory == "earthquake"
        assert row.event_description == "earthquake reviewed"
        assert row.latitude == 33.704166666667
        assert row.longitude == -116.80866666667
        assert row.country_code == "US"
        assert row.state_province == "CI"
        assert row.place_location == "9 km WSW of Idyllwild, CA"
        assert row.metric_name == "magnitude"
        assert row.metric_value == pytest.approx(4.5)
        assert row.metric_unit == "Mw"
        assert row.danger_rating == "no_rating"
        assert row.other_metrics == '{"depth":15.95,"depth_unit":"km","nst":15,"nst_unit":"stations"}'
        assert row.event_start == dt.datetime(2026, 9, 1, 23, 58, 46, 50000)
        assert row.event_end is None
        assert row.last_latitude is None and row.last_longitude is None
        assert row.file_date == "2026-09-01"

    @pytest.mark.parametrize(
        ("mag_type", "mag", "expected_value", "expected_unit"),
        [
            ("mw", 5.3, 5.3, "Mw"),  # moment magnitude → the standard Mw label
            ("mww", 5.3, 5.3, "Mw"),
            ("mwr", 4.6, 4.6, "Mw"),
            ("ml", 5.3, 5.3, "Mw"),  # 5.3 is at or above 4.0, so only the label changes
            ("ml", 0.52, 1.3534, "Mw"),  # below 4.0 → 0.67 * (0.52 + 1.5)
            ("mb", 4.5, 4.5, "Mw"),  # every mb is at or above 3.0, so only the label changes
            ("md", 1.33, 1.8961, "Mw"),  # MD follows the ML rule
            ("mb_lg", 2.5, 2.68, "Mw"),  # mb_Lg is the Nuttli Mn scale (threshold 3.0)
            ("mh", 0.12, 0.12, "mh"),  # USGS publishes no equation for Mh, so it stays put
            ("mun", 0.0, 0.0, "mun"),  # "unknown magnitude" is not a scale to convert
        ],
    )
    def test_magnitude_scale_is_unified_to_the_equivalent_moment_magnitude(
        self, spark_session, mag_type, mag, expected_value, expected_unit
    ):
        """Every reported scale lands on ``Mw``, converted where USGS published a rule."""
        (row,) = _standardized_magnitude(spark_session, _source_row(mag_type=mag_type, mag=mag))

        assert row.metric_unit == expected_unit
        assert row.metric_value == pytest.approx(expected_value)

    @pytest.mark.parametrize(
        ("mag", "mag_type", "kept"),
        [
            pytest.param(3.99, "mw", False, id="below-4"),
            pytest.param(4.0, "mw", True, id="at-4"),
            pytest.param(4.01, "mw", True, id="above-4"),
            pytest.param(4.5, "ml", True, id="ml-above-4"),
            pytest.param(3.99, "ml", False, id="ml-below-4-converted"),
            pytest.param(3.9, "mb", False, id="mb-below-4"),
            pytest.param(4.0, "md", True, id="md-at-4"),
            pytest.param(3.9, "mb_lg", False, id="mb-lg-below-4"),
            pytest.param(0.12, "mh", False, id="mh-below-4"),
            pytest.param(0.0, "mun", False, id="mun-zero"),
            pytest.param(None, "mw", False, id="missing-magnitude"),
        ],
    )
    def test_earthquakes_below_the_minimum_magnitude_are_filtered_out(self, spark_session, mag, mag_type, kept):
        """Rows below the configured threshold never reach the ETL table."""
        rows = _convert(spark_session, _source_row(mag=mag, mag_type=mag_type))

        assert bool(rows) is kept

    @pytest.mark.parametrize(
        "place",
        ["9 km WSW of Idyllwild, CA", "12 km SW of Falls City, Texas"],
    )
    def test_us_place_suffix_is_the_united_states(self, spark_session, place):
        (row,) = _convert(spark_session, _source_row(place=place))

        assert row.country_code == "US"
        assert row.event_name == "Earthquake - United States"

    @pytest.mark.parametrize(
        ("place", "expected_code"),
        [
            ("105 km N of Vallenar, Chile", "CL"),
            ("3 km SW of Acapulco, MX", "MX"),
            ("8 km E of Hualien City, Taiwan", "TW"),
        ],
    )
    def test_international_suffix_maps_to_the_iso_code(self, spark_session, place, expected_code):
        (row,) = _convert(spark_session, _source_row(place=place))

        assert row.country_code == expected_code
        assert row.event_name == f"Earthquake - {place.rsplit(', ', 1)[-1]}"

    def test_unknown_suffix_falls_back_to_the_stamped_geocode(self, spark_session):
        (row,) = _convert(
            spark_session,
            _source_row(place="3 km NE of Nowhere, Atlantis", geocode_country="JP", geocode_state=""),
        )

        assert row.country_code == "JP"
        assert row.event_name == "Earthquake - Japan"

    def test_unknown_suffix_without_a_stamped_geocode_is_zz(self, spark_session):
        (row,) = _convert(spark_session, _source_row(place="3 km NE of Nowhere, Atlantis"))

        assert row.country_code == "ZZ"
        assert row.event_name == "Earthquake"

    @pytest.mark.parametrize("net", ["ak", "us", "nc"])
    def test_state_province_is_the_uppercased_network(self, spark_session, net):
        (row,) = _convert(spark_session, _source_row(net=net))

        assert row.state_province == net.upper()
        assert row.subsource_name == net

    def test_blank_net_falls_back_to_the_stamped_geocode_state(self, spark_session):
        (row,) = _convert(spark_session, _source_row(net=None, geocode_state="CA"))

        assert row.state_province == "CA"

    def test_blank_net_without_a_stamped_geocode_state_is_null(self, spark_session):
        (row,) = _convert(spark_session, _source_row(net=None))

        assert row.state_province is None

    @pytest.mark.parametrize(
        ("event_type", "status", "expected_description"),
        [
            ("earthquake", "reviewed", "earthquake reviewed"),
            ("quarry blast", "automatic", "quarry blast automatic"),
            ("explosion", "reviewed", "explosion reviewed"),
        ],
    )
    def test_description_is_event_type_and_status(self, spark_session, event_type, status, expected_description):
        (row,) = _convert(spark_session, _source_row(event_type=event_type, status=status))

        assert row.event_description == expected_description
        assert row.event_subcategory == event_type

    @pytest.mark.parametrize("event_type", [None, "", "   "])
    def test_an_untyped_event_subcategory_is_other(self, spark_session, event_type):
        (row,) = _convert(spark_session, _source_row(event_type=event_type))

        assert row.event_subcategory == "other"

    @pytest.mark.parametrize("status", [None, "", "   "])
    def test_blank_status_drops_that_part_of_the_description(self, spark_session, status):
        (row,) = _convert(spark_session, _source_row(status=status))

        assert row.event_description == "earthquake"

    @pytest.mark.parametrize(
        ("nst", "expected_json"),
        [
            (15, '{"depth":15.95,"depth_unit":"km","nst":15,"nst_unit":"stations"}'),
            (None, '{"depth":15.95,"depth_unit":"km"}'),
        ],
    )
    def test_other_metrics_carry_depth_and_station_count_with_units(self, spark_session, nst, expected_json):
        (row,) = _convert(spark_session, _source_row(nst=nst))

        assert row.other_metrics == expected_json

    @pytest.mark.parametrize(
        ("mag", "expected_value", "expected_unit"),
        [
            (0.52, 1.3534, "Mw"),  # standardized before threshold filtering
            (None, 0.0, "Mw"),  # a missing magnitude counts as 0 and is not scaled into 1.005
        ],
    )
    def test_metric_value_is_the_magnitude(self, spark_session, mag, expected_value, expected_unit):
        (row,) = _standardized_magnitude(spark_session, _source_row(mag=mag))

        assert row.metric_value == pytest.approx(expected_value)
        assert row.metric_unit == expected_unit
