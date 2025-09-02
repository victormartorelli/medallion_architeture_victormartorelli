import pytest
from pyspark.sql import SparkSession, Row
from libs.transforms import normalize_location, select_and_cast

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").appName("tests").getOrCreate()

def test_normalize_location(spark):
    df = spark.createDataFrame([
        Row(country=None, state=None, county_province="CA", city=None),
        Row(country="US", state="NY", county_province=None, city="NYC"),
    ])
    out = normalize_location(df)
    r1, r2 = out.collect()
    assert r1.country == "unknown"
    assert r1.state == "CA"
    assert r1.city == "unknown"
    assert r2.country == "US"
    assert r2.state == "NY"
    assert r2.city == "NYC"

def test_select_and_cast(spark):
    df = spark.createDataFrame([
        Row(id="123", name="  Foo  ", brewery_type="MICRO", street="s", city="c", state="st",
            postal_code="p", country="US", longitude="10.1", latitude="20.2", phone="x",
            website_url="y", updated_at="2020-01-01T00:00:00Z", created_at="2019-01-01T00:00:00Z")
    ])
    out = select_and_cast(df)
    r = out.first()
    assert r.name == "Foo"
    assert r.brewery_type == "micro"
    assert isinstance(r.longitude, float)
