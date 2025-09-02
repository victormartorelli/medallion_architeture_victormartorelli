from libs.schema import BRONZE_SCHEMA

def test_bronze_schema_fields():
    names = [f.name for f in BRONZE_SCHEMA.fields]
    assert "id" in names and "name" in names and "brewery_type" in names
