import pytest

from cryptopulse.config import BUCKETS, checkpoint_location, layer_location, table_location


def test_buckets_match_brief():
    assert set(BUCKETS) == {"bronze", "silver", "gold", "ops", "mlflow", "checkpoints"}


def test_table_location():
    assert table_location("silver", "trades") == "s3a://silver/trades"


def test_checkpoint_location():
    assert checkpoint_location("bronze_ingest") == "s3a://checkpoints/bronze_ingest"


@pytest.mark.parametrize("layer", ["platinum", ""])
def test_unknown_layer_rejected(layer):
    with pytest.raises(ValueError):
        layer_location(layer)


def test_invalid_table_name_rejected():
    with pytest.raises(ValueError):
        table_location("gold", "drop table;")
