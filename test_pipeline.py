import pytest
from pipeline import run
def test_invalid_batch_rejected_before_spark_access():
    with pytest.raises(ValueError):
        run(None,"unused","unused","invalid")
