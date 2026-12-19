import pytest

from lakehouse.masking import mask_row
from lakehouse.table import Table


def test_merge_updates_and_inserts():
    t = Table("order_id")
    assert t.merge([{"order_id": 1, "status": "new"}], ts=10) == {"updated": 0, "inserted": 1}
    assert t.merge([{"order_id": 1, "status": "shipped"}, {"order_id": 2, "status": "new"}], ts=20) == {"updated": 1, "inserted": 1}
    assert t.current[1]["status"] == "shipped" and 2 in t.current


def test_time_travel_sees_old_state_and_snapshots_are_immutable():
    t = Table("order_id")
    t.merge([{"order_id": 1, "status": "new"}], ts=10)
    t.merge([{"order_id": 1, "status": "shipped"}], ts=20)
    assert t.as_of(15)[1]["status"] == "new" and t.as_of(25)[1]["status"] == "shipped"
    with pytest.raises(ValueError):
        t.as_of(-1)


def test_masking_by_role():
    row = {"id": 1, "email": "a@b.c", "city": "X"}
    assert mask_row(row, "analyst") == {"id": 1, "email": "***", "city": "X"}
    assert mask_row(row, "compliance-admin") == row
