import json

import pytest

from chronosledger.validate import PoisonFile, parse_file


def parse(table, *rows):
    from conftest import HEADERS

    return parse_file(f"bronze/batch_id=0001/{table}.csv", "\n".join([HEADERS[table], *rows]).encode())


def test_bad_rows_are_quarantined_with_reason_and_good_rows_survive():
    parsed = parse(
        "order_items",
        "o1,1,p,s,10.00,1.00",
        ",1,p,s,10.00,1.00",
        "o1,2,p,s,-1,1.00",
        "o1,3,p,s,1,-2",
        "o1,4,p,s,abc,1.00",
        "o1,5,p,s,inf,1.00",
        "o1,6,p,s,,1.00",
        "o1,7,p,s,1.00",
    )
    assert len(parsed.valid) == 1 and parsed.rows_read == 8
    assert dict(zip(parsed.quarantined["source_row_number"], parsed.quarantined["error_reason"])) == {
        3: "missing:order_id",
        4: "negative:price",
        5: "negative:freight_value",
        6: "invalid_number:price",
        7: "invalid_number:price",
        8: "missing:price",
        9: "malformed_row: 5 fields, expected 6",
    }
    assert json.loads(parsed.quarantined.iloc[1]["raw_record"])["price"] == "-1"


def test_every_reason_is_reported():
    parsed = parse("order_payments", ",1,voucher,1,0.00")
    assert parsed.quarantined["error_reason"].item() == "missing:order_id;not_positive:payment_value"


@pytest.mark.parametrize(
    "purchase, approved, reason",
    [
        ("2018-13-45 99:99:99", "", "invalid_timestamp:order_purchase_timestamp"),
        ("", "", "missing:order_purchase_timestamp"),
        ("2018-01-01 00:00:00", "garbage", "invalid_timestamp:order_approved_at"),
        ("1918-01-01 00:00:00", "", "out_of_range:order_purchase_timestamp"),
        ("2018-01-01 00:00:00", "", None),
    ],
)
def test_order_timestamps(purchase, approved, reason):
    parsed = parse("orders", f"o1,c1,shipped,{purchase},{approved},,")
    if reason:
        assert reason in parsed.quarantined["error_reason"].item()
    else:
        assert len(parsed.valid) == 1  # missing optional dates are fine


@pytest.mark.parametrize(
    "key, data",
    [
        ("bronze/batch_id=0001/orders.csv", b""),
        ("bronze/batch_id=0001/orders.csv", b"\x00\xff\xfe"),
        ("bronze/batch_id=0001/orders.csv", b"a,b\n1,2\n"),
        ("bronze/batch_id=0001/orders.csv", b'order_id,"customer_id\n'),
        ("bronze/batch_id=0001/refunds.csv", b"a\n"),
        ("bronze/orders.csv", b"a\n"),
    ],
)
def test_unusable_files_are_poison(key, data):
    with pytest.raises(PoisonFile):
        parse_file(key, data)


def test_header_only_file_is_valid_and_empty():
    parsed = parse("orders")
    assert parsed.rows_read == 0 and len(parsed.valid) == 0
