from src.quality_rules import clean_record


def base_record() -> dict:
    return {
        "order_id": "طلب-1",
        "order_date": "31/01/2025",
        "status": " مؤكد ",
        "customer_id": "عميل-1",
        "customer_name": "اسم العميل",
        "customer_phone": "+967 70 123 4567",
        "customer_email": "USER@@MAIL..COM",
        "city": "تعز",
        "district": "شعوب",
        "delivery_type": "سريع",
        "delivery_cost": "٥٠٠٠ ريال",
        "payment_method": "محفظة إلكترونية",
        "payment_status": "مدفوع",
        "payment_amount": "١٠٠٠٠",
        "currency": "ريال يمني",
        "total_amount": "١٠٠٠٠",
        "items_json": '[{"sku":"SKU-1","name":"منتج","qty":1,"unit_price":5000,"total":5000}]',
    }


def test_obvious_values_are_corrected_with_audit_trail():
    result = clean_record(base_record())
    assert result["quality_status"] == "corrected"
    assert result["currency"] == "YER"
    assert result["customer_phone"] == "0701234567"
    assert result["customer_email"] == "user@mail.com"
    assert result["order_date"] == "2025-01-31T00:00:00"
    assert result["total_amount"] == 10000.0
    rules = {change["rule_code"] for change in result["corrections"]}
    assert {"PHONE_NORMALIZED", "EMAIL_REPEATED_SYMBOLS", "DATE_STANDARDIZED"}.issubset(rules)


def test_negative_quantity_is_quarantined_not_silently_fixed():
    record = base_record()
    record["items_json"] = '[{"sku":"SKU-1","name":"منتج","qty":-2,"unit_price":5000,"total":10000}]'
    result = clean_record(record)
    assert result["quality_status"] == "quarantined"
    assert "AMBIGUOUS_NEGATIVE_VALUE" in result["error_codes"]


def test_missing_business_keys_are_quarantined():
    record = base_record()
    record["order_id"] = ""
    record["customer_id"] = ""
    result = clean_record(record)
    assert result["quality_status"] == "quarantined"
    assert "MISSING_ORDER_ID" in result["error_codes"]
    assert "MISSING_CUSTOMER_ID" in result["error_codes"]


def test_arabic_decimal_separator_is_normalized():
    record = base_record()
    record["delivery_cost"] = "٥٠٠٠٫٠"
    record["payment_amount"] = "٧٠٦٠٠٠٫٠"
    record["total_amount"] = "٧٠٦٠٠٠٫٠"
    record["items_json"] = "[{\"sku\":\"SKU-1\",\"name\":\"منتج\",\"qty\":1,\"unit_price\":\"٧٠١٠٠٠٫٠\",\"total\":\"٧٠١٠٠٠٫٠\"}]"
    result = clean_record(record)
    assert result["quality_status"] == "corrected"
    assert result["payment_amount"] == 706000.0
    assert result["items"][0]["unit_price"] == 701000.0


def test_corrupted_items_json_is_quarantined():
    record = base_record()
    record["items_json"] = "not-json"
    result = clean_record(record)
    assert result["quality_status"] == "quarantined"
    assert "CORRUPTED_ITEMS_JSON" in result["error_codes"]
