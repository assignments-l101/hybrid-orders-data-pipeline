"""Deterministic cleaning, validation, classification, and audit trail logic."""
from __future__ import annotations

import json
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

ARABIC_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")
CURRENCY_TOKENS = ["ريال يمني", "ريال", "لاير يمني", "لاير", "YER", "yer"]
KNOWN_WORD_PRICES = {
    "ألف": 1000.0, "الف": 1000.0, "ألفان": 2000.0, "الفان": 2000.0,
    "ألفين": 2000.0, "خمسة آلاف": 5000.0, "خمسه الاف": 5000.0,
    "خمسة الاف": 5000.0, "خمسة آلاف ريال": 5000.0,
}
STATUS_MAP = {"مؤكد": "مؤكد", "مؤكّد": "مؤكد", "confirmed": "مؤكد"}
PAYMENT_STATUS_MAP = {"تم الدفع": "تم الدفع", "مدفوع": "تم الدفع", "paid": "تم الدفع"}


def normalize_digits(value: Any) -> str:
    return "" if value is None else str(value).translate(ARABIC_DIGITS)


def trimmed(value: Any) -> str:
    return normalize_digits(value).strip()


def parse_amount(value: Any) -> tuple[float | None, str | None]:
    original = trimmed(value)
    if not original:
        return None, None
    lowered = original.lower()
    if lowered in KNOWN_WORD_PRICES:
        return KNOWN_WORD_PRICES[lowered], "PRICE_KNOWN_WORD"
    cleaned = original
    for token in CURRENCY_TOKENS:
        cleaned = cleaned.replace(token, "")
    cleaned = cleaned.replace(",", "").replace("٬", "").replace("٫", ".").strip()
    try:
        number = float(Decimal(cleaned))
    except (InvalidOperation, ValueError):
        return None, None
    return number, "AMOUNT_NORMALIZED" if cleaned != original else None


def _coerce_number(value: Any) -> float | None:
    number, _ = parse_amount(value)
    return number


def normalize_phone(value: Any) -> tuple[str, str | None]:
    original = trimmed(value)
    if not original:
        return "", None
    compact = re.sub(r"[\s()\-]", "", original)
    compact = compact.replace("+967", "0", 1) if compact.startswith("+967") else compact
    if compact != original:
        return compact, "PHONE_NORMALIZED"
    return compact, None


def repair_email(value: Any) -> tuple[str, str | None]:
    original = trimmed(value).lower()
    if not original:
        return "", None
    repaired = original.replace("@@", "@").replace("..", ".")
    repaired = re.sub(r"@+", "@", repaired)
    repaired = re.sub(r"\.+@", "@", repaired)
    if repaired != original:
        return repaired, "EMAIL_REPEATED_SYMBOLS"
    return repaired, None


def parse_date(value: Any) -> tuple[str | None, str | None, str | None]:
    original = trimmed(value)
    if not original:
        return None, None, "INVALID_IMPOSSIBLE_DATE"
    candidates = [original]
    if "T" not in original and " " not in original:
        candidates.extend([f"{original}T00:00:00", f"{original} 00:00:00"])
    for candidate in candidates:
        try:
            dt = datetime.fromisoformat(candidate.replace("Z", "+00:00"))
            normalized = dt.strftime("%Y-%m-%dT%H:%M:%S")
            return normalized, "DATE_STANDARDIZED" if normalized != original else None, None
        except ValueError:
            pass
    for fmt in ("%d/%m/%Y", "%Y/%m/%d", "%d-%m-%Y"):
        try:
            dt = datetime.strptime(original, fmt)
            return dt.strftime("%Y-%m-%dT00:00:00"), "DATE_STANDARDIZED", None
        except ValueError:
            continue
    return None, None, "INVALID_IMPOSSIBLE_DATE"


def normalize_enum(value: Any, mapping: dict[str, str]) -> tuple[str, str | None]:
    original = trimmed(value)
    normalized = mapping.get(original.lower(), original)
    return normalized, "ENUM_CANONICALIZED" if normalized != original else None


def parse_items(value: Any) -> tuple[list[dict[str, Any]] | None, str | None, list[str]]:
    original = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    original = original.strip()
    if not original:
        return None, None, ["EMPTY_ITEMS"]

    # CSV/Spark can expose this field as plain JSON, a JSON-encoded string,
    # backslash-escaped JSON, or a CSV-style doubled-quote variant. Explore
    # only a small deterministic set of representations and accept a result
    # only when it becomes a real list.
    candidates = [original]
    seen: set[str] = set()
    parsed: Any = None
    for _ in range(5):
        next_candidates: list[str] = []
        for candidate in candidates:
            if candidate in seen:
                continue
            seen.add(candidate)
            try:
                value_parsed = json.loads(candidate)
            except (json.JSONDecodeError, TypeError):
                value_parsed = None
            if isinstance(value_parsed, list):
                parsed = value_parsed
                break
            if isinstance(value_parsed, str):
                next_candidates.append(value_parsed)
            # Conservative transformations for Spark/CSV escaping.
            if "\\\\" in candidate:
                next_candidates.append(candidate.replace("\\\\", "\\"))
            if "\\\"" in candidate:
                next_candidates.append(candidate.replace("\\\"", '\"'))
            if '""' in candidate:
                next_candidates.append(candidate.replace('""', '"'))
        if parsed is not None:
            break
        candidates = next_candidates
    if parsed is None:
        return None, None, ["CORRUPTED_ITEMS_JSON"]
    if not isinstance(parsed, list) or not parsed:
        return None, None, ["EMPTY_ITEMS"]
    normalized: list[dict[str, Any]] = []
    for item in parsed:
        if not isinstance(item, dict):
            return None, None, ["CORRUPTED_ITEMS_JSON"]
        try:
            qty = _coerce_number(item.get("qty"))
            unit_price = _coerce_number(item.get("unit_price"))
            item_total = _coerce_number(item.get("total"))
            if qty is None or unit_price is None or item_total is None:
                raise ValueError("missing numeric item value")
        except (TypeError, ValueError):
            return None, None, ["UNKNOWN_PRICE"]
        if qty < 0 or unit_price < 0 or item_total < 0:
            return None, None, ["AMBIGUOUS_NEGATIVE_VALUE"]
        if qty == 0:
            return None, None, ["AMBIGUOUS_NEGATIVE_VALUE"]
        normalized.append({
            "sku": trimmed(item.get("sku")),
            "name": trimmed(item.get("name")),
            "qty": int(qty) if qty.is_integer() else qty,
            "unit_price": unit_price,
            "total": item_total,
        })
    normalized_json = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"))
    return normalized, normalized_json, []


def _record_change(changes: list[dict[str, Any]], field: str, original: Any, corrected: Any, rule: str) -> None:
    if original != corrected:
        changes.append({
            "field": field,
            "original_value": original,
            "corrected_value": corrected,
            "rule_code": rule,
        })


def clean_record(raw: dict[str, Any]) -> dict[str, Any]:
    """Return a classified document; never silently drops a source row."""
    doc = {key: value for key, value in raw.items()}
    changes: list[dict[str, Any]] = []
    errors: list[str] = []

    # Rule 1: trim all textual values.
    for field, value in list(doc.items()):
        if isinstance(value, str):
            normalized = value.strip()
            _record_change(changes, field, value, normalized, "TRIM_WHITESPACE")
            doc[field] = normalized

    # Rule 2: required stable business key.
    if not trimmed(doc.get("order_id")):
        errors.append("MISSING_ORDER_ID")
    if not trimmed(doc.get("customer_id")):
        errors.append("MISSING_CUSTOMER_ID")

    # Rule 3: Arabic digits and Rule 4: amount/currency normalization.
    for field in ("delivery_cost", "payment_amount", "total_amount"):
        original = doc.get(field)
        normalized_digits = normalize_digits(original)
        amount, rule = parse_amount(normalized_digits)
        if amount is None:
            if field in {"payment_amount", "total_amount"} or trimmed(original):
                errors.append("UNKNOWN_PRICE")
        else:
            doc[field] = amount
            if rule:
                changes.append({"field": field, "original_value": original,
                                "corrected_value": amount, "rule_code": rule})

    original_currency = doc.get("currency")
    currency = trimmed(original_currency).upper()
    if currency in {"ريال", "ريال يمني", "لاير", "لاير يمني"}:
        currency = "YER"
    _record_change(changes, "currency", original_currency, currency, "CURRENCY_CANONICALIZED")
    doc["currency"] = currency

    # Rule 5: phone normalization.
    original_phone = doc.get("customer_phone")
    phone, phone_rule = normalize_phone(original_phone)
    doc["customer_phone"] = phone
    if phone_rule:
        changes.append({"field": "customer_phone", "original_value": original_phone,
                        "corrected_value": phone, "rule_code": phone_rule})

    # Rule 6: repair only obvious repeated email symbols.
    original_email = doc.get("customer_email")
    email, email_rule = repair_email(original_email)
    doc["customer_email"] = email
    if email_rule:
        changes.append({"field": "customer_email", "original_value": original_email,
                        "corrected_value": email, "rule_code": email_rule})
    if email and (email.count("@") != 1 or "." not in email.split("@")[-1]):
        errors.append("INVALID_EMAIL")

    # Rule 7: standardize date and reject impossible dates.
    original_date = doc.get("order_date")
    order_date, date_rule, date_error = parse_date(original_date)
    if date_error:
        errors.append(date_error)
    else:
        doc["order_date"] = order_date
        if date_rule:
            changes.append({"field": "order_date", "original_value": original_date,
                            "corrected_value": order_date, "rule_code": date_rule})

    # Rule 8: canonicalize known statuses.
    for field, mapping in (("status", STATUS_MAP), ("payment_status", PAYMENT_STATUS_MAP)):
        original = doc.get(field)
        normalized, rule = normalize_enum(original, mapping)
        doc[field] = normalized
        if rule:
            changes.append({"field": field, "original_value": original,
                            "corrected_value": normalized, "rule_code": rule})

    # Rule 9: parse items JSON and reject unsafe quantities/prices.
    items, normalized_items_json, item_errors = parse_items(doc.get("items_json"))
    errors.extend(item_errors)
    if items is not None:
        original_items = doc.get("items_json")
        doc["items"] = items
        if normalized_items_json != original_items:
            changes.append({"field": "items_json", "original_value": original_items,
                            "corrected_value": normalized_items_json,
                            "rule_code": "ITEMS_JSON_NORMALIZED"})
        # Rule 10: recalculate total only when all components are valid.
        item_sum = sum(float(item["total"]) for item in items)
        delivery = float(doc.get("delivery_cost") or 0)
        expected_total = round(item_sum + delivery, 2)
        supplied_total = doc.get("total_amount")
        if supplied_total is not None and abs(float(supplied_total) - expected_total) > 0.01:
            doc["total_amount"] = expected_total
            changes.append({"field": "total_amount", "original_value": supplied_total,
                            "corrected_value": expected_total,
                            "rule_code": "TOTAL_RECALCULATED_FROM_ITEMS_AND_DELIVERY"})

    if errors:
        return {
            **doc,
            "quality_status": "quarantined",
            "error_codes": sorted(set(errors)),
            "error_details": "Unsafe or missing business-critical value; record requires review.",
            "corrections": changes,
        }
    return {
        **doc,
        "quality_status": "corrected" if changes else "valid",
        "corrections": changes,
    }
