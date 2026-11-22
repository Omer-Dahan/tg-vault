from typing import Any

MAX_MESSAGE_ID = 2**31 - 1
MAX_SCAN_SPAN = 100_000


def validate_scan_range(min_id: Any, max_id: Any) -> None:
    for value, label in ((min_id, "ID מזערי"), (max_id, "ID מרבי")):
        if type(value) is not int or not 1 <= value <= MAX_MESSAGE_ID:
            raise ValueError(f"{label} חייב להיות מספר שלם בין 1 ל־{MAX_MESSAGE_ID:,}")
    if max_id < min_id:
        raise ValueError("ID מרבי חייב להיות גדול או שווה ל־ID מזערי")
    if max_id - min_id + 1 > MAX_SCAN_SPAN:
        raise ValueError(f"יש להקטין את הערך בשדה ID מרבי. הטווח מוגבל ל־{MAX_SCAN_SPAN:,} מזהים")
