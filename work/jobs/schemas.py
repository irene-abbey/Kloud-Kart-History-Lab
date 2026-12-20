"""Explicit schemas for every raw source, and the schema contract.

Every source is read with a schema written here, never inferred. Before a job
reads anything, the contract check compares each raw file with the versions
listed here and stops the pipeline with a clear message if a file matches none
of them, so a changed column can't quietly produce wrong numbers.
"""

import csv
import glob
import os

import pyarrow.parquet as pq
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

MONEY = DecimalType(12, 2)

# Vocabularies used by more than one stage, defined once here.
# Order statuses (findings 1 and 6). Revenue counts DELIVERED; PENDING is shown apart (ADR-001).
DELIVERED = "delivered"
PENDING = "pending"
KNOWN_STATUSES = [DELIVERED, PENDING, "cancelled", "returned"]
KNOWN_CHANNELS = ["web", "app", "whatsapp"]
# One account buys like a reseller: 35% of all order value and up to 200 units a line, when
# the next largest customer is 0.1% (finding 16, ADR-001). The promotion report keeps its
# orders out of the promotion measures, and the reconciliation checks the rule still matches it.
# The id is kept in code, not .env, because the rule is a business decision reviewed with the code;
# it is an internal account number with no name, contact or address attached. The findings and the
# notebook's text call it "the reseller account"; the notebook's exploration code still names the id
# once, as the query that found it.
RESELLER_CUSTOMER_IDS = [100001]
# An order line is identified by its order and its line number.
ORDER_LINE_KEYS = ["order_id", "line_no"]
# The only reason in Finance's list that describes a missing promotion discount (finding 4).
PROMO_CORRECTION_REASON = "promo discount not recorded on app orders"
# The promotion calendar's category for promotions on the whole store (Black Friday).
ALL_PRODUCTS = "ALL"
# Free items: a promo code that is not in the calendar, with a 0.00 price and discount by
# design (data_findings.md, what looked wrong but isn't).
FREE_ITEM_CODE = "FREEGIFT"
# Reasons a raw row is rejected, as stored in rejected_rows.reason. Every stage and test
# uses these names, so one reason is always spelled one way.
# Order lines:
REASON_MISSING_ORDER_KEY = "missing order_id or line_no"
REASON_BAD_CUSTOMER_ID = "customer_id missing or not in the C plus 7 digits format"
REASON_MISSING_PRODUCT = "missing product_id"
REASON_BAD_QUANTITY = "quantity missing or not positive"
REASON_BAD_PRICE_OR_DISCOUNT = "price or discount missing or negative"
REASON_ORDER_TIME_OUTSIDE_HISTORY = "order time missing or outside the history period"
REASON_UNKNOWN_STATUS = "unknown status"
REASON_UNKNOWN_CHANNEL = "unknown channel"
REASON_SUPERSEDED_EXPORT = "superseded by a later export of the same order line"
# Events:
REASON_MISSING_EVENT_ID = "missing event_id"
REASON_EVENT_TIME_OUTSIDE_HISTORY = "event time missing or outside the history period"
REASON_UNKNOWN_EVENT_TYPE = "unknown event type"
REASON_BAD_EVENT_PRICE = "price missing on a non-search event, or negative"
REASON_REPEATED_EVENT = "repeated copy of an event already kept (same event_id)"
# Corrections:
REASON_MISSING_CORRECTION_FIELDS = "missing order_id, line_no or correct discount"
REASON_NEGATIVE_CORRECTION = "negative correct discount"
REASON_LINE_NOT_FOUND = "order line not found in the orders"
REASON_NOT_PROMO_CORRECTION = "not a promotion discount correction; listed for Finance, not applied"
REASON_LINE_WITHOUT_PROMO = "order line has no promotion code"
REASON_CORRECTION_TOO_LARGE = "correct discount is larger than the line's value"
REASON_CONFLICTING_CORRECTIONS = "conflicting corrections for the same order line; none applied"
REASON_COPY_OF_CORRECTION = "copy of another correction for the same order line"
# Reasons that mean the source used a value the pipeline does not know (settings.MAX_UNKNOWN_VALUE_ROWS).
UNKNOWN_VALUE_REASONS = [REASON_UNKNOWN_STATUS, REASON_UNKNOWN_CHANNEL, REASON_UNKNOWN_EVENT_TYPE]
# Raw event name on either platform -> curated name (finding 2). The only place names are mapped.
EVENT_TYPE_NAMES = {
    "page_view": "view",
    "view": "view",
    "cart_add": "add_to_cart",
    "add_to_cart": "add_to_cart",
    "search": "search",
    "purchase": "purchase",
    "wishlist": "wishlist",
}


# Parquet sources. Each column is (name, Spark type to read it as, type stored in
# the Parquet file). Keeping both types in one list means the read schema and
# the contract check can never disagree.


def _order_columns(customer_spark_type, customer_parquet_type):
    """Order export columns. Only customer_id differs between the two versions."""
    return [
        ("order_id", StringType(), "string"),
        ("line_no", IntegerType(), "int32"),
        ("customer_id", customer_spark_type, customer_parquet_type),
        ("product_id", IntegerType(), "int32"),
        ("quantity", IntegerType(), "int32"),
        ("unit_price_ghs", MONEY, "decimal128(12, 2)"),
        ("discount_ghs", MONEY, "decimal128(12, 2)"),
        ("promo_code", StringType(), "string"),
        ("order_ts", TimestampNTZType(), "timestamp[us]"),
        ("channel", StringType(), "string"),
        ("city", StringType(), "string"),
        ("status", StringType(), "string"),
        ("exported_at", TimestampNTZType(), "timestamp[us]"),
    ]


# customer_id is a whole number in exports up to 2 July 2025 and text (C plus 7
# digits) from 2 August 2025 (data_findings.md, finding 7).
ORDER_VERSIONS = {
    "numeric_customer_id": _order_columns(LongType(), "int64"),
    "text_customer_id": _order_columns(StringType(), "string"),
}

# The two storefront platforms store events differently (data_findings.md,
# findings 2, 8 and 14).
OLD_EVENT_VERSIONS = {
    "old_platform": [
        ("event_id", StringType(), "string"),
        ("session_id", StringType(), "string"),
        ("customer_id", LongType(), "int64"),
        ("product_id", IntegerType(), "int32"),
        ("event_type", StringType(), "string"),
        ("event_ts", TimestampNTZType(), "timestamp[us]"),
        ("price_ghs", DoubleType(), "double"),
        ("device", StringType(), "string"),
        ("city", StringType(), "string"),
        ("referrer", StringType(), "string"),
        ("order_id", StringType(), "string"),
    ],
}

NEW_EVENT_VERSIONS = {
    "new_platform": [
        ("event_id", StringType(), "string"),
        ("session_id", StringType(), "string"),
        ("customer_id", LongType(), "int64"),
        ("product_id", IntegerType(), "int32"),
        ("event_type", StringType(), "string"),
        ("event_ts", TimestampType(), "timestamp[us, tz=UTC]"),
        ("price_pesewas", LongType(), "int64"),
        ("device", StringType(), "string"),
        ("city", StringType(), "string"),
        ("referrer", StringType(), "string"),
        ("order_id", StringType(), "string"),
        ("app_version", StringType(), "string"),
    ],
}

PRODUCT_VERSIONS = {
    "products": [
        ("product_id", IntegerType(), "int32"),
        ("product_name", StringType(), "string"),
        ("category", StringType(), "string"),
        ("subcategory", StringType(), "string"),
        ("brand", StringType(), "string"),
        ("list_price_ghs", MONEY, "decimal128(12, 2)"),
        ("launched_on", DateType(), "date32[day]"),
    ],
}


# CSV sources. A CSV stores no types, so these say what each column must hold.
# Columns are matched by position, so the order here must match the file header.
# Promotion times stay text here and are parsed in load_reference.py.
PROMOTION_COLUMNS = [
    ("promo_code", StringType()),
    ("promo_name", StringType()),
    ("category", StringType()),
    ("hero_product_id", IntegerType()),
    ("discount_pct", IntegerType()),
    ("starts_at_local", StringType()),
    ("ends_at_local", StringType()),
]

CORRECTION_COLUMNS = [
    ("order_id", StringType()),
    ("line_no", IntegerType()),
    ("correct_discount_ghs", MONEY),
    ("reason", StringType()),
    ("raised_on", DateType()),
]


class SchemaContractError(Exception):
    """A raw file doesn't match any schema version this pipeline knows."""


def spark_schema(columns) -> StructType:
    """Build the Spark read schema from a column list (Parquet or CSV)."""
    return StructType([StructField(column[0], column[1], True) for column in columns])


def parquet_files(folder: str) -> list:
    """List every Parquet file under a folder, or stop if there are none."""
    files = sorted(glob.glob(os.path.join(folder, "**", "*.parquet"), recursive=True))
    if not files:
        raise SchemaContractError(f"No Parquet files found under {folder}.")
    return files


def _describe_mismatch(found: dict, expected: dict) -> str:
    """Say which columns are missing, unexpected, or of a different type."""
    problems = []
    for name, expected_type in expected.items():
        if name not in found:
            problems.append(f"missing column {name}")
        elif found[name] != expected_type:
            problems.append(f"{name} is {found[name]}, expected {expected_type}")
    for name, found_type in found.items():
        if name not in expected:
            problems.append(f"unexpected column {name} ({found_type})")
    return ", ".join(problems)


def match_parquet_version(path: str, versions: dict) -> str:
    """Return the name of the version a Parquet file matches, or stop with the differences."""
    file_schema = pq.read_schema(path)
    found = {name: str(arrow_type) for name, arrow_type in zip(file_schema.names, file_schema.types)}
    for version, columns in versions.items():
        expected = {name: parquet_type for name, _, parquet_type in columns}
        if found == expected:
            return version
    details = "; ".join(
        f"Compared with {version}: "
        + _describe_mismatch(found, {name: parquet_type for name, _, parquet_type in columns})
        for version, columns in versions.items()
    )
    raise SchemaContractError(
        f"Schema contract failed for {path}. {details}. "
        "The pipeline stopped. Fix the export, or add the new version to schemas.py "
        "once its meaning is confirmed."
    )


def group_files_by_version(files: list, versions: dict) -> dict:
    """Check every file against the known versions and group the files by version."""
    groups = {}
    for path in files:
        groups.setdefault(match_parquet_version(path, versions), []).append(path)
    return groups


def check_csv_header(path: str, columns: list) -> None:
    """Stop if a CSV file's header doesn't list exactly the expected columns, in order."""
    if not os.path.isfile(path):
        raise SchemaContractError(f"Missing file {path}.")
    with open(path, encoding="utf-8") as handle:
        header = [name.lstrip("\ufeff").strip() for name in next(csv.reader(handle), [])]
    expected = [column[0] for column in columns]
    if header != expected:
        raise SchemaContractError(
            f"Schema contract failed for {path}: header is {header}, expected {expected}. The pipeline stopped."
        )
