"""Run the Bronze/Silver/Gold Iceberg pipeline with local PySpark.

PyIceberg owns the SQLite catalog and Iceberg commits. Spark reads the
Parquet data files recorded by PyIceberg, performs Silver and Gold processing,
and writes the results back through PyIceberg. This homework uses a local
warehouse and SQLite catalog.
"""

from __future__ import annotations

import argparse
import csv
import ctypes
import json
import os
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.csv as pacsv
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
    StringType,
)
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
from pyspark.storagelevel import StorageLevel

from src.selection import spark_python_developer_condition


NAMESPACE = "hw4"
BRONZE_ID = f"{NAMESPACE}.bronze_vacancies"
SILVER_ID = f"{NAMESPACE}.silver_python_vacancies"
GOLD_ID = f"{NAMESPACE}.gold_skill_salary"

DEFAULT_CSV = Path(
    r"C:\Users\user\Documents\_LabRustFS\data\it_vacancies_2024.csv"
)

EXCHANGE_RATES_TO_RUB = {
    "RUR": 1.0,
    "RUB": 1.0,
    "USD": 82.8504,
    "EUR": 93.2316,
    "KZT": 0.183249,
    "BYR": 27.6629,
    "BYN": 27.6629,
}

# This reproduces the simplified annual progressive tax rule from the
# submitted Homework 3 salary analysis so the comparison uses the same logic.
TAX_BRACKETS = (
    (2_400_000, 0.13),
    (5_000_000, 0.15),
    (20_000_000, 0.18),
    (50_000_000, 0.20),
    (float("inf"), 0.22),
)

MIN_NET_SALARY_RUB = 10_000.0
MAX_NET_SALARY_RUB = 2_000_000.0

# The Homework 3 report contains these top vacancy-frequency results.
# It does not contain a top-10 single-skill table.
HW3_REPORTED_TOP_COUNTS = {
    2: [
        ("postgresql + python", 1758),
        ("python + sql", 1314),
        ("git + python", 1301),
        ("linux + python", 1056),
        ("docker + python", 973),
        ("django framework + python", 900),
        ("git + postgresql", 635),
        ("docker + postgresql", 589),
        ("fastapi + python", 565),
        ("postgresql + sql", 565),
    ],
    3: [
        ("git + postgresql + python", 612),
        ("docker + postgresql + python", 562),
        ("postgresql + python + sql", 553),
        ("django framework + postgresql + python", 519),
        ("git + linux + python", 489),
        ("git + python + sql", 453),
        ("docker + git + python", 415),
        ("linux + postgresql + python", 369),
        ("postgresql + python + redis", 360),
        ("django framework + git + python", 345),
    ],
}


@dataclass(frozen=True)
class Settings:
    project_root: Path
    source_csv: Path
    catalog_db: Path
    warehouse_uri: str
    results_dir: Path


SILVER_ARROW_SCHEMA = pa.schema([
    pa.field("source", pa.string()),
    pa.field("vacancy_id", pa.string()),
    pa.field("vacancy_id_num", pa.int64()),
    pa.field("status", pa.string()),
    pa.field("snapshot_date", pa.date32()),
    pa.field("published_at", pa.date32()),
    pa.field("published_month", pa.date32()),
    pa.field("area", pa.string()),
    pa.field("employer_id", pa.int64()),
    pa.field("employer_inn", pa.string()),
    pa.field("employer_ogrn", pa.string()),
    pa.field("employer_name", pa.string()),
    pa.field("name", pa.string()),
    pa.field("role", pa.string()),
    pa.field("sphere", pa.string()),
    pa.field("salary_from", pa.float64()),
    pa.field("salary_to", pa.float64()),
    pa.field("salary_from_raw", pa.string()),
    pa.field("salary_to_raw", pa.string()),
    pa.field("currency", pa.string()),
    pa.field("gross", pa.bool_()),
    pa.field("gross_raw", pa.string()),
    pa.field("salary_gross_rub", pa.float64()),
    pa.field("salary_net_rub", pa.float64()),
    pa.field("experience", pa.string()),
    pa.field("schedule", pa.string()),
    pa.field("employment", pa.string()),
    pa.field("key_skills", pa.string()),
    pa.field("skills", pa.list_(pa.string())),
    pa.field("description", pa.string()),
    pa.field("url", pa.string()),
])

GOLD_ARROW_SCHEMA = pa.schema([
    pa.field("stack_type", pa.int32(), nullable=False),
    pa.field("stack_label", pa.string(), nullable=False),
    pa.field("vacancy_count", pa.int64(), nullable=False),
    pa.field("salary_count", pa.int64(), nullable=False),
    pa.field("median_net_rub", pa.float64()),
    pa.field("median_threshold", pa.int32(), nullable=False),
])

def get_settings(project_root: Path) -> Settings:
    project_root = project_root.resolve()
    source = Path(os.environ.get("VACANCIES_CSV", str(DEFAULT_CSV))).expanduser()
    catalog_db = project_root / "data" / "catalog.db"
    local_warehouse = (project_root / "data" / "warehouse").resolve()
    # PyIceberg's Windows local FileIO expects the drive in the URI authority.
    if os.name == "nt":
        warehouse_uri = f"file://{local_warehouse.as_posix()}"
    else:
        warehouse_uri = local_warehouse.as_uri()

    (project_root / "data").mkdir(parents=True, exist_ok=True)
    return Settings(
        project_root=project_root,
        source_csv=source,
        catalog_db=catalog_db,
        warehouse_uri=warehouse_uri,
        results_dir=project_root / "results",
    )


def windows_short_path(path: str | Path) -> str:
    """Use an 8.3 path when available so Spark's Windows batch files handle spaces."""
    value = str(path)
    if os.name != "nt":
        return value
    try:
        get_short_path = ctypes.windll.kernel32.GetShortPathNameW
        get_short_path.argtypes = (ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_uint)
        get_short_path.restype = ctypes.c_uint
        buffer = ctypes.create_unicode_buffer(32768)
        length = get_short_path(value, buffer, len(buffer))
        if length and length < len(buffer):
            return buffer.value
    except (AttributeError, OSError):
        pass
    return value


def configure_windows_spark_environment(settings: Settings) -> None:
    """Point local Spark at short, writable Windows paths before starting Java."""
    if os.name != "nt":
        return

    import pyspark

    spark_home = os.environ.get("SPARK_HOME") or str(Path(pyspark.__file__).resolve().parent)
    os.environ["SPARK_HOME"] = windows_short_path(spark_home)

    python_executable = os.environ.get("PYSPARK_PYTHON") or sys.executable
    python_executable = windows_short_path(python_executable)
    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = windows_short_path(
        os.environ.get("PYSPARK_DRIVER_PYTHON") or python_executable
    )

    if os.environ.get("JAVA_HOME"):
        os.environ["JAVA_HOME"] = windows_short_path(os.environ["JAVA_HOME"])

    # The managed Windows temp path may contain a '#' sandbox segment that
    # Spark's cmd launcher treats as a comment. Keep its transient files local.
    spark_temp = settings.project_root / "data" / "spark_tmp"
    spark_temp.mkdir(parents=True, exist_ok=True)
    spark_temp_path = windows_short_path(spark_temp)
    os.environ["TEMP"] = spark_temp_path
    os.environ["TMP"] = spark_temp_path


def load_sqlite_catalog(settings: Settings):
    """Use SQLite for the local Iceberg catalog."""
    sqlite_uri = f"sqlite:///{settings.catalog_db.resolve().as_posix()}"
    properties: dict[str, Any] = {
        "type": "sql",
        "uri": sqlite_uri,
        "warehouse": settings.warehouse_uri,
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    }
    catalog = load_catalog("default", **properties)
    if (NAMESPACE,) not in catalog.list_namespaces():
        catalog.create_namespace(NAMESPACE)
    return catalog


def iceberg_schema_from_arrow(arrow_schema: pa.Schema) -> Schema:
    """Build an Iceberg schema with stable IDs for the Arrow fields."""
    fields: list[NestedField] = []
    next_id = 1
    for field in arrow_schema:
        field_id = next_id
        data_type = field.type
        if pa.types.is_string(data_type) or pa.types.is_large_string(data_type):
            iceberg_type = StringType()
        elif pa.types.is_boolean(data_type):
            iceberg_type = BooleanType()
        elif pa.types.is_date(data_type):
            iceberg_type = DateType()
        elif pa.types.is_int32(data_type):
            iceberg_type = IntegerType()
        elif pa.types.is_int64(data_type):
            iceberg_type = LongType()
        elif pa.types.is_floating(data_type):
            iceberg_type = DoubleType()
        elif pa.types.is_list(data_type) or pa.types.is_large_list(data_type):
            element_type = data_type.value_type
            if not (pa.types.is_string(element_type) or pa.types.is_large_string(element_type)):
                raise TypeError(f"Unsupported list element type: {element_type}")
            iceberg_type = ListType(
                element_id=field_id + 1,
                element_type=StringType(),
                element_required=False,
            )
        else:
            raise TypeError(f"Unsupported Arrow type for {field.name}: {data_type}")

        fields.append(NestedField(
            field_id=field_id,
            name=field.name,
            field_type=iceberg_type,
            required=not field.nullable,
        ))
        # Iceberg assigns a separate field ID to each nested list element.
        next_id = field_id + (2 if pa.types.is_list(data_type) or pa.types.is_large_list(data_type) else 1)
    return Schema(*fields)


def ensure_table(catalog, identifier: str, schema: Schema, **kwargs):
    if catalog.table_exists(identifier):
        return catalog.load_table(identifier)
    return catalog.create_table(identifier, schema=schema, **kwargs)


def current_file_row_count(table) -> int:
    return sum(task.file.record_count for task in table.scan().plan_files())


def arrow_tables_from_batches(batch_reader, target_bytes: int = 128 * 1024 * 1024):
    """Group a streaming Arrow reader into bounded tables accepted by PyIceberg."""
    pending: list[pa.RecordBatch] = []
    pending_bytes = 0
    for batch in batch_reader:
        if pending and pending_bytes >= target_bytes:
            yield pa.Table.from_batches(pending, schema=batch_reader.schema)
            pending = []
            pending_bytes = 0
        pending.append(batch)
        pending_bytes += batch.nbytes
    if pending:
        yield pa.Table.from_batches(pending, schema=batch_reader.schema)


def source_columns(source: Path) -> list[str]:
    with source.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        try:
            columns = [name.strip().lstrip("\ufeff") for name in next(reader)]
        except StopIteration as exc:
            raise ValueError(f"CSV has no header: {source}") from exc
    required = {
        "source", "vacancy_id", "status", "snapshot_date", "published_at",
        "area", "employer_id", "employer_inn", "employer_ogrn", "employer_name",
        "name", "role", "sphere", "salary_from", "salary_to", "currency",
        "gross", "experience", "schedule", "employment", "key_skills",
        "description", "url",
    }
    missing = required - set(columns)
    if missing:
        raise ValueError(f"Missing expected CSV columns: {sorted(missing)}")
    return columns


def write_bronze(catalog, settings: Settings, rebuild: bool) -> tuple[Any, int]:
    if not settings.source_csv.is_file():
        raise FileNotFoundError(f"Source CSV not found: {settings.source_csv}")

    columns = source_columns(settings.source_csv)
    bronze_schema = Schema(*[
        NestedField(i, column, StringType(), required=False)
        for i, column in enumerate(columns, start=1)
    ])
    table = ensure_table(
        catalog,
        BRONZE_ID,
        bronze_schema,
        properties={"write.target-file-size-bytes": str(128 * 1024 * 1024)},
    )

    if table.current_snapshot() and not rebuild:
        return table, current_file_row_count(table)

    # Bronze deliberately keeps all 23 source columns as strings. PyArrow's
    # streaming CSV reader avoids loading the 848 MB CSV into one Python object.
    csv_reader = pacsv.open_csv(
        str(settings.source_csv),
        read_options=pacsv.ReadOptions(
            column_names=columns,
            skip_rows=1,
            encoding="utf8",
            block_size=8 * 1024 * 1024,
        ),
        parse_options=pacsv.ParseOptions(
            delimiter=",",
            newlines_in_values=True,
        ),
        convert_options=pacsv.ConvertOptions(
            column_types={column: pa.string() for column in columns},
            strings_can_be_null=False,
        ),
    )
    try:
        properties = {"pipeline.stage": "bronze", "source": settings.source_csv.name}
        wrote_batch = False
        for batch_number, arrow_table in enumerate(arrow_tables_from_batches(csv_reader), start=1):
            batch_properties = {
                **properties,
                "pipeline.ingest-batch": str(batch_number),
            }
            if not wrote_batch and rebuild and table.current_snapshot():
                table.overwrite(arrow_table, snapshot_properties=batch_properties)
            else:
                table.append(arrow_table, snapshot_properties=batch_properties)
            wrote_batch = True
            table = catalog.load_table(BRONZE_ID)
        if not wrote_batch:
            raise ValueError(f"CSV contains a header but no data rows: {settings.source_csv}")
    finally:
        csv_reader.close()

    table = catalog.load_table(BRONZE_ID)
    return table, current_file_row_count(table)


def parquet_paths_for_spark(
    table,
    table_alias: str,
    stage_dir: Path,
    snapshot_id: int | None = None,
) -> list[str]:
    """Expose PyIceberg's current Parquet files to local Spark.

    Spark reads the local Parquet file locations recorded in the Iceberg table.
    """
    scan = table.scan(snapshot_id=snapshot_id)
    tasks = list(scan.plan_files())
    if not tasks:
        return []
    locations = [task.file.file_path for task in tasks]
    normalized = []
    for location in locations:
        uri = urlparse(location)
        if os.name == "nt" and uri.scheme == "file":
            if len(uri.netloc) == 2 and uri.netloc[1] == ":":
                # PyIceberg uses file://C:/... so its own URI parser can
                # recover C:/...; Spark should receive the native drive path.
                normalized.append(unquote(f"{uri.netloc}{uri.path}"))
            elif not uri.netloc:
                local_path = unquote(uri.path)
                if len(local_path) >= 3 and local_path[0] == "/" and local_path[2] == ":":
                    local_path = local_path[1:]
                normalized.append(local_path)
            else:
                normalized.append(f"//{uri.netloc}{unquote(uri.path)}")
        else:
            normalized.append(location)
    return normalized


def read_iceberg_with_spark(
    table,
    table_alias: str,
    spark: SparkSession,
    stage_dir: Path,
    snapshot_id: int | None = None,
) -> DataFrame:
    paths = parquet_paths_for_spark(table, table_alias, stage_dir, snapshot_id=snapshot_id)
    if not paths:
        raise ValueError(f"Iceberg table is empty: {table_alias}")
    return spark.read.parquet(*paths)


def salary_before_tax(salary_from: Any, salary_to: Any) -> float | None:
    try:
        low = float(salary_from or 0)
        high = float(salary_to or 0)
    except (TypeError, ValueError):
        return None
    if low > 0 and high > 0:
        return (low + high) / 2
    if low > 0:
        return low
    if high > 0:
        return high
    return None


def apply_progressive_tax(monthly_salary: float) -> float:
    annual_income = monthly_salary * 12
    tax = 0.0
    lower_bound = 0.0
    for upper_bound, rate in TAX_BRACKETS:
        taxable = max(0.0, min(annual_income, upper_bound) - lower_bound)
        tax += taxable * rate
        if annual_income <= upper_bound:
            break
        lower_bound = upper_bound
    return (annual_income - tax) / 12


def calculate_salary_values(
    salary_from: Any,
    salary_to: Any,
    currency: Any,
    gross: Any,
) -> tuple[float | None, float | None]:
    salary = salary_before_tax(salary_from, salary_to)
    if salary is None:
        return None, None

    rate = EXCHANGE_RATES_TO_RUB.get(str(currency or "").strip().upper())
    if rate is None:
        return None, None

    gross_rub = salary * rate
    gross_value = str(gross or "").strip().casefold()
    # As in Homework 3, tax is applied only when gross is explicitly true.
    net_rub = apply_progressive_tax(gross_rub) if gross_value in {"true", "1", "да"} else gross_rub
    return gross_rub, net_rub


def build_silver_dataframe(selected: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    segment_count = selected.count()

    def numeric(column: str):
        # Remove regular and non-breaking grouping spaces before numeric cast.
        return F.regexp_replace(
            F.trim(F.col(column)), r"[\s\u00a0\u202f]", ""
        ).cast(T.DoubleType())

    rate_entries = [
        item
        for currency, rate in EXCHANGE_RATES_TO_RUB.items()
        for item in (F.lit(currency), F.lit(rate))
    ]
    exchange_rates = F.create_map(*rate_entries)
    salary_before_conversion = (
        F.when(
            (F.col("salary_from") > 0) & (F.col("salary_to") > 0),
            (F.col("salary_from") + F.col("salary_to")) / F.lit(2.0),
        )
        .when(F.col("salary_from") > 0, F.col("salary_from"))
        .when(F.col("salary_to") > 0, F.col("salary_to"))
    )
    salary_gross_rub = salary_before_conversion * F.element_at(
        exchange_rates, F.col("currency")
    )
    annual_income = salary_gross_rub * F.lit(12.0)
    annual_tax = (
        F.least(annual_income, F.lit(2_400_000.0)) * F.lit(0.13)
        + F.greatest(F.least(annual_income, F.lit(5_000_000.0)) - F.lit(2_400_000.0), F.lit(0.0)) * F.lit(0.15)
        + F.greatest(F.least(annual_income, F.lit(20_000_000.0)) - F.lit(5_000_000.0), F.lit(0.0)) * F.lit(0.18)
        + F.greatest(F.least(annual_income, F.lit(50_000_000.0)) - F.lit(20_000_000.0), F.lit(0.0)) * F.lit(0.20)
        + F.greatest(annual_income - F.lit(50_000_000.0), F.lit(0.0)) * F.lit(0.22)
    )
    gross_is_true = F.lower(F.trim(F.coalesce(F.col("gross_raw"), F.lit("")))).isin(
        "true", "1", "да"
    )
    salary_net_rub = F.when(
        salary_gross_rub.isNull(), F.lit(None).cast(T.DoubleType())
    ).when(
        gross_is_true,
        (annual_income - annual_tax) / F.lit(12.0),
    ).otherwise(salary_gross_rub)

    # Native higher-order Spark functions preserve the HW3 skill cleanup rule
    # without invoking a Python worker for every input partition.
    skill_tokens = F.transform(
        F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";"),
        lambda skill: F.lower(F.trim(skill)),
    )
    skills = F.array_sort(F.array_distinct(
        F.filter(skill_tokens, lambda skill: skill != "")
    ))

    parsed = (
        selected
        .withColumn("salary_from_raw", F.col("salary_from"))
        .withColumn("salary_to_raw", F.col("salary_to"))
        .withColumn("gross_raw", F.col("gross"))
        .withColumn("published_at_raw", F.col("published_at"))
        .withColumn("snapshot_date", F.to_date(F.trim(F.col("snapshot_date"))))
        .withColumn("published_at", F.to_date(F.trim(F.col("published_at"))))
        .withColumn("salary_from", numeric("salary_from"))
        .withColumn("salary_to", numeric("salary_to"))
        .withColumn("employer_id", F.col("employer_id").cast(T.LongType()))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("gross", F.when(
            F.lower(F.trim(F.col("gross_raw"))).isin("true", "1", "да"), F.lit(True)
        ).when(
            F.lower(F.trim(F.col("gross_raw"))).isin("false", "0", "нет"), F.lit(False)
        ).otherwise(F.lit(None).cast(T.BooleanType())))
        .withColumn("skills", skills)
        .withColumn("salary_gross_rub_raw", salary_gross_rub)
        .withColumn("salary_net_rub_raw", salary_net_rub)
        .withColumn(
            "salary_net_rub",
            F.when(
                F.col("salary_net_rub_raw").between(
                    MIN_NET_SALARY_RUB, MAX_NET_SALARY_RUB
                ),
                F.col("salary_net_rub_raw"),
            ).otherwise(F.lit(None).cast(T.DoubleType())),
        )
        .withColumn("published_month", F.to_date(F.date_trunc("month", F.col("published_at"))))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    blank = lambda name: F.col(name).isNull() | (F.trim(F.col(name)) == "")
    missing_required = (
        blank("vacancy_id") | blank("name") | blank("role") | blank("published_at_raw")
    )
    invalid_date = F.col("published_at").isNull() & ~blank("published_at_raw")
    future_date = F.col("published_at") > F.current_date()
    nonempty_raw_skills = ~blank("key_skills")
    failed_skill_parse = nonempty_raw_skills & (F.size(F.col("skills")) == 0)
    malformed_salary_bounds = (
        (~blank("salary_from_raw") & F.col("salary_from").isNull())
        | (~blank("salary_to_raw") & F.col("salary_to").isNull())
    )
    out_of_range_salary = F.col("salary_net_rub_raw").isNotNull() & ~F.col(
        "salary_net_rub_raw"
    ).between(MIN_NET_SALARY_RUB, MAX_NET_SALARY_RUB)
    has_salary_input = (F.coalesce(F.col("salary_from"), F.lit(0.0)) > 0) | (
        F.coalesce(F.col("salary_to"), F.lit(0.0)) > 0
    )
    unknown_currency = has_salary_input & ~F.coalesce(
        F.col("currency").isin(*EXCHANGE_RATES_TO_RUB.keys()), F.lit(False)
    )

    # These checks are counted before cleaning so the report shows what was
    # found. Each rule below targets a different data problem; bad salary values
    # are nulled so the vacancy can still contribute to stack counts.
    # Missing ID/title/role/date makes a vacancy unusable or impossible to trace.
    check_row = parsed.agg(
        F.count(F.lit(1)).alias("selected_rows"),
        F.sum(F.when(missing_required, 1).otherwise(0)).alias("missing_required_fields"),
        # A nonblank date that became NULL failed parsing (for example, a bad format).
        F.sum(F.when(invalid_date, 1).otherwise(0)).alias("unparseable_publication_dates"),
        # Future publication dates are impossible for this historical vacancy dataset.
        F.sum(F.when(future_date, 1).otherwise(0)).alias("future_publication_dates"),
        # Nonempty source skill text that yields no tokens signals malformed separators/content.
        F.sum(F.when(failed_skill_parse, 1).otherwise(0)).alias("skills_parse_failures"),
        # Nonblank salary bounds parsed as NULL indicate malformed numeric text.
        F.sum(F.when(malformed_salary_bounds, 1).otherwise(0)).alias("salary_bounds_parse_failures"),
        # Implausible normalized amounts are excluded from medians but retained for counts.
        F.sum(F.when(out_of_range_salary, 1).otherwise(0)).alias("salary_out_of_range"),
        # A salary with no known exchange rate cannot be compared in rubles.
        F.sum(F.when(unknown_currency, 1).otherwise(0)).alias("salary_unknown_currency"),
        # Count successfully converted salary values before applying the range rule.
        F.sum(F.when(F.col("salary_net_rub_raw").isNotNull(), 1).otherwise(0))
        .alias("salary_rows_before_range_filter"),
    ).first().asDict()

    # Missing identifiers/names/roles and invalid or future dates make a row
    # unsuitable for this dated vacancy mart. Duplicate IDs are removed so one
    # vacancy cannot inflate stack counts. Invalid salaries are retained as
    # null and excluded from medians, but their vacancies remain countable.
    valid_rows = parsed.filter(
        ~missing_required
        & F.col("published_at").isNotNull()
        & ~future_date
    )
    valid_rows_count = valid_rows.count()
    # Repeated IDs can inflate stack counts; keep one dated record per vacancy.
    deduplicated = valid_rows.dropDuplicates(["vacancy_id"])

    silver = deduplicated.select(
        F.col("source").cast(T.StringType()).alias("source"),
        F.col("vacancy_id").cast(T.StringType()).alias("vacancy_id"),
        F.col("vacancy_id").cast(T.LongType()).alias("vacancy_id_num"),
        F.col("status").cast(T.StringType()).alias("status"),
        F.col("snapshot_date").cast(T.DateType()).alias("snapshot_date"),
        F.col("published_at").cast(T.DateType()).alias("published_at"),
        F.col("published_month").cast(T.DateType()).alias("published_month"),
        F.col("area").cast(T.StringType()).alias("area"),
        F.col("employer_id").cast(T.LongType()).alias("employer_id"),
        F.col("employer_inn").cast(T.StringType()).alias("employer_inn"),
        F.col("employer_ogrn").cast(T.StringType()).alias("employer_ogrn"),
        F.col("employer_name").cast(T.StringType()).alias("employer_name"),
        F.col("name").cast(T.StringType()).alias("name"),
        F.col("role").cast(T.StringType()).alias("role"),
        F.col("sphere").cast(T.StringType()).alias("sphere"),
        F.col("salary_from").cast(T.DoubleType()).alias("salary_from"),
        F.col("salary_to").cast(T.DoubleType()).alias("salary_to"),
        F.col("salary_from_raw").cast(T.StringType()).alias("salary_from_raw"),
        F.col("salary_to_raw").cast(T.StringType()).alias("salary_to_raw"),
        F.col("currency").cast(T.StringType()).alias("currency"),
        F.col("gross").cast(T.BooleanType()).alias("gross"),
        F.col("gross_raw").cast(T.StringType()).alias("gross_raw"),
        F.col("salary_gross_rub_raw").cast(T.DoubleType()).alias("salary_gross_rub"),
        F.col("salary_net_rub").cast(T.DoubleType()).alias("salary_net_rub"),
        F.col("experience").cast(T.StringType()).alias("experience"),
        F.col("schedule").cast(T.StringType()).alias("schedule"),
        F.col("employment").cast(T.StringType()).alias("employment"),
        F.col("key_skills").cast(T.StringType()).alias("key_skills"),
        F.col("skills").cast(T.ArrayType(T.StringType())).alias("skills"),
        F.col("description").cast(T.StringType()).alias("description"),
        F.col("url").cast(T.StringType()).alias("url"),
    ).persist(StorageLevel.MEMORY_AND_DISK)

    clean_count = silver.count()
    duplicate_count = max(0, int(valid_rows_count) - int(clean_count))
    rejected_count = max(0, int(segment_count) - int(valid_rows_count))
    salary_summary = silver.agg(
        F.count("salary_net_rub").alias("valid_net_salaries"),
        F.expr("percentile(salary_net_rub, 0.5)").alias("overall_median_net_rub"),
    ).first().asDict()
    quality = {
        "variant": "Python developer (is_python_developer from Homework 3)",
        "selected_before_quality": int(segment_count),
        "silver_rows_after_required_date_and_dedup": int(clean_count),
        "rows_rejected_by_required_date_rules": int(rejected_count),
        "duplicate_ids_removed": int(duplicate_count),
        "checks": {
            "required_fields_missing": int(check_row["missing_required_fields"] or 0),
            "unparseable_publication_dates": int(check_row["unparseable_publication_dates"] or 0),
            "future_publication_dates": int(check_row["future_publication_dates"] or 0),
            "skills_parse_failures": int(check_row["skills_parse_failures"] or 0),
            "salary_bounds_parse_failures": int(check_row["salary_bounds_parse_failures"] or 0),
            "salary_outside_10000_2000000_rub": int(check_row["salary_out_of_range"] or 0),
            "unknown_salary_currency": int(check_row["salary_unknown_currency"] or 0),
            "converted_salary_rows_before_range_filter": int(
                check_row["salary_rows_before_range_filter"] or 0
            ),
            "valid_net_salary_rows_after_dedup": int(salary_summary["valid_net_salaries"] or 0),
            "overall_median_net_rub_after_dedup": salary_summary["overall_median_net_rub"],
        },
        "salary_rule": (
            "Mean of available salary bounds; fixed Homework 3 currency rates; "
            "progressive annual tax only when gross=true; net salary outside "
            "10,000-2,000,000 RUB is set to null."
        ),
    }
    parsed.unpersist()
    return silver, quality


def silver_partition_spec(iceberg_schema: Schema) -> PartitionSpec:
    source_id = next(
        field.field_id for field in iceberg_schema.fields
        if field.name == "published_month"
    )
    return PartitionSpec(PartitionField(
        source_id=source_id,
        field_id=1000,
        transform=IdentityTransform(),
        name="published_month",
    ))


def rows_to_arrow_table(dataframe: DataFrame, schema: pa.Schema) -> pa.Table:
    rows = (row.asDict(recursive=True) for row in dataframe.toLocalIterator())
    return pa.Table.from_pylist(list(rows), schema=schema)


def write_silver(catalog, dataframe: DataFrame) -> tuple[Any, int]:
    iceberg_schema = iceberg_schema_from_arrow(SILVER_ARROW_SCHEMA)
    partition_spec = silver_partition_spec(iceberg_schema)
    table = ensure_table(
        catalog,
        SILVER_ID,
        iceberg_schema,
        partition_spec=partition_spec,
        properties={"write.target-file-size-bytes": str(64 * 1024 * 1024)},
    )
    arrow_table = rows_to_arrow_table(dataframe, SILVER_ARROW_SCHEMA)
    snapshot_properties = {
        "pipeline.stage": "silver",
        "partitioning": "published_month",
        "variant": "python_developer",
    }
    if table.current_snapshot():
        table.overwrite(arrow_table, snapshot_properties=snapshot_properties)
    else:
        table.append(arrow_table, snapshot_properties=snapshot_properties)
    table = catalog.load_table(SILVER_ID)
    return table, arrow_table.num_rows


def combinations_expression(skills, size: int):
    """Build ordered skill combinations with Spark higher-order array functions."""
    if size == 1:
        return F.transform(skills, lambda skill: F.array(skill))

    number_of_skills = F.size(skills)
    first_positions = F.sequence(F.lit(1), number_of_skills - F.lit(size) + F.lit(1))
    if size == 2:
        return F.flatten(F.transform(
            first_positions,
            lambda first: F.transform(
                F.sequence(first + F.lit(1), number_of_skills),
                lambda second: F.array(
                    F.element_at(skills, first), F.element_at(skills, second)
                ),
            ),
        ))
    if size == 3:
        return F.flatten(F.transform(
            first_positions,
            lambda first: F.flatten(F.transform(
                F.sequence(first + F.lit(1), number_of_skills - F.lit(1)),
                lambda second: F.transform(
                    F.sequence(second + F.lit(1), number_of_skills),
                    lambda third: F.array(
                        F.element_at(skills, first),
                        F.element_at(skills, second),
                        F.element_at(skills, third),
                    ),
                ),
            )),
        ))
    raise ValueError("Only combinations of one, two, or three skills are supported.")


def make_stack_rows(silver: DataFrame) -> DataFrame:
    parts = []
    for size in (1, 2, 3):
        expanded = silver.filter(F.size(F.col("skills")) >= size).select(
            "vacancy_id",
            "salary_net_rub",
            F.explode(combinations_expression(F.col("skills"), size)).alias("stack"),
        )
        parts.append(expanded.select(
            F.lit(size).cast(T.IntegerType()).alias("stack_type"),
            F.concat_ws(" + ", F.col("stack")).alias("stack_label"),
            F.col("vacancy_id"),
            F.col("salary_net_rub"),
        ))
    return parts[0].unionByName(parts[1]).unionByName(parts[2]).persist(
        StorageLevel.MEMORY_AND_DISK
    )


def aggregate_gold_sql(stack_rows: DataFrame, minimum_salary_count: int) -> DataFrame:
    """Spark SQL performs exact medians (percentile) and the threshold rule."""
    stack_rows.createOrReplaceTempView("skill_stack_rows")
    return stack_rows.sparkSession.sql(f"""
        SELECT
            CAST(stack_type AS INT) AS stack_type,
            stack_label,
            COUNT(DISTINCT vacancy_id) AS vacancy_count,
            COUNT(salary_net_rub) AS salary_count,
            CASE
                WHEN COUNT(salary_net_rub) >= {int(minimum_salary_count)}
                THEN percentile(salary_net_rub, 0.5)
                ELSE CAST(NULL AS DOUBLE)
            END AS median_net_rub,
            CAST({int(minimum_salary_count)} AS INT) AS median_threshold
        FROM skill_stack_rows
        GROUP BY stack_type, stack_label
    """)


def spark_gold_arrow_tables(dataframe: DataFrame, batch_size: int = 10000):
    """Stream Spark aggregate rows as bounded Arrow tables accepted by PyIceberg."""
    buffer: list[dict[str, Any]] = []
    for row in dataframe.toLocalIterator():
        buffer.append(row.asDict(recursive=True))
        if len(buffer) >= batch_size:
            yield pa.Table.from_pylist(buffer, schema=GOLD_ARROW_SCHEMA)
            buffer = []
    if buffer:
        yield pa.Table.from_pylist(buffer, schema=GOLD_ARROW_SCHEMA)


def write_gold_version(catalog, dataframe: DataFrame, tag: str, threshold: int) -> int:
    gold_schema = iceberg_schema_from_arrow(GOLD_ARROW_SCHEMA)
    table = ensure_table(
        catalog,
        GOLD_ID,
        gold_schema,
        properties={"write.target-file-size-bytes": str(64 * 1024 * 1024)},
    )

    # A rerun refreshes the named reference to the newly calculated snapshot;
    # it does not delete the previous snapshot's data or table metadata.
    if tag in table.refs():
        table.manage_snapshots().remove_tag(tag).commit()
        table = catalog.load_table(GOLD_ID)

    summary = {
        "pipeline.stage": "gold",
        "pipeline.median-threshold": str(threshold),
        "pipeline.version": tag,
    }
    # Keep row conversion bounded, then combine Arrow record batches so each
    # threshold creates one clean Iceberg snapshot rather than many partial ones.
    arrow_batches = [
        batch
        for chunk in spark_gold_arrow_tables(dataframe)
        for batch in chunk.to_batches()
    ]
    if not arrow_batches:
        raise ValueError(f"Gold aggregation produced no rows for tag {tag}.")
    arrow_table = pa.Table.from_batches(arrow_batches, schema=GOLD_ARROW_SCHEMA)
    if table.current_snapshot() is not None:
        table.overwrite(arrow_table, snapshot_properties=summary)
    else:
        table.append(arrow_table, snapshot_properties=summary)

    table = catalog.load_table(GOLD_ID)
    snapshot_id = table.current_snapshot().snapshot_id
    table.manage_snapshots().create_tag(snapshot_id, tag).commit()
    return snapshot_id


def read_gold_tag(catalog, spark: SparkSession, tag: str, stage_dir: Path) -> DataFrame:
    table = catalog.load_table(GOLD_ID)
    snapshot_id = table.refs()[tag].snapshot_id
    # Read the tagged Iceberg snapshot directly through Spark's Parquet reader.
    return read_iceberg_with_spark(
        table,
        f"gold_{tag}",
        spark,
        stage_dir,
        snapshot_id=snapshot_id,
    )


def top10_outputs(dataframe: DataFrame) -> dict[str, dict[str, list[dict[str, Any]]]]:
    outputs: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for size in (1, 2, 3):
        subset = dataframe.filter(F.col("stack_type") == size)
        by_vacancies = subset.orderBy(
            F.desc("vacancy_count"), F.asc("stack_label")
        ).limit(10).collect()
        by_median = (
            subset.filter(F.col("median_net_rub").isNotNull())
            .orderBy(F.desc("median_net_rub"), F.desc("salary_count"), F.asc("stack_label"))
            .limit(10)
            .collect()
        )
        outputs[str(size)] = {
            "by_vacancy_count": [row.asDict(recursive=True) for row in by_vacancies],
            "by_median_salary": [row.asDict(recursive=True) for row in by_median],
        }
    return outputs


def compare_lists(
    actual: list[dict[str, Any]], expected: list[tuple[str, int]]
) -> dict[str, Any]:
    actual_pairs = [(row["stack_label"], int(row["vacancy_count"])) for row in actual]
    expected_pairs = [(label, int(count)) for label, count in expected]
    return {
        "matches_exactly": actual_pairs == expected_pairs,
        "actual": actual_pairs,
        "reported": expected_pairs,
        "differences": [
            {"rank": i + 1, "actual": actual_pairs[i] if i < len(actual_pairs) else None,
             "reported": expected_pairs[i] if i < len(expected_pairs) else None}
            for i in range(max(len(actual_pairs), len(expected_pairs)))
            if i >= len(actual_pairs) or i >= len(expected_pairs) or actual_pairs[i] != expected_pairs[i]
        ],
    }


def compare_versions(old: DataFrame, new: DataFrame) -> dict[str, Any]:
    comparisons: dict[str, Any] = {}
    for size in (1, 2, 3):
        old_metrics = top10_outputs(old)[str(size)]
        new_metrics = top10_outputs(new)[str(size)]
        old_frequency = old_metrics["by_vacancy_count"]
        new_frequency = new_metrics["by_vacancy_count"]
        old_median = old_metrics["by_median_salary"]
        new_median = new_metrics["by_median_salary"]
        old_labels = {row["stack_label"] for row in old_frequency}
        new_labels = {row["stack_label"] for row in new_frequency}
        old_median_labels = {row["stack_label"] for row in old_median}
        new_median_labels = {row["stack_label"] for row in new_median}
        old_by_label = {row["stack_label"]: row for row in old_frequency + old_median}
        new_by_label = {row["stack_label"]: row for row in new_frequency + new_median}
        compared_labels = (old_labels | new_labels | old_median_labels | new_median_labels)
        comparisons[str(size)] = {
            "same_top10_labels": old_labels == new_labels,
            "same_top10_median_labels": old_median_labels == new_median_labels,
            "same_label_count_changes": [
                {
                    "stack": label,
                    "old_vacancy_count": (
                        int(old_by_label[label]["vacancy_count"])
                        if label in old_by_label else None
                    ),
                    "new_vacancy_count": (
                        int(new_by_label[label]["vacancy_count"])
                        if label in new_by_label else None
                    ),
                    "old_median_net_rub": (
                        old_by_label[label]["median_net_rub"]
                        if label in old_by_label else None
                    ),
                    "new_median_net_rub": (
                        new_by_label[label]["median_net_rub"]
                        if label in new_by_label else None
                    ),
                }
                for label in sorted(compared_labels)
                if label not in old_by_label or label not in new_by_label
                or old_by_label[label]["vacancy_count"] != new_by_label[label]["vacancy_count"]
                or old_by_label[label]["median_net_rub"] != new_by_label[label]["median_net_rub"]
            ],
            "old_only": sorted(old_labels - new_labels),
            "new_only": sorted(new_labels - old_labels),
            "old_median_only": sorted(old_median_labels - new_median_labels),
            "new_median_only": sorted(new_median_labels - old_median_labels),
        }
    return comparisons


def save_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def snapshot_metadata(table) -> dict[str, Any]:
    snapshots = table.inspect.snapshots().to_pylist()
    refs = table.inspect.refs().to_pylist()
    return {"snapshots": snapshots, "references": refs}


def run_pipeline(project_root: Path, rebuild_bronze: bool = False) -> dict[str, Any]:
    settings = get_settings(project_root)
    settings.results_dir.mkdir(parents=True, exist_ok=True)
    catalog = load_sqlite_catalog(settings)
    configure_windows_spark_environment(settings)

    spark = (
        SparkSession.builder
        .appName("hw4-iceberg-python-salary")
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        bronze, bronze_rows = write_bronze(catalog, settings, rebuild=rebuild_bronze)
        with tempfile.TemporaryDirectory(prefix="hw4-iceberg-") as temp_name:
            stage_dir = Path(temp_name)

            # Silver is calculated from the Bronze Iceberg table, not by
            # re-reading the original CSV in Spark.
            bronze_df = read_iceberg_with_spark(bronze, "bronze", spark, stage_dir)

            selected = (
                bronze_df
                .filter(spark_python_developer_condition(
                    F,
                    F.col("role"),
                    F.col("name"),
                    F.col("key_skills"),
                ))
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            silver_df, quality = build_silver_dataframe(selected)
            selected.unpersist()
            silver_table, silver_rows = write_silver(catalog, silver_df)
            silver_df.unpersist()

            # Read the committed Silver Iceberg files again before Gold.
            silver_input = read_iceberg_with_spark(
                silver_table, "silver", spark, stage_dir
            )
            stack_rows = make_stack_rows(silver_input)
            stack_rows.createOrReplaceTempView("skill_stack_rows")

            version_configs = [
                # The supplied HW3 report and its source analysis use 5.
                ("hw3", 5),
                # Keep the 30-vacancy baseline stated by the HW4 task as a second reference.
                ("hw3_assignment30", 30),
                ("threshold10", 10),
            ]
            version_top10: dict[str, Any] = {}
            snapshot_ids: dict[str, int] = {}
            for tag, threshold in version_configs:
                gold_df = aggregate_gold_sql(stack_rows, threshold).persist(
                    StorageLevel.MEMORY_AND_DISK
                )
                gold_df.count()
                snapshot_ids[tag] = write_gold_version(
                    catalog, gold_df, tag=tag, threshold=threshold
                )
                version_top10[tag] = top10_outputs(gold_df)
                gold_df.unpersist()

            stack_rows.unpersist()

            # Read the tagged Homework 3 report version and the new version back
            # through PyIceberg; also retain the task text's threshold-30 baseline.
            baseline = read_gold_tag(catalog, spark, "hw3", stage_dir)
            assignment_baseline = read_gold_tag(
                catalog, spark, "hw3_assignment30", stage_dir
            )
            new_version = read_gold_tag(catalog, spark, "threshold10", stage_dir)

            hw3_comparison = compare_versions(baseline, new_version)
            assignment_comparison = compare_versions(assignment_baseline, new_version)
            report_reference = {}
            hw3_top10 = top10_outputs(baseline)
            for size, expected in HW3_REPORTED_TOP_COUNTS.items():
                report_reference[str(size)] = compare_lists(
                    hw3_top10[str(size)]["by_vacancy_count"], expected
                )
            report_reference["1"] = {
                "status": "No single-skill top-10 was included in the supplied Homework 3 report."
            }

            results = {
                "source_csv": str(settings.source_csv),
                "warehouse_uri": settings.warehouse_uri,
                "bronze_rows": int(bronze_rows),
                "selected_python_developer_rows": quality["selected_before_quality"],
                "silver_rows": int(silver_rows),
                "quality_checks": quality,
                "version_thresholds": {
                    "hw3": 5,
                    "hw3_assignment30": 30,
                    "threshold10": 10,
                },
                "snapshot_ids": snapshot_ids,
                "top10": version_top10,
                "comparison_hw3_vs_threshold10": hw3_comparison,
                "comparison_assignment_threshold30_vs_threshold10": assignment_comparison,
                "comparison_with_reported_hw3_frequency_top10": report_reference,
                "report_note": (
                    "The Homework 4 text says the prior threshold was 30, while the "
                    "supplied Homework 3 report/code uses 5. The hw3 tag reproduces "
                    "the supplied report; hw3_assignment30 preserves the stated baseline; "
                    "threshold10 is the new version."
                ),
            }
            save_json(settings.results_dir / "quality_checks.json", quality)
            save_json(settings.results_dir / "gold_top10.json", version_top10)
            save_json(settings.results_dir / "comparison.json", {
                "hw3_threshold5_vs_threshold10": hw3_comparison,
                "assignment_threshold30_vs_threshold10": assignment_comparison,
                "reported_hw3_frequency_top10": report_reference,
                "note": results["report_note"],
            })
            gold_table = catalog.load_table(GOLD_ID)
            save_json(settings.results_dir / "snapshot_history.json", snapshot_metadata(gold_table))
            save_json(settings.results_dir / "run_summary.json", results)

        print(f"Bronze rows: {bronze_rows}")
        print(f"Python-developer variant: {quality['selected_before_quality']}")
        print(f"Silver rows: {silver_rows}")
        print(f"Gold snapshots: {snapshot_ids}")
        print(f"Results written to: {settings.results_dir}")
        return results
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the Homework 4 Iceberg lakehouse.")
    parser.add_argument(
        "--rebuild-bronze",
        action="store_true",
        help="Overwrite Bronze from the configured CSV, even if it already has a snapshot.",
    )
    args = parser.parse_args()
    project_root = Path(__file__).resolve().parents[1]
    run_pipeline(project_root, rebuild_bronze=args.rebuild_bronze)


if __name__ == "__main__":
    main()
