from pyspark.sql import functions as F
from pyspark.sql.types import StructType, ArrayType, MapType

from bosta_project_pipeline.common.config import (
    ENVELOPE_SCHEMA, MONGO_DELTA_SCHEMAS, KEY_SCHEMA,
    OID_TYPE, DATE_TYPE, SCD2_TRACKED_COLS,
)

# ---------------------------------------------------------------- 1) envelope
def envelope_ready(df, table):
    df = df.withColumn("value_string", F.col("value").cast("string"))
    df = df.withColumn("key_string", F.col("key").cast("string"))
    df = df.withColumn("envelope", F.from_json("value_string", ENVELOPE_SCHEMA))
    df = df.withColumn("after_odc", F.from_json("envelope.after", MONGO_DELTA_SCHEMAS[table]))
    return df


# ---------------------------------------------------------------- 2) فك $oid / $date
def _has_special(dtype):
    if dtype == OID_TYPE or dtype == DATE_TYPE:
        return True
    if isinstance(dtype, StructType):
        return any(_has_special(f.dataType) for f in dtype.fields)
    if isinstance(dtype, ArrayType):
        return _has_special(dtype.elementType)
    if isinstance(dtype, MapType):
        return _has_special(dtype.valueType)
    return False


def unwrap(col, dtype):
    """يفك {"$oid"} و{"$date"} في أي مستوى (struct / array / map)."""
    if not _has_special(dtype):
        return col
    if dtype == OID_TYPE:
        return col["$oid"]
    if dtype == DATE_TYPE:
        d = col["$date"]
        return F.coalesce(F.try_to_timestamp(d), F.timestamp_millis(d.cast("long")))
    if isinstance(dtype, StructType):
        return F.when(col.isNull(), F.lit(None)).otherwise(
            F.struct(*[unwrap(col[f.name], f.dataType).alias(f.name) for f in dtype.fields]))
    if isinstance(dtype, ArrayType):
        return F.transform(col, lambda x: unwrap(x, dtype.elementType))
    if isinstance(dtype, MapType):
        return F.transform_values(col, lambda k, v: unwrap(v, dtype.valueType))
    return col


def business_exprs(table):
    """أعمدة الأعمال بعد unwrap (من غير _id، اتبنى لوحده)."""
    return [unwrap(F.col("after_odc")[f.name], f.dataType).alias(f.name)
            for f in MONGO_DELTA_SCHEMAS[table].fields if f.name != "_id"]


# ---------------------------------------------------------------- 3) المفتاح
def key_id_expr():
    """_id من الـ Kafka key. شكلها المتوقع: {"id": "{\"$oid\": \"...\"}"}"""
    raw_id = F.from_json("key_string", KEY_SCHEMA)["id"]
    from_oid = F.from_json(raw_id, OID_TYPE)["$oid"]
    plain = F.when(raw_id.rlike("^[0-9a-f]{24}$"), raw_id)   # لو الـ key جاية hex مباشرة
    return F.coalesce(from_oid, plain)


# ---------------------------------------------------------------- 4) الـ view كاملة
def prepare(df, table):
    df = df.filter(F.col("value").isNotNull())                  # tombstones
    df = envelope_ready(df, table)
    doc_id = F.col("after_odc._id.`$oid`")
    key_id = key_id_expr()
    return df.select(
        F.coalesce(doc_id, key_id).alias("_id"),                # after عند الإضافة/التعديل، والـ key عند الحذف
        F.col("envelope.op").alias("op"),
        F.col("envelope.source.ts_ms").alias("source_ts_ms"),
        F.coalesce(F.col("envelope.source.ord"), F.lit(0)).alias("source_ord"),
        F.col("offset"),
        ((F.col("envelope.op") == "d") | doc_id.eqNullSafe(key_id)).alias("key_ok"),
        *business_exprs(table),
    )


def scd2_except_cols(table):
    tracked = SCD2_TRACKED_COLS[table]
    return [f.name for f in MONGO_DELTA_SCHEMAS[table].fields
            if f.name != "_id" and f.name not in tracked]
