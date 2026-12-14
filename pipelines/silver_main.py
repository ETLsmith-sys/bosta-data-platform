from pyspark import pipelines as dp
from pyspark.sql import functions as F, SparkSession
from bosta_project_pipeline.common.config import (
    MONGO_DELTA_SCHEMAS, SCD2_TRACKED_COLS, CONTROL_COLS,
)
from bosta_project_pipeline.silver.cdc_functions import prepare, scd2_except_cols
BRONZE = "sdp_bosta_catalog.bronze"
SILVER = "sdp_bosta_catalog.silver"
def _spark():
    return SparkSession.builder.getOrCreate()


def cdc_ready(table):
    if table in SCD2_TRACKED_COLS:
        scd_args = {
            "stored_as_scd_type": 2,
            "track_history_except_column_list": scd2_except_cols(table) + CONTROL_COLS,
        }
    else:
        scd_args = {"stored_as_scd_type": 1}

    dp.create_auto_cdc_flow(
        target=f"{SILVER}.{table}",
        source=f"{table}_prepared",
        keys=["_id"],
        sequence_by=F.struct("source_ts_ms", "source_ord", "offset"),
        apply_as_deletes=F.expr("op = 'd'"),
        except_column_list=CONTROL_COLS,
        **scd_args,
    )


def build_silver(table):
    @dp.view(name=f"{table}_prepared")
    @dp.expect_all_or_drop({
        "id_not_null": "_id IS NOT NULL",
        "op_not_null": "op IS NOT NULL",
        "ts_not_null": "source_ts_ms IS NOT NULL",
    })
    @dp.expect("key_matches_payload", "key_ok")
    def _prepared():
        df = _spark().readStream.table(f"{BRONZE}.{table}")
        return prepare(df, table)

    dp.create_streaming_table(f"{SILVER}.{table}")
    cdc_ready(table)


def create_cdc():
    for table in MONGO_DELTA_SCHEMAS:
        build_silver(table)

create_cdc()
