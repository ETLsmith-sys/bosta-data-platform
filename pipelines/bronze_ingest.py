from bosta_project_pipeline.common.config import JAAS,BOOTSTRAP_SERVER,COMPLETED_TOPICS
from pyspark import pipelines as dp 

def start_bronze(topic):
    table_name = (topic.split(".")[-1])
    
    @dp.table(name=f"bronze.{table_name}")
    def _bronze():
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVER)
            .option("subscribe", topic)
            .option("kafka.security.protocol", "SASL_SSL")
            .option("kafka.sasl.mechanism", "PLAIN")
            .option("kafka.sasl.jaas.config", JAAS)
            .option("startingOffsets", "earliest")
            .load()
            )

for topic in COMPLETED_TOPICS:
    start_bronze(topic)
