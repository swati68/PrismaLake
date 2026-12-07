"""Run one standalone PostgreSQL-to-Iceberg ingestion attempt."""

from common.cli import stage_argument_parser
from common.config import load_config
from common.spark import create_spark
from stages.ingest.core import ingest


def main():
    parser = stage_argument_parser(__doc__)
    args = parser.parse_args()
    config = load_config(args.config)
    if config["scale"].get("source_warehouse"):
        parser.error("Derived scale profiles bypass PostgreSQL ingestion")
    spark = create_spark(config, "PrismaLake ingestion")
    try:
        ingest(spark, config, args.run_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
