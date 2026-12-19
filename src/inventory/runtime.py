"""Small local Spark settings with a standard-library preflight."""

import json
from pathlib import Path

CONFIG = Path(__file__).resolve().parents[2] / "configs" / "local.json"


def settings(path=CONFIG):
    config = json.loads(Path(path).read_text(encoding="utf-8"))
    if config["master"] not in ("local[1]", "local[2]"):
        raise ValueError("Use one or two local Spark threads")
    if config["timezone"] != "UTC":
        raise ValueError("UTC is required for inventory days")
    partitions = config["shuffle_partitions"]
    if type(partitions) is not int or not 1 <= partitions <= 64:
        raise ValueError("Expected 1 to 64 shuffle partitions")
    return config


def local_session(*, event_log=None):
    from pyspark.sql import SparkSession

    options = settings()
    builder = (
        SparkSession.builder.master(options["master"])
        .appName("InventoryLocal")
        .config("spark.sql.session.timeZone", options["timezone"])
        .config("spark.sql.shuffle.partitions", str(options["shuffle_partitions"]))
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )
    if event_log is not None:
        builder = (builder.config("spark.eventLog.enabled", "true")
                   .config("spark.eventLog.dir", Path(event_log).resolve().as_uri())
                   .config("spark.eventLog.compress", "false")
                   .config("spark.eventLog.rolling.enabled", "false"))
    return builder.getOrCreate()
