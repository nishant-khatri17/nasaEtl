# config.py — Central configuration for the NASA ETL multi-pipeline tool
# All modules import from here. Change values here to reconfigure the whole system.

import os

# ── Data ──────────────────────────────────────────────────────────────────────
DATA_DIR  = "./data/"
# DATA_DIR = "./test_data"
LOG_FILES = ["NASA_access_log_Jul95", "NASA_access_log_Aug95"]

# ── Batching ──────────────────────────────────────────────────────────────────
BATCH_SIZE = 10000          # number of input log records per batch

# ── MySQL ─────────────────────────────────────────────────────────────────────
MYSQL_HOST     = "localhost"
MYSQL_PORT     = 3306
MYSQL_USER     = "root"
MYSQL_PASSWORD = os.environ.get("MYSQL_PASSWORD", "root")   # ← set via env var or change default
MYSQL_DATABASE = "nasa_etl"

# ── HDFS (Hadoop / Pig / Hive) ────────────────────────────────────────────────
HDFS_INPUT_DIR  = "/nasa/logs/"
HDFS_OUTPUT_DIR = "/nasa/output/"

# ── Pig ───────────────────────────────────────────────────────────────────────
PIG_SCRIPT_DIR = "./pig/"
PIG_UDF_PATH   = "./pig/udf_parser.py"

# ── Hive ──────────────────────────────────────────────────────────────────────
HIVE_SCRIPT_DIR      = "./hive/"
HIVE_JDBC_URL        = "jdbc:hive2://"
HIVE_TABLE_NAME      = "nasa_logs"
HIVE_VIEW_NAME       = "nasa_logs_parsed"
HIVE_HDFS_LOCATION   = "hdfs:///nasa/logs/"

# ── MongoDB ───────────────────────────────────────────────────────────────────
MONGO_URI        = "mongodb://localhost:27017/"
MONGO_DB         = "nasa_etl"
MONGO_COLLECTION = "logs"

# ── Logging / output ──────────────────────────────────────────────────────────
LOG_DIR = "./logs/"

# ── Hadoop Streaming JAR (auto-detect from HADOOP_HOME) ──────────────────────
def get_hadoop_streaming_jar() -> str:
    """Return the path to the hadoop-streaming jar on this machine."""
    hadoop_home = os.environ.get("HADOOP_HOME", "")
    if hadoop_home:
        tools_lib = os.path.join(hadoop_home, "share", "hadoop", "tools", "lib")
        if os.path.isdir(tools_lib):
            for f in os.listdir(tools_lib):
                if f.startswith("hadoop-streaming") and f.endswith(".jar"):
                    return os.path.join(tools_lib, f)
    # Fallback: user must set HADOOP_STREAMING_JAR env variable
    jar = os.environ.get("HADOOP_STREAMING_JAR", "")
    if jar:
        return jar
    raise FileNotFoundError(
        "Cannot locate hadoop-streaming JAR. "
        "Set HADOOP_HOME or HADOOP_STREAMING_JAR environment variable."
    )
