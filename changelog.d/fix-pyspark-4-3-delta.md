### Fixed

- `pipeloom-spark[local]` installs a working Spark and Delta pair again: `pyspark<4.3` and `delta-spark>=4.4,<4.5` (delta-spark 4.4 caps pyspark at 4.2.0). 1.4.0 accepted pyspark 4.3 and delta-spark 4.1, a pair with no Delta build (`module not found: io.delta#delta-spark_4.3_2.13`), so a local Spark session with Delta failed to start with `JAVA_GATEWAY_EXITED`.
