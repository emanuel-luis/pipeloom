### Fixed

- `pipeloom-spark[local]` allows `pyspark<4.3` again. 1.4.0 accepted pyspark 4.3, for which no delta-spark build exists, so a local Spark session with Delta failed to start (`JAVA_GATEWAY_EXITED`, `module not found: io.delta#delta-spark_4.3_2.13`).
