#!/bin/bash

set -euo pipefail

cd "$HOME/kafka-spark-streaming"

source config/env.sh

spark-submit \
--master 'local[2]' \
--driver-memory 1g \
--conf spark.hadoop.fs.defaultFS=file:/// \
--conf spark.sql.shuffle.partitions=2 \
--conf spark.ui.enabled=false \
--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
scripts/watermark_dedup.py
