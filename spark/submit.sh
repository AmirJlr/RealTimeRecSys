#!/bin/bash

unset PYSPARK_DRIVER_PYTHON

spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.postgresql:postgresql:42.7.2 \
  /opt/spark/app/spark-streaming.py
