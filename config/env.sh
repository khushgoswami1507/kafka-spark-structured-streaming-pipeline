export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export KAFKA_HOME=/opt/kafka
export SPARK_HOME=/opt/spark

export PATH=$JAVA_HOME/bin:$KAFKA_HOME/bin:$SPARK_HOME/bin:$PATH

export KAFKA_HEAP_OPTS="-Xms256m -Xmx512m"

export PYSPARK_PYTHON=python3
export SPARK_LOCAL_IP=127.0.0.1

export PYSPARK_PYTHON="$HOME/kafka-spark-streaming/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"

export SPARK_LOCAL_DIRS="$HOME/kafka-spark-streaming/data/spark_tmp"
