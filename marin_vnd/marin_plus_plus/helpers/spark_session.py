from pyspark.sql import SparkSession

def build_session(parameters: dict):    
    spark = SparkSession.builder\
                .master("spark://spark-master:7077")\
                .config("spark.driver.host", "spark-driver")\
                .config("spark.driver.bindAddress", "0.0.0.0")\
                .appName('Marin-VND')\
                .config("spark.sql.files.maxPartitionBytes", "512m")\
                .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1")\
                .config("spark.network.timeout", "600s")\
                .config("spark.executor.heartbeatInterval", "30s")\
                .config("spark.python.worker.reuse", False)\
                .config("spark.submit.deployMode", "client")\
                .config("spark.sql.codegen.wholeStage", "false")\
                .config("spark.sql.codegen.factoryMode", "NO_CODEGEN")\
                .config("spark.cassandra.connection.host", "cassandra")\
                .config("spark.cassandra.connection.port", "9042")\
                .config("spark.submit.pyFiles","/shared/module_for_spark_workers.zip")\
                .config("spark.executor.instances", parameters.get('executorInstances', 2))\
                .config("spark.executor.cores", parameters.get('driverCores', 2))\
                .config("spark.default.parallelism", parameters.get('defaultParallelism', 2))\
                .config("spark.executor.memory", parameters.get('executorMemory', "2G"))\
                .config("spark.sql.shuffle.partitions", parameters.get('sqlShufflePartitions', 200))\
                .config("spark.memory.fraction", parameters.get('memoryFraction', 0.6))\
                .config("spark.shuffle.compress", parameters.get('shuffleCompress', True))\
                .config("spark.sql.sources.partitionOverwriteMode", parameters.get('partitionOverwriteMode', 'static'))\
                .config("spark.driver.maxResultSize", parameters.get('maxResultSize', '1g'))\
                .config("spark.python.worker.memory", parameters.get('workerMemory','512m'))\
                .config("spark.reducer.maxSizeInFlight", parameters.get('maxSizeInFlight','48'))\
                .config("spark.shuffle.file.buffer", parameters.get('shuffleFileBuffer', '32'))\
                .config("spark.shuffle.unsafe.file.output.buffer", parameters.get('shuffleUnsafeBuffer', '32'))\
                .config("spark.shuffle.spill.diskWriteBufferSize", parameters.get('diskWriteBufferSize', '1m'))\
                .config("spark.shuffle.service.index.cache.size", parameters.get('shuffleIndexCacheSize', '100m'))\
                .config("spark.shuffle.checksum.algorithm", parameters.get('shuffleChecksumAlgorithm', 'ADLER32'))\
                .config("spark.shuffle.service.db.backend", parameters.get('shuffleDbBackend', 'LEVELDB'))\
                .config("spark.io.compression.codec", parameters.get('compressionCodec', 'lz4'))\
                .config("spark.files.openCostInBytes", parameters.get('openCostInBytes', '4m'))\
                .config("spark.storage.memoryMapThreshold", parameters.get('memoryMapThreshold', '2m'))\
                .config("spark.storage.decommission.shuffleBlocks.maxThreads", parameters.get('shuffleBlocksMaxThreads', '8'))\
                .config("spark.cassandra.output.consistency.level", parameters.get('cassandraOutputConsistencyLevel', 'LOCAL_ONE'))\
                .config("spark.cassandra.input.split.sizeInMB", parameters.get('cassandraInputSplitSizeinMB', 64))\
                .config("spark.cassandra.output.batch.size.rows", parameters.get('cassandraOutputBatchSizeRows', 'auto'))\
                .config("spark.cassandra.output.batch.grouping.buffer.size", parameters.get('cassandraOutputBatchGroupingBufferSize', 1000))\
                .config("spark.cassandra.output.concurrent.writes", parameters.get('cassandraOutputConcurrentWrites', 5))\
                .getOrCreate()
    
    return spark