package com.pm.partitioner.util;

public interface KafkaTopics {
    String REQUEST_TOPIC = "batch.requests";
    String REQUEST_CHANNEL = "requestsChannel";
    String MASTER_PROFILE = "master";
    String WORKER_PROFILE = "worker";
    String PARTITIONED_JOB_NAME = "partitionJob";
    String WORKER_STEP_NAME = "workerStep";
    String MASTER_STEP_NAME = "masterStep";
    String WORKER_GROUP = "batch-workers";
    String KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
}
