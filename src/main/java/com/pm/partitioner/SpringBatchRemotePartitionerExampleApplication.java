package com.pm.partitioner;

import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.configuration.annotation.EnableJdbcJobRepository;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.integration.config.EnableIntegration;

@SpringBootApplication
@EnableBatchProcessing
@EnableJdbcJobRepository
public class SpringBatchRemotePartitionerExampleApplication {

	public static void main(String[] args) {
		SpringApplication.run(SpringBatchRemotePartitionerExampleApplication.class, args);
	}

}
