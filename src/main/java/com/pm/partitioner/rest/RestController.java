package com.pm.partitioner.rest;


import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;

@Profile("master")
@org.springframework.web.bind.annotation.RestController
@RequestMapping("/batch")
public class RestController {

    private Logger logger = LoggerFactory.getLogger(RestController.class);

    private final JobOperator jobOperator;

    @Autowired
    @Qualifier("partitionJob")
    private Job partitionJob;

    public RestController(JobOperator jobOperator) {
        this.jobOperator = jobOperator;
    }

    @GetMapping("/launchJob/{runId}")
    public String launchJob(@PathVariable Long runId) throws Exception {
        JobParameters jobParameters = getJobParameters(runId);
        logger.info(" Launching job with parameters: {}", jobParameters);
        JobExecution executionId = jobOperator.start(partitionJob,jobParameters);
        return "Job launched with execution ID: " + executionId;
    }

    private static JobParameters getJobParameters(Long runId) {
        JobParameters jobParameters = new JobParametersBuilder()
                .addLong("run.id", runId)
                .toJobParameters();
        return jobParameters;
    }
}
