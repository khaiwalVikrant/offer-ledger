package com.offerledger.worker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class IngestionWorkerApplication
{
    static void main(String[] args)
    {
        SpringApplication.run(IngestionWorkerApplication.class, args);
    }
}
