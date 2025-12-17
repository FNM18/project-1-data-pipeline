 docker run --rm `
>>   -v "${PWD}\data:/data" `
>>   -v "${PWD}\spark_jobs:/app/spark_jobs" `
>>   apache/spark:3.5.0 ` 
>>   spark-submit /app/spark_jobs/ingest.py