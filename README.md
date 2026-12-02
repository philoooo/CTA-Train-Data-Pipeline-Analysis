### Building an AWS Data Pipeline for Chicago CTA Train Data
![CTA Clark/Lake Station](photo1.jpg)
**Project Overview** 

This project uses Amazon Web Services (AWS) to build an ETL pipeline to automate the collection and transformation of real-time train arrival predictions from the Chicago Transit Authority (CTA) Train Tracker API.

The pipeline collects arrival predictions from Clark/Lake station, which serves six CTA rail lines: Blue, Brown, Green, Orange, Pink, and Purple.

Using AWS Lambda and EventBridge Scheduler, the pipeline is designed to periodically retrieve train arrival data and store the raw JSON responses in an Amazon S3 bucket under the raw/ prefix. A second Lambda function will transform the raw data into Parquet format and store the processed files under the curated/ prefix. The curated data will then be available for querying and analysis using Amazon Athena.

The goal of this project is to build an automated, cloud-based data pipeline while using the collected data to explore Chicago train arrival patterns and delays across different rail lines.


**AWS Architecture** 

```text
EventBridge Scheduler + CTA Train Tracker API
                       |
                Collector Lambda
                       |
                 S3 — raw JSON
                       |
               Transformer Lambda
                       |
              S3 — curated Parquet
                       |
                 Amazon Athena
```

```mermaid
flowchart LR
    A["EventBridge Scheduler"] --> B["Collector Lambda"]
    C["CTA API"] --> B
    B --> D["S3: raw JSON"]
    D --> E["Transformer Lambda"]
    E --> F["S3: curated Parquet"]
    F --> G["Athena"]
```


-- diagram showing how data flows thru services
**AWS Services & Tools**
-- Lambda, S3, EventBridge, Athena, VS Code w/ python, etc., the API?
**ETL Process**
-- explain extraction, transformation, and loading
**Data Analysis**
-- my findings/queries and PowerBI dashboard

