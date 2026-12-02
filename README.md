### Building an AWS Data Pipeline for Chicago CTA Train Data
![CTA Clark/Lake Station](photo1.jpg)
**Project Overview** 

This project uses Amazon Web Services (AWS) to build an ETL pipeline to automate the collection and transformation of real-time train arrival predictions from the Chicago Transit Authority (CTA) Train Tracker API.

The pipeline collects arrival predictions from Clark/Lake station, which serves six CTA rail lines: Blue, Brown, Green, Orange, Pink, and Purple.

Using AWS Lambda and EventBridge Scheduler, the pipeline is designed to periodically retrieve train arrival data and store the raw JSON responses in an Amazon S3 bucket under the raw/ prefix. A second Lambda function will transform the raw data into Parquet format and store the processed files under the curated/ prefix. The curated data will then be available for querying and analysis using Amazon Athena.

The goal of this project is to build an automated, cloud-based data pipeline while using the collected data to explore Chicago train arrival patterns and delays across different rail lines.


**AWS Architecture** 

```mermaid
flowchart TD
    Scheduler["Amazon EventBridge Scheduler<br/>Every 15 minutes"]
    Collector["AWS Lambda<br/>cta-collector"]
    ParameterStore["SSM Parameter Store<br/>CTA API key"]
    API["CTA Train Tracker API<br/>Clark/Lake station"]
    Raw["Amazon S3<br/>raw/ — JSON snapshots"]
    Transformer["AWS Lambda<br/>cta-transformer"]
    Curated["Amazon S3<br/>curated/ — Parquet files"]
    Athena["Amazon Athena<br/>Queries curated data"]
    Results["Amazon S3<br/>athena/ — Query results"]
    Dashboard["Power BI Dashboard<br/>Planned"]

    Scheduler -->|Invokes| Collector
    Collector -->|Retrieves API key| ParameterStore
    Collector -->|Requests predictions| API
    API -->|Returns JSON| Collector
    Collector -->|Saves snapshot| Raw
    Raw -->|Object-created event| Transformer
    Transformer -->|Writes transformed data| Curated
    Athena -->|Reads| Curated
    Athena -->|Stores query results| Results
    Athena -.->|Analysis and visualization| Dashboard
```


-- diagram showing how data flows thru services
**AWS Services & Tools**
-- Lambda, S3, EventBridge, Athena, VS Code w/ python, etc., the API?
**ETL Process**
-- explain extraction, transformation, and loading
**Data Analysis**
-- my findings/queries and PowerBI dashboard

