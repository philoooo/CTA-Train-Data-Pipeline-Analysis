### Building an AWS Data Pipeline for Chicago CTA Train Data
![CTA Clark/Lake Station](photo1.jpg)

**Project Overview** \
This project uses Amazon Web Services (AWS) to build an ETL pipeline to automate the collection and transformation of real-time train arrival predictions from the Chicago Transit Authority (CTA) Train Tracker API.

The pipeline collects arrival predictions from Clark/Lake station, which serves six CTA rail lines: Blue, Brown, Green, Orange, Pink, and Purple.

Using AWS Lambda and EventBridge Scheduler, the pipeline is designed to periodically retrieve train arrival data and store the raw JSON responses in an Amazon S3 bucket under the raw/ prefix. A second Lambda function will transform the raw data into Parquet format and store the processed files under the curated/ prefix. The curated data will then be available for querying and analysis using Amazon Athena.

The goal of this project is to build an automated, cloud-based data pipeline while using the collected data to explore Chicago train arrival patterns and delays across different rail lines.


**AWS Architecture** 
```mermaid
flowchart LR
    A["EventBridge Scheduler"] --> B["Collector Lambda"]
    C["CTA API"] --> B
    B --> D["S3: raw JSON"]
    D --> E["Transformer Lambda"]
    E --> F["S3: curated Parquet"]
    F --> G["Athena"]
```

**AWS Services & Tools** 
| Service/Tool | Role in the Project |
|---|---|
| **CTA Train Tracker API** | Supplies real-time estimated arrival times for Clark/Lake station. |
| Amazon EventBridge Scheduler | Triggers the collector Lambda function every 15 minutes. |
| **AWS IAM** | Provides execution roles for the Lambda functions to access the AWS resources. |
| AWS Lambda | Runs serverless Python code for collector and transformer functions. |
| **AWS Systems Manager: Parameter Store** | Stores the CTA API key, which the collector function retrieves decrypted. |
| **Amazon S3** | Stores raw JSON snapshots under `raw/`, transformed Parquet files under `curated/`, and Athena query results under `athena-results/` in S3 bucket. |
| **Amazon Athena** | Queries the transformed Parquet data using SQL. |
| **Python** | Implements API requests, response validation, data transformation, and S3 uploads. |
| **PyArrow** | Defines the curated data schema and writes Snappy-compressed Parquet files. |
| **VS Code** | Used to develop and edit the Python code. |
| **Power BI** | Visualize the collected data and analysis findings in a dashboard. |

**ETL Process** \
-- explain extraction, transformation, and loading \
**Data Analysis** \
-- my findings/queries and PowerBI dashboard 

