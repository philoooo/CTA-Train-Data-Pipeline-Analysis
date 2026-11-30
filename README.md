### Building an AWS Data Pipeline for Chicago CTA Train Data
![CTA Clark/Lake Station](photo1.jpg)
**Project Overview** 

This project uses Amazon Web Services (AWS) to build an automated ETL pipeline to automate the collection and transformation of real-time train arrival predictions from the Chicago Transit Authority (CTA) Train Tracker API.

Using a Lambda function triggered by an EventBridge Scheduler, the pipeline retrieves train arrival data every 15 minutes and stores the raw JSON files in Amazon S3 object called raw/. Another Lambda function then transforms the data into Parquet format, and stores these processed files in another S3 object called curated/. The curated data can be queried using Amazon Athena.

The goal of this project is to build an automated, cloud-based data pipeline that collects, processes and analyzes public transportation data.



