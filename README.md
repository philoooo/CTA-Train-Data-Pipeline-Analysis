# Building an AWS Data Pipeline for Chicago CTA Train Data
![CTA Clark/Lake Station](photo1.jpg)

## **Project Overview** 
This project uses Amazon Web Services (AWS) to build an ETL pipeline to automate the collection and transformation of arrival predictions for six rail lines serving Clark/Lake from the Chicago Transit Authority (CTA) Train Tracker API.

The pipeline collects arrival predictions from Clark/Lake station, which serves six CTA rail lines: Blue, Brown, Green, Orange, Pink, and Purple.

EventBridge Scheduler invokes a collector Lambda function every 15 minutes during the configured collection window. The collector retrieves CTA arrival predictions and stores JSON snapshots under the S3 raw/ prefix. A second Lambda function transforms the snapshots into Parquet files under curated/. Amazon Athena queries the curated dataset using SQL.

The goal of this project is to build an automated, cloud-based data pipeline and use the collected snapshots to explore predicted wait times, arrival prediction patterns, and CTA-reported delay flags across different rail lines.


## **AWS Architecture** 
```mermaid
flowchart LR
    A["EventBridge Scheduler"] --> B["Collector Lambda"]
    C["CTA API"] --> B
    B --> D["S3: raw JSON"]
    D --> E["Transformer Lambda"]
    E --> F["S3: curated Parquet"]
    F --> G["Athena"]
```

## **AWS Services & Tools** 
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

## **ETL Process** 
### 1. Extract: Collect CTA Arrival Predictions

The first step of the ETL data processing method is Extract. In this case, raw data from the CTA Train Tracker API will be collected.

#### 1.1 Schedule Data Collection
The extraction workflow starts with EventBridge Scheduler, which is configured to invoke the `cta-collector` Lambda function every 15 minutes during the scheduled window.

![Lambda Overview Diagram](photo2.png)

#### 1.2 Retrieve the API Key Securely 
The first operation is for the collector to retrieve the API key in the Parameter Store. I stored the CTA API key in AWS Systems Manager as a `SecureString` parameter named /cta/api-key.

![AWS Systems Manager Parameter Store](photo3.png)

The collector retrieves the parameter with decryption enabled and extracts its value.
``` python
# Retrieve the API key without printing it.
parameter = ssm.get_parameter(
    Name="/cta/api-key",
    WithDecryption=True
)
api_key = parameter["Parameter"]["Value"].strip()
```

#### 1.3 Configure the API Request
Next, the collector defines the parameters for the API request. It specifies which API key is making the request, which station to retrieve predictions for, and to return the response in JSON format.
``` python
# Define the CTA request parameters.
params = {
    "key": api_key,
    "mapid": STATION_ID,
    "outputType": "JSON"
}
```
The collector then builds the request URL by combining the API endpoint with the parameters.
``` python
request_url = f"{API_URL}?{urlencode(params)}"
```
#### 1.4 Send the Request and Parse the Response
The collector sends the request and reads the response. The returned JSON is parsed into a Python object called `data`. 
``` python
with urlopen(request_url, timeout=15) as response:
    data = json.load(response)
```

#### 1.5 Add Snapshot Metadata
The collector adds metadata to identify each snapshot and record when it was collected.
- `collection_id` metadata is a UUID-based identifier for the collection. 
- `retrieved_at` metadata is a UTC timestamp recorded after the API response is read. 
- `station_id` metadata is the station requested.
- `response` is the original parsed CTA data.
``` python
# Preserve the response and collection metadata.
collection_id = uuid4().hex
retrieved_at = datetime.now(timezone.utc).isoformat(
    timespec="seconds"
)
snapshot = {
    "collection_id": collection_id,
    "retrieved_at": retrieved_at,
    "station_id": STATION_ID,
    "response": data
}
```

#### 1.6 Save the Raw Snapshot to S3
To complete the collection stage, the collector saves the snapshot to the `cta-pipeline-project` S3 bucket under the `raw/` prefix. The `collection_id` is used as the filename. \
`json.dumps()` converts the snapshot into formatted JSON text. `.encode("utf-8")` converts the JSON text into UTF-8 bytes for upload.

``` python
object_key = f"raw/{collection_id}.json"

# Write JSON directly to S3. 
s3.put_object( 
    Bucket=BUCKET_NAME,
    Key=object_key,
    Body=json.dumps(snapshot, indent=2).encode("utf-8"),
    ContentType="application/json"
)
```

### 2. Transform: Convert JSON Snapshots to Parquet
The second step of the ETL data processing method is Transform. In this case, raw JSON data will be converted into a structured Parquet format.

#### 2.1 Trigger Data Transformation
The transformer workflow starts with an S3 event trigger. When the collector uploads a new snapshot under the S3 `raw/` prefix with a `.json` suffix, an `ObjectCreated` event triggers the `cta-transformer`.

![Lambda Overview Diagram](photo4.png)

#### 2.2 Read the Raw Snapshot
The transformer uses the bucket name and the object key provided by the S3 event to read the uploaded snapshot. Then, the downloaded bytes are decoded into text and parsed into a Python object named `snapshot`. This allows the individual fields to be processed.
``` python
response = s3.get_object(Bucket=bucket, Key=raw_key)

with response["Body"] as body:
    snapshot = json.loads(body.read().decode("utf-8"))
```

#### 2.3 Extract and Transform Arrival Records
The following snippets show the processing logic inside transform_snapshot(), which returns the completed list of arrival records. The transformer extracts the prediction list from `snapshot["response"]["ctatt"]["eta"]` and initializes an empty list named rows to hold the transformed records.
``` python
ctatt = snapshot["response"]["ctatt"]
arrivals = ctatt.get("eta") or []
rows = []
```
The collector stores its retrieval timestamp as a UTC-formatted string. The transformer parses this string into a datetime object before calculating predicted wait times.

A helper function converts the CTA prediction timestamps from Chicago local time to UTC.
``` python
CHICAGO_TIME = ZoneInfo("America/Chicago")

retrieved_at = datetime.fromisoformat(snapshot["retrieved_at"])
retrieved_at = retrieved_at.astimezone(timezone.utc)

def cta_timestamp_to_utc(value):
    timestamp = datetime.fromisoformat(value)

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=CHICAGO_TIME)

    return timestamp.astimezone(timezone.utc)
```
The transformer then loops through the predictions. For each prediction, it:

- Converts the prediction-generation and predicted-arrival timestamps to UTC.
- Calculates `minutes_until_arrival` by subtracting the collection time from the predicted arrival time.
- Appends one structured record to rows, using descriptive field names and retaining the collection metadata. \
For example, if a snapshot was collected at 11:00 and the predicted arrival was 11:04, the calculated predicted wait time would be 4 minutes.
``` python
for train in arrivals:
    prediction_generated_at = cta_timestamp_to_utc(train["prdt"])
    predicted_arrival_at = cta_timestamp_to_utc(train["arrT"])

    minutes_until_arrival = (
        predicted_arrival_at - retrieved_at
    ).total_seconds() / 60

    rows.append({
        "collection_id": str(snapshot["collection_id"]),
        "retrieved_at": retrieved_at,
        "station_id": str(snapshot["station_id"]),
        "stop_id": str(train["stpId"]),
        "station_name": train["staNm"],
        "route": train["rt"],
        "destination": train["destNm"],
        "run_number": str(train["rn"]),
        "prediction_generated_at": prediction_generated_at,
        "predicted_arrival_at": predicted_arrival_at,
        "minutes_until_arrival": round(minutes_until_arrival, 2),
        "is_approaching": train["isApp"] == "1",
        "is_delayed": train["isDly"] == "1",
        "is_scheduled": train["isSch"] == "1",
    })

return rows
```

#### 2.4 Define the Curated Data Schema
The transformer converts the rows into a PyArrow table using the predefined schema `SCHEMA`. The schema will act as a blueprint for the table. It specifies each column's name and the data type it should hold. PyArrow provides table structures for organization before writing data to a storage format.
``` python
SCHEMA = pa.schema([
    ("collection_id", pa.string()),
    ("retrieved_at", pa.timestamp("ms", tz="UTC")),
    ("station_id", pa.string()),
    ("stop_id", pa.string()),
    ("station_name", pa.string()),
    ("route", pa.string()),
    ("destination", pa.string()),
    ("run_number", pa.string()),
    ("prediction_generated_at", pa.timestamp("ms", tz="UTC")),
    ("predicted_arrival_at", pa.timestamp("ms", tz="UTC")),
    ("minutes_until_arrival", pa.float64()),
    ("is_approaching", pa.bool_()),
    ("is_delayed", pa.bool_()),
    ("is_scheduled", pa.bool_()),
])

rows = transform_snapshot(snapshot)
table = pa.Table.from_pylist(rows, schema=SCHEMA)
```

#### 2.5 Write Snappy-Compressed Parquet Files
Finally, PyArrow writes the table as Snappy-compressed Parquet into an in-memory buffer. `pq.write_table` converts the PyArrow table to Parquet using Snappy compression. `parquet_bytes` contains the resulting file contents, ready for the S3 upload in the Load stage.
``` python
buffer = pa.BufferOutputStream()
pq.write_table(table, buffer, compression="snappy")
parquet_bytes = buffer.getvalue().to_pybytes()
```
### 3. Load: Store Curated Dataset in S3
The third and final step of the ETL processing method is Load. After converting the prediction data into Parquet, `cta-transformer` uploads the processed file to the S3 `curated/` prefix. The Athena table will reference this location so the data can be queried using SQL.

#### 3.1 Save Parquet Files to the Curated Prefix
The transformer creates the output key by replacing the `raw/` prefix with `curated/` and changing `.json` extension to `.parquet`.

``` python
# Preserve the path beneath raw/, changing only the extension.
curated_key = "curated/" + raw_key[len("raw/"):-5] + ".parquet"
```
For example:
``` text
Input:
raw/414ede0e03e7497fb5d0e146c8e8a5d0.json

Output:
curated/414ede0e03e7497fb5d0e146c8e8a5d0.parquet
```
By keeping the same file name, it makes it easy to match a processed file to its original snapshot. 

#### 3.2 Upload the Parquet File to S3
The transformer uploads the Parquet bytes created during the transformation to the same S3 bucket, using the new output key.

``` python
s3.put_object(
    Bucket=bucket,
    Key=curated_key,
    Body=parquet_bytes,
    ContentType="application/octet-stream",
)
```

The arguments specify:

- `Bucket`: the destination S3 bucket, `cta-pipeline-project`.
- `Key`: the processed file's name under `curated/`.
- `Body`: the contents of the Parquet file.
- `ContentType`: labels the contents as binary data. It does not convert
  the data; PyArrow already performed that conversion.

The original JSON remains under `raw/`, while the processed Parquet file is stored separately under `curated/`.

#### 3.3 Record the Processing Batch
After uploading the file, the transformer records the input key, output key, and number of rows written.

```
result = {
    "raw_key": raw_key,
    "curated_key": curated_key,
    "rows_written": len(rows),
}

print(json.dumps(result))
results.append(result)
```
This summary helps verify that a snapshot was processed successfully. It is logged separately and isn't added to the Parquet dataset.

#### 3.4 Configure Athena Results Location

In the Athena Query settings, I configured the Query results location as:
``` text
s3://cta-pipeline-project/athena-results/
```

This location stores the output of the SQL queries and is separate from the Parquet dataset under `curated/`.

#### 3.5 Configure the Dataset for Athena
I then ran this code in the Athena query editor to create the `train_arrivals` table in the `cta-pipeline` database.

``` sql
CREATE SCHEMA IF NOT EXISTS cta_pipeline;

CREATE EXTERNAL TABLE IF NOT EXISTS cta_pipeline.train_arrivals (
    collection_id STRING,
    retrieved_at TIMESTAMP,
    station_id STRING,
    stop_id STRING,
    station_name STRING,
    route STRING,
    destination STRING,
    run_number STRING,
    prediction_generated_at TIMESTAMP,
    predicted_arrival_at TIMESTAMP,
    minutes_until_arrival DOUBLE,
    is_approaching BOOLEAN,
    is_delayed BOOLEAN,
    is_scheduled BOOLEAN
)
STORED AS PARQUET
LOCATION 's3://cta-pipeline-project/curated/';
```

The column definitions in the table match the fields produced by the transformer function. `STORED AS PARQUET` specifies the file format, and `LOCATION` points Athena to the processed files under the S3 `curated/` prefix.

The data remains in S3. The table definition provides the structure Athena needs to query those files using SQL.


## Data Analysis with Amazon Athena
Amazon Athena was used to query the transformed Parquet files stored in the `curated/` prefix in Amazon S3. The following queries explore average predicted wait times and CTA-reported delay flags across the six rail lines serving Clark/Lake station.
### Predicted Wait Times by Rail Line
Clark/Lake Station is the focus on this analysis because it serves six CTA rail lines: Blue, Brown, Green, Orange, Purple and Pink. Since multiple lines stop at the same station, I wanted to compare their average predicted wait times and find out which line has the longest wait.

``` sql
SELECT  route, ROUND(AVG(minutes_until_arrival),2) AS avg_wait_time
FROM cta_pipeline.train_arrivals
GROUP BY route
ORDER BY avg_wait_time DESC
```
| Route | Average Predicted Wait Time (Minutes) |
|---|---:|
| Purple | 20.49 |
| Brown | 19.96 |
| Blue | 17.09 |
| Orange | 13.22 |
| Green | 12.59 |
| Pink | 11.66 |

The Purple Line had the longest average predicted wait time at 20.49 minutes, followed closely by the Brown Line at 19.96 minutes. The Pink Line had the shortest average at 11.66 minutes, which was 8.83 minutes less than the Purple Line.

The Blue Line averaged 17.09 minutes, while the Orange and Green lines averaged 13.22 and 12.59 minutes, respectively.

These results represent the average time until arrival across all predictions captured in the collected snapshots.

![Average Wait Time by Rail Line](AvgWaitTimeGraph.png)

### Average Wait Time (Minutes) By Time of Day
Next, I wanted to explore how average predicted wait times vary throughout the day. I grouped the arrival predictions into four time periods to compare wait times across each rail line:

- Morning (6:00 AM–11:59 AM)
- Afternoon (12:00 PM–5:59 PM)
- Evening (6:00 PM–11:59 PM)
- Night (12:00 AM–5:59 AM)
  
``` sql
WITH local_times AS (
    SELECT
        route,
        minutes_until_arrival,
        HOUR(
            at_timezone(
                with_timezone(retrieved_at, 'UTC'),
                'America/Chicago'
            )
        ) AS chicago_hour
    FROM cta_pipeline.train_arrivals
)
SELECT
    route,
    ROUND(
        AVG(minutes_until_arrival)
        FILTER (WHERE chicago_hour >= 6 AND chicago_hour < 12),
        2
    ) AS morning,
    ROUND(
        AVG(minutes_until_arrival)
        FILTER (WHERE chicago_hour >= 12 AND chicago_hour < 18),
        2
    ) AS afternoon,
    ROUND(
        AVG(minutes_until_arrival)
        FILTER (WHERE chicago_hour >= 18 AND chicago_hour < 24),
        2
    ) AS evening,
    ROUND(
        AVG(minutes_until_arrival)
        FILTER (WHERE chicago_hour >= 0 AND chicago_hour < 6),
        2
    ) AS night
FROM local_times
GROUP BY route
ORDER BY route;
```

| Route | Morning | Afternoon | Evening | Night |
|---|---:|---:|---:|---:|
| Blue | 16.53 | 16.78 | 17.26 | 18.41 |
| Brown | 19.53 | 20.46 | 19.85 | 20.00 |
| Green | 11.87 | 12.36 | 13.03 | 13.91 |
| Orange | 13.84 | 13.30 | 11.63 | 14.77 |
| Purple | 20.23 | 20.48 | 19.61 | 26.12 |
| Pink | 11.62 | 11.55 | 11.66 | 12.00 |

The Purple Line had the largest difference in average wait times throughout the day, reaching 26.12 minutes during nighttime hours. The Blue and Green lines also showed increasing average wait times as the day progressed. The Blue Line increased from 16.53 minutes in the morning to 18.41 minutes at night, while the Green Line increased from 11.87 to 13.91 minutes.

The Brown and Pink lines had relatively consistent average wait times throughout the day, with differences of only 0.93 and 0.45 minutes between their highest and lowest averages.

Overall, five of the six lines had their longest average wait times during nighttime hours. The Brown Line was the exception, with its longest average occurring in the afternoon at 20.46 minutes. The Orange and Purple lines had their shortest averages in the evening, while the Brown, Blue, and Green lines had their shortest averages in the morning. The Pink Line had its shortest average in the afternoon at 11.55 minutes.

![Average Wait Time by Time of Day](AvgWaitTimebyTOD.png)

### CTA-Reported Delay Flags by Rail Line
To explore reported delays at Clark/Lake station, I calculated the percentage of collected arrival predictions that CTA flagged as delayed for each rail line. Using percentages instead of raw counts makes it easier to compare the lines, since the number of predictions collected varies between routes.

``` sql
SELECT route, COUNT(*) AS total_predictions, COUNT_IF(is_delayed) AS delays, ROUND(100.0 * COUNT_IF(is_delayed) / COUNT(*),2)  AS delayed_percentage FROM cta_pipeline.train_arrivals
GROUP BY route
```
| Route | Total Predictions | Delayed Predictions | Delayed Percentage |
|---|---:|---:|---:|
| Purple | 350 | 2 | 0.57% |
| Brown | 1,479 | 3 | 0.20% |
| Blue | 3,338 | 48 | 1.44% |
| Green | 1,952 | 3 | 0.15% |
| Orange | 1,019 | 7 | 0.69% |
| Pink | 764 | 1 | 0.13% |

The Blue Line had the highest percentage of delayed predictions at 1.44%, with 48 flagged predictions out of 3,338. The Orange Line followed at 0.69%, while the Purple Line had 0.57%.

The Brown, Green, and Pink lines each had delayed-prediction percentages below 0.21%, with the Pink Line recording the lowest at 0.13%.

Overall, the Blue Line stood out with a noticeably higher percentage of delayed predictions than the other five lines.

![Percentage of Train Delays](PercentTrainDelays.png)

## Limitations
The analysis focuses only on arrival predictions collected at Clark/Lake station and does not represent delays across the entire CTA rail system.

The CTA Train Tracker API provides predicted arrival times rather than confirmed actual arrival times. As a result, the analysis reflects reported predictions and delay indicators, not independently verified train delays.

The findings are based on the data collected during the project period. A longer collection period would provide a more representative view of arrival and delay patterns.

Arrival predictions can change over time, so repeating API collections every 15 minutes may capture the same train more than once. This should be considered when interpreting prediction counts and delay percentages.

## Conclusion
This project provided hands-on experience building an end-to-end ETL pipeline using AWS to collect, store, and transform real-time train arrival predictions from the CTA Train Tracker API. Using services such as AWS Lambda, EventBridge Scheduler, Amazon S3, and Athena, I built a cloud-based workflow for processing and analyzing public transportation data.

Through the analysis, I found differences in average predicted wait times and delayed-prediction percentages across the six CTA rail lines serving Clark/Lake station. The Purple Line had the longest overall average predicted wait time, while the Blue Line had the highest percentage of delayed predictions.

Some possible improvements include expanding data collection to additional CTA stations, collecting data over a longer period to identify seasonal and long-term trends, and incorporating additional data sources to compare predicted arrival times with actual train arrival times.

Overall, this project strengthened my experience working with AWS services, Python, SQL, ETL processes, and data visualization while demonstrating how cloud-based data pipelines can be used to analyze real-world transportation data.


Thank you for reading.
