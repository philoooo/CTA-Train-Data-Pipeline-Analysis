### Building an AWS Data Pipeline for Chicago CTA Train Data
![CTA Clark/Lake Station](photo1.jpg)

### **Project Overview** 
This project uses Amazon Web Services (AWS) to build an ETL pipeline to automate the collection and transformation of real-time train arrival predictions from the Chicago Transit Authority (CTA) Train Tracker API.

The pipeline collects arrival predictions from Clark/Lake station, which serves six CTA rail lines: Blue, Brown, Green, Orange, Pink, and Purple.

Using AWS Lambda and EventBridge Scheduler, the pipeline is designed to periodically retrieve train arrival data and store the raw JSON responses in an Amazon S3 bucket under the raw/ prefix. A second Lambda function will transform the raw data into Parquet format and store the processed files under the curated/ prefix. The curated data will then be available for querying and analysis using Amazon Athena.

The goal of this project is to build an automated, cloud-based data pipeline while using the collected data to explore Chicago train arrival patterns and delays across different rail lines.


### **AWS Architecture** 
```mermaid
flowchart LR
    A["EventBridge Scheduler"] --> B["Collector Lambda"]
    C["CTA API"] --> B
    B --> D["S3: raw JSON"]
    D --> E["Transformer Lambda"]
    E --> F["S3: curated Parquet"]
    F --> G["Athena"]
```

### **AWS Services & Tools** 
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

### **ETL Process** 
**1. Extract** \
The first step of the ETL data processing method is Extract. In this case, raw data from the CTA Train Tracker API will be collected.

The extraction workflow starts with EventBridge Scheduler, which is configured to invoke the `cta-collector` Lambda function every 15 minutes during the scheduled window.

![Lambda Overview Diagram](photo2.png)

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
Next, the collector defines the parameters for the API request. It specifies which API key is making the request, which station to retrieve predictions for, and to return the response in JSON format.
``` python
# Build and send the CTA request.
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
The collector sends the request and reads the response. The returned JSON is parsed into a Python object called `data`. 
``` python
with urlopen(request_url, timeout=15) as response:
    data = json.load(response)
```
The collector adds metadata to identify each snapshot and record when it was collected.
- `collection_id` metadata is a UUID-based identifier for the collection. 
- `retrieved_at` metadata is a UTC timestamp recorded responses is read. 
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
To complete the collection stage, the collector saves the snapshot to the `cta-pipeline-project` S3 bucket under the `raw/` prefix. The `collection_id` is used as the filename. \
`json.dumps()` converts the snapshot into formatted JSON text. `.encode("utf-8")` encodes...into UTF-8 bytes.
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

** 2. Transform** \
The second step of the ETL data processing method is Transform. In this case, raw JSON data will be converted into a structured Parquet format.

The transformer workflow starts with a S3 event trigger. When the collector uploads a new snapshot under the S3 `raw/` prefix with a `.json` suffix, an `ObjectCreated` event triggers the `cta-transformer`.

![Lambda Overview Diagram](photo4.png)

The transformer uses the bucket name and the object key provided by the S3 event to read the uploaded snapshot. Then, the downloaded bytes are decoded into text and parsed into a Python object named `snapshot`. This allows the individual fields to be processed.
``` python
response = s3.get_object(Bucket=bucket, Key=raw_key)

with response["Body"] as body:
    snapshot = json.loads(body.read().decode("utf-8"))
```
The transformer will then extract the prediction list. The predictions are nested inside the snapshot under `eta`. The function processes each prediction and adds the transformed values to `rows`. This creates a data table with one row per prediction.
``` python
ctatt = snapshot["response"]["ctatt"]
arrivals = ctatt.get("eta") or []
rows = []
```





















