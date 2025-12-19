# Scalable PySpark Data Pipeline with Docker & S3

This project implements a **modular, containerized data pipeline** using **PySpark**, **Docker**, and **Amazon S3**, designed to reflect real-world data engineering and ML preprocessing workflows.

The pipeline follows a **multi-stage architecture** (ingest → transform → feature engineering), where each stage runs in its own Docker container and is orchestrated from the host machine.

---

## 🏗️ Architecture Overview
```
Raw CSV
↓
[ Ingest Stage ]
↓
Raw Parquet
↓
[ Transform Stage ]
↓
Processed Parquet
↓
[ Feature Stage ]
↓
Rolling Features + Aggregated Features
↓
Amazon S3 (s3a://)
```


### Key Design Principles
- Separation of concerns: each stage is isolated in its own Spark job
- Containerized execution for reproducibility
- Environment-variable-based configuration
- Cloud-compatible storage (local filesystem or S3)

---

## 📂 Project Structure
```
.
├── docker/
│ ├── Dockerfile.ingest
│ ├── Dockerfile.transform
│ └── Dockerfile.features
│
├── spark_jobs/
│ ├── ingest.py
│ ├── transform.py
│ ├── features.py
│ └── utils.py
│
├── data/
│ ├── raw_csv/
│ ├── raw_parquet/
│ ├── processed/
│ └── features/
│
├── orchestration/
│ ├── pipeline.py
│
└── README.md
```
---

## ⚙️ Pipeline Stages

### 1️⃣ Ingest
- Reads raw CSV sensor data
- Writes Parquet files to the raw zone
- Enforces schema and basic validation

### 2️⃣ Transform
- Reads raw Parquet data
- Cleans, filters, and standardizes data
- Writes Parquet to the processed zone

### 3️⃣ Feature Engineering
- Computes rolling window statistics
- Computes aggregated metrics
- Writes features to local storage or Amazon S3

---

## 🐳 Docker-Based Execution

Each pipeline stage runs in its own Docker container built on **Apache Spark 3.5.0**.

The containers:
- Include Python dependencies
- Are Spark-ready
- Support both local and cloud storage backends

---

## 🚀 Running the Pipeline

### 1️⃣ Build Docker Images

```bash
docker build -t spark-ingest -f docker/Dockerfile.ingest .
docker build -t spark-transform -f docker/Dockerfile.transform .
docker build -t spark-features -f docker/Dockerfile.features .
```
### 2️⃣ Run the Pipeline
```
python pipeline.py
```

☁️ Amazon S3 Integration

The feature stage supports writing output directly to S3 using s3a://.

Required Environment Variables:
* AWS_ACCESS_KEY_ID
* AWS_SECRET_ACCESS_KEY
* AWS_DEFAULT_REGION

Example S3 Output Path:
* s3a://my-company-data-pipeline/processed/


Spark automatically picks up AWS credentials from environment variables.


🔍 Verifying S3 Output:
* aws s3 ls s3://my-company-data-pipeline/ --recursive

🧠 Technologies Used

* PySpark 3.5
* Apache Spark
* Docker
* Amazon S3
* Python
* AWS SDK 
