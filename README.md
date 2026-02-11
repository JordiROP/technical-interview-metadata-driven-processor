# Spark Metadata-Driven ETL Engine 🚀

A generic, configuration-based ETL framework built with **Spark (Scala)** and orchestrated via **Databricks Workflows**. This engine eliminates the need for hard-coded data pipelines by using JSON metadata to drive data ingestion, validation, and transformation logic.



---

## 📌 Overview

Traditional ETL processes often require a new code deployment for every new data source. This project solves that by decoupling the **Business Logic** (defined in JSON) from the **Execution Engine** (Spark). 

The engine dynamically builds Spark execution plans at runtime based on a provided metadata file, handling high-volume data validation and splitting records into success (`STANDARD_OK`) and failure (`STANDARD_KO`) streams.

---

## 🛠 Tech Stack

* **Language:** Scala 2.12
* **Engine:** Apache Spark 3.x (Databricks Runtime)
* **Orchestration:** Databricks Workflows / Apache Airflow
* **Storage:** Delta Lake / DBFS / S3 / ADLS
* **Format:** JSON / Parquet / Delta

---

## 🏗 Key Components

### 1. Metadata-Driven Core
The engine parses a JSON configuration that defines the entire lifecycle of the data:
* **Sources:** Dynamic loading from multiple paths and formats.
* **Transformations:** A sequence of actions (validations, column additions, etc.).
* **Sinks:** Conditional writing based on data quality results.

### 2. Validation Engine
Unlike standard filters, this engine performs "Functional Validations":
* **Technical Check:** Null checks, empty strings, and type consistency.
* **Error Aggregation:** Instead of dropping rows, it collects all failed rules into an `arraycoderrorbyfield` column, allowing for easy debugging and data auditing.

### 3. Execution Pipeline (The DAG)
The process follows a strict 3-step lifecycle:
1.  **Stage:** Upload metadata and raw data to the storage layer.
2.  **Process:** Execute the Spark JAR/Notebook using the `SparkSubmitOperator` or Databricks Job API.
3.  **Deliver:** Move validated data to the "Gold" layer and discards to the "Dead Letter" path.

---

## 🚀 Usage Example

### Metadata Configuration (`config.json`)

```json
{
  "dataflows": [
    {
      "name": "person-ingestion",
      "transformations": [
        {
          "name": "field_validation",
          "type": "validate_fields",
          "params": {
            "validations": [
              { "field": "office", "validations": ["notEmpty"] },
              { "field": "age", "validations": ["notNull"] }
            ]
          }
        }
      ]
    }
  ]
}
```

### 📥 Raw Input
```json
{"name":"Xabier", "age":39,   "office":""}
{"name":"Miguel", "age":null, "office":"RIO"}
{"name":"Fran",   "age":31,   "office":"RIO"}
```

### ✅ STANDARD_OK
*Enriched with `dt` timestamp.*

```json
{"name":"Fran", "age":31, "office":"RIO", "dt":"2026-02-11 22:50:00"}
```

### ❌ STANDARD_KO
*Includes detailed error tracking.*

```json
{"name":"Xabier", "age":39, "office":"", "errors":[{"field":"office", "err":"EMPTY"}]}
{"name":"Miguel", "age":null, "office":"RIO", "errors":[{"field":"age", "err":"NULL"}]}
```
