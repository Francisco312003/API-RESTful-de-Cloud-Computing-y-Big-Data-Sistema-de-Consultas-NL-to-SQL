#  Cloud Computing & Big Data RESTful API: NL-to-SQL System

![System Architecture](./assets/Diagrama.png)
> *Modular architecture orchestrating Google Cloud Dataproc and Gemini for semantic data analysis.*

##  Overview

This project implements a **Cloud-Native architecture** designed to democratize access to Big Data Lakes. It eliminates the technical barrier of SQL/Python coding by allowing users to query massive datasets using **Natural Language**.

The system acts as an intelligent middleware that translates business questions (in Spanish/English) into optimized **SparkSQL** code, executing distributed processing on **Google Cloud Platform (GCP)** ephemeral clusters.

##  Architecture

The solution follows a **Decoupled Hybrid Architecture** composed of 4 logical layers:

1.  **Presentation Layer:** Stateless client for file ingestion and query input.
2.  **Orchestration Layer (Middleware):** A **Python (Flask)** backend that manages the data lifecycle, sanitization, and security policies.
3.  **Intelligence Layer:** Integration with **Google Gemini 1.5 API** using **Few-Shot Prompting** to infer schemas and handle domain-specific terminology without fine-tuning.
4.  **Data & Processing Layer:**
    * **Storage:** Google Cloud Storage (GCS) as a Data Lake.
    * **Compute:** Google Cloud Dataproc (Apache Spark) for distributed execution.

##  Key Features

* ** Domain Agnostic:** Tested successfully on heterogeneous domains (Retail & Sports) without retraining. It dynamically injects context to understand specific schemas.
* ** Semantic Firewall:** A deterministic security module based on **Regex** that blocks 100% of DDL/DML destructive commands (`DROP`, `DELETE`, `UPDATE`) and Prompt Injection attempts.
* ** Self-Healing Ingestion:** Automatically detects and fixes encoding issues (UTF-8 vs Latin-1) and delimiter errors in raw CSV files before processing.
* ** Serverless-like Scalability:** Orchestrates ephemeral Dataproc clusters to optimize cloud costs and resources.

##  Tech Stack

* **Language:** Python 3.9+
* **Framework:** Flask (REST API)
* **Big Data Engine:** Apache Spark (PySpark)
* **Cloud Platform:** Google Cloud Platform (GCP)
    * Cloud Storage (GCS)
    * Cloud Dataproc
* **Generative AI:** Google Gemini 1.5 API (`google-generativeai`)
* **Tools:** Docker, Git, Postman

## Installation & Setup

To run this project locally, you need to set up your own GCP credentials and configuration files.

1.  **Clone the repository:**
    ```bash
    git clone [https://github.com/tu-usuario/nl-to-sql-bigdata-gcp.git](https://github.com/tu-usuario/nl-to-sql-bigdata-gcp.git)
    cd nl-to-sql-bigdata-gcp
    pip install -r requirements.txt
    ```

2.  **Google Cloud Service Account:**
    * Go to **GCP Console > IAM & Admin > Service Accounts**.
    * Create a generic Service Account and assign the following roles: `Storage Admin`, `Dataproc Editor`, `Dataproc Worker`.
    * Download the JSON Key and rename it to **`credentials.json`**.
    * Place it in the root directory of the project.

3.  **Configuration File:**
    * Create a file named **`config.json`** in the root directory.
    * Use the following structure and replace with your own values:

    ```json
    {
      "project_id": "your-gcp-project-id",
      "region": "us-central1",
      "cluster_name": "your-spark-cluster",
      "bucket_name": "your-data-lake-bucket",
      "gemini_api_key": "YOUR_GOOGLE_AI_STUDIO_KEY"
    }
    ```

> **⚠️ IMPORTANT:** The files `credentials.json` and `config.json` are included in `.gitignore` to prevent sensitive data leakage. Do not commit them to GitHub.

##  How it Works

1.  **Ingestion:** The user uploads a CSV. The system hashes it (MD5) for deduplication and uploads it to GCS.
2.  **Translation:** The user asks: *"What is the average sales of liquor in Cuenca?"*.
3.  **Context Injection:** The middleware extracts a 3-row sample from the dataset and prompts Gemini 1.5 with the schema + sample + query.
4.  **Execution:** Gemini returns SparkSQL code. The middleware validates it (Regex) and submits a Job to Dataproc.
5.  **Result:** Spark processes the data in the cloud and returns the JSON result.

##  Example Results

| Domain | User Query (Input) | Generated SparkSQL (Output) |
| :--- | :--- | :--- |
| **Retail** | *"Compare sales of Cleaning vs Liquor in Quito and Guayaquil"* | `SELECT city, family, AVG(sales) FROM data WHERE family IN ('CLEANING', 'LIQUOR') GROUP BY city, family` |
| **Sports** | *"Who is the top scorer?"* | `SELECT Player, MAX(CAST(Goals AS INT)) FROM stats GROUP BY Player ORDER BY 2 DESC LIMIT 1` |

##  Academic Paper

This project is part of a research study on **"Sistema de Analítica Distribuida de Big Data mediante Interfaces de Lenguaje Natural e Inteligencia Artificial Generativa"**.
[Link to PDF: https://drive.google.com/file/d/1MEwNFlXNGZ0LOFd4S6Up2N72EafGsbjP/view?usp=sharing]

---
*Developed by Richard Padilla