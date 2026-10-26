# insurance-sales-delta-etl
Automated Multi-Source Incremental ETL Pipeline &amp; Delta Lakehouse for Insurance Sales Operations (s3,Databricks, PySpark, Auto Loader &amp; Delta Lake)

**1.Executive Summary & Business Context**

This project implements an **end-to-end multi-source incremental insurance sales analytics pipeline on Databricks** using the **Medallion Architecture (Bronze --> Silver --> Gold)**. It simulates a Tier-1 financial institution (mimicking **ICICI Insurance**) by ingesting daily transaction data from three disparate sales channels: **Bancassurance** (CSV files via SFTP), **Agency Portal** (CSV files), and **Web Aggregators** (multiline JSON payloads).

The system automates incremental data ingestion using **Databricks Auto Loader** (cloudFiles), performs data quality circuit-breaking and semi-structured schema flattening, and delivers a unified, conformed Gold table (workspace.project.gold_premium) powering an **AI/BI Lakeview Dashboard** for executive sales insights.

**2.Architecture & Tech Stack**

<img width="1263" height="378" alt="image" src="https://github.com/user-attachments/assets/b47c390f-6928-4a3d-bc6d-a24fe537acec" />

**3.Detailed Data Flow & Pipeline Implementation**

**3.1 Bronze Layer (bronze_layer.ipynb) — Raw Ingestion & Lineage**
**Objective:** Ingress raw, immutable source files from S3-backed volumes into Delta tables with exact fidelity.

**Mechanism:**

Utilizes **Auto Loader** (format("cloudFiles")) to continuously monitor source directories without manual file tracking.
Configured with cloudFiles.schemaEvolutionMode = "addNewColumns" and mergeSchema = true to handle unannounced schema drifts.
Captures metadata (_metadata.file_name as source_file_name) and appends an ingestion_at timestamp for strict data lineage.
Uses .trigger(availableNow=True) to process all pending batch files in a micro-batch streaming pattern.

**Outputs:**
workspace.project.bronze_bancassurance
workspace.project.bronze_web_aggregater
workspace.project.bronze_agency_portal

**3.2 Silver Layer (silver layer.ipynb) — Cleansing, Flattening & Quality Gating**

**Objective:** Cleanse, deduplicate, normalize, flatten semi-structured structures, and apply data quality checks.

**Key Technical Highlights:**

**String Normalization & Type Casting:** Applied trim(), upper(), regexp_replace(), and safe casting (try_cast()) to map string fields into strict decimal (decimal(20,2)), date, and timestamp types.

**Semi-Structured JSON Flattening:** Because web aggregator data arrived as multiline JSON strings rather than native struct types, native Databricks functions parse_json() (converting to VARIANT) and variant_get() with JSONPath expressions (e.g., $.policy_number, $.premium.base_amount) were used to extract nested customer, policy, and channel metadata efficiently without custom UDF overhead.

**Automated Data Quality Circuit Breaker (premium_checkpoint):** Evaluated row-level financial math to ensure GST was correctly calculated (18% of base premium). Tagged rows as:

"P" (Pass: Valid GST calculation)
"G" (GST mismatch)
"C" / "TP" (invalid amounts or total premium mismatch)

**Outputs:** Conformed Silver tables (silver_bancassurance, silver_agency_portal, silver_web_aggregator) with isolated stateful checkpoints.

**3.3 Gold Layer (gold layer.ipynb) — Unification & Standardization**

**Objective:** Curate an analytics-ready, unified dataset by filtering out invalid rows and harmonizing schemas across disparate channels.

**Key Technical Highlights:**

**Quality Filtering:** Filtered incoming streams to retain strictly validated rows (premium_checkpoint == "P").

**Policy ID Mapping:** Standardized disparate channel product codes (e.g., parsing agency policy numbers using split(policy_number, "-")) into unified ICICI-prefixed master product IDs (ICICI-MOTOR-GENERAL, ICICI-TERM-LIFE, ICICI-HEALTH-GENERAL, ICICI-TRAVEL-GLOBAL).

**Schema-Aligned Union:** Combined all three channels into a uniform schema via unionByName(), appending an insurance_platform metadata flag.

**Target Table Write:** Loaded data into workspace.project.gold_premium (total 290 conformed rows) using micro-batch append streaming

**4. Orchestration & Job Management**
The pipeline is orchestrated via Databricks Workflows

**Sequential Task DAG:** bronze --> silver --> gold with strict ALL_SUCCESS dependencies.

**Triggers:** Configured with a daily cron schedule (21 0 2 * * ? / 2:00 AM IST) alongside automated table-update triggers that fire downstream tasks as soon as upstream tables refresh.

**Reliability:** Built with max-concurrent run control, execution queues, and automated failure email notifications.

**5. Key Engineering Challenges & Solutions**

**Heterogeneous Data Formats:** Handled structured CSVs alongside multiline nested JSON files by configuring dedicated Auto Loader parameters per source channel.

**Nested Semi-Structured JSON Extraction:** Overcame the limitation of JSON string payloads by leveraging Databricks-native parse_json() and variant_get() to perform safe, high-performance schema extraction without custom UDF overhead.

**Data Quality Assurance:** Implemented programmatic circuit-breakers (premium_checkpoint) to catch calculation anomalies and tax discrepancies upstream, ensuring only clean data entered executive reporting layers.

**Stateful Incremental Processing:** Avoided full table scans by combining structured streaming with stateful checkpoint directories (/Volumes/workspace/project/) and .trigger(availableNow=True) batch semantics.


**Directory & Folder Structure**

/project/                        ← Home directory (Project Root)

├── bronze_layer.ipynb         ← Bronze layer notebook (Auto Loader ingestion)

├── silver layer.ipynb         ← Silver layer notebook (Cleansing & JSON flattening)

├── gold layer.ipynb           ← Gold layer notebook (Unification & standardization)

└── Insurance Premium Analytics  ← AI/BI Lakeview dashboard definition

**Unity Catalog & Managed Tables**
All tables are organized under the Unity Catalog namespace: workspace.project (Catalog: workspace, Schema: project). The project contains 7 managed Delta tables across the Medallion architecture:

├── bronze_bancassurance

├── bronze_web_aggregater

├── bronze_agency_portal

├── silver_bancassurance

├── silver_web_aggregato

├── silver_agency_portal

└── gold_premium  

**Volumes & Storage Locations Details**
Data persistence, source files, and streaming checkpoints are handled using Databricks Unity Catalog Volumes backed by cloud object storage (s3://...):

**Base Volume Path:**
/Volumes/workspace/project/

****Detailed Volume Sub-Directories:**

**1.Source Data Location (s3volume/):****
Stores incoming files simulating external S3-backed data feeds

/Volumes/workspace/project/s3volume/

├── bancassurance/year=2026/month=10/day=01                   ← Raw source CSV files [bank SFTP]

├── insurance-web-aggregators/year=2026/month=10/day-01       ← Raw multiline JSON files [policy bazar, acko, etc..]

└── insurance-agency-portal/year=2016/month=10/day=01         ← Raw source CSV files [agnecy portal]

**2.Auto Loader Checkpoints (checkpoints/):**
Tracks ingestion offsets and schema locations for Auto Loader (cloudFiles)

/Volumes/workspace/project/checkpoints/

├── bancassurance-schema/ & bancassurance-data/

├── insurance-web-aggregators-schema/ & insurance-web-aggregators-data/

└── insurance-agency-portal-schema/ & insurance-agency-portal-data/

**3.Silver Layer Streaming Checkpoints (silver-checkpoint/):**
Manages stateful stream processing for each conformed silver table source

/Volumes/workspace/project/silver-checkpoint/

├── silver-bankdata/                 ← Bancassurance silver stream offset state

├── silver-webdata/                  ← Web aggregator silver stream offset state

└── silver-agency/                   ← Agency portal silver stream offset state

**4.Gold Layer Checkpoint (gold_checkpoint/):**
Stores the final unioned streaming write state

/Volumes/workspace/project/gold_checkpoint/

└── gold_premium/                    ← Checkpoint location for gold_premium table write
