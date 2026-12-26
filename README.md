<!-- ═══════════════════════ HEADER SVG ═══════════════════════ -->
<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&amp;color=0:141E30,100:243B55&amp;height=300&amp;section=header&amp;text=CRICKET%20DATA%20ENGINEERING&amp;fontSize=38&amp;fontColor=ffffff&amp;animation=fadeIn" width="100%" alt="Cricket Data Engineering Header"/>

</div>

<img src="https://readme-typing-svg.demolab.com?font=Fira+Code&weight=600&size=21&pause=1000&color=00D9FF&center=true&vCenter=true&width=750&lines=Building+an+End-to-End+Data+Pipeline;Live+Cricket+API+%E2%86%92+Databricks;Bronze+%E2%86%92+Silver+%E2%86%92+Gold;PySpark+%7C+Spark+SQL+%7C+Delta+Lake;Turning+Raw+Data+into+Business+Insights" alt="Typing SVG"/>

<br/>

![Project](https://img.shields.io/badge/Project-End--to--End%20Data%20Engineering-0A66C2?style=for-the-badge)
![Status](https://img.shields.io/badge/Status-Completed-success?style=for-the-badge)
![Platform](https://img.shields.io/badge/Platform-Databricks-EF3E42?style=for-the-badge)

</div>

---

# 🏏 End-to-End Cricket Big Data Pipeline

An end-to-end Data Engineering project built using **Python, PySpark, Spark SQL, Databricks Free Edition, Unity Catalog, and Delta Lake**.

This project extracts live cricket match data from a REST API, processes it through the industry-standard **Medallion Architecture (Bronze → Silver → Gold)**, and generates analytical insights using distributed data processing.

It also demonstrates practical GitHub integration and feature-branch workflows.

## 📌 Table of Contents

- [Project Overview](#-project-overview)
- [Project Objectives](#-project-objectives)
- [Architecture](#-data-architecture)
- [Medallion Architecture](#-medallion-architecture)
- [Project Structure](#-project-structure)
- [Technology Stack](#-technology-stack)
- [Data Pipeline Workflow](#-data-pipeline-workflow)
- [Bronze Layer](#-1-bronze-layer---raw-data-ingestion)
- [Silver Layer](#-2-silver-layer---data-cleaning--transformation)
- [Gold Layer](#-3-gold-layer---analytics--insights)
- [Databricks Implementation](#-databricks-implementation)
- [Git Workflow](#-git--github-workflow)
- [Challenges & Solutions](#-challenges--solutions)
- [How to Run](#-how-to-run-the-project)
- [Key Learnings](#-key-learnings)
- [Future Improvements](#-future-improvements)
- [Author](#-author)

---

# 📖 Project Overview

Modern data engineering systems process data through multiple stages instead of mixing ingestion, transformation, and analytics into a single operation.

This project demonstrates a real-world data engineering workflow:

1. Extract live cricket match data using a REST API.
2. Store raw JSON responses in Databricks Unity Catalog Volumes.
3. Create Bronze Delta tables to preserve raw data.
4. Parse and transform nested JSON structures using PySpark.
5. Clean and enforce schemas in the Silver layer.
6. Generate analytical insights in the Gold layer.
7. Perform distributed queries using PySpark and Spark SQL.
8. Manage notebooks using GitHub branches, commits, and pull requests.

### 🎯 Project Objectives

| Objective | Description |
|---|---|
| API Integration | Extract live cricket match data from a REST API |
| Data Ingestion | Store raw JSON data in cloud storage |
| Data Processing | Transform nested JSON using PySpark |
| Data Cleaning | Handle missing values and structure inconsistencies |
| Data Storage | Store processed data in Delta tables |
| Data Analytics | Generate insights using Spark SQL |
| Version Control | Manage notebooks using GitHub |

---

# 🏗️ Data Architecture

The project follows the **Medallion Architecture**, separating raw data ingestion, data transformation, and business-level analytics.

<div align="center">

<img src="https://img.shields.io/badge/SOURCE-Live%20Cricket%20API-00A86B?style=for-the-badge"/>
<br/>
⬇️
<br/>

<img src="https://img.shields.io/badge/BRONZE-Raw%20Data%20Ingestion-CD7F32?style=for-the-badge"/>
<br/>
⬇️
<br/>

<img src="https://img.shields.io/badge/SILVER-Cleaned%20%26%20Transformed%20Data-C0C0C0?style=for-the-badge"/>
<br/>
⬇️
<br/>

<img src="https://img.shields.io/badge/GOLD-Business%20Ready%20Analytics-FFD700?style=for-the-badge"/>
<br/>
⬇️
<br/>

<img src="https://img.shields.io/badge/OUTPUT-Analytics%20%26%20Insights-0078D4?style=for-the-badge"/>

</div>

### Architecture Diagram

```mermaid
flowchart TD

    A["🏏 Live Cricket API<br/>cricketdata.org"]

    B["🐍 Python Requests<br/>API Extraction"]

    C["📦 Raw JSON Response"]

    D["🥉 BRONZE LAYER<br/>Raw Data Storage"]

    E["⚙️ PySpark Processing<br/>JSON Parsing & Cleaning"]

    F["🥈 SILVER LAYER<br/>Structured Delta Table"]

    G["📊 Spark SQL & PySpark<br/>Analytical Processing"]

    H["🥇 GOLD LAYER<br/>Business Analytics"]

    I["📈 Cricket Match Insights"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I
```

---

# 🥉 Medallion Architecture

## 1. Bronze Layer — Raw Data Ingestion

**Purpose:** Store the original data received from the source without performing major transformations.

### Operations Performed

- Imported Python libraries:
  - `requests`
  - `json`
  - `pyspark.sql.functions`
  - `pyspark.sql.types`
- Created Unity Catalog objects.
- Connected to the CricketData API.
- Accessed the `currentMatches` endpoint.
- Validated API responses using `raise_for_status()`.
- Saved the original API response as a JSON file.
- Created a managed Bronze Delta table.

### Unity Catalog Configuration

| Object | Name |
|---|---|
| Catalog | `workspace` |
| Schema | `default` |
| Volume | `cricket_api_project` |
| Volume Path | `/Volumes/workspace/default/cricket_api_project` |
| Delta Table | `workspace.default.cricket_bronze_current_matches` |

### Bronze Table Structure

| Column | Description |
|---|---|
| `source_api` | Original API source |
| `raw_json` | Raw API response |
| `ingestion_time` | Data ingestion timestamp |

**Output:** Raw cricket match data stored in a Bronze Delta table.

---

## 2. Silver Layer — Data Cleaning & Transformation

**Purpose:** Convert raw nested JSON data into clean, structured, and analysis-ready data.

### Operations Performed

- Read raw JSON data from the Bronze Delta table.
- Parsed JSON using `json.loads()`.
- Extracted relevant match information.
- Flattened nested JSON structures.
- Formatted score information into readable strings.
- Applied an explicit PySpark schema using `StructType`.
- Converted `match_date` into `DateType`.
- Added a `loaded_at` timestamp.
- Created a managed Silver Delta table.

### Extracted Data Fields

| Column | Description |
|---|---|
| `match_id` | Unique match identifier |
| `match_name` | Match name |
| `match_type` | T20, ODI, Test, etc. |
| `status` | Current match status |
| `venue` | Match venue |
| `match_date` | Match date |
| `team1` | First participating team |
| `team2` | Second participating team |
| `score1` | First team's score |
| `score2` | Second team's score |
| `loaded_at` | Data loading timestamp |

### Example Score Formatting

Raw nested score information is converted into readable formats.

```text
130/3 (20 ov)
```

### Silver Delta Table

`workspace.default.cricket_silver_matches`

**Output:** Cleaned and structured cricket match data.

---

## 3. Gold Layer — Analytics & Insights

**Purpose:** Generate business-ready analytical insights using PySpark and Spark SQL.

### Analytics Performed

**1. Match Type Distribution**

- Counted matches by match type.
- Analyzed T20, ODI, and Test match distribution.

**2. Venue-wise Match Count**

- Grouped matches by venue.
- Identified stadiums hosting the highest number of matches.

**3. Team-wise Matches Played**

- Combined `team1` and `team2` using `union()`.
- Grouped records by team.
- Calculated total matches played by each team.

**4. Overall Match Overview**

Used Spark SQL to calculate:

- Total number of matches.
- Distinct match types.
- Distinct venues.

### Gold Layer Workflow

```mermaid
flowchart TD

    A["🥈 Silver Delta Table"]

    B["Match Type Distribution"]

    C["Venue-wise Match Count"]

    D["Team-wise Matches Played"]

    E["Overall Match Overview"]

    F["📊 Business Insights"]

    A --> B
    A --> C
    A --> D
    A --> E

    B --> F
    C --> F
    D --> F
    E --> F
```

**Output:** Analytical insights generated using PySpark and Spark SQL.

---

# 📂 Project Structure

```text
cricket-big-data-project/
│
├── 1_api_ingestion_bronze.ipynb
│
├── 2_bronze_to_silver_clean_matches.ipynb
│
├── 3_gold_layer_analytics.ipynb
│
└── README.md
```

### Notebook Description

| Notebook | Responsibility |
|---|---|
| `1_api_ingestion_bronze.ipynb` | API extraction and Bronze Delta table creation |
| `2_bronze_to_silver_clean_matches.ipynb` | JSON parsing, cleaning, and Silver transformation |
| `3_gold_layer_analytics.ipynb` | PySpark and Spark SQL analytics |

---

# 🛠️ Technology Stack

<div align="center">

### Programming Languages

<img src="https://skillicons.dev/icons?i=python&theme=light" height="55"/>

### Big Data & Processing

<img src="https://skillicons.dev/icons?i=azure&theme=light" height="55"/>

### Database & Storage

<img src="https://skillicons.dev/icons?i=mysql,postgres&theme=light" height="55"/>

### Development & Version Control

<img src="https://skillicons.dev/icons?i=github,git,vscode&theme=light" height="55"/>

</div>

### Detailed Technology Overview

| Technology | Usage |
|---|---|
| Python | API extraction and data processing |
| PySpark | Distributed data processing |
| Spark SQL | Analytical SQL queries |
| Databricks | Cloud-based data engineering platform |
| Unity Catalog | Data governance and object management |
| Delta Lake | Reliable table storage |
| REST API | Live cricket data extraction |
| JSON | Raw API data format |
| Git | Version control |
| GitHub | Source code management |

### Technology Badges

<div align="center">

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366?style=for-the-badge)

![SQL](https://img.shields.io/badge/Spark%20SQL-4479A1?style=for-the-badge&logo=databricks&logoColor=white)
![JSON](https://img.shields.io/badge/JSON-000000?style=for-the-badge&logo=json&logoColor=white)
![REST API](https://img.shields.io/badge/REST%20API-009688?style=for-the-badge)
![Git](https://img.shields.io/badge/Git-F05032?style=for-the-badge&logo=git&logoColor=white)
![GitHub](https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white)

</div>

---

# 🔄 Data Pipeline Workflow

The complete data engineering workflow follows these stages:

| Stage | Process | Technology |
|---|---|---|
| 01 | Data Extraction | Python Requests |
| 02 | API Response Handling | JSON |
| 03 | Raw Data Storage | Unity Catalog Volume |
| 04 | Bronze Table Creation | Delta Lake |
| 05 | JSON Parsing | Python |
| 06 | Data Cleaning | PySpark |
| 07 | Schema Enforcement | PySpark StructType |
| 08 | Silver Table Creation | Delta Lake |
| 09 | Data Analysis | PySpark |
| 10 | SQL Analytics | Spark SQL |

### Complete Pipeline Visualization

```mermaid
flowchart LR

    A["API Source"] --> B["Extraction"]

    B --> C["Raw JSON"]

    C --> D["Bronze"]

    D --> E["Parsing"]

    E --> F["Cleaning"]

    F --> G["Silver"]

    G --> H["Analytics"]

    H --> I["Gold"]

    I --> J["Insights"]
```

---

# ⚡ Databricks Implementation

This project was developed using **Databricks Free Edition**.

One of the important learnings was understanding how Databricks differs from a traditional local Jupyter Notebook environment.

### Databricks vs Jupyter Notebook

| Feature | Jupyter Notebook | Databricks |
|---|---|---|
| Notebook Interface | Cell-based | Cell-based |
| Python Support | Yes | Yes |
| PySpark | Requires setup | Built-in Spark environment |
| SQL Integration | Additional setup | Native SQL support |
| Cloud Storage | External integration | Unity Catalog |
| Delta Lake | Additional setup | Integrated ecosystem |
| Git Integration | External Git workflow | Native Git folders |

### Key Databricks Features Used

- Serverless compute.
- Unity Catalog.
- Unity Catalog Volumes.
- Delta Tables.
- PySpark.
- Spark SQL.
- Git Folders.

---

# 🌿 Git & GitHub Workflow

Version control was implemented using GitHub's feature-branch workflow.

### Workflow Followed

```mermaid
flowchart TD

    A["GitHub Main Branch"]

    B["Bronze Notebook"]

    C["Create Silver Feature Branch"]

    D["Silver Notebook"]

    E["Pull Request"]

    F["Merge into Main"]

    G["Create Gold Feature Branch"]

    H["Gold Notebook"]

    I["Pull Request"]

    J["Merge into Main"]

    A --> B

    B --> C

    C --> D

    D --> E

    E --> F

    F --> G

    G --> H

    H --> I

    I --> J
```

### Branches Used

| Branch | Purpose |
|---|---|
| `main` | Main project branch |
| `feature/silver-layer` | Silver layer development |
| `feature/gold-layer` | Gold layer development |

### Git Operations Performed

1. Connected Databricks with GitHub.
2. Configured GitHub Personal Access Token.
3. Pushed the Bronze notebook to `main`.
4. Created `feature/silver-layer`.
5. Committed and pushed the Silver notebook.
6. Created and merged a Pull Request.
7. Created `feature/gold-layer`.
8. Committed and pushed the Gold notebook.
9. Created and merged another Pull Request.

---

# 🐛 Challenges & Solutions

During implementation, several practical issues were encountered.

| Challenge | Solution |
|---|---|
| Notebook created inside `.git` directory | Moved notebook to the repository root |
| No Git credential configured | Generated and configured GitHub Classic PAT |
| GH007 private email error | Updated GitHub email push-block settings or used GitHub noreply email |
| API key security | Replaced the personal API key with a placeholder before committing |

### Important Security Practice

API credentials should never be exposed in public repositories.

The API key was replaced with:

```python
API_KEY = "YOUR_API_KEY"
```

For production environments, Databricks Secrets should be used to manage sensitive credentials.

---

# 🚀 How to Run the Project

### Prerequisites

- Databricks account.
- CricketData API account.
- GitHub account.
- Basic understanding of Python and SQL.

### Step 1 — Get API Access

Register on CricketData and obtain an API key.

Official website:

https://cricketdata.org/

### Step 2 — Import Project into Databricks

Import or clone the GitHub repository into Databricks using Git Folders.

### Step 3 — Configure API Key

Open:

`1_api_ingestion_bronze.ipynb`

Replace the placeholder API key with your actual key.

### Step 4 — Execute Bronze Notebook

Run all cells to:

- Connect to the Cricket API.
- Extract current match data.
- Save raw JSON.
- Create the Bronze Delta table.

### Step 5 — Execute Silver Notebook

Open:

`2_bronze_to_silver_clean_matches.ipynb`

Run all cells to:

- Read Bronze data.
- Parse JSON.
- Clean and transform data.
- Create the Silver Delta table.

### Step 6 — Execute Gold Notebook

Open:

`3_gold_layer_analytics.ipynb`

Run all cells to generate analytical insights using PySpark and Spark SQL.

---

# 💡 Key Learnings

Through this project, I gained practical experience in:

### Data Engineering Concepts

- Understanding end-to-end data pipelines.
- Implementing Medallion Architecture.
- Working with REST API data ingestion.
- Processing nested JSON structures.
- Understanding Bronze, Silver, and Gold layers.

### Big Data Technologies

- Working with PySpark DataFrames.
- Understanding distributed data processing.
- Writing Spark SQL queries.
- Applying explicit schemas.
- Working with Delta Lake tables.

### Databricks

- Creating Unity Catalog objects.
- Managing Unity Catalog Volumes.
- Creating managed Delta tables.
- Using Databricks notebooks.
- Understanding cloud-based data processing.

### Version Control

- Connecting Databricks to GitHub.
- Working with feature branches.
- Committing and pushing notebooks.
- Creating Pull Requests.
- Merging changes into the main branch.

---

# 🔮 Future Improvements

The project can be extended with additional production-oriented features.

| Improvement | Description |
|---|---|
| Databricks Secrets | Secure API key management |
| Databricks Workflows | Automate notebook execution |
| Incremental Ingestion | Process only newly available records |
| Data Quality Checks | Validate schema and data consistency |
| Error Handling | Improve API failure handling |
| Gold Delta Tables | Persist analytical outputs |
| Power BI Dashboard | Visualize cricket analytics |
| Pipeline Monitoring | Monitor execution and failures |

---

# 👨‍💻 Author

<div align="center">

<img src="https://readme-typing-svg.demolab.com?font=Fira+Code&weight=600&size=23&pause=1000&color=00D9FF&center=true&vCenter=true&width=500&lines=Harsh+Shigvan;Aspiring+Data+Engineer;Building+Data+Pipelines" alt="Author Typing SVG"/>

### Harsh Shigvan

Computer Science & Engineering (AI & ML) Student

Interested in Data Engineering, Python, SQL, Big Data Technologies, and Building End-to-End Data Pipelines.

<br/>

<a href="https://github.com/HarshShigvan">
<img src="https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white"/>
</a>

<a href="https://www.linkedin.com/in/harsh-shigvan/">
<img src="https://img.shields.io/badge/LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white"/>
</a>

</div>

---

<div align="center">

### ⭐ If you found this project interesting, consider giving it a star!

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:2C5364,50:203A43,100:0F2027&height=120&section=footer" width="100%"/>

<img src="https://readme-typing-svg.demolab.com?font=Fira+Code&weight=500&size=16&pause=1000&color=00D9FF&center=true&vCenter=true&width=600&lines=Learn+%E2%86%92+Build+%E2%86%92+Improve;Turning+Data+Into+Insights;Keep+Building.+Keep+Learning." alt="Footer Typing SVG"/>

**Built with Python | PySpark | Databricks | Delta Lake**

</div>
