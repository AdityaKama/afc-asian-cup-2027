# AFC Asian Cup Saudi Arabia 2027
## Data Engineering, Match Prediction & Monte Carlo Tournament Simulation

An end-to-end data analytics portfolio project that explores the AFC Asian Cup Saudi Arabia 2027 through historical football data, data engineering pipelines, statistical match prediction, Monte Carlo simulation, and interactive Power BI dashboards.

The project demonstrates how data engineering and analytical techniques can transform historical football data into tournament insights and probabilistic predictions.

---

## Project Objectives

- Build a structured data engineering workflow for football data.
- Prepare and transform historical team performance data.
- Develop team strength indicators using historical match statistics.
- Estimate match outcomes using a Poisson statistical model.
- Simulate the tournament using 10,000 Monte Carlo iterations.
- Analyze group-stage qualification and knockout-stage probabilities.
- Present analytical results through Power BI dashboards.

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks | Data engineering and notebook development |
| Apache Spark / PySpark | Data processing and transformation |
| SQL | Data querying and analysis |
| Delta Tables | Structured data storage |
| Python | Statistical modeling and simulation |
| Power BI | Interactive data visualization |
| Git & GitHub | Source code version control |

## Data Architecture

The project follows a Medallion Architecture:

**Bronze Layer**
- Raw historical football data.
- Initial data ingestion and storage.

**Silver Layer**
- Data cleaning and transformation.
- Standardized team and match information.
- Derived analytical datasets.

**Gold Layer**
- Team strength metrics.
- Match prediction results.
- Group standings and qualification results.
- Knockout simulation results.
- Champion probability and tournament summaries.

## Project Documentation

The project is organized into the following chapters:

| Chapter | Topic |
|---|---|
| 01 | Project Overview |
| 02 | Data Architecture |
| 03 | Data Preparation & Engineering |
| 04 | Team Strength & Match Prediction |
| 05 | Monte Carlo Tournament Simulation |
| 06 | Group Stage Analysis |
| 07 | Knockout Stage Analysis |
| 08 | Model Evaluation |
| 09 | Power BI Dashboard |
| 10 | Conclusion & Future Improvements |

## Simulation Configuration

| Parameter | Value |
|---|---|
| Tournament | AFC Asian Cup Saudi Arabia 2027 |
| Number of Simulations | 10,000 |
| Random Seed | 20271027 |
| Match Prediction Model | Poisson Baseline |
| Simulation Engine | Python |
| Data Processing | PySpark |
| Visualization | Power BI |

## Key Analytical Outputs

The project generates several analytical outputs, including:

- Team strength comparison.
- Expected goals and match outcome probabilities.
- Group-stage standings and qualification analysis.
- Round of 16 through Final simulation results.
- Team progression probabilities.
- Tournament champion probabilities.

## Repository Structure

```text
afc-asian-cup-202