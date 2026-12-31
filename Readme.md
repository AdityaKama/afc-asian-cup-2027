# AFC Asian Cup Saudi Arabia 2027
## Data Engineering, Match Prediction & Monte Carlo Tournament Simulation

An end-to-end Data Engineering and Predictive Analytics portfolio project that explores potential outcomes of the AFC Asian Cup Saudi Arabia 2027 using historical international football data, Databricks, PySpark, statistical match prediction, Monte Carlo simulation, and interactive Power BI dashboards.

This project demonstrates how historical football data can be transformed into structured analytical datasets and probabilistic tournament insights through a modern data engineering workflow.

---

## Project Objectives

- Build an end-to-end data engineering workflow for historical international football data.
- Implement the Medallion Architecture using Databricks and Delta Tables.
- Clean, standardize, and transform historical team performance data.
- Develop team strength indicators based on historical match statistics.
- Estimate match outcomes using a Poisson-based statistical model.
- Simulate potential tournament outcomes using 10,000 Monte Carlo iterations.
- Analyze group-stage standings, qualification probabilities, and knockout-stage progression.
- Evaluate prediction outputs and present analytical insights through Power BI dashboards.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Data engineering platform and notebook development |
| Apache Spark / PySpark | Distributed data processing and transformation |
| SQL | Data querying and analysis |
| Delta Lake / Delta Tables | Structured data storage |
| Python | Statistical modeling and tournament simulation |
| Poisson Distribution | Expected goals and match outcome probability estimation |
| Monte Carlo Simulation | Tournament outcome simulation |
| Microsoft Power BI | Interactive data visualization |
| Git & GitHub | Source code version control and project documentation |

---

## Data Source & Attribution

Historical international football match results are obtained from the following dataset:

- **Dataset:** International Football Results
- **Repository:** [martj42/international_results](https://github.com/martj42/international_results)
- **Source File:** `results.csv`
- **Direct Dataset URL:** https://raw.githubusercontent.com/martj42/international_results/master/results.csv
- **License:** [CC0 1.0 Universal](https://github.com/martj42/international_results#CC0-1.0-1-ov-file)

The dataset is used as a historical reference for team performance analysis, including goals scored, goals conceded, team strength estimation, and match prediction.

**Acknowledgment:** Credit and appreciation go to the original dataset owner and contributors of the `martj42/international_results` repository for making the historical football data publicly available under the CC0 1.0 Universal license.

The data engineering pipelines, transformations, predictive analytics, tournament simulation, and Power BI dashboards are implemented as part of this project.

---

## Data Architecture

The project follows the Medallion Architecture, organizing data processing into three main layers.

### Bronze Layer
- Stores raw ingested historical football data.
- Preserves the initial source data for downstream processing.

### Silver Layer
- Performs data cleaning and transformation.
- Standardizes team and match information.
- Applies data quality checks and validation.
- Prepares consistent datasets for analytical processing.

### Gold Layer
- Contains curated analytical datasets.
- Stores team strength metrics and group standings.
- Provides match prediction and tournament analysis outputs.
- Supports downstream tournament simulation and reporting.

### Analytical Consumption

Gold-layer datasets and tournament simulation results are consumed by Microsoft Power BI to provide interactive tournament analysis and visualization.

**Overall Data Flow:**

```text
Historical Football Data
          |
          v
     Bronze Layer
          |
          v
     Silver Layer
          |
          v
      Gold Layer
          |
          v
  Tournament Simulation
          |
          v
      Power BI
```

---

## Project Documentation

The project documentation is organized into six chapters:

| Chapter | Topic |
|---|---|
| 01 | Project Overview |
| 02 | Data Architecture |
| 03 | Data Preparation & Engineering |
| 04 | Team Strength & Match Prediction |
| 05 | Monte Carlo Tournament Simulation |
| 06 | Power BI & Analytical Insights |

Each chapter documents the implementation process, technical approach, analytical methods, and project outputs.

---

## Simulation Configuration

| Parameter | Value |
|---|---|
| Tournament | AFC Asian Cup Saudi Arabia 2027 |
| Participating Teams | 24 |
| Groups | 6 |
| Number of Simulations | 10,000 |
| Random Seed | 20271027 |
| Match Prediction Model | Poisson Baseline |
| Simulation Method | Monte Carlo |
| Data Processing | PySpark |
| Simulation Engine | Python |
| Visualization | Microsoft Power BI |

---

## Predictive Analytics & Tournament Simulation

### 1. Team Strength Calculation

Historical match results are used to derive team performance indicators, including:

- Average Goals For.
- Average Goals Against.
- Points Per Match.
- Win Rate.
- Matches Played.

These indicators provide the foundation for estimating team attacking and defensive strength.

### 2. Poisson-Based Match Prediction

A Poisson baseline model estimates the expected goals for each team based on its attacking performance and the opponent's defensive performance.

The expected goals are calculated as:

\[
\lambda_A = \max\left(\frac{Attack_A+Defense_B}{2},0.05\right)
\]

\[
\lambda_B = \max\left(\frac{Attack_B+Defense_A}{2},0.05\right)
\]

The model calculates score probabilities and derives the probabilities of winning, drawing, and losing.

### 3. Monte Carlo Tournament Simulation

The tournament simulation uses 10,000 iterations to explore potential tournament outcomes.

The knockout stage includes:

- Round of 16.
- Quarter-finals.
- Semi-finals.
- Final.

Match scores are generated using Poisson-distributed goals. For tied knockout matches, the simulation applies simplified extra-time and penalty shootout logic to determine a winner.

Champion probability is calculated as:

\[
P(\text{Champion}) =
\frac{\text{Champion Count}}{\text{Total Simulations}}
\times 100
\]

The simulation generates team progression probabilities and estimated championship probabilities.

---

## Key Analytical Outputs

The project generates several analytical outputs, including:

- Team strength comparison.
- Expected goals and match outcome probabilities.
- Group-stage standings.
- Group qualification probabilities.
- Knockout-stage results.
- Team progression probabilities.
- Tournament champion probabilities.
- Match prediction and model evaluation results.

### Main Analytical Tables

The following tables are prepared for Power BI consumption:

- `champion_probabilities`
- `group_qualification_summary`
- `group_standings`
- `knockout_results`
- `match_predictions`
- `model_evaluation_metrics`
- `team_round_probabilities`
- `team_strength`
- `team_summary`

An additional `Performance_Metrics` table is used for pivot data presentation.

---

## Power BI Dashboard

The project includes seven analytical dashboard pages:

| No. | Dashboard Page | Analytical Focus |
|---|---|---|
| 1 | Tournament Overview | Overall tournament insights |
| 2 | Group Stage Analysis | Group standings and team performance |
| 3 | Qualification Probability | Probability of qualifying for the knockout stage |
| 4 | Knockout Probability | Probability of progressing through knockout rounds |
| 5 | Team Strength | Comparative team performance |
| 6 | Indonesia Performance Analysis | Indonesia's historical performance and tournament outlook |
| 7 | Model Evaluation & Match Prediction | Prediction results and model evaluation metrics |

The dashboards transform simulation outputs into interactive visual insights for exploring team performance and potential tournament outcomes.

---

## Repository Structure

```text
afc-asian-cup-2027/
│
├── notebooks/
│   ├── 00_Project_Setup
│   ├── 01_Data_Ingestion
│   ├── 02_Silver_Transformation
│   ├── 03_Gold_Analytics
│   ├── 04_Match_Prediction
│   ├── 05_Group_Stage_Simulation
│   ├── 06_Knockout_Simulation
│   ├── 07_Team_Round_Probabilities
│   ├── 08_Gold_Data_Validation
│   ├── 09_Model_Evaluation
│   ├── Document_Mapping
│   ├── Group Stage Validation
│   └── Setup_Catalog
│
documentation/
│
├── chapters/
│   ├── Chapter_1_Project_Overview.pdf
│   ├── Chapter_2_Data_Architecture.pdf
│   ├── Chapter_3_Data_Preparation_and_Engineering.pdf
│   ├── Chapter_4_Team_Strength_and_Match_Prediction.pdf
│   ├── Chapter_5_Monte_Carlo_Tournament_Simulation.pdf
│   └── Chapter_6_Power_BI_and_Analytical_Insights.pdf
│
├── technical_reference/
│   ├── 01_Catalog_Schema_Documentation.md
│   ├── 02_Table_and_Column_Data_Dictionary.csv
│   └── 03_Data_Lineage_and_Business_Rules.md
│
└── README.md
│
├── powerbi/
│   └── AFC Asian Cup 2027 Simulation
│
├── data/
│   └── Sample datasets (if applicable)
│
└── README.md
```

*Note: The repository structure is illustrative. Folder names and notebook filenames should be aligned with the actual files committed to GitHub.*

---

## Project Limitations

This project provides probabilistic tournament estimates based on historical data and simplified statistical assumptions. It does not represent official AFC predictions.

Key limitations include:

- Historical performance may not reflect current team conditions.
- The Poisson baseline does not incorporate all football match factors.
- The match prediction approach uses simplified attacking and defensive indicators.
- Player availability, injuries, tactical changes, and other real-world factors are not included.
- Third-place team allocation uses eligibility-based backtracking and does not implement the official AFC allocation matrix for every possible group combination.
- Extra-time and penalty shootout outcomes use simplified probabilistic assumptions.

---

## Future Improvements

Potential enhancements include:

- Incorporating more detailed team performance metrics.
- Adding time-decay weighting to historical results.
- Improving match prediction through additional statistical features.
- Implementing the complete official AFC third-place allocation rules.
- Enhancing model evaluation and probability calibration.
- Expanding dashboard interactivity and analytical insights.

---

## Disclaimer

This project is developed for educational, portfolio, and analytical demonstration purposes.

The simulation results are probabilistic estimates based on historical data and simplified statistical assumptions. They should not be interpreted as official AFC predictions or guaranteed tournament outcomes.

---
## ☕ Support This Project

If you find this project useful, learn something from the implementation, or would like to support the development of future data engineering projects, you can show your appreciation through the platforms below.

Your support is entirely voluntary and greatly appreciated.

**International Support**
- [Buy me a coffee on Ko-fi](https://ko-fi.com/adityakama)

**Support from Indonesia**
- [Support via Trakteer](https://trakteer.id/adityakama)

Thank you for your interest and support!

Every contribution helps encourage the development of more open learning projects in Data Engineering, Data Analytics, and Predictive Modeling.
---

## Author

**Aditya Kama Nugrah**

Data Engineering | Data Management | Predictive Analytics

GitHub: [AdityaKama](https://github.com/AdityaKama)

Project Repository: [AFC Asian Cup 2027](https://github.com/AdityaKama/afc-asian-cup-2027)
