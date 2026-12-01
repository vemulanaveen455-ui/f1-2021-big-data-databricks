# F1 2021 Season Analysis – Databricks Big Data Project

- **Course:** MADSC102 – Unlocking the Power of Big Data (EU Business School Munich)
- **Assessment:** Final Exam – Individual project
- **Student:** Vemula Naveen
- **Platform:** Databricks (Unity Catalog, PySpark, Delta Lake, Spark SQL, AI/BI Dashboard, MLlib)

---

## 1. Project overview

The 2021 Formula 1 season was one of the closest title fights in the sport's history: Max Verstappen (Red Bull) and Lewis Hamilton (Mercedes) arrived at the final race level on points, while Mercedes won the constructors' championship.

This project builds an **end-to-end big data workflow in Databricks** to answer:

- How did the championship battle develop race by race?
- Which drivers and teams won the most races, podiums and points?
- How reliable were the teams (DNFs)?
- How strongly does starting position predict finishing position? *(ML bonus)*

## 2. Data source – Option B: Kaggle CSV

- **Dataset:** [Formula 1 World Championship (1950 – 2024)](https://www.kaggle.com/datasets/rohanrao/formula-1-world-championship-1950-2020) (Ergast data)
- **Files used (9 CSV files):** `races`, `results`, `drivers`, `constructors`, `driver_standings`, `constructor_standings`, `lap_times`, `status`, `circuits`
- **Size:** the largest table, `lap_times`, contains over **500,000 rows** (every lap of every driver since 1996, ~17 MB). This is why a distributed engine (Spark) is used.

## 3. Architecture / workflow

```
Kaggle CSV files
      │  upload
      ▼
Unity Catalog Volume  (/Volumes/workspace/default/f1_data)
      │  PySpark ingestion (spark.read.csv, schema inference, \N → null)
      ▼
Cleaning & transformation (filter 2021, joins, type casting)
      │
      ▼
Delta tables in catalog  (workspace.default.f1_2021_*)
      │
      ├──► Spark SQL analysis (notebook)
      ├──► Databricks AI/BI Dashboard (charts + filters)
      └──► PySpark MLlib linear regression (bonus)
```

## 4. Repository contents

| File | Description |
|---|---|
| `F1_2021_Big_Data_Project.ipynb` | Databricks notebook: ingestion, cleaning, Delta tables, SQL analysis, ML (with outputs) |
| `README.md` | This document |

## 5. Data ingestion

The CSV files were uploaded into a **Unity Catalog Volume** (`workspace.default.f1_data`) and read with PySpark:

```python
def read_csv(name):
    return (spark.read
            .option("header", True)
            .option("inferSchema", True)
            .option("nullValue", "\\N")   # dataset uses \N for missing values
            .csv(DATA_PATH + name + ".csv"))
```

## 6. Data cleaning & preparation

- Converted the dataset's `\N` placeholders into real `null` values
- Inferred correct data types (integers, doubles, dates) and converted `date` to a proper date type
- Filtered the races table to the **2021 season (22 races)**
- Joined `results` with `races`, `drivers`, `constructors` and `status` into one clean, analysis-ready table (**440 rows** = 22 races × 20 drivers)
- Built round-by-round driver and constructor standings tables
- Data-quality checks: schema, summary statistics and null counts per column

## 7. Data storage – Delta tables

Four Delta tables were created in the catalog (`workspace.default`):

| Delta table | Content |
|---|---|
| `f1_2021_results` | One row per driver per race (grid, finish position, points, status, team) |
| `f1_2021_driver_standings` | Driver championship standings after every round |
| `f1_2021_team_standings` | Constructor championship standings after every round |
| `f1_2021_laps` | Every lap time of the 2021 season |

## 8. Notebook analysis

The Delta table is loaded back with `spark.table("f1_2021_results")` and explored: schema (`printSchema`), summary statistics (`describe`), null counts per column and the distribution of race outcomes (finished, accident, engine failure, etc.).

## 9. SQL analysis

Seven Spark SQL analytical queries were written in the notebook, including:

1. **Final driver championship** – top 10 drivers, points and wins
2. **Title fight** – Verstappen vs Hamilton points after every round, and the points gap
3. **Wins, podiums and pole starts per driver** (conditional aggregation with `CASE WHEN`)
4. **Constructor championship** – final standings
5. **Reliability** – DNFs per team
6. **Racecraft** – average places gained from grid to finish
7. **Fastest lap of every race** – window function `ROW_NUMBER() OVER (PARTITION BY round ORDER BY milliseconds)` over all 2021 laps

Example – title fight gap:

```sql
SELECT round, race_name,
       MAX(CASE WHEN code = 'VER' THEN points END) -
       MAX(CASE WHEN code = 'HAM' THEN points END) AS ver_minus_ham
FROM f1_2021_driver_standings
WHERE code IN ('VER', 'HAM')
GROUP BY round, race_name
ORDER BY round;
```

## 10. Dashboard

A Databricks AI/BI dashboard, **"F1 2021 Season Dashboard"**, was built on the Delta tables and published. It contains:

- **Chart 1 – Championship points by round** (line chart, one line per driver)
- **Chart 2 – Constructor championship points** (bar chart, final standings)
- **Filters:** *Driver* (multi-select) and *Team* (multi-select)
- Clear titles for every chart and filter

<img width="1652" height="967" alt="F1 2021 Season Dashboard" src="https://github.com/user-attachments/assets/1656275b-ed93-49f0-bacf-5d0fbc054cba" />

## 11. Bonus – Machine learning (PySpark MLlib)

A **linear regression** model predicts a driver's finishing position from their starting (grid) position, trained on all races from 2014–2024 (the hybrid-engine era) with an 80/20 train/test split.

- Pipeline: `VectorAssembler` → `LinearRegression` → `RegressionEvaluator` (RMSE, R²)
- The output table compares the actual average finish with the predicted finish for every grid position.
- **Insight:** the model shows a clear positive relationship – starting further back means finishing further back on average – but the error (RMSE) shows that race events (crashes, strategy, safety cars, reliability) still make a big difference.

## 12. Key findings

- **Driver title:** Max Verstappen won the 2021 championship ahead of Lewis Hamilton after a season-long battle in which the lead changed several times.
- **Constructor title:** Mercedes won the constructors' championship ahead of Red Bull, thanks to strong results from both of its drivers.
- **Dominance:** Verstappen and Hamilton won the large majority of the 22 races between them.
- **Reliability:** DNFs varied a lot between teams and cost points in a very close championship.
- **Big data lesson:** Spark processed hundreds of thousands of lap records in seconds; Delta tables let the same data be used from Python, SQL and the dashboard; changing one filter would rerun the whole pipeline for any other season.

## 13. How to reproduce

1. Download the Kaggle dataset and upload the 9 CSV files to a Unity Catalog volume `workspace.default.f1_data`.
2. Import `F1_2021_Big_Data_Project.ipynb` into Databricks and click **Run all** (serverless compute).
3. Create an AI/BI dashboard on the `f1_2021_*` Delta tables (line chart of points by round, bar chart of constructor points, Driver and Team filters).
