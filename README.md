# Sales Lakehouse ML

End-to-end data engineering and ML project.

## Stack
- PySpark + Delta Lake (medallion architecture)
- Apache Airflow (orchestration)
- Docker + Docker Compose (containerization)
- Scikit-learn (churn prediction)

## Dataset
UCI Online Retail II — ~1M real UK retail transactions (2009–2011)

## Architecture
Raw XLSX → Bronze → Silver → Gold → Churn Model

## Setup
```bash
conda create -n lakehouse python=3.11
conda activate lakehouse
pip install -r requirements.txt
```

## Layers
| Layer | Description |
|-------|-------------|
| Bronze | Raw data as-is, Delta format, metadata added |
| Silver | Cleaned, typed, deduplicated |
| Gold | Customer features, RFM metrics, churn labels |
| ML | Gradient boosted churn classifier |