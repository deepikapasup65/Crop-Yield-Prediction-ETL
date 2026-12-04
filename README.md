# Crop Yield Prediction ETL Pipeline
## Overview
This project implements an ETL pipeline using Scala and Apache Spark to process crop yield data. The data is transformed through Bronze, Silver, and Gold layers to generate meaningful agricultural insights and visualizations.

## Architecture
Raw Data ↓ Bronze Layer (Extraction) ↓ Silver Layer (Transformation & Cleaning) ↓ Gold Layer (Enrichment & Aggregation) ↓ Visualization

## Technologies Used
1. Scala
2. Apache Spark
3. SBT
4. XChart
5. CSV Dataset

## Project Structure
src/main/scala/

1.Main.scala
2.ExtractBronze.scala
3.TransformationSilver.scala
4.EnrichGold.scala
5.VisualizeGold.scala
6.Utils.scala

## ETL Workflow
### Bronze Layer
Extract crop yield data from source files.
Store raw data with minimal changes.
### Silver Layer
Clean and transform data.
Handle missing and inconsistent values.
### Gold Layer
Generate business-ready datasets.
Create aggregated crop yield metrics.
### Visualization
Generate charts and graphical insights.
### How to Run
Clone the repository
Open the project in IntelliJ IDEA
Build using SBT
Run Main.scala

### Key Features
End-to-end ETL Pipeline
Bronze-Silver-Gold Architecture
Apache Spark Data Processing
Data Cleaning and Transformation
Crop Yield Analysis
Data Visualization


##Author
Deepika Pasupuleti
git clone https://github.com/deepikapasup65/Crop-Yield-Prediction-ETL.git
