# Ultramarathon Data Warehouse Project

## Project Overview

This project implements a data warehouse for ultramarathon race analysis using Apache Spark and Power BI. The system processes race data from 2015-2022 covering distances of 50km, 50mi, 100km, and 100mi to provide statistical insights for the International Association of Ultrarunners.

## Course Information

- **Course**: Large Scale Data Management Systems
- **Institution**: Athens University of Economics and Business
- **Semester**: Winter 2024-2025
- **Instructor**: Ioannis Kotidis (kotidis@aueb.gr)
- **Assistant**: Chrysostomos Kapetis (mkap@aueb.gr)
- **Assignment Date**: December 6, 2024
- **Due Date**: December 29, 2024 (23:55)
- **Weight**: 50% of final grade

## Data Description

The `raceData.txt` file contains 973,554 records with 14 pipe-separated fields:

| Field | Type | Description |
|-------|------|-------------|
| raceID | integer | Race identifier |
| raceDate | date | Race date (yyyy-mm-dd) |
| raceName | varchar(200) | Race name |
| raceDistance | varchar(5) | Race distance (50km, 50mi, 100km, 100mi) |
| raceCountry | char(3) | Race country code |
| runnerID | integer | Runner identifier |
| runnerBirthYear | integer | Runner birth year |
| runnerGender | char(1) | Runner gender (F=female, M=male) |
| runnerCountry | integer | Runner country code |
| ageCategoryCode | varchar(4) | Age category code |
| ageCategoryTitle | varchar(100) | Age category title |
| performance | varchar(10) | Finish time (hh:mm:ss) |
| finishTime | decimal(4,2) | Finish time in hours |
| averageSpeed | decimal(5,3) | Average speed per kilometer |

## Part 1: Data Warehouse Implementation (50 points)

### 1.1 Star Schema Design
- Design a star schema diagram showing dimension and fact tables
- Include all fields and relationships

### 1.2 Spark Implementation
The Spark application implements:

#### Data Loading and Star Schema Creation
- Loads data from `raceData.txt`
- Creates dimension tables (Race, Runner, Time, Age Category, Country)
- Creates fact table (Performance)

#### Statistical Reports
1. **Races per country per year**: `Country, Year, Race Count`
2. **Average finish time by age category (50km races)**: `Age Category, Average Finish Time`
3. **Greek runners per year**: `Year, Runner Count`
4. **Fastest race per distance**: `Distance, Race Name, Average Performance`
5. **Participation data cube**: Country × Distance × Gender

#### CSV Export
- Exports all dimension and fact tables to CSV files
- Files ready for Power BI import

## Part 2: Power BI Visualization (50 points)

### 2.1 Data Import
- Import CSV files from Part 1.2.3
- Establish relationships between tables

### 2.2 Report Visualizations
- Create one chart for each of the 5 statistical reports
- Use appropriate visualization types

### 2.3 Dashboard Creation
- Comprehensive dashboard with multiple visualizations
- Interactive elements and filters
- Focus on ultramarathon insights and runner performance trends

### Power BI Setup

1. Open Power BI Desktop
2. Import CSV files from the `output/` directory
3. Configure relationships based on star schema
4. Create visualizations and dashboard

## Deliverables

1. **Source Code**: Complete Python implementation with student name and ID in comments
2. **PDF Report** containing:
   - Star schema diagram
   - Power BI charts and dashboard screenshots
   - Analysis and insights

## Key Features

- **Scalable Architecture**: Built on Apache Spark for big data processing
- **Star Schema Design**: Optimized for analytical queries
- **Interactive Dashboards**: Power BI visualizations with drill-down capabilities
- **Comprehensive Analysis**: Multi-dimensional analysis by country, distance, gender, age
- **Time-based Insights**: Trend analysis across years and months

## Evaluation

- Awarded 100/100 

## Author

Chrysa Rizeakou
p33121416  
Athens University of Economics and Business