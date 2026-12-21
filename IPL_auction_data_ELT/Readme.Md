# IPL Auction Analysis with PySpark

This project explores the included IPL auction CSV using PySpark. The notebook and Python export cast bid/year fields, filter the 2023 auction, rank players by winning bid, and calculate country- and team-level summaries and cumulative bid totals.

## Files

- `IPL_auction_ELT.ipynb` - interactive Databricks notebook.
- `IPL_auction_ELT.py` - Python source export of the analysis.
- `IPL-auction_data.csv` - local copy of the input dataset.
- `IPL_auction_ELT-Data Analysis.pdf` - accompanying analysis document.

## Run

The notebook reads `dbfs:/FileStore/tables/IPL_auction_data.csv`, so upload the CSV to that Databricks location or edit the input path for your environment. The `.py` file also contains Databricks notebook directives and is not a standalone local command-line program. Databricks/cloud execution has not been verified here.
