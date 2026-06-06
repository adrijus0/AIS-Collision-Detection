This folder is intentionally left empty in the repository.
The AIS CSV files are not included because each daily file is approximately 1.7 GB (31 files total, ~55 GB).

HOW TO POPULATE THIS FOLDER
-----------------------------
1. Go to http://aisdata.ais.dk/
2. Download the daily CSV files for December 1–31, 2021.
3. Place the downloaded files here, either directly in this folder or inside a subfolder
   (for example: Data/aisdk-2021-12/aisdk-2021-12-01.csv).

The pipeline scans Data/**/*.csv recursively, so the exact layout does not matter.
