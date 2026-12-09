# DS4300 Project 02 — Boston Airbnb × Crime ELT

**Run:** `docker compose up --build` (see `NOTES.md` for design decisions, counts, and status).
**Data:** put the four source files in `./data/` (git-ignored, too large for the repo):
`listings.csv`, `neighbourhoods.geojson`, `crime_incident_reports.csv`, `boston_neighborhood_boundaries.json`.

---

# Project 2 - ELT Time

Due Date: Dec 14, 2026 @ 11:59 pm EST.  NO LATE SUBMISSIONS ACCEPTED

Logistics: This project can be done individually or in teams of 2 students. 

## Overview:
You will build a custom ELT pipeline using the tools and techniques we have covered in class over the last few weeks.  

The final submission will be a zip file of your Git repository and a PDF of your report delivered as a professional slide deck (more on this later). 

## The Process:

I’ve broken the process into 7 steps with a Checklist for each. 

### Step 1: Plan

- [ ] Choose one of the dataset pairs from the options at the end of this document.
- [ ] Find a third publicly available dataset that joins to at least one of the datasets above. 
- [ ] Record the third dataset’s source, name, and join key to one of the original 2 datasets. 
- [ ] Develop 2 business questions that need all three datasets to answer. 
- [ ] Document initial plans for the pipeline configuration.  

### Step 2: Set up the Source Systems

- [ ] Load the provided datasets into a database source system appropriate for their format. Document your reason for the system you chose.  
- [ ] Load your third dataset into an appropriate source system.  It MAY be one of the two above. Document your reason for the choice. 
- [ ] Record row or document counts for each dataset as a baseline. 

### Step 3: Extract and Load into the Bronze layer (from the Medallion architecture)

- [ ] Create a repeatable process in python or a shell script that will extract each dataset from its source system with no transformation.
- [ ] Place it in S3 under raw/<dataset>/<date_loaded>/ in an appropriate format for downstream use. 
- [ ] Document a dataset manifest for each dataset loaded, including the source system, extract time, file names, row counts. 
- [ ] Confirm that extracted and loaded data sets match row/document counts from Step 2. 
- [ ] Make the extract and load a safe operation by ensuring that if it was run twice on the same day, data doesn’t get duplicated. 

### Step 4: Data Cleaning (Transformation)

- [ ] Read the raw files in S3 with Spark
- [ ] Set explicit data types for all the attributes of your data. 
- [ ] Flatten nested JSON into columns, explode arrays into child tables
- [ ] Normalize join keys by trimming whitespace, fix character case, handle diacritical marks, restore any leading zeros if necessary.
- [ ] Check for duplicate records.  Remove or flag them (based on your business questions) and document counts removed for flagged. 
- [ ] Write each cleaned dataset as an Iceberg table. 

### Step 5: Data Integration (Transformation)

- [ ] Join the three datasets on their normalized keys.
- [ ] Document counts of rows on each side that fail to join and your hypothesized reason why.
- [ ] Build one or more curated Iceberg tables that answer the business questions you created in Step 1. 
- [ ] Document what an individual row of each table represents/means. 

### Step 6: Validation

- [ ] Compare row counts from raw to clean to curated data.  Document any differences.
- [ ] Check that join keys in curated tables are not null, and confirm they are unique where expected
- [ ] Document a by-hand trace of three records moving from the source system to a curated table. 
- [ ] Run the entire pipeline (including setting up and bootstrapping the source systems) as part of the docker compose up command. 

### Step 7: Serve via Athena

- [ ] Register the curated tables in the Glue Data Catalog
- [ ] Create three or more Athena views or saved queries that answer the business questions from Step 1. 
- [ ] Include the query results in your final report
- [ ] Answer your business questions with the results of the queries or Athena views you created.  


## Some Additional Details: 
* Don’t spam the sources of data with multiple requests.  Some datasets might be large; they should NOT be included in your git repo.  But they need to be available for staff when grading your projects. 
* Your project code should be Dockerized similar to the set up we have used in class.  Feel free to ask for help if you need to extend it in some way. 
* Rather than giving us access to your repository, you will submit a zip file of your repo to Gradescope. 


## Final Report: 

The final report will take the form of a Slide Deck outlining what you did and what we asked you to document above.  I will provide a template slide deck soon
