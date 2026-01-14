# example of reading a large SAS file and saving it as BZIP2 or PQ

## SETUP

```
   conda env create -f environment_conda.yaml -y
   conda activate sas7bdat_convert

   python convert_sas7bdat_example.py
```

### the filessizes should be
```
1.2G  spm_pu_2023.sas7bdat
115M  test.csv.bz2
117M  test.pq

```


### Sample file 1.2Gb in size

#### the URL is
https://www2.census.gov/programs-surveys/supplemental-poverty-measure/datasets/spm/spm_pu_2023.sas7bdat


