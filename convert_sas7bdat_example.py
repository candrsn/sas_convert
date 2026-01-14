
import sys
import os
import requests

import pandas
import fastparquet
import bz2

import logging
import time

logger = logging.getLogger(__name__)


def get_example_file(url):
    """
    Download a sample sas7bdat file using chunking
    
    :param url: path to download file from
    """

    dest_file = os.path.basename(url)
    if os.path.exists(dest_file):
        return dest_file

    with requests.get(url, stream=True) as r:
        r.raise_for_status() # Raise an exception for bad status codes
        # Open a local file in binary write mode
        with open(dest_file, "wb") as f:
            # Iterate over the response content in chunks
            for chunk in r.iter_content(chunk_size=8192):
                # Filter out keep-alive chunks if necessary, though generally not needed
                if chunk:
                    f.write(chunk) 

    return dest_file


def get_metadata(infile):
    time_start = time.time()
    logger.info("converting to compressed Parquet")

    # asm is an ITER that yields a series of chunks
    asm = pandas.read_sas(infile, encoding='utf-8',chunksize=cs,iterator=True)

    print (asm.columms)



def convert_to_parquet(infile, outfile, cs):
    """
    Convert to parquet using pandas
    
    :param infile: input file
    :param outfile: output file
    """

    time_start = time.time()
    logger.info("converting to compressed Parquet")

    # asm is an ITER that yields a series of chunks
    asm=pandas.read_sas(infile, encoding='utf-8',chunksize=cs,iterator=True)

    first = 0

    for datachunk in asm:

        if first == 0:
            fastparquet.write(outfile, datachunk, compression='ZSTD', write_index=None)
        else:
            fastparquet.write(outfile, datachunk, append=True, compression='ZSTD', write_index=None)

        first += 1

    logger.info(f" finished at chksz={cs} loading in: {time.time()-time_start} seconds\n\n")
    return True


def convert_to_csv_bz2(infile, outfile, cs):
    """
    Convert to parquet using pandas
    
    :param infile: input file
    :param outfile: output file
    """

    time_start = time.time()
    logger.info("converting to CSV BZ2")


    # asm is an ITER that yields a series of chunks
    asm=pandas.read_sas(infile,encoding='utf-8',chunksize=cs,iterator=True)

    first = 0

    with bz2.open(outfile, 'a') as compressed_file:

        for datachunk in asm:

            # write to the compressed streeam
            if first == 0:
                #datachunk.to_csv(compressed_file, index=False)
                compressed_file.write(datachunk.to_csv(index=False).encode())
            else:
                #datachunk.to_csv(compressed_file, index=False, mode='a')
                compressed_file.write(datachunk.to_csv(index=False, header=False).encode())

            first += 1

    logger.info(f" finished at chksz={cs} loading in: {time.time()-time_start} seconds\n\n")

    return {name:}


def convert_to_csv_bz2_stream(infile, outfile, cs):
    """
    Convert to parquet using pandas
    
    :param infile: input file
    :param outfile: output file
    """

    time_start = time.time()
    logger.info("converting to CSV BZ2")


    # asm is an ITER that yields a series of chunks
    asm=pandas.read_sas(infile,encoding='utf-8',chunksize=cs,iterator=True)

    first = 0

    # use the stream compressor
    """
    Reads data from input_stream in chunks and writes bz2 compressed data to output_stream.
    """
    compressor = bz2.BZ2Compressor(compresslevel=9, file=outfile) # Default compression level is 9 (best)    
            
    with bz2.open(outfile, 'a') as compressed_file:

        for datachunk in asm:

            # write to the compressed streeam
            if first == 0:
                # Compress the chunk and write the output
                compressed_chunk = compressor.compress(datachunk.to_csv(index=False).encode())
                if compressed_chunk:
                    compressed_file.write(compressed_chunk)

            else:
                #datachunk.to_csv(compressed_file, index=False, mode='a')
                compressed_file.write(datachunk.to_csv(index=False, header=False).encode())

            first += 1

        # Finalize the compression and write any remaining data
        remaining_data = compressor.flush()
        if remaining_data:
            compressed_file.write(remaining_data)

    logger.info(f" finished at chksz={cs} loading in: {time.time()-time_start} seconds\n\n")

    return {}


def read_csv_bz2(infile):

    df = pandas.read_csv(infile, compression=bz2)

    return True


def main(*args):

    wrkfile = get_example_file("https://www2.census.gov/programs-surveys/supplemental-poverty-measure/datasets/spm/spm_pu_2023.sas7bdat")

    test_sizes = [10000, 100000, 1000000, 10000000]
    for chksz in test_sizes:
        convert_to_parquet(wrkfile, f"test_{chksz}.pq", chksz)

        convert_to_csv_bz2(wrkfile, f"test.csv_{chksz}.bz2", chksz)


if __name__ == "__main__":

    logging.basicConfig(level=logging.INFO)
    main(sys.argv)
