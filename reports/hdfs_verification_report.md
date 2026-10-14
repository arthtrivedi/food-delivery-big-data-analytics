# HDFS Ingestion Verification Report

**Timestamp (UTC):** 2026-10-12T12:31:13.940646+00:00  
**Status:** skipped-existing-match

| Check | Value |
|---|---|
| Local source | `D:\BDS\INNOVATIVE\food_delivery_10M.csv` |
| Local byte size | 1,991,698,363 bytes |
| HDFS destination | `/food_delivery/raw/food_delivery_10M.csv` |
| HDFS byte size | 1,991,698,363 bytes |

## Detail

Final HDFS file already exists and its byte size matches the local source.

## Safety behavior

- Existing final HDFS files are never overwritten by default.
- Uploads first use `/food_delivery/raw/food_delivery_10M.csv.uploading` and are renamed only after byte-size verification.
- If an interrupted staging file exists, the script stops for manual review rather than deleting it.
