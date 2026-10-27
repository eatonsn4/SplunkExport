# SplunkExport
Exports splunk logs to CSV




Strategy: Raw Bucket Copying via exporttool (The Fastest Method)

If you just want the raw events out of an on-premises deployment without wasting indexer CPU cycles executing searches, you can parse the raw underlying database storage buckets natively using the exporttool utility.
Log directly into your indexers via SSH and point to your index paths:
bash
/opt/splunk/bin/splunk cmd exporttool /opt/splunk/var/lib/splunk/your_index/db/db_1564739504_1564732800_2394 /mnt/external_storage/export_bucket1.csv -csv
Use code with caution.
• This reads the raw TSIDX metadata blocks directly off the disk and dumps them to an external path as a CSV stream.
• You will need to write a simple shell script to loop through all db_* directories across your cluster indexers.


------------------------------------------------------------

REQUIREMENTS
-Must be able to run either individually on each indexer or coordinate across (if search head matters even)
-Must export the data into CSV format.  The naming and structure should follow the structure of the files it is exporting
-Must validate that it got the data. Should use a fast method to validate that the export was good.
-Must have performance tunning parameters to allow for quick or fast exports.
-Must be able to run as a background process
-Must be able to output to a specific folder (local), FTP, SCP, SFTP, or SMB.
-Must be able to optionally gzip the CSVs, Compression must be done before any remote transfer
-Must be able to queue files for remote transfer while exporting more logs and prepping them for remote transfer.
-Must be production ready and cause no duplicate transfers, yet detect failed transfers and retry.
-Must be go language and minimize dependencies.
-Must be verbose in logs and allow killing the process and resuming
-Must not touch hot buckets or stop splunk. Must be nonintrusive
-Must allow for a sample CSV file to be created with specific CLI option.  This is used to show third-parties what the data might look like so that we can confirm it is working.
-Must allow CLI options start fresh or just resume from where it is.
-Must be multithreaded and safe
