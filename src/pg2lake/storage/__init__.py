"""Where files live: a folder on this computer or a bucket in S3.

  folders.py        checks for a folder the user chooses
  s3.py             the S3 client: login, listing, reading, writing, and errors in plain words
  s3_login.py       which S3 login is used, and choosing another
  aws_logins.py     the AWS logins on this computer, and signing in with the browser
  s3_copies.py      converted copies in S3
  disk_space.py     how much room this computer's disks have, and whether an error means that one is full
  transfer.py       copies files between folders, in either place
  iceberg_files.py  the files of an Iceberg table, in either place
"""
