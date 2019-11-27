This is a brief walkthrough of the mrjob codebase. It's aimed primarily at mrjob maintainers and contributors, but should also be useful for anyone trying to debug an issue with mrjob.

# What mrjob is for

mrjob lets you describe a job in Python, and then helps you run it on Spark or Hadoop Streaming, as painlessly as possible. Some pain points that mrjob relieves are:

 * dealing with Elastic MapReduce and other cloud services; for example creating temp space on S3, setting up IAM instance profiles and service roles, and dealing gracefully with throttling by the EMR API
 * making sure job can access libraries and other files it depends on, and that they are correctly initialized (e.g. running `make`)
 * if your job fails, helping you dig the error out of logs

# jobs

In mrjob, jobs are always a subclass of the MRJob class (found in [mrjob/job.py](https://github.com/Yelp/mrjob/blob/master/mrjob/job.py)). Jobs do three things:

 1. read and interpret arguments from the command line
 2. instantiate a runner and tell it to run the job
 3. run inside Spark or Hadoop Streaming

A mrjob script is just a Python file containing a definition of a MRJob subclass, and a small snippet of code at the end ensuring that if you run the script, the `run()` method on that subclass gets called.

For example, take a look at [mrjob/examples/mr_spark_wordcount.py](https://github.com/Yelp/mrjob/blob/master/mrjob/examples/mr_spark_wordcount.py). We could run the script like this:

> python mr_spark_wordcount.py -r emr -v --image-version input1.txt input2.txt

Here's what would happen in the code:

 1. read and interpret arguments from the command line








# runners

 1. ship files to Spark or Hadoop
 2. construct command lines to run
 3. launch and monitor the job



