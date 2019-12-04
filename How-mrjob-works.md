This is a brief walkthrough of the mrjob codebase. It's aimed primarily at mrjob maintainers and contributors, but should also be useful for anyone trying to debug an issue with mrjob.

# What mrjob is for

mrjob lets you describe a job in Python, and then helps you run it on Spark or Hadoop Streaming, as painlessly as possible. Some pain points that mrjob relieves are:

 * dealing with Elastic MapReduce and other cloud services; for example creating temp space on S3, setting up IAM instance profiles and service roles, and dealing gracefully with throttling by the EMR API
 * making sure job can access libraries and other files it depends on, and that they are correctly initialized (e.g. running `make`)
 * if your job fails, helping you dig the error out of logs

# jobs

In mrjob, jobs are always a subclass of the MRJob class (found in [mrjob/job.py](https://github.com/Yelp/mrjob/blob/master/mrjob/job.py)). Jobs do three things:

 1. read arguments from the command line
 2. set up a runner and tell it to run the job
 3. run inside Spark or Hadoop Streaming

A mrjob script is just a Python file containing a definition of a MRJob subclass, and a small snippet of code at the end ensuring that if you run the script, the `run()` method on that subclass gets called.

For example, take a look at [mrjob/examples/mr_spark_wordcount.py](https://github.com/Yelp/mrjob/blob/master/mrjob/examples/mr_spark_wordcount.py). We could run the script like this:

```sh
python mr_spark_wordcount.py -r emr -v --image-version 5.10.0 input1.txt input2.txt
```

Here's what would happen in the code:

## 1. read arguments from the command line

A code snippet at the bottom of mr_spark_wordcount.py would call `MRSparkWordcount.run()`, which would itself constructs an instance a `MRSparkWordcount` (let's call it `self`).

(All these methods are defined in the base `MRJob` class; trace through the code in [mrjob/job.py](https://github.com/Yelp/mrjob/blob/master/mrjob/job.py).)

The `MRJob` constructor itself sets up an `self.arg_parser` and then calls `self.configure_args()`, which updates `self.arg_parser`, and `self.load_args()`, which puts the command-line arguments into `self.options`.

(Our subclass of `MRJob` doesn't redefine `configure_args()` or `load_args()`, but it's fairly common to do so, especially to add custom command-line switches.)

## 2. set up a runner and tell it to run the job

Next, the `run()` method calls `execute()` on the job we just constructed. `execute()` itself calls `self.run_job()`, which makes use of the command line arguments to set up the runner.

In this case:
 * `-v` means to use verbose logging (`self.options.verbose = True`)
 * `-r emr` means to run on Elastic MapReduce (`self.options.runner = 'emr'`)
 * `--image-version 5.10.0` means something specific to Elastic MapReduce, in this case, using AMI version 5.10.0 (`self.options.image_version = 5.10.0`).

`self.run_job()` first sets up logging:

```python
self.set_up_logging(verbose=self.options.verbose, ...)
```

and then calls `self.make_runner()`, which uses the command-line options and some knowledge about the job to construct a runner like this:

```python
runner = EMRJobRunner(
    image_version=5.10.0,
    mr_job_script=/path/to/mrjob/examples/mr_spark_wordcount.py,
    stdin=sys.stdin,
    steps=[{'jobconf': {}, 'spark_args': [], 'type': 'spark'}],
    ...
)
```

If you want to dig deeper in the code, `EMRJobRunner` is chosen by `self._runner_class()`, and its constructor arguments are chosen by `self._runner_kwargs()`.

In particular, _steps_ comes from `self._steps_desc()`, which just boils the result of `self.steps()` down into a simple JSONable format.

Some MRJobs re-define `self.steps()`, but in this particular case, our job (see [mrjob/examples/mr_spark_wordcount.py](https://github.com/Yelp/mrjob/blob/master/mrjob/examples/mr_spark_wordcount.py)) just re-defines `self.spark()`, resulting in a one-step job with a step of type `'spark'`.

Finally, `run_job()` calls `runner.run()`. In this case, it also prints the results of the job to standard output. We could have repressed this by calling the job with `-o s3://bucket/path` or `--no-cat-output`.

## 3. run inside Spark or Hadoop Streaming

We'll get into more of what `runner.run()` does below, but the gist of it is that it copies `mr_spark_wordcount.py` (and our input files) into our Spark cluster on EMR, and then calls it with `--step-num=0 --spark` and the paths of our input files:

```sh
spark-submit ... s3://bucket/path/mr_spark_wordcount.py --step-num=0 --spark s3://bucket/path/input1.txt,s3://bucket/path/input2.txt s3://bucket/path/output/
```

Spark will call our script once with the command-line arguments above. The resulting process is called the Spark _driver_.

The code path for the driver the same as above (refer back to [mrjob/job.py](https://github.com/Yelp/mrjob/blob/master/mrjob/job.py), except now when we get to `self.execute()` it notices the `--spark` switch (`self.options.spark = True`) and instead of calling `self.run_job()`, it calls `self.run_spark(step_num=0)`. `self.run_spark()` then calls the `spark()` method defined in [mrjob/examples/mr_spark_wordcount.py](https://github.com/Yelp/mrjob/blob/master/mrjob/examples/mr_spark_wordcount.py) with our input and output paths:

```python
self.spark(
    's3://bucket/path/input1.txt,s3://bucket/path/input2.txt',
    's3://bucket/path/output/'
)
```

At this point, our `spark()` method creates a `SparkContext`, and with the help of the `pyspark` library, creates several copies of itself that run different bits of code on different bits of data.

With Hadoop Streaming jobs, there is no `pyspark` to help us out, so mrjob is responsible for a bit more of the legwork; there's an example below.

# runners

The runner is responsible for getting your job into Spark or Hadoop Streaming and making it run. Runners are always a subclass of `MRJobRunner` (see [mrjob/runner.py](https://github.com/Yelp/mrjob/blob/master/mrjob/runner.py)).

Unlike with jobs, you don't have to define your runner class; mrjob picks one based on your command line arguments. For example, `-r emr` corresponds to `EMRJobRunner` in [mrjob/emr.py](https://github.com/Yelp/mrjob/blob/master/mrjob/emr.py).

Runners do three things:

 1. ship files to Spark or Hadoop
 2. construct command lines to run
 3. launch and monitor the job

Here's what happens in the code when `runner.run()` is called:

## 1. ship files to Spark or Hadoop

One of the most helpful things mrjob does is make sure the files you need to run your job are where Spark or Hadoop Streaming needs them. These may include:

 * your mrjob script (in this case mr_spark_wordcount.py)
 * a copy of the MRJob library
 * files specified in your job definition (e.g. with `add_file_arg()` or the `FILES` attribute)
 * files specified on the command line
 * files needed by bootstrap or setup scripts (more about that below)

For example, to run our job in the cloud on EMR, we not only have to instruct EMR to place mr_spark_wordcount.py and a copy of mrjob where Hadoop or Spark can see them, we also have to put a copy of these files somewhere on S3 so EMR can see them.

The `MRJobRunner`'s `run()` method (in [mrjob/runner.py](https://github.com/Yelp/mrjob/blob/master/mrjob/runner.py)) is where to start when tracing the code. Unfortunately, most of the magic happens in each runner subclass's `_run()` method (note the underscore), and these very a bit from runner to runner. (See below to learn more about individual runner classes.)

### uploading files

When you run on EMR, the first thing you have to do is make sure that files on the local filesystem that we want the job to access are copied to S3. This is handled by `self._upload_mgr`, which is an instance of `UploadDirManager`, defined in [mrjob/setup.py](https://github.com/Yelp/mrjob/blob/master/mrjob/setup.py). The main job of the `UploadDirManager` is just to keep track of which files need to be uploaded, and assign them unique names.

Not all runners need to set `self._upload_mgr`; for example, if you are running a job locally, there is no need to upload files to a remote filesystem. In our case, we're running on EMR, and `self._upload_mgr` is defined in the constructor of `EMRJobRunner`, in [mrjob/emr.py](https://github.com/Yelp/mrjob/blob/master/mrjob/emr.py):

```python
self._upload_mgr = UploadDirManager(s3_files_dir)
```

### tracking files needed by the job

Next, we need to make sure that files we want to be available to the job appear in the working directory of each task inside Hadoop/Spark. As far as Hadoop and Spark are concerned, there are basically two kinds of things you might want to make available to your job: **files** (which are basically any type of file, but just one), and **archives**, which start life as tarballs but get unpacked as directories inside Hadoop and Spark.

Both files and archives are tracked by `self._working_dir_mgr`, which is defined for all runners, and is an instance of `WorkingDirManager` (also defined in [mrjob/setup.py](https://github.com/Yelp/mrjob/blob/master/mrjob/setup.py)). `WorkingDirManager` is fairly similar to `UploadDirManager`, but it knows how to distinguish between files and archives.

In addition to **files** and **archives**, MRJob also supports **dirs**, which are just archives that MRJob creates for you by tarballing existing directories. These are converted into archives in `self._create_dir_archive()`, called from `self.run()` (both of these are in [mrjob/runner.py](https://github.com/Yelp/mrjob/blob/master/mrjob/runner.py)), and then from the point of view of the `WorkingDirManager`

Occasionally, you will see other `WorkingDirManager`s in the code. For example in `EMRJobRunner`, we also have `self._bootstrap_dir_mgr` and `self._master_node_setup_mgr`. For now, just know that these are doing the exact same thing (tracking files and archives to ship into a working directory), just for other sorts of tasks (e.g. bootstrapping the cluster).

### bringing it all together

Files get added to `self._working_dir_mgr` and `self._upload_mgr` all over the code, generally at the point that they are first created or identified. For example, on most runners, we create a copy of the mrjob library (`self._create_mrjob_zip()`, defined in [mrjob/bin.py](https://github.com/Yelp/mrjob/blob/master/mrjob/bin.py)) and then immediately add it to the relevant runner. Though this can look a bit like "spaghetti code", it's by design; this way the code can "mention" whatever files it needs to get the job done by simply adding them to the appropriate manager, and trust that they'll be taken care of later.

At some point in every job with an `UploadManager`, every file in the `WorkingDirManager` gets added to the `UploadDirManager`, usually in a method called `_add_job_files_for_upload()`. Actually uploading the files works the same way on every runner; you just call `self._upload_local_files()`, defined in [mrjob/runner.py](https://github.com/Yelp/mrjob/blob/master/mrjob/runner.py)).

These are usually the last two things we do before actually launching the job. (For an example, see `_prepare_for_launch()` in [mrjob/emr.py](https://github.com/Yelp/mrjob/blob/master/mrjob/emr.py)).

The actual work of getting files into the job's working directory is handled by Hadoop or Spark; all mrjob does is pass the appropriate command-line arguments to `hadoop`/`spark-submit`. Which brings us to...

## 2. construct command lines to run







