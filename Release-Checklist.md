(You'll want to do all this in a virtualenv so that you can use `pip`.)

* hand-test
* style checks:
  * run (in Python 2) `pyflakes $(find mrjob tests -name '*.py' | grep -v _vendor)`
  * run (in Python 2) `pep8 mrjob tests --ignore E114,E116,E266,E731 --exclude=examples,_vendor,test_parse.py,.#*`
* check `git log` for any contributors we missed:
  * `git log v0.x.y.. --pretty=format:"%an <%ae>" | sort | uniq | sort -k 2`
     * (`v0.x.y` is the most recent release)
* find files with out-of-date copyright notices and update:
  * `grep -L 2018 $(git diff v0.x.y --name-only mrjob tests setup.py | grep -v _vendor)`
* do final code review of diff from last release:
  * `git diff v0.x.y`
  * use Compare view on GitHub if GitHub's web interface can handle it
* update `CHANGES.txt`
  * check against version milestone on GitHub
    * look at pull requests for the milestone too, and use their numbers when no issue number is available
  * check against diff
* update `docs/whats-new.rst`
* make sure new features in docs are called out with `.. versionadded`
* update `mrjob.__version__` in `mrjob/__init__.py`
* update "Stable Version" in `README.rst` to be the current version
* build docs, and proofread changes:
  * `pip install -r docs/requirements.txt; python setup.py build_sphinx`
* make sure PyPI can handle `README.rst`
  * `pip install docutils==0.8`
  * `rst2html.py --halt=warning README.rst`
* push to GitHub: `git push upstream master`
* double-check that tests pass (either wait for [Travis CI](https://travis-ci.org/Yelp/mrjob?branch=master), or run `tox`)
* tag on GitHub:
  * `git tag -a v0.x.y` (copy tag contents from `CHANGES.txt`)
  * `git push upstream v0.x.y`
* remove files not checked in: `git clean -fdx` (otherwise these may end up in the wheel file we upload to PyPI)
* upload to PyPI:
  * `pip install wheel`
  * `python setup.py sdist bdist_wheel upload`
* try installing the new version: `pip install --upgrade mrjob`
* double-check that PyPI can handle `README.rst`
  * `python setup.py sdist register --strict`
    * if this fails, edit `README.rst` and try again until it works (no need to commit)
  * **do not delete your release from PyPI** in an attempt to fix the README; it will not let you re-upload the tarball. Just use `register`.
* build docs and upload them to PyPI
  * `pip install -r docs/requirements.txt`
  * `python setup.py build_sphinx`
  * `python setup.py upload_sphinx`
* update `mrjob.__version__` in `master` to be the next dev version (`v0.w.z.dev0`)
* close [milestone on GitHub](https://github.com/Yelp/mrjob/milestones) for the version you just released
* announce on [mrjob Google Group](https://groups.google.com/forum/#!forum/mrjob)