# Contributing and developing guide

## Source code

The `onetick-py` codebase is located on internal OneTick server.
You should already have been given the access to it: <https://gitlab.sol.onetick.com/>.

Use `git clone --recursive` command to download source code of `onetick-py` and its submodules locally.

`onetick-py` project is also uploaded to [GitHub](https://github.com/onemarketdata/onetick-py),
but the copy there is not used for development and doesn't include all files and directories.

### Windows

`onetick-py` project may have some symbolic links in its source code.

Symbolic links don't work on Windows by default
(more info here <https://github.com/git-for-windows/git/wiki/Symbolic-Links>).

To enable them, you need to configure git appropriately:

```bash
git clone -c core.symlinks=true --recursive ...
```

## Development

### uv

`onetick-py` uses [uv](https://docs.astral.sh/uv) for project development.

After cloning the project and installing `uv` use `uv` commands to easily set up development environment.

For example, `uv run` will automatically
create a python virtual environment in `.venv` directory for the default python version,
install all the needed packages,
and run the command in this environment:

```bash
uv run pytest tests/core
```

`uv` commands can be run with different python versions:

```bash
uv run --python 3.14 pytest tests/core/test_math.py
```

`uv add` command can be used to update project dependencies and the lockfile:

```bash
uv add 'pandas>100.0.0'        # project dependencies
uv add --dev 'pytest>100.0.0'  # development dependencies
```

Packages in the lockfile can be upgraded too
(e.g. for fixing security vulnerabilities without updating `onetick-py` dependencies):

```bash
uv lock --upgrade-package onetick-query-webapi
```

See the `uv` documentation for the full list of available features.

### pip

It should also be possible to set up the environment manually
using standard python package manager [pip](https://pip.pypa.io/en/stable/getting-started/)
and module [venv](https://docs.python.org/3/library/venv.html).

This is pretty much the same thing that `uv` does:

```bash
# create virtual environment and activate it
# (also update pip to support --group parameter)
python -m venv --upgrade-deps .venv
source .venv/bin/activate
# install project's and development dependencies and install onetick-py from current directory in "editable" mode
pip install --group pyproject.toml:dev -e .
pytest tests/core
```

## Versioning

In `onetick-py` project we use semantic versioning similar to the one described in <https://semver.org>,
but with some differences.

We use version consisting from three digits: major, minor and patch version:

- *major* version is reserved to be updated manually only when some global project milestones are achieved
- *minor* version is used to create new releases
- *patch* version is used to apply fixes to those releases

## Release process

In `onetick-py` project we have semi-automatic release process.

Each commit to default branch has a manual button to run Gitlab CI/CD job
that will create new release by doing the following:

- incrementing *minor* version (e.g. version 1.2.0 will become 1.3.0)
- updating changelog file with the new section
- adding new tag with this version to git
- creating release branch in the format `release/major.minor.x` (e.g. release/1.3.x)
- adding new release entry to
  [Gitlab Releases page](https://gitlab.sol.onetick.com/solutions/py-onetick/onetick-py/-/releases)
- deploying new version of code and documentation to pip server and documentation server.

Each commit to the release branch also has a manual button to run Gitlab CI/CD job
that will apply a fix to the release by doing the following:

- incrementing *patch* version (e.g. version 1.3.0 will become 1.3.1)
- updating changelog file with the new section
- adding new tag with this version to git
- updating existing release entry in
  [Gitlab Releases page](https://gitlab.sol.onetick.com/solutions/py-onetick/onetick-py/-/releases)
- deploying new version of code and documentation to pip server and documentation server.

### Manual deployment

To manually build the package from the current source code and upload it to the internal pip server
(<https://pip.sol.onetick.com>) use:

```bash
cd ./scripts
./upload.sh
```

## Changelog

Every merge request that introduce some user-facing changes should be extended with changelog.

New changelog messages should be put ***only*** into the `## [Unreleased]` section
of the [CHANGELOG.md](CHANGELOG.md) file.

After new release comes out,
this section will be automatically renamed to the corresponding release version,
and the new version of the changelog file will be commited to default or release branch.

We use the same format for subsections' names as described here <https://keepachangelog.com>.
We have one special subsection name `### Backward incompatible changes`.

## Doctest

- We run doctests using the `pytest`, it has a corresponding extention.
  We use common context of globals with goal to simplify examples.
  For intstance, we extend the context with the `otp` object
  to prevent writing `import onetick.py as otp` for every example.
  The pytest proposes the `doctest_namespace` fixture to extend globals.
  In our package we define it in the `./src/onetick/py/conftest.py`.
  If you want to use a 3rd party module in examples, then it is the good place to define.
  The default `otp.Session` is also defined there with predefined databases that available in all examples.
  Please, extend existing databases or add new in defined there session.
- We collect all examples in docstrings and prepare jupiter snippets.
  We treat snippet as set of consecutive doctest.Example without output (only last doctestExample may have an output).
  To provide readable autogenerated documentation/snippets we skip doctest test setup and cleanup
- The doctest resources (external otqs, csv, configs ...) are situated in the `./doctest_resources` folder;
  the otp.Session includes it in the `./src/onetick/py/conftest.py`
- Doctests from docstrings and from `.rst` documentation pages can be run with:

  ```bash
  uv run pytest -n auto --doctest-glob='*.rst' --doctest-modules \
      ./tests/docs ./doc_sphinx/static ./doc_sphinx/api ./src/onetick/py
  ```

  Doctests of a single module: `uv run pytest src/onetick/py/core/source.py`
  (`--doctest-modules` is enabled by default in `pytest.ini`).

### Documentation rules

- enum parameters should be string; for example for type of joins use 'outer', 'inner', 'left'
- every new public feature should be documented in the `doc_sphinx/api`

### Snippets rules

- nameless snippets would not be added
- Snippet should have unique name (`docs(snippets)` ci job checks that)
- It is better to skip snippet setup/output

### Format recommendations

- do not need to specify default value in the `Parameters` section because default values are visible in interface.
  Drawback: if default value is changed, then we will need to update doc.
  The same is about optional due the same reasons
- reference to parameter or constant should be wrapped into double backquotes `` ` ``
- reference to the 3rd party web sites: conf.py (the `extlink` option) and example in the Source.head
- use the `Returns` section in pydocs instead of annotation, because annotations generate ugly names
  (It doesn't mean that you should not add return type annotation)
- try to use links to other classes and functions

### How-To

- give name to a snippet - use directive `# OTdirective: snippet-name: <example_name>;`
- drop docstring.Example from documentation (but not from test execution) - `# OTdirective: skip-example: ;`
- nested names - it is better to name snippets with similar logic using nested names:
  for instance `mean` and `vwap` aggregations can be named as `Source.aggregations.mean` and `Source.aggregations.vwap`
  in this case snippets will be generated in dropdown Source -> aggregations

## Python versions support

- We aim to support all relevant python versions <https://devguide.python.org/versions/>,
  which means we support last 5 versions of python
  (new version comes every year, and every python release is supported for 5 years).
- There will be a time window between the release of the new python version and adding its support to `onetick-py`,
  as we need to implement the code changes and testing.
- The support of the oldest python version may also be dropped every year, if it seems reasonable.
- Currently we support python versions **3.10, 3.11, 3.12, 3.13, 3.14**.
- Python version **3.12** is assumed to be default and is used for development and testing and CI/CD pipelines.
- Keep in mind that some language features are available only for specific versions.
  We collected backports in the `./src/onetick/py/backports.py` file,
  so you can use it in your code to DRY with imports like `from onetick.py.backports import Self`.

## Documentation suggestions

- start with the simplest example illustrating the most common functionality
- try to come up with (simple) examples based on business cases
- do not assume any knowledge of OneTick / don't use OneTick jargon (e.g., EP names)
- use `otp.run(q, ...)` in the examples as opposed to deprecated `q.to_df()`, `q()`, etc
- spell check
- give intuitive names to variables
