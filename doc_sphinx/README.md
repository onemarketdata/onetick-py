# onetick.py documentation

## Documentation strategy

The onetick.py documentation uses the autodoc sphinx extention with manual prepared structure.
It allows to expose high quality documentation for the package.
Drawbacks: every new public feature should be manually added into the structure.

The onetick.query documentation (`api/otq_api`) uses the autosummary sphinx extention.
It generates docs bases on the existed code there.
We use custom templates (the `_templates` subfolder) to hide many utilitary methods and properties
on EPs inherited from the base class. Otherwise every class would have a lot of usless methods
and generation time would be significaly increased.

## Adding new API entities

Do not forget to include a new added entities from the `./api/` subfolder
into the `_toc.yml` (table of content file)

## Jupyter notebooks and their resources

Jupyter notebooks and markdown files are valid types of documents that could be added into the TOC.
Example is the `./static/getting_started/` folder.

Sphinx (via the `myst-nb` extension) runs all notebooks and markdown files before adding them into documentation.
It is quite convenient feature to check that all notebooks work properly, however it adds into the building time.
Execution is controlled by the `nb_execution_mode` option in `conf.py`
(results are cached in `.jupyter_cache`), and is switched off when the `MARKDOWN` environment variable is set.
But please do not commit changes that disable execution, since we want to check integrations in gitlab pipelines.

## Static docs resources

The static `.rst` pages use doctest extention to express runnable examples. We use the pytest to validate
them, and therefore session and common resource are in the `conftest.py`.

To run doctests from documentation pages and from docstrings use:

    uv run pytest -n auto --doctest-glob='*.rst' --doctest-modules \
        ./tests/docs ./doc_sphinx/static ./doc_sphinx/api ./src/onetick/py

## Generating documentation

Full documentation building process consists of:

- Dynamically executing the code from markdown files and jupyter notebooks and generating the pages from them
- Generating static HTML documentation
- Spell check
- Generating static Markdown documentation (also concatenated into `llms-full.txt`)

To build the full documentation (the default `html` target does all of the above) use:

    uv run doc_sphinx/build.sh

To build only markdown documentation (without executing notebooks) use:

    MARKDOWN=1 uv run doc_sphinx/build.sh markdown

You may need to manually install these dependencies in your system:

    make
    enchant-2
    graphviz

Possible way to host it using python:

    python3 -m http.server -d doc_sphinx/_build/html/ <port-to-expose>

## Generate 'internal' documentation

Use the `TAGS=Internal` flag to also build internal parts of the documentation:

    TAGS=Internal uv run doc_sphinx/build.sh

It enables blocks with scope `.. only:: Internal`.
Whole pages can also be hidden from external docs by adding them to `exclude_patterns`
when `tags.has('Internal')` is false (see the commented example in `conf.py`).

## Cheat sheet

Link formatting:

- to add custom link add anchor `.. _anchor_name:` (leading underscore required)
  and use it with ``` :ref:`link title <anchor_name>` ```
- it is also possible to add custom link to python object ``` :class:`custom name <onetick.py.Source>` ```
- to add link with full path but show only last object use `~` (``` :class:`~onetick.py.Source` ``` -> `Source`)
- it is also possible to link on already visible for instance in class method `Source.first` `Source`
  can be linked as ``` :class:`Source` ```(order of resolving link can be reversed with `.` ``` :class:`.Source` ```;
  see also [sphinx docs][sphinx-xref])

[sphinx-xref]: https://www.sphinx-doc.org/en/master/usage/restructuredtext/domains.html#cross-referencing-python-objects
