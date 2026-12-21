from typing import Literal, get_args

from onetick.py.otq import otq

from onetick.py.core.source import Source
from onetick.py.core._source.query_parameters import QueryParameters

from .. import types as ott
from .. import utils

from .common import update_node_tick_type, _get_symbol_with_db


_ConfigType = Literal['locator_entry', 'db_time_intervals']
_MaxPossibleLoadedDate = Literal['today', 'end_date']
_SchemasToShow = Literal['union_of_fields', 'each_schema']


class DbShowConfig(Source):

    _PROPERTIES = Source._PROPERTIES + ['_db_name', '_config_type']

    _CONFIG_TYPES = get_args(_ConfigType)

    def __init__(
        self,
        *,
        db_name: str | None = None,
        config_type: _ConfigType = 'locator_entry',
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type: str = 'ANY',
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        Shows the specified configuration for a database.

        Parameters
        ----------
        db_name: str, optional
            Specifies the database name to get the configuration for.
            If not specified, the database name is extracted from the bound symbol.

            And if the database specified in this parameter is not available there, OneTick may return exception.
        config_type: str
            ``db_time_intervals``, ``locator_entry`` (default).

            If ``locator_entry`` is specified, a string representing db's locator entry along with ``VDB_FLAG``
            (this flag equals 1 when the database is virtual and 0 otherwise) will be returned.

            If ``db_time_intervals`` is specified, then time intervals configured in the locator file
            will be propagated including additional information, such as ``LOCATION``, ``ARCHIVE_DURATION``,
            ``DAY_BOUNDARY_TZ``, ``DAY_BOUNDARY_OFFSET``, ``ALTERNATIVE_LOCATIONS``, etc.
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol name to bind to the OneTick's graph node.

            If parameter ``db_name`` is not specified, this event processor takes the database only from the symbol,
            so the symbols should be of the form ``<db_name>::`` or ``<db_name>::<some symbol name>``.
            If parameter ``db`` is set, the symbol is bound as ``<db>::<symbol>``,
            otherwise the symbol must contain the database name.

            If the value is not a string (e.g. :class:`Source`), it is used as is
            (so the symbols must contain the database name) and parameter ``db`` can't be set.

            If neither ``symbol`` nor ``db`` is set,
            the symbols from :py:func:`otp.run <onetick.py.run>` are used.
        db: str, optional
            Name of the database.
            It is bound to the OneTick's graph node as a part of the symbol (``<db>::`` or ``<db>::<symbol>``),
            so symbols can't be passed to :py:func:`otp.run <onetick.py.run>` if this parameter is set.

            If not set, the database should be specified in ``symbol``
            or in the symbols of :py:func:`otp.run <onetick.py.run>`.
        tick_type: str
            Tick type to set on the OneTick's graph node.

            Default: ``ANY``
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        | **DB/SHOW_CONFIG** OneTick event processor
        | :py:meth:`onetick.py.db._inspection.DB.show_config`.

        Examples
        --------

        Show locator entry of the database:

        >>> data = otp.DbShowConfig()
        >>> df = otp.run(data, symbols='US_COMP_SAMPLE::', start=otp.dt(2024, 1, 2), end=otp.dt(2024, 1, 3))
        >>> print(df['LOCATOR_STRING'][0])  # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
        <DB ARCHIVE_COMPRESSION_TYPE="NATIVE_PLUS_GZIP" ... ID="US_COMP_SAMPLE" ...>
            <LOCATIONS >
                <LOCATION ACCESS_METHOD="file" ... END_TIME="20380101000000" ... START_TIME="20240101000000" />
            </LOCATIONS>
        </DB>

        The database can also be set with parameter ``db``,
        e.g. show time intervals configured in the locator for the database:

        >>> data = otp.DbShowConfig(config_type='db_time_intervals', db='US_COMP_SAMPLE')
        >>> df = otp.run(data, start=otp.dt(2024, 1, 2), end=otp.dt(2024, 1, 3))
        >>> df  # doctest: +ELLIPSIS
                Time     START_DATE       END_DATE  GROWABLE_ARCHIVE_FLAG  ARCHIVE_DURATION ... DAY_BOUNDARY_TZ ...
        0 2024-01-02  1704067200000  2145916800000                      0                 0 ...         EST5EDT ...

        Show time intervals of several databases at once
        (the result is a dictionary with a dataframe for each symbol):

        >>> data = otp.DbShowConfig(config_type='db_time_intervals')
        >>> data = data[['START_DATE', 'END_DATE', 'DAY_BOUNDARY_TZ']]
        >>> res = otp.run(data, symbols=['US_COMP_SAMPLE::', 'LSE_SAMPLE::'],
        ...               start=otp.dt(2024, 1, 2), end=otp.dt(2024, 1, 3))
        >>> res['US_COMP_SAMPLE::']
                Time     START_DATE       END_DATE DAY_BOUNDARY_TZ
        0 2024-01-02  1704067200000  2145916800000         EST5EDT
        >>> res['LSE_SAMPLE::']
                Time  START_DATE       END_DATE DAY_BOUNDARY_TZ
        0 2024-01-02           0  2145916800000             GMT
        """
        if self._try_default_constructor(**kwargs):
            return

        if config_type not in self._CONFIG_TYPES:
            raise ValueError(f"Unsupported value for parameter 'config_type': '{config_type}'. "
                             f"Supported values: {', '.join(self._CONFIG_TYPES)}")

        self._db_name = db_name
        self._config_type = config_type

        if config_type == 'locator_entry':
            schema = {
                # the length of this string field depends on the length of the locator entry
                'LOCATOR_STRING': ott.varstring,
                'VDB_FLAG': int,
            }
        else:
            schema = {
                'START_DATE': int,
                'END_DATE': int,
                'GROWABLE_ARCHIVE_FLAG': int,
                'ARCHIVE_DURATION': int,
                'LOCATION': ott.string[256],
                'DAY_BOUNDARY_TZ': ott.string[256],
                'DAY_BOUNDARY_OFFSET': int,
                'ALTERNATIVE_LOCATIONS': ott.varstring,
            }

        super().__init__(
            _base_ep_func=lambda: self.base_ep(tick_type=tick_type),
            _symbols=_get_symbol_with_db(db, symbol),
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, tick_type='ANY'):
        ep = otq.DbShowConfig(
            db_name=self._db_name or '',
            config_type=self._config_type.upper(),
        )
        src = Source(ep)
        src.tick_type(tick_type)
        return src


class DbShowLoadedTimeRanges(Source):

    _PROPERTIES = Source._PROPERTIES + [
        '_use_cache', '_max_possible_loaded_date', '_prefer_speed_over_accuracy',
    ]

    _MAX_POSSIBLE_LOADED_DATES = get_args(_MaxPossibleLoadedDate)

    def __init__(
        self,
        *,
        use_cache: bool = True,
        max_possible_loaded_date: _MaxPossibleLoadedDate = 'today',
        prefer_speed_over_accuracy: bool = False,
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type: str = 'ANY',
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        For a specified database within the queried interval this event processor (EP) shows loaded tick time ranges:

        * start/end dates
        * start/end timestamps
        * number of loaded and total partitions
          (the latter is important for virtual databases, for regular databases number of total partitions is always 1)
        * ``IS_MEMORY_DB`` flag indicating whether interval is loaded from memory database or archive
          (it is unavailable in older OneTick versions and set to -1 in this case).

        It shows the start date and end date and builds timestamps from these dates,
        with zero hour, minute, and second and with database time zone.

        It also does a boundary check, and if the loaded time range intersects with the queried interval,
        while the query start date time is greater than the start range,
        then the query start date and time will be shown.

        Similarly, if the query end date and time is lesser than the end range,
        the query end date and time will be shown.

        If the date is not loaded, it will still be present in results, with ``NUM_LOADED_PARTITIONS=0``.

        If there is an intersection between memory and archive intervals,
        the intersection is always considered part of memory db (``IS_MEMORY_DB=1``).

        Parameters
        ----------
        use_cache: bool
            If set to **True**, the event processor will use the cached results
            (see the ``META_DATA_CACHE_FILE`` in the Locator Variables documentation), if available.
            If the cache is available only up to some point,
            the rest of the data will be calculated and merged with the cache contents.
            If set to **False**, all the data will be recalculated even if the cache is available.
            Under no circumstances will the cache be updated.

            Default: **True**
        max_possible_loaded_date: str
            Possible values are ``today`` and ``end_date``.
            If set to ``today`` (default), the dates in the future are not returned by this event processor.
            If set to ``end_date``, returned ticks cover full time span of the query.

            Default: ``today``
        prefer_speed_over_accuracy: bool
            If set to **True**, the event processor will use consider as loaded all days
            for which database's archive directory, configured in the locator file,
            has a corresponding subdirectory with name in format YYYYMMDD,
            without checking whether that subdirectory has a file named index.
            The check for the existence of index file may be expensive, in terms of time it takes,
            when the file resides on NFS or on object storage, such as S3.

            Default: **False**
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol name to bind to the OneTick's graph node.

            Input symbols for the queries that involve this event processor
            should be of the form ``<db_name>::`` or ``<db_name>::<some symbol name>``,
            so if parameter ``db`` is set, the symbol is bound as ``<db>::<symbol>``,
            otherwise the symbol must contain the database name.

            If the value is not a string (e.g. :class:`Source`), it is used as is
            (so the symbols must contain the database name) and parameter ``db`` can't be set.

            If neither ``symbol`` nor ``db`` is set,
            the symbols from :py:func:`otp.run <onetick.py.run>` are used.
        db: str
            Name of the database.
            It is bound to the OneTick's graph node as a part of the symbol (``<db>::`` or ``<db>::<symbol>``),
            so symbols can't be passed to :py:func:`otp.run <onetick.py.run>` if this parameter is set.

            If not set, the database should be specified in ``symbol``
            or in the symbols of :py:func:`otp.run <onetick.py.run>`.
        tick_type: str
            Tick type to set on the OneTick's graph node.

            Default: ``ANY``
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        | **DB/SHOW_LOADED_TIME_RANGES** OneTick event processor
        | :py:meth:`onetick.py.db._inspection.DB.dates`
        | :py:attr:`onetick.py.db._inspection.DB.last_date`

        Examples
        --------

        Show loaded time ranges of the database:

        >>> data = otp.DbShowLoadedTimeRanges(db='US_COMP_SAMPLE')
        >>> data = data[['START_DATE', 'END_DATE', 'START_TIMESTAMP', 'END_TIMESTAMP', 'NUM_LOADED_PARTITIONS']]
        >>> otp.run(data, start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 8))
                Time  START_DATE  END_DATE     START_TIMESTAMP       END_TIMESTAMP  NUM_LOADED_PARTITIONS
        0 2024-02-01    20240201  20240202 2024-02-01 00:00:00 2024-02-02 20:30:00                      1
        1 2024-02-01    20240203  20240204 2024-02-02 20:30:00 2024-02-04 20:30:00                      0
        2 2024-02-01    20240205  20240207 2024-02-04 20:30:00 2024-02-07 20:30:00                      1

        The databases can also be set with the symbols in :py:func:`otp.run <onetick.py.run>`,
        e.g. to show loaded time ranges of several databases at once
        (the result is a dictionary with a dataframe for each symbol):

        >>> data = otp.DbShowLoadedTimeRanges()
        >>> data = data[['START_DATE', 'END_DATE', 'NUM_LOADED_PARTITIONS']]
        >>> res = otp.run(data, symbols=['US_COMP_SAMPLE::', 'LSE_SAMPLE::'],
        ...               start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 6))
        >>> res['US_COMP_SAMPLE::']
                Time  START_DATE  END_DATE  NUM_LOADED_PARTITIONS
        0 2024-02-01    20240201  20240202                      1
        1 2024-02-01    20240203  20240204                      0
        2 2024-02-01    20240205  20240205                      1
        >>> res['LSE_SAMPLE::']
                Time  START_DATE  END_DATE  NUM_LOADED_PARTITIONS
        0 2024-02-01    20240201  20240206                      1
        """
        if self._try_default_constructor(**kwargs):
            return

        if max_possible_loaded_date not in self._MAX_POSSIBLE_LOADED_DATES:
            raise ValueError(f"Unsupported value for parameter 'max_possible_loaded_date': "
                             f"'{max_possible_loaded_date}'. "
                             f"Supported values: {', '.join(self._MAX_POSSIBLE_LOADED_DATES)}")

        self._use_cache = use_cache
        self._max_possible_loaded_date = max_possible_loaded_date
        self._prefer_speed_over_accuracy = prefer_speed_over_accuracy

        schema = {
            'START_DATE': ott._int,
            'END_DATE': ott._int,
            'START_TIMESTAMP': ott.msectime,
            'END_TIMESTAMP': ott.msectime,
            'NUM_TOTAL_PARTITIONS': ott._int,
            'NUM_LOADED_PARTITIONS': ott._int,
            'IS_MEMORY_DB': ott._int,
        }

        super().__init__(
            _base_ep_func=lambda: self.base_ep(tick_type=tick_type),
            _symbols=_get_symbol_with_db(db, symbol),
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, tick_type='ANY'):
        # parameters are not passed if they have default values,
        # because they are not supported by older OneTick builds
        ep_kwargs = {}
        if self._max_possible_loaded_date != 'today':
            ep_kwargs['max_possible_loaded_date'] = self._max_possible_loaded_date.upper()
        if self._prefer_speed_over_accuracy:
            ep_kwargs['prefer_speed_over_accuracy'] = self._prefer_speed_over_accuracy
        ep = otq.DbShowLoadedTimeRanges(use_cache=self._use_cache, **ep_kwargs)
        src = Source(ep)
        src.tick_type(tick_type)
        # OTDEV-35248: field IS_MEMORY_DB was unavailable in older OneTick versions
        # we add it manually to keep the schema consistent
        src = src.table(strict=False, **{
            'IS_MEMORY_DB': ott._int(-1),
        })
        return src


class DbShowTickTypes(Source):

    _PROPERTIES = Source._PROPERTIES + [
        '_use_cache', '_show_schema', '_schemas_to_show', '_include_memdb',
    ]

    _SCHEMAS_TO_SHOW = get_args(_SchemasToShow)

    def __init__(
        self,
        *,
        use_cache: bool = True,
        show_schema: bool = False,
        schemas_to_show: _SchemasToShow = 'union_of_fields',
        include_memdb: bool = True,
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type: str = 'ANY',
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        Shows tick types for a specified database.

        Parameters
        ----------
        use_cache: bool
            If set to **True**, the event processor will use the cached results
            (see the ``META_DATA_CACHE_FILE`` description in the OneTick Installation and Administration Guide)
            if available.
            If the cache is available only up to some point,
            the rest of the data will be calculated and merged with the cache contents.
            If set to **False**, all the data will be re-calculated even if cache is available.
            Under no circumstances will the cache be updated.

            Default: **True**
        show_schema: bool
            If set to **True**, for each tick type its schema will be shown (names, types and sizes of fields).

            Default: **False**
        schemas_to_show: str
            Have an effect only if ``show_schema`` is **True**.
            If set to ``union_of_fields``, only one of the occurrence of the field with its type is displayed
            for whatever field name ever was for that tick type.
            When set to ``each_schema``, each field for a given tick type is displayed
            as many times as it appears in schemas. Indexing of various schemes is performed.
            It is possible that the same field will have different types for different dates.

            Default: ``union_of_fields``
        include_memdb: bool
            Setting this parameter to **True** will return result from memory databases too.
            Otherwise only the archive databases will be used.

            Default: **True**
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol name to bind to the OneTick's graph node.

            Input symbols for the queries that involve this event processor
            should be of the form ``<db_name>::`` or ``<db_name>::<some symbol name>``,
            so if parameter ``db`` is set, the symbol is bound as ``<db>::<symbol>``,
            otherwise the symbol must contain the database name.

            If the value is not a string (e.g. :class:`Source`), it is used as is
            (so the symbols must contain the database name) and parameter ``db`` can't be set.

            If neither ``symbol`` nor ``db`` is set,
            the symbols from :py:func:`otp.run <onetick.py.run>` are used.
        db: str
            Name of the database.
            It is bound to the OneTick's graph node as a part of the symbol (``<db>::`` or ``<db>::<symbol>``),
            so symbols can't be passed to :py:func:`otp.run <onetick.py.run>` if this parameter is set.

            If not set, the database should be specified in ``symbol``
            or in the symbols of :py:func:`otp.run <onetick.py.run>`.
        tick_type: str
            Tick type to set on the OneTick's graph node.

            Default: ``ANY``
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        | **DB/SHOW_TICK_TYPES** OneTick event processor
        | :py:meth:`onetick.py.db._inspection.DB.tick_types`
        | :py:meth:`onetick.py.db._inspection.DB.schema`

        Examples
        --------

        Show tick types of the database:

        >>> data = otp.DbShowTickTypes(db='US_COMP_SAMPLE')
        >>> df = otp.run(data, start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 2))
        >>> df  # doctest: +ELLIPSIS
                Time TICK_TYPE_NAME
        0 2024-02-01            DAY
        1 2024-02-01            IND
        2 2024-02-01           LULD
        ...

        Show tick types of the database with their schemas:

        >>> data = otp.DbShowTickTypes(show_schema=True, db='US_COMP_SAMPLE')
        >>> data = data[['TICK_TYPE_NAME', 'FIELD_NAME', 'FIELD_TYPE_NAME', 'FIELD_SIZE']]
        >>> otp.run(data, start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 2))  # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
                  Time TICK_TYPE_NAME   FIELD_NAME   FIELD_TYPE_NAME  FIELD_SIZE
        0   2024-02-01            DAY        CLOSE       TYPE_DOUBLE           8
        1   2024-02-01            DAY     EXCHANGE       TYPE_STRING           4
        2   2024-02-01            DAY         HIGH       TYPE_DOUBLE           8
        ...

        The databases can also be set with the symbols in :py:func:`otp.run <onetick.py.run>`,
        e.g. to show tick types of several databases at once
        (the result is a dictionary with a dataframe for each symbol):

        >>> data = otp.DbShowTickTypes()
        >>> res = otp.run(data, symbols=['US_COMP_SAMPLE::', 'LSE_SAMPLE::'],
        ...               start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 2))
        >>> {symbol: list(df['TICK_TYPE_NAME']) for symbol, df in res.items()}  # doctest: +NORMALIZE_WHITESPACE
        {'US_COMP_SAMPLE::': ['DAY', 'IND', 'LULD', 'MKT', 'NBBO', 'QTE', 'STAT', 'TRD'],
         'LSE_SAMPLE::': ['DAY', 'IND', 'MKT', 'PRL_FULL', 'QTE', 'STAT', 'TRD']}
        """
        if self._try_default_constructor(**kwargs):
            return

        if schemas_to_show not in self._SCHEMAS_TO_SHOW:
            raise ValueError(f"Unsupported value for parameter 'schemas_to_show': '{schemas_to_show}'. "
                             f"Supported values: {', '.join(self._SCHEMAS_TO_SHOW)}")

        self._use_cache = use_cache
        self._show_schema = show_schema
        self._schemas_to_show = schemas_to_show
        self._include_memdb = include_memdb

        schema: dict[str, type] = {
            'TICK_TYPE_NAME': ott.string[64],
        }
        if show_schema:
            schema.update({
                'FIELD_NAME': ott.string[128],
                'FIELD_TYPE': ott._int,
                'FIELD_TYPE_NAME': ott.string[32],
                'FIELD_SIZE': ott._int,
            })
            if schemas_to_show == 'each_schema':
                schema['SCHEMA_INDEX'] = ott._int

        super().__init__(
            _base_ep_func=lambda: self.base_ep(tick_type=tick_type),
            _symbols=_get_symbol_with_db(db, symbol),
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, db=utils.adaptive, tick_type=utils.adaptive):
        # parameter is not passed if it has default value,
        # because it is not supported by older OneTick builds
        ep_kwargs = {}
        if self._schemas_to_show != 'union_of_fields':
            ep_kwargs['schemas_to_show'] = self._schemas_to_show.upper()
        ep = otq.DbShowTickTypes(
            use_cache=self._use_cache,
            show_schema=self._show_schema,
            include_memdb=self._include_memdb,
            **ep_kwargs,
        )
        src = Source(ep)
        src.tick_type(tick_type)
        return src


class ShowArchiveStats(Source):

    def __init__(
        self,
        *,
        symbol=utils.adaptive,
        db: str | None = None,
        tick_type=utils.adaptive,
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        This event processor (EP) shows various stats about the queried symbol,
        as well as an archive as a whole for each day within the queried interval.
        Accelerator databases are not supported.
        Memory databases will be ignored even within their life hours.
        ``TICK_SEARCH_MAX_DAY_BOUNDARY_OFFSET_SEC`` is ignored by this event processor.

        Output fields:

        * **DATE** - the archive data date, as an integer in YYYYMMDD format.
          This field is returned only by OneTick builds since 20261102 and it's not included in the schema.
        * **COMPRESSION_TYPE** - archive compression type.
          In older archives native compression flag is not stored,
          so for example for gzip compression this field may say "GZIP or NATIVE_PLUS_GZIP".
          The meta_data_upgrader.exe tool can be used to determine and inject that information in such cases
          in order to get a more precise result in this field.
        * **TIME_RANGE_VALIDITY** - whether lowest and highest loaded timestamps (see below) are known.
          Like native compression flag, this information is missing in older archives
          and can be added using **meta_data_upgrader** tool.
        * **LOWEST_LOADED_DATETIME** - the lowest loaded timestamp for the queried interval (across all symbols)
        * **HIGHEST_LOADED_DATETIME** - the highest loaded timestamp for the queried interval (across all symbols)
        * **TOTAL_TICKS** - the number of ticks for the queried interval (across all symbols).
          Also missing in older archives and can be added using **meta_data_upgrader**.
          If not available, -1 will be returned.
        * **SYMBOL_DATA_SIZE** - the size of the symbol in archive in bytes.
          This information is also missing in older archives, however the other options, it cannot later be added.
          In such cases -1 will be returned.
        * **TOTAL_SYMBOLS** - the number of symbols for the queried interval.
          If not available, -1 will be returned.
        * **TOTAL_SIZE** - archive size in bytes for the queried interval
          (including the garbage potentially accumulated during appends).
          If not available, -1 will be returned.
        * **ARCHIVE_MODIFICATION_TIME** - the latest modification time of the archive.
          If not available, 0 Unix epoch time will be returned.
        * **NATIVE_COMPR_HEADERS_SIZE**
          If not available, -1 will be returned.

        Parameters
        ----------
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol(s) from which data should be taken.
            If set, will override the value specified in :py:func:`otp.run <onetick.py.run>`.
        db: str, optional
            Database name to set on the OneTick's graph node.

            The database must be set explicitly either in this parameter or in the symbols
            (parameter ``symbol`` or symbols of :py:func:`otp.run <onetick.py.run>`).

            Note that this EP shows stats of the database set in this parameter
            even if the symbol has another database.
        tick_type: str
            Tick type to set on the OneTick's graph node.
            Default: ANY.
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        | **SHOW_ARCHIVE_STATS** OneTick event processor
        | :py:meth:`onetick.py.db._inspection.DB.show_archive_stats`

        Examples
        --------

        Show archive stats of the database for each day of the queried interval:

        >>> data = otp.ShowArchiveStats(db='US_COMP_SAMPLE')
        >>> df = otp.run(data, symbols='AAPL', start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 6))
        >>> df[['Time', 'COMPRESSION_TYPE', 'LOWEST_LOADED_DATETIME', 'HIGHEST_LOADED_DATETIME',
        ...     'TOTAL_TICKS', 'TOTAL_SYMBOLS']]
                         Time COMPRESSION_TYPE LOWEST_LOADED_DATETIME HIGHEST_LOADED_DATETIME TOTAL_TICKS TOTAL_SYMBOLS
        0 2024-02-01 00:00:00 NATIVE_PLUS_GZIP             2024-02-01     2024-02-01 20:15:00   826170303          3308
        1 2024-02-01 20:30:00 NATIVE_PLUS_GZIP             2024-02-02     2024-02-02 20:15:00   785761810          3289
        2 2024-02-04 20:30:00 NATIVE_PLUS_GZIP             2024-02-05     2024-02-05 20:15:00   608045070          3315
        3 2024-02-05 20:30:00 NATIVE_PLUS_GZIP             2024-02-06     2024-02-06 20:15:00   598558768          3290

        Show archive stats of several databases at once
        (the result is a dictionary with a dataframe for each symbol):

        >>> data = otp.ShowArchiveStats()
        >>> res = otp.run(data, symbols=['US_COMP_SAMPLE::AAPL', 'LSE_SAMPLE::VOD'],
        ...               start=otp.dt(2024, 2, 1, 12), end=otp.dt(2024, 2, 1, 13))
        >>> res['US_COMP_SAMPLE::AAPL'][['Time', 'DATE', 'COMPRESSION_TYPE', 'TOTAL_SYMBOLS']]
                         Time      DATE  COMPRESSION_TYPE  TOTAL_SYMBOLS
        0 2024-02-01 12:00:00  20240201  NATIVE_PLUS_GZIP           3308
        >>> res['LSE_SAMPLE::VOD'][['Time', 'DATE', 'COMPRESSION_TYPE', 'TOTAL_SYMBOLS']]
                         Time      DATE          COMPRESSION_TYPE  TOTAL_SYMBOLS
        0 2024-02-01 12:00:00  20240201  GZIP or NATIVE_PLUS_GZIP          61882
        """
        if self._try_default_constructor(**kwargs):
            return

        schema = {
            'COMPRESSION_TYPE': ott.string[32],
            'TIME_RANGE_VALIDITY': ott.string[32],
            'LOWEST_LOADED_DATETIME': ott.msectime,
            'HIGHEST_LOADED_DATETIME': ott.msectime,
            'SYMBOL_DATA_SIZE': int,
            'TOTAL_TICKS': int,
            'TOTAL_SYMBOLS': ott._int,
            'TOTAL_SIZE': int,
            'ARCHIVE_MODIFICATION_TIME': ott.msectime,
            'NATIVE_COMPR_HEADERS_SIZE': int,
        }

        super().__init__(
            _base_ep_func=lambda: self.base_ep(db=db, tick_type=tick_type),
            _symbols=symbol,
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, db=None, tick_type=utils.adaptive):
        src = Source(otq.ShowArchiveStats())
        update_node_tick_type(src, tick_type, db)
        # these fields are unavailable in older OneTick versions
        # we add them manually to keep the schema consistent
        src = src.table(strict=False, **{
            'TOTAL_TICKS': -1,
            'TOTAL_SYMBOLS': ott._int(-1),
            'TOTAL_SIZE': -1,
            'ARCHIVE_MODIFICATION_TIME': ott.msectime(0),
            'NATIVE_COMPR_HEADERS_SIZE': -1,
        })
        return src


class DbShowCorrectionStatus(Source):

    _PROPERTIES = Source._PROPERTIES + ['_operation_id']

    def __init__(
        self,
        *,
        operation_id: str | None = None,
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type: str = 'ANY',
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        When correction EP's (**DB/UPDATE**, **DB/DELETE**, **DB/INSERT_ROW**, **DB/INSERT_DATA_QUALITY_EVENT**)
        are executed against an in-memory database and do not return an immediate outcome
        (because memory loader is either not running or does not get to apply the correction
        within the specified time frame), this event processor can later be used to check the result.

        Output fields:

        * **NUM_AFFECTED_ROWS** - the number of rows affected by the correction
        * **STATUS** - the status of the operation. Possible values are ``SUCCESS``, ``FAILURE`` and ``IN_PROGRESS``
        * **OPERATION_ID** - the operation ID (basically the same as the input param)
        * **ERROR_MESSAGE** - the error message, in case the correction has failed
        * **MESSAGE_TIMESTAMP** - the time at which the correction operation was completed
        * **PROCESS_TYPE** - the type of the process that has applied the correction.
          At the moment the only possible value is ``MEMORY LOADER``
        * **PROCESS_HOST** - host name of the process that has applied the correction.
        * **EXECUTABLE_PATH** - path of the executable that has applied the correction.

        Parameters
        ----------
        operation_id: str
            The operation ID, returned by the corresponding correction EP.
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol name to bind to the OneTick's graph node.

            Input symbols for the queries that involve this event processor
            should be of the form ``<db_name>::`` or ``<db_name>::<some symbol name>``,
            so if parameter ``db`` is set, the symbol is bound as ``<db>::<symbol>``,
            otherwise the symbol must contain the database name.

            If the value is not a string (e.g. :class:`Source`), it is used as is
            (so the symbols must contain the database name) and parameter ``db`` can't be set.

            If neither ``symbol`` nor ``db`` is set,
            the symbols from :py:func:`otp.run <onetick.py.run>` are used.
        db: str
            Name of the database.
            It is bound to the OneTick's graph node as a part of the symbol (``<db>::`` or ``<db>::<symbol>``),
            so symbols can't be passed to :py:func:`otp.run <onetick.py.run>` if this parameter is set.

            If not set, the database should be specified in ``symbol``
            or in the symbols of :py:func:`otp.run <onetick.py.run>`.
        tick_type: str
            Tick type to set on the OneTick's graph node.

            Default: ``ANY``
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        **DB/SHOW_CORRECTION_STATUS** OneTick event processor

        Examples
        --------

        Show the status of the correction operation
        (here the operation ID doesn't exist, so the result is empty):

        >>> data = otp.DbShowCorrectionStatus(operation_id='123', db='US_COMP_SAMPLE')
        >>> otp.run(data, start=otp.dt(2024, 1, 2), end=otp.dt(2024, 1, 3))
        Empty DataFrame
        Columns: [Time, NUM_AFFECTED_ROWS, OPERATION_ID, STATUS, ERROR_MESSAGE, MESSAGE_TIMESTAMP,
                  PROCESS_TYPE, PROCESS_HOST, EXECUTABLE_PATH]
        Index: []
        """
        if self._try_default_constructor(**kwargs):
            return

        if not operation_id:
            raise ValueError("Parameter 'operation_id' must be set")

        self._operation_id = operation_id

        schema = {
            'NUM_AFFECTED_ROWS': int,
            'OPERATION_ID': ott.string[256],
            'STATUS': ott.string[16],
            'ERROR_MESSAGE': ott.string[256],
            'MESSAGE_TIMESTAMP': ott.msectime,
            'PROCESS_TYPE': ott.string[256],
            'PROCESS_HOST': ott.string[256],
            'EXECUTABLE_PATH': ott.string[256],
        }

        super().__init__(
            _base_ep_func=lambda: self.base_ep(tick_type=tick_type),
            _symbols=_get_symbol_with_db(db, symbol),
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, tick_type='ANY'):
        ep = otq.DbShowCorrectionStatus(operation_id=self._operation_id)
        src = Source(ep)
        src.tick_type(tick_type)
        return src


class DbShowDefaultTickTypes(Source):

    _PROPERTIES = Source._PROPERTIES + ['_tick_type_name']

    def __init__(
        self,
        *,
        tick_type_name: str | None = None,
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type: str = 'ANY',
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        This event processor shows default schemas for the specified (or all) tick types for the queried database.
        These schemas are created and modified using **DB/MODIFY_DEFAULT_TICK_TYPES** event processor.
        They are recorded in the directory pointed to by the ``DEFAULT_SCHEMA_DIR`` locator parameter
        for this database.
        These schemas are used in the queries that have *Apply default db schema* query property enabled.
        In those queries, the default schema configured for a tick type of a database
        overrides tick descriptors of ticks extracted from that tick type of that database.
        These schemas are also used in **DB/INSERT_ROW** event processor
        if no ticks are present for the symbol and no schema is specified.

        A tick is returned for each field of the configured default schema, for the specified tick type or,
        if no tick type was specified in this EP, schemas for all tick types will be shown.

        Parameters
        ----------
        tick_type_name: str, optional
            If specified, output ticks will be produced only for the schema of this tick type.

            Default: not set
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol name to bind to the OneTick's graph node.

            Input symbols for the queries that involve this event processor
            should be of the form ``<db_name>::`` or ``<db_name>::<some symbol name>``,
            so if parameter ``db`` is set, the symbol is bound as ``<db>::<symbol>``,
            otherwise the symbol must contain the database name.

            If the value is not a string (e.g. :class:`Source`), it is used as is
            (so the symbols must contain the database name) and parameter ``db`` can't be set.

            If neither ``symbol`` nor ``db`` is set,
            the symbols from :py:func:`otp.run <onetick.py.run>` are used.
        db: str
            Name of the database.
            It is bound to the OneTick's graph node as a part of the symbol (``<db>::`` or ``<db>::<symbol>``),
            so symbols can't be passed to :py:func:`otp.run <onetick.py.run>` if this parameter is set.

            If not set, the database should be specified in ``symbol``
            or in the symbols of :py:func:`otp.run <onetick.py.run>`.
        tick_type: str
            Tick type to set on the OneTick's graph node.
            It doesn't affect the output of the event processor,
            use parameter ``tick_type_name`` to show the schema of the specific tick type.

            Default: ``ANY``
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        **DB/SHOW_DEFAULT_TICK_TYPES** OneTick event processor

        Examples
        --------

        Show default schemas of all tick types of the database
        (the database must have ``DEFAULT_SCHEMA_DIR`` locator parameter configured):

        >>> data = otp.DbShowDefaultTickTypes(db='SOME_DB')  # doctest: +SKIP
        >>> otp.run(data, start=otp.dt(2024, 1, 1), end=otp.dt(2024, 1, 2))  # doctest: +SKIP
                Time TICK_TYPE FIELD_NAME    TYPE  SIZE  STATE_KEY_FLAG TYPE_FOR_EP FIELD_PROPERTIES
        0 2024-01-02       TT1      PRICE  DOUBLE     8               0      double
        1 2024-01-02       TT1       SIZE   INT32     4               0         int
        2 2024-01-02       TT2        QTY   INT64     8               0        long

        Show default schema of the specific tick type:

        >>> data = otp.DbShowDefaultTickTypes(tick_type_name='TT2', db='SOME_DB')  # doctest: +SKIP
        >>> otp.run(data, start=otp.dt(2024, 1, 1), end=otp.dt(2024, 1, 2))  # doctest: +SKIP
                Time TICK_TYPE FIELD_NAME   TYPE  SIZE  STATE_KEY_FLAG TYPE_FOR_EP FIELD_PROPERTIES
        0 2024-01-02       TT2        QTY  INT64     8               0        long
        """
        if self._try_default_constructor(**kwargs):
            return

        self._tick_type_name = tick_type_name

        schema = {
            'TICK_TYPE': ott.string[64],
            'FIELD_NAME': ott.varstring,
            'TYPE': ott.string[64],
            'SIZE': ott._int,
            'STATE_KEY_FLAG': ott.byte,
            'TYPE_FOR_EP': ott.string[64],
            'FIELD_PROPERTIES': ott.varstring,
        }

        super().__init__(
            _base_ep_func=lambda: self.base_ep(tick_type=tick_type),
            _symbols=_get_symbol_with_db(db, symbol),
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, tick_type='ANY'):
        ep = otq.DbShowDefaultTickTypes(tick_type_field=self._tick_type_name or '')
        src = Source(ep)
        src.tick_type(tick_type)
        return src


class DbShowRealtimeStats(Source):

    def __init__(
        self,
        *,
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type: str = 'ANY',
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        Shows real-time database statistics. The database name will be extracted from the bound security.

        A single tick is returned with the following fields:

        * **REALTIME_DB_PRESENT_FLAG** - 1 if there is data in the real-time (in-memory) part of the database,
          0 otherwise.
        * **LATEST_TICK_TV_SEC** - the timestamp of the latest tick in the real-time part of the database,
          as the number of seconds since the epoch (UTC).
        * **LATEST_TICK_TV_USEC** - the fractional part of the timestamp of the latest tick, in microseconds.

        The output doesn't depend on the queried time interval.

        Parameters
        ----------
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol name to bind to the OneTick's graph node.

            Input symbols for the queries that involve this event processor
            should be of the form ``<db_name>::`` or ``<db_name>::<some symbol name>``,
            so if parameter ``db`` is set, the symbol is bound as ``<db>::<symbol>``,
            otherwise the symbol must contain the database name.

            If the value is not a string (e.g. :class:`Source`), it is used as is
            (so the symbols must contain the database name) and parameter ``db`` can't be set.

            If neither ``symbol`` nor ``db`` is set,
            the symbols from :py:func:`otp.run <onetick.py.run>` are used.
        db: str
            Name of the database.
            It is bound to the OneTick's graph node as a part of the symbol (``<db>::`` or ``<db>::<symbol>``),
            so symbols can't be passed to :py:func:`otp.run <onetick.py.run>` if this parameter is set.

            If not set, the database should be specified in ``symbol``
            or in the symbols of :py:func:`otp.run <onetick.py.run>`.
        tick_type: str
            Tick type to set on the OneTick's graph node.

            Default: ``ANY``
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        **DB/SHOW_REALTIME_STATS** OneTick event processor

        Examples
        --------

        Show real-time statistics of the database:

        >>> data = otp.DbShowRealtimeStats(db='US_COMP_REPLAY')  # doctest: +SKIP
        >>> otp.run(data, start=otp.dt(2026, 11, 25), end=otp.dt(2026, 11, 26))  # doctest: +SKIP
                Time  REALTIME_DB_PRESENT_FLAG  LATEST_TICK_TV_SEC  LATEST_TICK_TV_USEC
        0 2026-11-25                         1          1795795972               839000
        """
        if self._try_default_constructor(**kwargs):
            return

        schema = {
            'REALTIME_DB_PRESENT_FLAG': int,
            'LATEST_TICK_TV_SEC': int,
            'LATEST_TICK_TV_USEC': int,
        }

        super().__init__(
            _base_ep_func=lambda: self.base_ep(tick_type=tick_type),
            _symbols=_get_symbol_with_db(db, symbol),
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, tick_type='ANY'):
        src = Source(otq.DbShowRealtimeStats())
        src.tick_type(tick_type)
        return src


class DbGetSymbolOffsets(Source):

    def __init__(
        self,
        *,
        symbol=utils.adaptive,
        db: str | None = None,
        tick_type: str | None = None,
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        This EP shows data date, data file (usually the name of the file starts with ``data_unassigned``),
        start and end offsets within archive data file for each queried symbol for actually loaded days.

        It must be the first (source) EP on the graph.

        A tick is returned for each loaded day with fields
        ``DATADATE``, ``DATA_FILE``, ``START_OFFSET`` and ``END_OFFSET``.

        Parameters
        ----------
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol(s) from which data should be taken.
            If set, will override the value specified in :py:func:`otp.run <onetick.py.run>`.
        db: str, optional
            Database name to set on the OneTick's graph node.

            If not set, the database should be specified in the symbols
            (parameter ``symbol`` or symbols of :py:func:`otp.run <onetick.py.run>`).

            Note that this EP shows offsets in the database set in this parameter
            even if the symbol has another database.
        tick_type: str
            Tick type of the data to set on the OneTick's graph node.

            This parameter is required, the result is empty for tick type ``ANY``.
        start, end: :class:`datetime.datetime`, :class:`otp.datetime <onetick.py.datetime>`
            Time interval from which the data should be taken.
            Not set by default -- the values from :func:`otp.run <onetick.py.run>` will be used.
        query_parameters: :class:`otp.QueryParameters <onetick.py.QueryParameters>`
            Additional query properties to be set in the resulting .otq file.
            They will be used if they are not overridden by other parameters or in :func:`otp.run <onetick.py.run>`.

        See also
        --------
        **DB/GET_SYMBOL_OFFSETS** OneTick event processor

        Examples
        --------

        Show the offsets of the symbol in the archive data files for each loaded day:

        >>> data = otp.DbGetSymbolOffsets(db='US_COMP_SAMPLE', tick_type='TRD')
        >>> data = data[['DATA_FILE', 'START_OFFSET', 'END_OFFSET']]
        >>> otp.run(data, symbols='AAPL', start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 6))  # doctest: +ELLIPSIS
                         Time                                    DATA_FILE  START_OFFSET  END_OFFSET
        0 2024-02-01 00:00:00  .../us_comp_sample/20240201/data_unassigned    9823406791  9840692324
        1 2024-02-01 20:30:00  .../us_comp_sample/20240202/data_unassigned    9369482422  9392930699
        2 2024-02-04 20:30:00  .../us_comp_sample/20240205/data_unassigned    7250630290  7267668912
        3 2024-02-05 20:30:00  .../us_comp_sample/20240206/data_unassigned    7128814580  7128814580
        """
        if self._try_default_constructor(**kwargs):
            return

        if not tick_type:
            raise ValueError("Parameter 'tick_type' must be set")

        schema = {
            'DATADATE': ott._int,
            'DATA_FILE': ott.string[8192],
            'START_OFFSET': int,
            'END_OFFSET': int,
        }

        super().__init__(
            _base_ep_func=lambda: self.base_ep(db=db, tick_type=tick_type),
            _symbols=symbol,
            _start=start,
            _end=end,
            query_parameters=query_parameters,
            schema=schema,
            **kwargs,
        )

    def base_ep(self, db=None, tick_type=None):
        src = Source(otq.DbGetSymbolOffsets())
        update_node_tick_type(src, tick_type, db)
        return src
