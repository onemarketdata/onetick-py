from typing import Literal, get_args

from onetick.py.otq import otq

from onetick.py.core.source import Source
from onetick.py.core._source.query_parameters import QueryParameters

from .. import types as ott
from .. import utils

from .common import update_node_tick_type, _get_symbol_with_db


_DbDiscoveryScope = Literal['query_host_only', 'query_host_and_all_reachable_hosts']
_TimeRange = Literal['configured_time_interval', 'query_time_interval']
_SelectionCriteria = Literal['all', 'derived_from_current_db', 'direct_children_of_current_db']


class ShowDbList(Source):

    _PROPERTIES = Source._PROPERTIES + ['_cep_only', '_show_description']

    def __init__(
        self,
        *,
        cep_only: bool = False,
        show_description: bool = False,
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type=utils.adaptive,
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        Returns a list of all databases visible from the process
        (it could be a client process, or could be a tick server, depending on where a queried symbol resides)
        where the query containing this event processor is executed.
        Those databases are specified in the locator file explicitly or are auto-discovered,
        by the above-mentioned process.

        Output: One tick for each database.

        .. note::
            Some OneTick builds may return additional fields not listed in the schema of this source,
            e.g. **REF_DATA_DB**.

        Parameters
        ----------
        cep_only: bool
            If set to **True**, only CEP databases will be returned.

            Default: **False**
        show_description: bool
            If set to **True** the output will also include the database's description, in the field ``DESCRIPTION``

            Default: **False**
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol(s) from which data should be taken.
            If set, will override the value specified in :py:func:`otp.run <onetick.py.run>`.
        db: str
            Database name to set on the OneTick's graph node.
            By default :py:attr:`otp.config.default_db <onetick.py.configuration.Config.default_db>` is used.

            The database of the symbol defines the process where the query is executed
            (e.g. for a database located on a remote tick server only the databases of this tick server are returned).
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
        | **SHOW_DB_LIST** OneTick event processor
        | :py:func:`onetick.py.databases`
        | :class:`otp.AccessInfo <onetick.py.AccessInfo>`

        Examples
        --------

        Get the list of all available databases:

        >>> data = otp.ShowDbList()
        >>> data = data[['DATABASE_NAME', 'SYMBOLOGY', 'START_TIME', 'END_TIME']]
        >>> otp.run(data)  # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
                  Time    DATABASE_NAME    SYMBOLOGY     START_TIME       END_TIME
        0   2003-12-01               A3         DTKR              0  2145916800000
        1   2003-12-01         A3_DAILY         DTKR              0  2145916800000
        2   2003-12-01            ABAXX        ABAXX              0  2145916800000
        ...

        Get only CEP databases:

        >>> data = otp.ShowDbList(cep_only=True)
        >>> data = data[['DATABASE_NAME', 'SYMBOLOGY', 'START_TIME', 'END_TIME']]
        >>> otp.run(data)
                Time DATABASE_NAME SYMBOLOGY    START_TIME       END_TIME
        0 2003-12-01        COMMON       BZX  975628800000  1919653200000
        1 2003-12-01       DEMO_L1       BZX  975628800000  1919653200000

        The database set in ``db`` parameter defines the process where the query is executed.
        For example, the local database ``WRITE_DB`` is visible from the client process,
        but not from the remote tick server where the database ``US_COMP_SAMPLE`` resides:

        >>> df = otp.run(otp.ShowDbList(db='WRITE_DB'))
        >>> 'WRITE_DB' in set(df['DATABASE_NAME'])
        True
        >>> df = otp.run(otp.ShowDbList(db='US_COMP_SAMPLE'), start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 2))
        >>> 'WRITE_DB' in set(df['DATABASE_NAME'])
        False
        """
        if self._try_default_constructor(**kwargs):
            return

        self._cep_only = cep_only
        self._show_description = show_description

        schema: dict[str, type] = {
            'DATABASE_NAME': ott.string[128],
            'SYMBOLOGY': ott.string[128],
            'ENCRYPT_FLAG': int,
            'VDB_FLAG': int,
            'START_TIME': int,
            'END_TIME': int,
        }
        if show_description:
            schema['DESCRIPTION'] = ott.varstring
        schema['HIDE_FROM_GUI_FLAG'] = int

        super().__init__(
            _base_ep_func=lambda: self.base_ep(db=db, tick_type=tick_type),
            _symbols=symbol,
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
        if self._show_description:
            ep_kwargs['show_description'] = self._show_description
        ep = otq.ShowDbList(cep_only=self._cep_only, **ep_kwargs)
        src = Source(ep)
        update_node_tick_type(src, tick_type, db)
        # OTDEV-34678: HIDE_FROM_GUI_FLAG field is unavailable in older OneTick builds
        # we add it manually to keep the schema consistent
        src = src.table(HIDE_FROM_GUI_FLAG=int, strict=False)
        return src


class ShowDerivedDbList(Source):

    _PROPERTIES = Source._PROPERTIES + ['_db_discovery_scope', '_time_range', '_selection_criteria']

    _DB_DISCOVERY_SCOPES = get_args(_DbDiscoveryScope)
    _TIME_RANGES = get_args(_TimeRange)
    _SELECTION_CRITERIAS = get_args(_SelectionCriteria)

    def __init__(
        self,
        *,
        db_discovery_scope: _DbDiscoveryScope = 'query_host_only',
        time_range: _TimeRange = 'configured_time_interval',
        selection_criteria: _SelectionCriteria = 'all',
        symbol=utils.adaptive,
        db=utils.adaptive,
        tick_type: str = 'ANY',
        start=utils.adaptive,
        end=utils.adaptive,
        query_parameters: QueryParameters | None = None,
        **kwargs,
    ):
        """
        Shows the list of derived databases.

        Output: A list of derived databases, represented in base_db_name//derived_db_name format.
        Database names in the output are unique.
        Will skip processing of directories which have <.tmp> extension.

        Parameters
        ----------
        db_discovery_scope: str
            ``query_host_and_all_reachable_hosts``, ``query_host_only`` (default).

            When ``query_host_and_all_reachable_hosts`` is specified,
            an attempt will be performed to get derived databases from all hosts reachable from the process
            (it could be a client process, or could be a tick server, depending on where a queried symbol resides)
            where the query containing this event processor is executed.

            When ``query_host_only`` is specified,
            only derived databases from the host on which the query is performed will be returned.
        time_range: str
            ``configured_time_interval`` (default), ``query_time_interval``.

            When ``configured_time_interval`` is specified,
            an attempt will be performed to get all possible derived databases.

            When ``query_time_interval`` is specified,
            only derived databases that have data/raw data within the specified query time interval will be returned.
        selection_criteria: str
            Possible values are ``all``, ``derived_from_current_db`` and ``direct_children_of_current_db``.
            Default value is ``all``.
        symbol: str, list of str, :class:`Source`, :class:`query`, :py:func:`eval query <onetick.py.eval>`
            Symbol name to bind to the OneTick's graph node.

            The database of the symbol is the current (parent) database for ``selection_criteria``
            and it also defines the process where the query is executed.
            The symbols should be of the form ``<db_name>::`` or ``<db_name>::<some symbol name>``,
            so if parameter ``db`` is set, the symbol is bound as ``<db>::<symbol>``,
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

            This database is the current (parent) database for ``selection_criteria``,
            so if ``selection_criteria`` is not ``all``, it must be set in this parameter or in the symbols.
            A warning is shown if neither this parameter nor ``symbol`` is set in this case.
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
        | **SHOW_DERIVED_DB_LIST** OneTick event processor
        | :py:func:`onetick.py.derived_databases`
        | :class:`otp.ShowDbList <onetick.py.ShowDbList>`

        Examples
        --------

        Let's create a derived database and a database derived from it:

        >>> db = otp.DB('WRITE_DB//DERIVED')
        >>> session.use(db)
        >>> db.add(otp.Ticks(A=[1]))
        >>> db_2x = otp.DB('WRITE_DB//DERIVED//DERIVED_2X')
        >>> session.use(db_2x)
        >>> db_2x.add(otp.Ticks(A=[1]))

        Get the list of all databases derived from the database:

        >>> data = otp.ShowDerivedDbList(selection_criteria='derived_from_current_db', db='WRITE_DB')
        >>> otp.run(data)
                Time                DERIVED_DB_NAME
        0 2003-12-01              WRITE_DB//DERIVED
        1 2003-12-01  WRITE_DB//DERIVED//DERIVED_2X

        Get the list of direct children of the database:

        >>> data = otp.ShowDerivedDbList(selection_criteria='direct_children_of_current_db', db='WRITE_DB')
        >>> otp.run(data)
                Time    DERIVED_DB_NAME
        0 2003-12-01  WRITE_DB//DERIVED
        """
        if self._try_default_constructor(**kwargs):
            return

        for name, value, allowed in (
            ('db_discovery_scope', db_discovery_scope, self._DB_DISCOVERY_SCOPES),
            ('time_range', time_range, self._TIME_RANGES),
            ('selection_criteria', selection_criteria, self._SELECTION_CRITERIAS),
        ):
            if value not in allowed:
                raise ValueError(f"Unsupported value for parameter '{name}': '{value}'. "
                                 f"Supported values: {', '.join(allowed)}")

        self._db_discovery_scope = db_discovery_scope
        self._time_range = time_range
        self._selection_criteria = selection_criteria

        schema = {
            # the length of this string field depends on the names of the derived databases
            'DERIVED_DB_NAME': ott.varstring,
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
        ep = otq.ShowDerivedDbList(
            db_discovery_scope=self._db_discovery_scope.upper(),
            time_range=self._time_range.upper(),
            selection_criteria=self._selection_criteria.upper(),
        )
        src = Source(ep)
        src.tick_type(tick_type)
        return src
