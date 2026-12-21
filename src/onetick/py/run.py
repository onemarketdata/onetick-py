import asyncio
import inspect
import datetime
import warnings
from typing import Union, Optional, Any
from collections.abc import Callable
from collections import defaultdict

import numpy as np
import pandas as pd
from onetick.py.otq import otq, pyomd, otli

from onetick import py as otp
from onetick.py import utils, configuration
from onetick.py.core.column_operations.base import _Operation
from onetick.py.types import datetime2timeval, datetime2expr
from onetick.py.core.source import _is_dict_required
from onetick.py.core.eval_query import _QueryEvalWrapper
from onetick.py.compatibility import (
    _add_version_info_to_exception,
)
from onetick.py._stack_info import _add_stack_info_to_exception
from onetick.py.callback import LogCallback, ManualDataframeCallback


def run(query: Union[Callable, dict, otp.Source, otp.MultiOutputSource,  # NOSONAR
                     otp.query, str, otq.EpBase, otq.GraphQuery,
                     otq.ChainQuery, otq.Chainlet, otq.SqlQuery, otp.SqlQuery],
        *,
        symbols: Union[list[Union[str, otq.Symbol]], otp.Source, str, pd.DataFrame, None] = None,
        start: Union[datetime.datetime, otp.datetime, type[utils.adaptive], None] = utils.adaptive,
        end: Union[datetime.datetime, otp.datetime, type[utils.adaptive], None] = utils.adaptive,
        date: Union[datetime.date, otp.date, None] = None,
        start_time_expression: Optional[str] = None,
        end_time_expression: Optional[str] = None,
        timezone=utils.default,  # type: ignore
        context=utils.default,  # type: ignore
        username: Optional[str] = None,
        alternative_username: Optional[str] = None,
        password: Optional[str] = None,
        batch_size: Union[int, type[utils.default], None] = utils.default,
        running: Optional[bool] = None,
        query_properties: Optional[dict] = None,
        concurrency: Union[int, type[utils.default], None] = utils.default,
        apply_times_daily: Optional[int] = None,
        symbol_date: Union[datetime.datetime, int, str, None] = None,
        query_params: Optional[dict[str, Any]] = None,
        time_as_nsec: bool = True,
        treat_byte_arrays_as_strings: bool = True,
        output_matrix_per_field: bool = False,
        output_structure: Optional[str] = None,
        return_utc_times: Optional[bool] = None,
        connection=None,
        callback=None,
        svg_path=None,
        use_connection_pool: bool = False,
        node_name: Union[str, list[str], None] = None,
        require_dict: bool = False,
        max_expected_ticks_per_symbol: Optional[int] = None,
        log_symbol: Union[bool, type[utils.default]] = utils.default,
        encoding: Optional[str] = None,
        manual_dataframe_callback: bool = False,
        print_symbol_errors: Union[bool, type[utils.default]] = utils.default,
        preserve_decimal_flag: Optional[bool] = None,
        # WebAPI only parameters
        bs_ticks: Optional[int] = None,
        bs_time_msec: Optional[int] = None,
        compression: Optional[str] = None):
    """
    Executes a query and returns its result.

    Parameters
    ----------
    query: :py:class:`onetick.py.Source`, dict, :py:class:`onetick.py.MultiOutputSource`,\
            otq.Ep, otq.GraphQuery, otq.ChainQuery, str, otq.Chainlet,\
            Callable, otq.SqlQuery, :py:class:`onetick.py.SqlQuery`
        Query to execute can be source, path of the query on a disk or onetick.query graph or event processor.
        For running OTQ files, it represents the path (including filename) to the OTQ file to run a single query within
        the file. If more than one query is present, then the query to be run must be specified
        (that is, ``'path_to_file/otq_file.otq::query_to_run'``).

        ``query`` can also be a dictionary with output names as keys and connected
        :py:class:`Source <onetick.py.Source>` objects as values,
        or a :py:class:`~onetick.py.MultiOutputSource` object.
        In this case all sources are executed as a single query with several outputs,
        and the results are returned as a dictionary keyed by output name.

        .. note::

            All sources in the dictionary must be connected, i.e. share a common part of the query
            (e.g. be created with :py:meth:`~onetick.py.Source.copy` from the same source or joined together).
            Independent sources, such as two separately created :py:class:`~onetick.py.DataSource` objects,
            can't be passed in one dictionary and should be run separately.
            See :py:class:`~onetick.py.MultiOutputSource` for more details.

        ``query`` can also be a function that has a symbol object as the first parameter.
        This object can be used to get symbol name and symbol parameters.
        Function must return a :py:class:`Source <onetick.py.Source>`.
    symbols: str, list of str, list of otq.Symbol, :py:class:`onetick.py.Source`, :pandas:`pandas.DataFrame`,\
             :func:`otp.eval <onetick.py.eval>`, optional
        Symbol(s) to run the query for passed as a string, a list of strings,
        a :pandas:`pandas.DataFrame` with the ``SYMBOL_NAME`` column,
        or as a "symbols" query which results include the ``SYMBOL_NAME`` column.
        The start/end times for the symbols query will taken from the params below.
        See :ref:`symbols <static/concepts/symbols:Symbols: bound and unbound>` for more details.
    start: :py:class:`datetime.datetime`, :py:class:`otp.datetime <onetick.py.datetime>`, optional
        The start time of the query. Can be timezone-naive or timezone-aware. See also ``timezone`` argument.
        onetick.py uses :py:attr:`otp.config.default_start_time<onetick.py.configuration.Config.default_start_time>`
        as default value, if you don't want to specify start time, e.g. to use saved time of the query,
        then you should specify None value.
    end: :py:class:`datetime.datetime`, :py:class:`otp.datetime <onetick.py.datetime>`, optional
        The end time of the query (note that it's non-inclusive).
        Can be timezone-naive or timezone-aware. See also ``timezone`` argument.
        onetick.py uses :py:attr:`otp.config.default_end_time<onetick.py.configuration.Config.default_end_time>`
        as default value, if you don't want to specify end time, e.g. to use saved time of the query,
        then you should specify None value.
    date: :py:class:`datetime.date`, :py:class:`otp.date <onetick.py.date>`, optional
        The date to run the query for. Can be set instead of ``start`` and ``end`` parameters.
        If set then the interval to run the query will be from 0:00 to 24:00 of the specified date.
    start_time_expression: str, :py:class:`~onetick.py.Operation`, optional
        Start time onetick expression of the query. If specified, it will take precedence over ``start``.
        Supported only if query is Source, Graph or Event Processor.
    end_time_expression: str, :py:class:`~onetick.py.Operation`, optional
        End time onetick expression of the query. If specified, it will take precedence over ``end``.
        Supported only if query is Source, Graph or Event Processor.
    timezone: str, optional
         The timezone of output timestamps.
         Also, when start and/or end arguments are timezone-naive, it will define their timezone.
         If parameter is omitted timestamps of ticks will be formatted
         with the default :py:attr:`otp.config.tz<onetick.py.configuration.Config.tz>`.
    context: str, optional
        Allows specification of different contexts from OneTick configuration to connect to.
        If not set then default :py:attr:`otp.config.context<onetick.py.configuration.Config.context>` is used.
        See :ref:`guide about switching contexts <switching contexts>` for examples.
    username:
        The username to make the connection.
        By default the user which executed the process is used or the value specified in
        :py:attr:`otp.config.default_username<onetick.py.configuration.Config.default_username>`.
    alternative_username: str
        The username used for authentication.
        Needs to be set only when the tick server is configured to use password-based authentication.
        By default,
        :py:attr:`otp.config.default_auth_username<onetick.py.configuration.Config.default_auth_username>` is used.
        Not supported for WebAPI mode.
    password: str, optional
        The password used for authentication.
        Needs to be set only when the tick server is configured to use password-based authentication.
        By default, :py:attr:`otp.config.default_password<onetick.py.configuration.Config.default_password>` is used.
        Note: not supported and ignored on older OneTick versions.
        Not supported for WebAPI mode.
    batch_size: int
        Number of symbols to process in one batch. Larger batch sizes reduce overhead
        but use more memory.
        By default, the value from
        :py:attr:`otp.config.default_batch_size<onetick.py.configuration.Config.default_batch_size>` is used.
        Not supported for WebAPI mode.
    running: bool, optional
        Set to True for CEP (Complex Event Processing) real-time streaming queries.
        Default is False.
    query_properties: dict, optional
       Query properties, see OneTick server documentation for available options.
    concurrency: int, optional
        The maximum number of CPU cores to use to process the query.
        By default, the value from
        :py:attr:`otp.config.default_concurrency<onetick.py.configuration.Config.default_concurrency>` is used.
    apply_times_daily: bool
        Runs the query for every day in the ``start``-``end`` time range,
        using the time components of ``start`` and ``end`` datetimes.

        Note that those daily intervals are executed separately, so you don't have access
        to the data from previous or next days (see example in the next section).
    symbol_date: :py:class:`datetime.datetime`, int, str, optional
        Date used for resolving symbols in date-dependent symbologies, where the same
        identifier can map to different instruments on different dates.
        Accepts a datetime object or integer in ``YYYYMMDD`` format (e.g., ``20220301``).
    query_params: dict
        Parameters of the query.
    time_as_nsec: bool
        If True, output timestamps have nanosecond granularity.
        If False, timestamps are truncated to microsecond granularity.
        Default is True.
    treat_byte_arrays_as_strings: bool
        Outputs byte arrays as strings (defaults to True)
    output_matrix_per_field: bool
        Changes output format to list of matrices per field.
        Not supported for WebAPI mode.
    output_structure: otp.Source.OutputStructure, optional

        Structure (type) of the result. Supported values are:
          - `df` (default) - the result is returned as :pandas:`pandas.DataFrame` object
            or dictionary of symbol names and :pandas:`pandas.DataFrame` objects
            in case of using multiple symbols or first stage query.
          - `map` - the result is returned as SymbolNumpyResultMap.
          - `list` - the result is returned as list.
          - `polars` - the result is returned as
            `polars.DataFrame <https://docs.pola.rs/api/python/stable/reference/dataframe/index.html>`_ object
            or dictionary of symbol names and dataframe objects
            (**Only supported in WebAPI mode**).
          - `pandas` - the result is returned as :pandas:`pandas.DataFrame`
            (**Only supported in WebAPI mode**).
          - `pyarrow` - the result is returned as :pyarrow:`pyarrow.Table`
            (**Only supported in WebAPI mode**).

        `df` output structure is default for both standard and WebAPI modes.
        In this mode `onetick-py` converts `numpy` data structure returned from `onetick.query` to `pandas.Dataframe`.

        `pandas` output structure (available only in WebAPI mode), instead, returns `pandas.Dataframe`
        directly from OneTick.
    return_utc_times: bool
        If True, return timestamps in UTC timezone. If False, return in local timezone.
        Not supported for WebAPI mode.
    connection: :py:class:`pyomd.Connection`
        The connection to be used for discovering nested .otq files
        Not supported for WebAPI mode.
    callback: :py:class:`onetick.py.CallbackBase`
         Class with callback methods.
         If set, the output of the query should be controlled with callbacks
         and this function returns nothing.
    svg_path: str, optional
        Path to render graph in case ``otq.API_CONFIG['RENDER_GRAPH_ON_ERROR']`` is set.
    use_connection_pool: bool
        Default is False. If set to True, the connection pool is used.
        Not supported for WebAPI mode.
    node_name: str, list[str], optional
        Name(s) of the output node(s) to select results from.
        Can be used when the query has several outputs, e.g. a dictionary of sources
        or an OTQ file with several output nodes.
        If only one output is selected, its result is returned directly without a dictionary.
        Not applied when ``output_structure`` is ``'map'``.
    require_dict: bool
        If True, the result is always returned as a dictionary keyed by symbol name,
        even when only a single symbol is queried. Default is False.
    max_expected_ticks_per_symbol: int
        Expected maximum number of ticks per symbol (used for performance optimizations).
        By default, :py:attr:`otp.config.max_expected_ticks_per_symbol \
            <onetick.py.configuration.Config.max_expected_ticks_per_symbol>` is used.
        Not supported for WebAPI mode.
    log_symbol: bool
        Log currently executed symbol.
        Note that this only works with unbound symbols.
        Also in this case :py:func:`otp.run<onetick.py.run>` is executed in ``callback`` mode
        and no value is returned from the function, so it should be used only for debugging purposes.
        This logging will not work if some other value specified in parameter ``callback``.
        By default, :py:attr:`otp.config.log_symbol<onetick.py.configuration.Config.log_symbol>` is used.
    encoding: str, optional
        The encoding of string fields.
    manual_dataframe_callback: bool
        Create dataframe manually with ``callback`` mode.
        Only works if ``output_structure='df'`` is specified and parameter ``callback`` is not.
        May improve performance in some cases.
    print_symbol_errors: bool
        If True (default), symbol-level errors from OneTick are printed as Python warnings.
        Applicable only when ``output_structure`` is ``'df'``.
        By default, :py:attr:`otp.config.print_symbol_errors <onetick.py.configuration.Config.print_symbol_errors>`
        is used, which is True by default.
    preserve_decimal_flag: bool
        The flag controls how decimal type columns are returned from this function.
        If set to False (default), they are returned as float values, with possible precision loss.
        If set to True, they are returned as :py:class:`decimal.Decimal` objects without precision loss.
        This parameter may not be supported on older OneTick versions.

    bs_ticks: int
        (Used only in WebAPI mode).

        This parameter determines the maximum number of ticks in a batch.
        It shows how often to send a chunk of response.
        Default is 5000 ticks.

        See callback mode example in :meth:`onetick.py.CallbackBase.process_ticks` method.

        .. note::

           Because each batch contains a copy of the schema and metadata, under some circumstances,
           the duplicated memory can take up to 30-50% of overall used memory.

           Usually smaller values of ``bs_ticks`` may negatively affect performance.
           Larger values, especially for queries returning a large number of ticks,
           are generally to be preferred,
           however too large values can also lead to network overload and high memory usage.

           We recommend a value between 100 and 10000. Default value is 5000.

    bs_time_msec: int
        (Used only in WebAPI mode).

        Time latency in milliseconds that is used in CEP queries only.
        If during CEP ``bs_ticks`` number of ticks gets accumulated sooner than the ``bs_time_msec`` expires,
        they will be sent immediately.

        By default this parameter is 0 which means propagate ticks immediately (i.e., on every tick)

    compression: str
        (Used only in WebAPI mode).

        The type of compression used when sending the data between client and server.
        Available values are ``none``, ``gzip`` and ``zstd``.

        By default, :py:attr:`otp.config.log_symbol<onetick.py.configuration.Config.default_compression>` is used
        (which defaults to ``zstd``).


    Returns
    -------
    result: list, dict, :pandas:`pandas.DataFrame`, None
        Result of the query.

        For the default ``output_structure`` it's a :pandas:`pandas.DataFrame` for a single symbol and a single output.

        If there are several symbols (or ``require_dict`` is set), the result is a dictionary keyed by symbol name.

        If there are several outputs, the result for each symbol is a dictionary keyed by output name,
        so for several symbols and several outputs the result is ``{symbol: {output: DataFrame}}``.

        In ``callback`` mode nothing is returned.

    Examples
    --------

    Running :py:class:`onetick.py.Source` and setting start and end times:

    >>> data = otp.Tick(A=1)
    >>> otp.run(data, start=otp.dt(2003, 12, 2), end=otp.dt(2003, 12, 4))
            Time  A
    0 2003-12-02  1

    Setting query interval with ``date`` parameter:

    >>> data = otp.Tick(A=1)
    >>> data['START'] = data['_START_TIME']
    >>> data['END'] = data['_END_TIME']
    >>> otp.run(data, date=otp.dt(2003, 12, 1))
            Time  A      START        END
    0 2003-12-01  1 2003-12-01 2003-12-02

    Running otq.Ep and passing query parameters:

    >>> ep = otq.TickGenerator(bucket_interval=0, fields='long A = $X').tick_type('TT')
    >>> otp.run(ep, symbols='LOCAL::', query_params={'X': 1})
            Time  A
    0 2003-12-04  1

    Running in callback mode:

    >>> class Callback(otp.CallbackBase):
    ...     def __init__(self):
    ...         self.result = None
    ...     def process_tick(self, tick, time):
    ...         self.result = tick
    >>> data = otp.Tick(A=1)
    >>> callback = Callback()
    >>> otp.run(data, callback=callback)
    >>> callback.result
    {'A': 1}

    Running with ``apply_times_daily``.
    Note that daily intervals are processed separately so, for example,
    we can't access column **COUNT** from previous day.

    >>> trd = otp.DataSource('US_COMP_SAMPLE', symbols='AAPL', tick_type='TRD')
    >>> trd = trd.agg({'COUNT': otp.agg.count()},
    ...               bucket_interval=12 * 3600, bucket_time='start')
    >>> trd['PREV_COUNT'] = trd['COUNT'][-1]
    >>> otp.run(trd, apply_times_daily=True,
    ...         start=otp.dt(2024, 2, 1), end=otp.dt(2024, 2, 3))
                     Time   COUNT  PREV_COUNT
    0 2024-02-01 00:00:00  392770           0
    1 2024-02-01 12:00:00  428211      392770
    2 2024-02-02 00:00:00  750682           0
    3 2024-02-02 12:00:00  357788      750682

    Using a function as a ``query``, accessing symbol name and parameters:

    >>> def query(symbol):
    ...     t = otp.Tick(X='x')
    ...     t['SYMBOL_NAME'] = symbol.name
    ...     t['SYMBOL_PARAM'] = symbol.PARAM
    ...     return t
    >>> symbols = otp.Ticks({'SYMBOL_NAME': ['A', 'B'], 'PARAM': [1, 2]})
    >>> result = otp.run(query, symbols=symbols)
    >>> result['A']
            Time  X SYMBOL_NAME  SYMBOL_PARAM
    0 2003-12-01  x           A             1
    >>> result['B']
            Time  X SYMBOL_NAME  SYMBOL_PARAM
    0 2003-12-01  x           B             2

    Debugging unbound symbols with ``log_symbol`` parameter:

    >>> data = otp.Tick(X=1)
    >>> symbols = otp.Ticks({'SYMBOL_NAME': ['A', 'B'], 'PARAM': [1, 2]})
    >>> otp.run(query, symbols=symbols, log_symbol=True)  # doctest: +ELLIPSIS
    Running query <onetick.py.sources.ticks.Tick object at ...>
    Processing symbol A
    Processing symbol B

    By default, some non-standard characters in data strings could be processed incorrectly:

    >>> data = ['AA測試AA']
    >>> source = otp.Ticks({'A': data})
    >>> otp.run(source)
            Time           A
    0 2003-12-01  AAæ¸¬è©¦AA

    To fix this you can pass ``encoding`` parameter:

    >>> data = ['AA測試AA']
    >>> source = otp.Ticks({'A': data})
    >>> otp.run(source, encoding="utf-8")
            Time        A
    0 2003-12-01  AA測試AA

    Note that query ``start`` time is inclusive, but query ``end`` time is not,
    meaning that ticks with timestamps equal to the query end time will not be included:

    >>> data = otp.Tick(A=1, bucket_interval=24*60*60)
    >>> data['A'] = data['TIMESTAMP'].dt.day_of_month()
    >>> otp.run(data, start=otp.dt(2003, 12, 1), end=otp.dt(2003, 12, 4))
            Time  A
    0 2003-12-01  1
    1 2003-12-02  2
    2 2003-12-03  3
    >>> otp.run(data, start=otp.dt(2003, 12, 1), end=otp.dt(2003, 12, 2))
            Time  A
    0 2003-12-01  1

    If you want to include such ticks, you can add one nanosecond to the query end time:

    >>> otp.run(data, start=otp.dt(2003, 12, 1), end=otp.dt(2003, 12, 2) + otp.Nano(1))
            Time  A
    0 2003-12-01  1
    1 2003-12-02  2

    Using `pandas.DataFrame` as a symbol list:

    >>> symbols_df = pd.DataFrame({'SYMBOL_NAME': ['AAPL', 'MSFT'], 'SYMBOL_PARAM': ['a', 'b']})
    >>> data = otp.Tick(A=1)
    >>> data['SYMBOL_NAME'] = data.Symbol.name
    >>> data['SYMBOL_PARAM'] = data.Symbol.get('SYMBOL_PARAM', otp.string[64])
    >>> result = otp.run(data, symbols=symbols_df)
    >>> result['AAPL']
            Time  A SYMBOL_NAME SYMBOL_PARAM
    0 2003-12-01  1        AAPL            a
    >>> result['MSFT']
            Time  A SYMBOL_NAME SYMBOL_PARAM
    0 2003-12-01  1        MSFT            b

    Setting ``timezone`` controls the output timestamp timezone.
    When ``start``/``end`` are timezone-naive, it also defines their timezone:

    >>> data = otp.Tick(A=1)
    >>> otp.run(data, start=otp.dt(2003, 12, 1), end=otp.dt(2003, 12, 2), timezone='America/New_York')
            Time  A
    0 2003-12-01  1

    Running for multiple symbols returns a dictionary keyed by symbol name:

    >>> data = otp.DataSource(db='US_COMP_SAMPLE', tick_type='TRD',
    ...                       schema_policy='manual_strict', schema={'PRICE': float, 'SIZE': float})
    >>> data = data[:3]
    >>> result = otp.run(data, symbols=['AAPL', 'MSFT'], date=otp.dt(2024, 2, 1))
    >>> result['AAPL']
                               Time   PRICE   SIZE
    0 2024-02-01 04:00:00.008283417  186.50    6.0
    1 2024-02-01 04:00:00.008290927  185.59    1.0
    2 2024-02-01 04:00:00.008291153  185.49  107.0
    >>> result['MSFT']
                               Time   PRICE  SIZE
    0 2024-02-01 04:00:00.016997102  400.15  42.0
    1 2024-02-01 04:00:00.024299525  402.00  30.0
    2 2024-02-01 04:00:00.024325756  402.00  10.0

    Use ``require_dict=True`` to always get a dictionary result,
    even when running a single symbol:

    >>> data = otp.Tick(A=1)
    >>> result = otp.run(data, require_dict=True)
    >>> type(result)
    <class 'dict'>

    Passing a dictionary of related sources runs them as a single query with several named outputs,
    so reading data from the database, is executed only once:

    >>> source = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD', symbols='AAPL')[['PRICE', 'SIZE']]
    >>> preview_src = source.limit(3)
    >>> count_src = source.agg({'TOTAL': otp.agg.count()})
    >>> result = otp.run({'PREVIEW': preview_src, 'COUNT': count_src},
    ...                  start=otp.dt(2024, 2, 1, 9, 30), end=otp.dt(2024, 2, 1, 16))
    >>> result['PREVIEW']
                               Time   PRICE  SIZE
    0 2024-02-01 09:30:00.000961260  184.01   302
    1 2024-02-01 09:30:00.000961491  184.00   100
    2 2024-02-01 09:30:00.000961701  184.00     1
    >>> result['COUNT']
                     Time   TOTAL
    0 2024-02-01 16:00:00  666716

    When a dictionary of sources is run for multiple symbols,
    the result is a dictionary keyed by symbol name with dictionaries keyed by output name as values:

    >>> source = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')[['PRICE', 'SIZE']]
    >>> result = otp.run({'FIRST': source.limit(1),
    ...                   'COUNT': source.agg({'N': otp.agg.count()})},
    ...                  symbols=['AAPL', 'MSFT'], date=otp.dt(2024, 2, 1))
    >>> result['AAPL']['COUNT']
            Time       N
    0 2024-02-02  820981
    >>> result['MSFT']['FIRST']
                               Time   PRICE  SIZE
    0 2024-02-01 04:00:00.016997102  400.15    42

    Several outputs can be used to get hourly bars, daily summary and block trades in one pass over the data:

    >>> trd = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD', symbols='AAPL')[['PRICE', 'SIZE']]
    >>> bars = trd.agg({'VOLUME': otp.agg.sum('SIZE'), 'VWAP': otp.agg.vwap('PRICE', 'SIZE'),
    ...                 'HIGH': otp.agg.max('PRICE'), 'LOW': otp.agg.min('PRICE')},
    ...                bucket_interval=otp.Hour(1))
    >>> daily = trd.agg({'VOLUME': otp.agg.sum('SIZE'), 'VWAP': otp.agg.vwap('PRICE', 'SIZE'),
    ...                  'TRADES': otp.agg.count()})
    >>> blocks = trd.where(trd['SIZE'] >= 50000)
    >>> result = otp.run({'BARS': bars, 'DAILY': daily, 'BLOCK_TRADES': blocks},
    ...                  start=otp.dt(2024, 2, 1, 9, 30), end=otp.dt(2024, 2, 1, 16))
    >>> result['BARS']
                     Time    VOLUME        VWAP      HIGH       LOW
    0 2024-02-01 10:30:00  11542944  185.065043  186.1800  183.8100
    1 2024-02-01 11:30:00   5815845  185.845022  192.4200  185.2900
    2 2024-02-01 12:30:00   4622778  185.868922  188.6050  185.2900
    3 2024-02-01 13:30:00   4421899  185.932481  192.6000  185.5700
    4 2024-02-01 14:30:00   4416241  185.798178  186.1667  184.3956
    5 2024-02-01 15:30:00   5946983  186.476266  190.9400  185.8800
    6 2024-02-01 16:00:00   6843665  186.674088  186.9500  185.2800
    >>> result['DAILY']
                     Time    VOLUME        VWAP  TRADES
    0 2024-02-01 16:00:00  43610355  185.861416  666716
    >>> result['BLOCK_TRADES']
                               Time     PRICE    SIZE
    0 2024-02-01 09:30:00.594706426  183.9000  651567
    1 2024-02-01 09:30:00.595220765  183.9000  651567
    2 2024-02-01 10:17:45.467532530  184.9092  120600

    Using a :py:class:`~onetick.py.Source` as ``symbols`` creates a first-stage query
    that dynamically generates the symbol list. The source must produce a ``SYMBOL_NAME`` column:

    .. code-block:: python

       # First-stage query: get symbols from the database
       symbol_src = otp.Symbols('US_COMP_SAMPLE', for_tick_type='TRD')[:3]

       data = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')[:1]
       result = otp.run(data, symbols=symbol_src, date=otp.dt(2024, 2, 1))
       # result is a dict keyed by symbol names from symbol_src

    ``output_structure`` controls the format of the return value.
    Use ``'list'`` to get raw results as a list of tuples:

    .. code-block:: python

       data = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD', symbols='AAPL', date=otp.dt(2024, 2, 1))
       result = otp.run(data, output_structure='list')
       # result is [(symbol, ticks_data, error_data, node_name), ...]

    Use ``output_structure='map'`` for a ``SymbolNumpyResultMap`` object:

    .. code-block:: python

       result = otp.run(data, output_structure='map')

    ``running=True`` marks the query as a CEP (Complex Event Processing) query
    for real-time streaming:

    .. code-block:: python

       # CEP query for real-time data
       data = otp.DataSource('US_COMP_REPLAY', tick_type='TRD', symbols='AAPL')
       result = otp.run(data, running=True, start=otp.now(), end=otp.now() + otp.Second(3))

    ``batch_size`` and ``concurrency`` tune performance for multi-symbol queries:

    .. code-block:: python

       data = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')
       result = otp.run(data,
                        symbols=large_symbol_list,
                        batch_size=50,    # process 50 symbols per batch
                        concurrency=4)    # use 4 CPU cores

    ``symbol_date`` specifies the date for resolving symbols
    in date-dependent symbologies:

    .. code-block:: python

       data = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')
       result = otp.run(data,
                        symbols=['AAPL', 'MSFT'],
                        symbol_date=otp.dt(2024, 2, 1),
                        date=otp.dt(2024, 2, 1))

       # Also accepts integer YYYYMMDD format
       result = otp.run(data, symbols=['AAPL'], symbol_date=20240201,
                        date=otp.dt(2024, 2, 1))

    ``start_time_expression`` and ``end_time_expression`` allow dynamic time boundaries
    using OneTick expressions. They take precedence over ``start``/``end``:

    .. code-block:: python

       data = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')
       result = otp.run(data, symbols='AAPL',
                        start_time_expression='20240201093000',
                        end_time_expression='20240201160000')

    ``query_properties`` passes OneTick query properties as a dict:

    .. code-block:: python

       data = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')
       result = otp.run(data, symbols='AAPL',
                        query_properties={'ALLOW_GRAPH_REUSE': 'true'},
                        date=otp.dt(2024, 2, 1))

    ``node_name`` selects the output from a specific node when running
    an OTQ file with multiple output nodes:

    .. code-block:: python

       result = otp.run('path/to/multi_output.otq',
                        symbols='AAPL', node_name='OUTPUT_1',
                        date=otp.dt(2022, 3, 1))
    """
    _ = otli.OneTickLib()

    query_schema = None
    if isinstance(query, otp.Source):
        query_schema = query.schema

    if print_symbol_errors is utils.default:
        print_symbol_errors = otp.config.print_symbol_errors

    if timezone is utils.default:
        timezone = configuration.config.tz
    if context is utils.default or context is None:
        context = configuration.config.context
    if concurrency is utils.default:
        concurrency = configuration.default_query_concurrency()

    if batch_size is utils.default:
        batch_size = configuration.config.default_batch_size

    if query_properties is None:
        query_properties = pyomd.QueryProperties()
    if isinstance(query_properties, dict):
        qp_dict = query_properties
        query_properties = utils.query_properties_from_dict(qp_dict)
    else:
        qp_dict = utils.query_properties_to_dict(query_properties)

    if 'USE_FT' not in qp_dict:
        query_properties.set_property_value('USE_FT', otp.config.default_fault_tolerance)  # type: ignore[union-attr]

    if 'FT_PROPERTIES' not in qp_dict:
        if otp.config.min_same_host_retry_interval_sec is not None:
            query_properties.set_property_value(  # type: ignore[union-attr]
                'FT_PROPERTIES', f'min_same_host_retry_interval_sec={otp.config.min_same_host_retry_interval_sec}'
            )

    if 'IGNORE_TICKS_IN_UNENTITLED_TIME_RANGE' not in qp_dict:
        if otp.config.ignore_ticks_in_unentitled_time_range is not None:
            query_properties.set_property_value('IGNORE_TICKS_IN_UNENTITLED_TIME_RANGE',  # type: ignore[union-attr]
                                                str(otp.config.ignore_ticks_in_unentitled_time_range).upper())

    if 'QUERY_AUTO_TERMINATION_TIME_LIMIT' not in qp_dict:
        if otp.config.query_auto_termination_time_limit is not None:
            try:
                # first trying onetick.query special method, it may cover more client/server versions
                query_properties.set_query_auto_termination_time_limit(  # type: ignore[union-attr]
                    otp.config.query_auto_termination_time_limit
                )
            except AttributeError:
                query_properties.set_property_value('QUERY_AUTO_TERMINATION_TIME_LIMIT',  # type: ignore[union-attr]
                                                    otp.config.query_auto_termination_time_limit)

    if date is not None:
        for v in (start, end, start_time_expression, end_time_expression):
            if v is not None and v is not utils.adaptive:
                raise ValueError("Can't use 'date' parameter when other time interval parameters are specified")
        start = otp.date(date)
        end = start + otp.Day(1)

    has_source_start, has_source_end = False, False
    if isinstance(query, otp.Source):
        has_source_start, has_source_end = query.has_start_end_time()

    if (start is None or start is utils.adaptive) and otp.config.get('default_start_time') is None and \
            not has_source_start and not isinstance(query, otq.SqlQuery) and not start_time_expression:
        warnings.warn('Start time is None and default start time is not set, '
                      'onetick.query will use 19700101 as start time, '
                      'which can cause unexpected results. '
                      'Please set start time explicitly.')
    if (end is None or end is utils.adaptive) and otp.config.get('default_end_time') is None and \
            not has_source_end and not isinstance(query, otq.SqlQuery) and not end_time_expression:
        warnings.warn('End time is None and default end time is not set, '
                      'onetick.query will use 19700101 as end time, '
                      'which can cause unexpected results. '
                      'Please set end time explicitly.')

    if isinstance(start, _Operation) and start_time_expression is None:
        start_time_expression = str(start)
    if isinstance(end, _Operation) and end_time_expression is None:
        end_time_expression = str(end)

    if isinstance(start_time_expression, _Operation):
        start_time_expression = str(start_time_expression)
    if isinstance(end_time_expression, _Operation):
        end_time_expression = str(end_time_expression)

    # PY-1321: CEP-query seems to be using start and end values for some reason, so setting them to None
    if start_time_expression is not None:
        start = None
    if end_time_expression is not None:
        end = None

    if inspect.ismethod(query) or inspect.isfunction(query):
        t_s = None
        if isinstance(symbols, otp.Source):
            t_s = symbols
        if isinstance(symbols, otp.query):
            t_s = otp.Query(symbols)
        if isinstance(symbols, str):
            t_s = otp.Tick(SYMBOL_NAME=symbols)
        if isinstance(symbols, list):
            t_s = otp.Ticks(SYMBOL_NAME=symbols)

        if isinstance(t_s, otp.Source):
            query = query(t_s.to_symbol_param())  # type: ignore

    query, query_params = _preprocess_otp_query(query, query_params)
    # If query is an otp.Source object, then it can deal with otp.datetime and pd.Timestamp types

    if log_symbol is utils.default:
        log_symbol = otp.config.log_symbol
    if callback is None and log_symbol:
        callback = LogCallback(query)

    if manual_dataframe_callback:
        if output_structure and output_structure != 'df':
            raise ValueError("Parameter 'output_structure' must be set to 'df'"
                             " if parameter 'manual_dataframe_callback' is set")
        if log_symbol:
            raise ValueError("Parameters 'manual_dataframe_callback' and 'log_symbol' can't be set together")
        if callback is not None:
            raise ValueError("Parameters 'manual_dataframe_callback' and 'callback' can't be set together")
        callback = ManualDataframeCallback(timezone)

    output_mode = otq.QueryOutputMode.numpy
    if callback is not None:
        output_mode = otq.QueryOutputMode.callback

    if output_structure == 'polars':
        if not otq.webapi:
            raise ValueError("Parameter output_structure='polars' is only supported in WebAPI mode.")
        try:
            import polars as _  # type: ignore
        except ImportError:
            raise ValueError("Parameter output_structure='polars' is specified, but module polars can't be imported. "
                             "Use 'pip install onetick-py[polars]' command to install onetick-py with polars support.")
        try:
            output_mode = otq.QueryOutputMode.polars
        except AttributeError:
            raise ValueError("Parameter output_structure='polars' is specified, but it's not supported "
                             "by installed onetick.query_webapi library.")
    elif output_structure == 'pandas':
        try:
            output_mode = otq.QueryOutputMode.pandas
        except AttributeError:
            raise ValueError("Parameter output_structure='pandas' is specified, but it's not supported "
                             "by installed onetick.query_webapi library.")
    elif output_structure == 'pyarrow':
        try:
            output_mode = otq.QueryOutputMode.pyarrow
        except AttributeError:
            raise ValueError("Parameter output_structure='pyarrow' is specified, but it's not supported "
                             "by installed onetick.query_webapi library.")

    output_structure, output_structure_for_otq = _process_output_structure(output_structure)

    require_dict = require_dict or _is_dict_required(symbols)

    # converting symbols properly
    if isinstance(symbols, (otp.Source, _QueryEvalWrapper)):
        if isinstance(symbols, otp.Source):
            # check if SYMBOL_NAME is in schema, or if schema contains only one field
            if ('SYMBOL_NAME' not in symbols.schema) and len(symbols.schema) != 1:
                warnings.warn('Using as a symbol list a source without "SYMBOL_NAME" field '
                              'and with more than one field! This won\'t work unless the schema is incomplete')

        symbols = otp.Source._convert_symbol_to_string(
            symbol=symbols,
            tmp_otq=query._tmp_otq if isinstance(query, otp.Source) else None,
            start=start,
            end=end,
            timezone=timezone,
        )
    if isinstance(symbols, str):
        symbols = [symbols]
    if isinstance(symbols, pd.DataFrame):
        symbols = utils.get_symbol_list_from_df(symbols, timezone=timezone)

    if isinstance(query, dict):
        # we assume it's a dictionary of sources for the MultiOutputSource object
        query = otp.MultiOutputSource(query)

    if symbol_date:
        # otq.run supports only strings and datetime.date
        symbol_date = utils.symbol_date_to_str(symbol_date)

    params_saved_to_otq = {}
    tmp_file = None
    if isinstance(query, (otp.Source, otp.MultiOutputSource)):
        start = None if start is utils.adaptive else start
        end = None if end is utils.adaptive else end
        params_saved_to_otq = dict(
            symbols=symbols,
            start=start,
            end=end,
            start_time_expression=start_time_expression,
            end_time_expression=end_time_expression,
        )
        param_upd = query._prepare_for_execution(symbols=symbols, start=start, end=end,
                                                 timezone=timezone,
                                                 start_time_expression=start_time_expression,
                                                 end_time_expression=end_time_expression,
                                                 require_dict=require_dict,
                                                 running_query_flag=running,
                                                 node_name=node_name, has_output=None,
                                                 symbol_date=symbol_date)
        query, require_dict, node_name, symbol_date_to_run, tmp_file = param_upd
        # symbols and start/end times should be already stored in the query and should not be passed again
        symbols = None
        start = None
        end = None
        start_time_expression = None
        end_time_expression = None
        time_as_nsec = True
        # PY-1423: except for symbol date
        symbol_date = symbol_date_to_run

    elif isinstance(query, (otq.graph_components.EpBase, otq.Chainlet)):
        query = otq.GraphQuery(query)

    if isinstance(query, otq.SqlQuery):
        # This has no impact on query result, just placeholder values
        start = end = None

    if start is utils.adaptive:
        start = configuration.config.default_start_time

    if end is utils.adaptive:
        end = configuration.config.default_end_time

    if not otq.webapi:
        # converting to expressions, because in datetime objects nanoseconds are not supported on some OneTick versions
        if start is not None and not start_time_expression:
            start_time_expression = datetime2expr(start)
        if end is not None and not end_time_expression:
            end_time_expression = datetime2expr(end)

    # start and end parameters could be set to None,
    # because we use start and end time expressions,
    # but because of the bug it sometimes doesn't work
    # https://onemarketdata.atlassian.net/browse/BDS-454
    start, end = _get_start_end(start, end, timezone)

    # authentication
    username = username or otp.config.default_username
    alternative_username = alternative_username or otp.config.default_auth_username

    kwargs = {}

    password = password or otp.config.default_password
    if password is not None and otp.compatibility._has_password_param():
        kwargs['password'] = password

    max_expected_ticks_per_symbol = max_expected_ticks_per_symbol or otp.config.max_expected_ticks_per_symbol
    if otp.compatibility._has_max_expected_ticks_per_symbol():
        if max_expected_ticks_per_symbol is not None:
            kwargs['max_expected_ticks_per_symbol'] = max_expected_ticks_per_symbol
        else:
            kwargs['max_expected_ticks_per_symbol'] = 2000

    if encoding is not None and otp.compatibility._has_query_encoding_parameter():
        kwargs['encoding'] = encoding

    if preserve_decimal_flag is not None:
        kwargs['preserve_decimal_flag'] = preserve_decimal_flag

    run_params = dict(
        query=query,
        symbols=symbols, start=start, end=end, context=context, username=username,
        timezone=timezone,
        start_time_expression=start_time_expression,
        end_time_expression=end_time_expression,
        alternative_username=alternative_username, batch_size=batch_size,
        running_query_flag=running, query_properties=query_properties,
        max_concurrency=concurrency, apply_times_daily=apply_times_daily, symbol_date=symbol_date,
        query_params=query_params, time_as_nsec=time_as_nsec,
        treat_byte_arrays_as_strings=treat_byte_arrays_as_strings,
        output_mode=output_mode,
        output_matrix_per_field=output_matrix_per_field, output_structure=output_structure_for_otq,
        return_utc_times=return_utc_times, connection=connection,
        callback=callback, svg_path=svg_path, use_connection_pool=use_connection_pool, **kwargs
    )

    if bs_ticks is not None:
        run_params['bs_ticks'] = bs_ticks

    if bs_time_msec is not None:
        run_params['bs_time_msec'] = bs_time_msec

    compression = compression or otp.config.default_compression
    if compression is not None:
        run_params['compression'] = compression

    # some parameters were saved in .otq file, we need to debug them too
    debug_params = dict(run_params, **params_saved_to_otq) if params_saved_to_otq else run_params
    otp.get_logger(__name__).info(otp.utils.json_dumps(debug_params))

    try:
        result = otq.run(**run_params)
    except Exception as e:
        e = _add_stack_info_to_exception(e)
        e = _add_version_info_to_exception(e)
        raise e  # ruff: ignore[TRY201]
    else:
        # PY-1516: remove temporary file right away after calling the query (only if query didn't raise an exception)
        if tmp_file is not None and otp.config.clean_up_tmp_files:
            tmp_file.do_cleanup()

    if output_mode == otq.QueryOutputMode.callback:
        if manual_dataframe_callback:
            result = callback.result
        return result

    # node_names should be either a list of node names or None
    node_names: Optional[list[str]]
    if isinstance(node_name, str):
        node_names = [node_name]
    else:
        node_names = node_name

    # check if we have empty result for any symbol to add schema to empty dataframes
    _process_empty_results(result, query_schema, output_structure)

    return _format_call_output(result, output_structure=output_structure,
                               require_dict=require_dict, node_names=node_names,
                               print_symbol_errors=print_symbol_errors)


async def run_async(*args, **kwargs):
    """
    Asynchronous alternative to :func:`otp.run <onetick.py.run>`.

    All parameters are the same.

    This function can be used via built-in python ``await`` syntax
    and standard `asyncio <https://docs.python.org/3/library/asyncio.html>`_ library.

    Note
    ----
    Internally this function is implemented as :func:`otp.run <onetick.py.run>` running in a separate thread.

    Threads in python are generally not interruptable,
    so some `asyncio` functionality may not work as expected.

    For example, canceling :func:`otp.run_async <onetick.py.run_async>` task by
    `timeout <https://docs.python.org/3/library/asyncio-task.html#timeouts>`_
    may block the waiting function
    or exiting the python process will block until the task is finished,
    depending on python and `asyncio` back-end implementation.

    Examples
    --------

    >>> data = otp.Ticks(A=[1, 2, 3])

    Calling :func:`otp.run_async <onetick.py.run_async>` will create a "coroutine" object:

    >>> otp.run_async(data) # doctest: +SKIP
    <coroutine object run_async at ...>

    Use `asyncio.run <https://docs.python.org/3/library/asyncio-runner.html#asyncio.run>`_
    to run this coroutine and wait for it to finish:

    >>> asyncio.run(otp.run_async(data))
                         Time  A
    0 2003-12-01 00:00:00.000  1
    1 2003-12-01 00:00:00.001  2
    2 2003-12-01 00:00:00.002  3

    You can use standard `asyncio <https://docs.python.org/3/library/asyncio.html>`_
    library functions to create and schedule tasks.

    In the example below two tasks are executed in parallel,
    so total execution time will be around 3 seconds instead of 6:

    >>> import asyncio
    >>> import time
    >>> async def parallel_tasks():
    ...     # pause 1 second on each tick (thus 3 seconds for 3 ticks)
    ...     task_otp = asyncio.create_task(otp.run_async(data.pause(1000)))
    ...     # just sleep for 3 seconds
    ...     task_other = asyncio.create_task(asyncio.sleep(3))
    ...     otp_result = await task_otp
    ...     await task_other
    ...     print(otp_result)
    >>> start_time = time.time()
    >>> asyncio.run(parallel_tasks())
                         Time  A
    0 2003-12-01 00:00:00.000  1
    1 2003-12-01 00:00:00.001  2
    2 2003-12-01 00:00:00.002  3
    >>> print('Finished in', time.time() - start_time, 'seconds') # doctest: +SKIP
    Finished in 3.0108885765075684 seconds
    """
    return await asyncio.to_thread(run, *args, **kwargs)


def _filter_returned_map_by_node(result, _node_names):
    """
    Here, result has the following format: {symbol: {node_name: data}}
    We need to filter by correct node_name
    """
    # TODO: implement filtering by node_name in a way
    # that no information from SymbolNumpyResultMap object is lost
    return result


def _filter_returned_list_by_node(result, node_names):
    """
    Here, result has the following format: [(symbol, ticks_data, error_data, node_name)]
    We need to filter by correct node_names
    """
    if not node_names:
        return result

    node_found = False

    res = []
    empty_result = True
    for symbol, ticks_data, error_data, node, *_ in result:
        if len(ticks_data) > 0:
            empty_result = False
        if node in node_names:
            node_found = True
            res.append((symbol, ticks_data, error_data, node))

    if not empty_result and not node_found:
        # TODO: Do we even want to raise it?
        raise ValueError(f'No passed node name(s) were found in the results. Passed node names were: {node_names}')
    return res


def _form_dict_from_list(data_list, output_structure, print_symbol_errors):
    """
    Here, data_list has the following format: [(symbol, ticks_data, error_data, node_name), ...]
    We need to create the following result:
    either {symbol: DataFrame(ticks_data)} if there is only one result per symbol
    or {symbol: [DataFrame(ticks_data)]} if there are multiple results for symbol for a single node_name
    or {symbol: {node_name: DataFrame(ticks_data)}} if there are single results for multiple node names for a symbol
    or {symbol: {node_name: [DataFrame(ticks_data)]}} if there are multiple results for multiple node names for a symbol
    """

    def form_node_name_dict(lst):
        """
        lst is a list of (node, dataframe)
        """
        d = defaultdict(list)
        for node, df in lst:
            d[node].append(df)
        for node, node_list in d.items():
            if len(node_list) == 1:
                d[node] = node_list[0]
        if len(d) == 1:
            d = next(iter(d.values()))
        else:  # converting defaultdict to regular dict
            d = dict(d)
        return d

    def get_dataframe(data):
        if output_structure == 'df':
            return pd.DataFrame(dict(data))
        else:
            return data

    symbols_dict = defaultdict(list)
    for symbol, data, error_data, node, *_ in data_list:

        if print_symbol_errors:
            for err_code, err_msg, *_ in error_data:
                warnings.warn(f"Symbol error: [{err_code}] {err_msg}")

        df = get_dataframe(data)

        list_item = (node, df)
        symbols_dict[symbol].append(list_item)

    for symbol, lst in symbols_dict.items():
        symbols_dict[symbol] = form_node_name_dict(lst)

    return dict(symbols_dict)


def _format_call_output(result, output_structure, node_names, require_dict, print_symbol_errors):
    """
    Formats output of otq.run() according to passed parameters.
    See parameters' description for more information

    Parameters
    ----------
    output_structure: ['df', 'list', 'map', 'polars', 'pandas', 'pyarrow']
        If 'df' or 'pandas': forms pandas.DataFrame from the result.

        Returns a dictionary with symbols as keys if there's more than one symbol
        in returned data of if require_dict = True.

        Values of the returned dictionary, or returned value itself if no dictionary is formed,
        is either a list of tuples: (node_name, dataframe) if there's output for more than one node
        or a dataframe

        If 'list' or 'map': returns data as returned by otq.run(), possibly filtered by node_name (see below)
    node_names: str, None
        If not None, then selects only output returned by nodes in node_names list
        for all output structures
    require_dict: bool
        If True, forces output for output_structure='df' to always be a dictionary, even if only one symbol is returned
        Has no effect for other values of output_structure
    print_symbol_errors: bool
        Print OneTick symbol errors in when ``output_structure`` is set to 'df' or not.

    Returns
    ----------
        Formatted output: pandas DataFrame, dictionary or list

    """
    if output_structure == 'list':
        return _filter_returned_list_by_node(result, node_names)
    elif output_structure == 'map':
        return _filter_returned_map_by_node(result, node_names)

    assert output_structure in ('df', 'polars', 'pandas', 'pyarrow'), (
        f'Output structure should be one of: "df", "map", "list", "polars", "pandas", "pyarrow" '
        f'instead "{output_structure}" was passed'
    )

    # all output structures above mean that raw results came as a list
    result_list = _filter_returned_list_by_node(result, node_names)
    result_dict = _form_dict_from_list(result_list, output_structure, print_symbol_errors)

    if len(result_dict) == 1 and not require_dict:
        return next(iter(result_dict.values()))
    else:
        return result_dict


def _process_empty_results(result, query_schema, output_structure):
    """
    Process query results and add columns to empty responses based on query schema.
    """
    query_schema = query_schema or {}
    if query_schema:
        query_schema = {**query_schema, 'Time': otp.nsectime}
    schema = [
        (field, np.array([], dtype=otp.types.type2np(dtype)))
        for field, dtype in query_schema.items()
    ]
    if isinstance(result, otq.SymbolNumpyResultMap):
        empty_data = dict(schema)
    else:
        empty_data = schema

    # webapi output modes
    # they return empty list if result is empty
    # we want to return empty dataframe/table object instead
    if output_structure == 'polars':
        import polars
        empty_data = polars.DataFrame(dict(schema))
    elif output_structure == 'pandas':
        empty_data = pd.DataFrame(dict(schema))
    elif output_structure == 'pyarrow':
        import pyarrow
        empty_data = pyarrow.Table.from_pydict(dict(schema))

    if isinstance(result, otq.SymbolNumpyResultMap):
        for result_item in result.get_dict().values():
            for node_name, symbol_result in result_item.items():
                if len(symbol_result[0]) == 0:
                    result_item[node_name] = (empty_data, symbol_result[1])
    else:
        for idx, result_item in enumerate(result):
            if len(result_item[1]) == 0:
                result[idx] = (
                    result_item[0], empty_data, result_item[2], result_item[3], *result_item[4:]
                )


def _preprocess_otp_query(query, query_params):

    if isinstance(query, otp.query._outputs):
        query = query['OUT']

    if isinstance(query, otp.query):
        if query.params:
            if query_params:
                raise ValueError("please specify parameters in query or in otp.run only")
            query_params = query.params
        query = query.path
    return query, query_params


def _get_start_end(start, end, timezone):
    """
    Convert datetime objects supported by onetick-py
    to datetime objects supported by onetick-query.
    """
    def support_nanoseconds(time):
        if isinstance(time, (pd.Timestamp, otp.datetime)):
            if otq.webapi:
                # onetick-query_webapi supports pandas.Timestamp and strings in %Y%m%s%H%M%S.%J format
                if isinstance(time, pd.Timestamp):
                    return time
                elif isinstance(time, otp.datetime):
                    return time.ts
            else:
                time = datetime2timeval(time, timezone)
        return time

    if start is utils.adaptive:
        start = configuration.config.default_start_time

    if end is utils.adaptive:
        end = configuration.config.default_end_time

    # `isinstance(obj, datetime.date)` is not correct because
    # isinstance(<datetime.datetime object>, datetime.date) = True
    # pylint: disable=unidiomatic-typecheck
    if type(start) is datetime.date:
        start = datetime.datetime(start.year, start.month, start.day)
    if type(end) is datetime.date:
        end = datetime.datetime(end.year, end.month, end.day)

    start = support_nanoseconds(start)
    end = support_nanoseconds(end)

    return start, end


def _process_output_structure(output_structure):
    if not output_structure or output_structure == "df":  # otq doesn't support df
        output_structure = "df"
        output_structure_for_otq = "symbol_result_list"
    elif output_structure == "list":
        output_structure_for_otq = "symbol_result_list"
    elif output_structure == "map":
        output_structure_for_otq = "symbol_result_map"
    elif output_structure == "polars":
        output_structure = "polars"
        output_structure_for_otq = "symbol_result_list"
    elif output_structure in ("pandas", "pyarrow"):
        output_structure_for_otq = "symbol_result_list"
    else:
        raise ValueError("output_structure support only the following values: df, list, map, polars, pandas, pyarrow")
    return output_structure, output_structure_for_otq
