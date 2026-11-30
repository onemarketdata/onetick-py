import warnings
from typing import TYPE_CHECKING, Union, Optional

from onetick import py as otp
import onetick.py.types as ott
from onetick.py import aggregations
from onetick.py.aggregations._docs import (
    _all_fields_with_policy_doc,
    _boundary_tick_bucket_doc,
    _bucket_end_condition_doc,
    _bucket_interval_doc,
    _bucket_time_doc,
    _bucket_units_doc,
    _end_condition_per_group_doc,
    _group_by_doc,
    _groups_to_display_doc,
    _running_doc,
    copy_method,
)
from onetick.py.aggregations._base import get_bucket_interval_from_datepart
from onetick.py.core.column_operations.base import Operation
from onetick.py.docs.utils import docstring, param_doc
from onetick.py.otq import otq
from onetick.py.functions import __copy_sources_on_merge_or_join

from .misc import inplace_operation

if TYPE_CHECKING:
    from onetick.py.core.source import Source


_agg_doc = param_doc(
    name='aggs',
    annotation=dict,
    str_annotation='dict of aggregations',
    desc="""
    aggregation dict:

    * key - output column name for regular aggregations, prefix for column names for tick and multi-column aggregations;
    * value - aggregation
    """,
)


@docstring(
    parameters=[
        _agg_doc,
        _running_doc,
        _all_fields_with_policy_doc,
        _bucket_interval_doc,
        _bucket_time_doc,
        _bucket_units_doc,
        _bucket_end_condition_doc,
        _end_condition_per_group_doc,
        _boundary_tick_bucket_doc,
        _group_by_doc,
        _groups_to_display_doc,
    ],
    add_self=True,
)
def agg(self: 'Source', aggs, *args, **kwargs) -> 'Source':
    """
    Applies composition of :ref:`otp.agg <aggregations_funcs>` aggregations

    See Also
    --------
    | :ref:`Aggregations <aggregations_funcs>`
    | **COMPUTE** OneTick event processor

    Returns
    -------
    :class:`~onetick.py.Source`

    Examples
    --------

    By default the whole data is aggregated:

    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.agg({'X_SUM': otp.agg.sum('X')})
    >>> otp.run(data)
            Time  X_SUM
    0 2003-12-04     10

    Multiple aggregations can be applied at the same time:

    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.agg({'X_SUM': otp.agg.sum('X'),
    ...                  'X_MEAN': otp.agg.average('X')})
    >>> otp.run(data)
            Time  X_SUM  X_MEAN
    0 2003-12-04     10     2.5

    Aggregation can be used in running mode:

    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.agg({'CUM_SUM': otp.agg.sum('X')}, running=True)
    >>> otp.run(data)
                         Time  CUM_SUM
    0 2003-12-01 00:00:00.000        1
    1 2003-12-01 00:00:00.001        3
    2 2003-12-01 00:00:00.002        6
    3 2003-12-01 00:00:00.003       10

    Aggregation can be split in buckets:

    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.agg({'X_SUM': otp.agg.sum('X')}, bucket_interval=2, bucket_units='ticks')
    >>> otp.run(data)
                         Time  X_SUM
    0 2003-12-01 00:00:00.001      3
    1 2003-12-01 00:00:00.003      7

    Running aggregation can be used with buckets too. In this case (all_fields=False and running=True) output ticks
    are created when a tick enters or leaves the sliding window (that's why for this example there are 8 output
    ticks for 4 input ticks):

    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[0, 1000, 1500, 3600])
    >>> data = data.agg({'X_MEAN': otp.agg.average('X'),
    ...                  'X_STD': otp.agg.stddev('X')},
    ...                 running=True, bucket_interval=2)
    >>> otp.run(data)
                         Time  X_MEAN     X_STD
    0 2003-12-01 00:00:00.000     1.0  0.000000
    1 2003-12-01 00:00:01.000     1.5  0.500000
    2 2003-12-01 00:00:01.500     2.0  0.816497
    3 2003-12-01 00:00:02.000     2.5  0.500000
    4 2003-12-01 00:00:03.000     3.0  0.000000
    5 2003-12-01 00:00:03.500     NaN       NaN
    6 2003-12-01 00:00:03.600     4.0  0.000000
    7 2003-12-01 00:00:05.600     NaN       NaN

    By default, if you run aggregation with buckets and group_by, then a bucket will be taken first, and after that
    grouping and aggregation will be performed:

    >>> ticks = otp.Ticks({
    ...     'QTY': [10, 2, 30, 4, 50],
    ...     'TRADER': ['A', 'B', 'A', 'B', 'A']
    ... })
    >>> ticks = ticks.agg(
    ...     {'SUM_QTY': otp.agg.sum('QTY')}, group_by='TRADER',
    ...     bucket_interval=3, bucket_units='ticks',
    ...     running=True, all_fields=True,
    ... )
    >>> otp.run(ticks)
                         Time  TRADER  QTY  SUM_QTY
    0 2003-12-01 00:00:00.000       A   10       10
    1 2003-12-01 00:00:00.001       B    2        2
    2 2003-12-01 00:00:00.002       A   30       40
    3 2003-12-01 00:00:00.003       B    4        6
    4 2003-12-01 00:00:00.004       A   50       80

    In the row with index 4, the result of summing up the trades for trader "A" turned out to be 80, instead of 90.
    We first took a bucket of 3 ticks, then within it took the group with trader "A" (2 ticks remained) and
    added up the volumes.
    To prevent this behaviour, and group ticks first, set parameter ``end_condition_per_group`` to True:

    >>> ticks = otp.Ticks({
    ...     'QTY': [10, 2, 30, 4, 50],
    ...     'TRADER': ['A', 'B', 'A', 'B', 'A']
    ... })
    >>>
    >>> ticks = ticks.agg(
    ...     {'SUM_QTY': otp.agg.sum('QTY')}, group_by='TRADER',
    ...     bucket_interval=3, bucket_units='ticks',
    ...     running=True, all_fields=True,
    ...     end_condition_per_group=True,
    ... )
    >>>
    >>> otp.run(ticks)
                         Time  TRADER  QTY  SUM_QTY
    0 2003-12-01 00:00:00.000       A   10       10
    1 2003-12-01 00:00:00.001       B    2        2
    2 2003-12-01 00:00:00.002       A   30       40
    3 2003-12-01 00:00:00.003       B    4        6
    4 2003-12-01 00:00:00.004       A   50       90

    Tick aggregations and aggregations, which return more than one output column, could be also used.
    Dict key set for an aggregation in ``aggs`` parameter will be used as prefix
    for each output column of this aggregation.

    >>> data = otp.Ticks(X=[1, 2, 3, 4], Y=[10, 20, 30, 40])
    >>> data = data.agg({'X_SUM': otp.agg.sum('X'),
    ...                  'X_FIRST': otp.agg.first_tick()})
    >>> otp.run(data)
            Time  X_FIRST.X  X_FIRST.Y  X_SUM
    0 2003-12-04          1         10     10

    These aggregations can be split in buckets too:

    >>> data = otp.Ticks(X=[1, 2, 3, 4], Y=[10, 20, 30, 40])
    >>> data = data.agg(
    ...     {'X_SUM': otp.agg.sum('X'),
    ...      'X_FIRST': otp.agg.first_tick()},
    ...     bucket_interval=2, bucket_units='ticks',
    ... )
    >>> otp.run(data)
                         Time  X_FIRST.X  X_FIRST.Y  X_SUM
    0 2003-12-01 00:00:00.001          1         10      3
    1 2003-12-01 00:00:00.003          3         30      7

    If all_fields=True an output tick is generated only for arrival events, but all attributes from the input tick
    causing an arrival event are copied over to the output tick and the aggregation is added as another attribute:

    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[0, 1000, 1500, 3600])
    >>> data = data.agg({'X_MEAN': otp.agg.average('X'),
    ...                  'X_STD': otp.agg.stddev('X')},
    ...                 all_fields=True, running=True)
    >>> otp.run(data)
                         Time  X  X_MEAN     X_STD
    0 2003-12-01 00:00:00.000  1     1.0  0.000000
    1 2003-12-01 00:00:01.000  2     1.5  0.500000
    2 2003-12-01 00:00:01.500  3     2.0  0.816497
    3 2003-12-01 00:00:03.600  4     2.5  1.118034

    ``all_fields`` parameter can be used when there is need to have all original fields in the output:

    >>> ticks = otp.Ticks(X=[3, 4, 1, 2])
    >>> data = ticks.agg({'X_MEAN': otp.agg.average('X'),
    ...                   'X_STD': otp.agg.stddev('X')},
    ...                  all_fields=True)
    >>> otp.run(data)
            Time  X  X_MEAN     X_STD
    0 2003-12-04  3     2.5  1.118034

    There are different politics for ``all_fields`` parameter:

    >>> data = ticks.agg({'X_MEAN': otp.agg.average('X'),
    ...                   'X_STD': otp.agg.stddev('X')},
    ...                  all_fields='last')
    >>> otp.run(data)
            Time  X  X_MEAN     X_STD
    0 2003-12-04  2     2.5  1.118034

    For low/high policies the field selected as input is set this way:

    >>> data = ticks.agg({'X_MEAN': otp.agg.average('X'),
    ...                   'X_STD': otp.agg.stddev('X')},
    ...                  all_fields=otp.agg.low_tick(data['X']))
    >>> otp.run(data)
            Time  X  X_MEAN     X_STD
    0 2003-12-04  1     2.5  1.118034

    Example of using 'flexible' buckets. Here every bucket consists of consecutive upticks.

    >>> trades = otp.Ticks(PRICE=[194.65, 194.65, 194.65, 194.75, 194.75, 194.51, 194.70, 194.71, 194.75, 194.71])
    >>> trades = trades.agg({'COUNT': otp.agg.count(),
    ...                      'FIRST_TIME': otp.agg.first_time(),
    ...                      'LAST_TIME': otp.agg.last_time()},
    ...                     bucket_units='flexible',
    ...                     bucket_end_condition=trades['PRICE'] < trades['PRICE'][-1])
    >>> otp.run(trades)
                         Time  COUNT              FIRST_TIME               LAST_TIME
    0 2003-12-01 00:00:00.005      5 2003-12-01 00:00:00.000 2003-12-01 00:00:00.004
    1 2003-12-01 00:00:00.009      4 2003-12-01 00:00:00.005 2003-12-01 00:00:00.008
    2 2003-12-04 00:00:00.000      1 2003-12-01 00:00:00.009 2003-12-01 00:00:00.009
    """

    aggs = aggs.copy()
    result = self.copy()

    what_to_aggregate = aggregations.compute(
        *args,
        **kwargs,
    )

    for name, ag in aggs.items():
        what_to_aggregate.add(name, ag)

    result = what_to_aggregate.apply(result)
    result._add_table()

    return result


# Aggregations copy
# we need this functions to store and collect documentation
# copy_method decorator will
#       set docstring (will compare docstring of donor function and method docstring)
#       apply same signature from donor function + self
#       for mimic=True will apply agg function as is
@copy_method(aggregations.functions.high_tick)
def high(self, *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[0, 1000, 1500, 3000])
    >>> data = data.high(['X'], 2)     # OTdirective: snippet-name: Aggregations.high tick;
    >>> otp.run(data)
                         Time  X
    0 2003-12-01 00:00:01.500  3
    1 2003-12-01 00:00:03.000  4
    """
    pass


@copy_method(aggregations.functions.low_tick)
def low(self, *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[0, 1000, 1500, 3000])
    >>> data = data.low(['X'], 2)      # OTdirective: snippet-name: Aggregations.low tick;
    >>> otp.run(data)
                     Time  X
    0 2003-12-01 00:00:00  1
    1 2003-12-01 00:00:01  2
    """
    pass


@copy_method(aggregations.functions.first_tick)
def first(self, *args, **kwargs):
    """
    Examples
    --------

    Get first tick:

    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.first()    # OTdirective: snippet-name: Aggregations.first;
    >>> otp.run(data)
            Time  X
    0 2003-12-01  1

    Get first tick each day:

    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[otp.Day(0), otp.Day(0), otp.Day(2), otp.Day(2)])
    >>> data = data.first(bucket_interval=1, bucket_units='days', bucket_time='start')
    >>> otp.run(data)
            Time  X
    0 2003-12-01  1
    1 2003-12-03  3

    Get first tick each day and set tick value for empty buckets:

    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[otp.Day(0), otp.Day(0), otp.Day(2), otp.Day(2)])
    >>> data = data.first(bucket_interval=1, bucket_units='days', bucket_time='start', default_tick={'X': -1})
    >>> otp.run(data)
            Time   X
    0 2003-12-01   1
    1 2003-12-02  -1
    2 2003-12-03   3
    """
    pass


@copy_method(aggregations.functions.last_tick)
def last(self, *args, **kwargs):
    """
    Examples
    --------

    Get last tick:

    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.last()     # OTdirective: snippet-name: Aggregations.last;
    >>> otp.run(data)
                         Time  X
    0 2003-12-01 00:00:00.003  4

    Get last tick each day:

    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[otp.Day(0), otp.Day(0), otp.Day(2), otp.Day(2)])
    >>> data = data.last(bucket_interval=1, bucket_units='days', bucket_time='start')
    >>> otp.run(data)
            Time  X
    0 2003-12-01  2
    1 2003-12-03  4

    Get last tick each day and set tick value for empty buckets:

    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[otp.Day(0), otp.Day(0), otp.Day(2), otp.Day(2)])
    >>> data = data.last(bucket_interval=1, bucket_units='days', bucket_time='start', default_tick={'X': -1})
    >>> otp.run(data)
            Time   X
    0 2003-12-01   2
    1 2003-12-02  -1
    2 2003-12-03   4
    """
    pass


@copy_method(aggregations.functions.distinct, mimic=False)
def distinct(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 3, 1, 5, 3])
    >>> data = data.distinct('X')   # OTdirective: snippet-name: Aggregations.distinct;
    >>> otp.run(data)
            Time  X
    0 2003-12-04  1
    1 2003-12-04  3
    2 2003-12-04  5
    """
    if 'bucket_interval_units' in kwargs:
        kwargs['bucket_units'] = kwargs.pop('bucket_interval_units')
    aggr = aggregations.functions.distinct(*args, **kwargs)
    return aggr.apply(self)


# mimic=False for backward compatibility
@copy_method(aggregations.functions.high_time, mimic=False)
def high_time(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 4, 3], offset=[0, 1000, 1500, 3000])
    >>> data = data.high_time(['X'])
    >>> otp.run(data)
            Time                   VALUE
    0 2003-12-04 2003-12-01 00:00:01.500
    """
    aggr = aggregations.functions.high_time(*args, **kwargs)
    return aggr.apply(self, 'VALUE')


# mimic=False for backward compatibility
@copy_method(aggregations.functions.low_time, mimic=False)
def low_time(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[2, 1, 3, 4], offset=[0, 1000, 1500, 3000])
    >>> data = data.low_time(['X'])
    >>> otp.run(data)
            Time               VALUE
    0 2003-12-04 2003-12-01 00:00:01
    """
    aggr = aggregations.functions.low_time(*args, **kwargs)
    return aggr.apply(self, 'VALUE')


@copy_method(aggregations.functions.ob_snapshot)
def ob_snapshot(self, *args, **kwargs):
    r"""
    Examples
    --------
    >>> data = otp.DataSource(db='CME_SAMPLE', tick_type='PRL_FULL', symbols=r'NQ\H24')  # doctest: +SKIP
    >>> data = data.ob_snapshot(max_levels=3)                                            # doctest: +SKIP
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 10), end=otp.dt(2024, 2, 1, 10))          # doctest: +SKIP
                     Time     PRICE  SIZE  LEVEL                   UPDATE_TIME  BUY_SELL_FLAG
    0 2024-02-01 10:00:00  17351.75     1      1 2024-02-01 09:59:59.701711193              1
    1 2024-02-01 10:00:00  17352.00     3      2 2024-02-01 09:59:59.582195881              1
    2 2024-02-01 10:00:00  17352.25     3      3 2024-02-01 09:59:59.580457957              1
    3 2024-02-01 10:00:00  17351.25     1      1 2024-02-01 09:59:59.867609851              0
    4 2024-02-01 10:00:00  17351.00     6      2 2024-02-01 09:59:59.867226023              0
    5 2024-02-01 10:00:00  17350.75     2      3 2024-02-01 09:59:59.867226023              0
    """
    pass


@copy_method(aggregations.functions.ob_snapshot_wide)
def ob_snapshot_wide(self, *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.DataSource(db='CME_SAMPLE', tick_type='PRL_FULL', symbols=r'NQ\\H24')  # doctest: +SKIP
    >>> data = data.ob_snapshot_wide(max_levels=3)                                        # doctest: +SKIP
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 10), end=otp.dt(2024, 2, 1, 10))           # doctest: +SKIP
                     Time  BID_PRICE  BID_SIZE               BID_UPDATE_TIME  ASK_PRICE  ASK_SIZE \
                                      ASK_UPDATE_TIME  LEVEL
    0 2024-02-01 10:00:00   17351.25         1 2024-02-01 09:59:59.867609851   17351.75         1 \
                        2024-02-01 09:59:59.701711193      1
    1 2024-02-01 10:00:00   17351.00         6 2024-02-01 09:59:59.867226023   17352.00         3 \
                        2024-02-01 09:59:59.582195881      2
    2 2024-02-01 10:00:00   17350.75         2 2024-02-01 09:59:59.867226023   17352.25         3 \
                        2024-02-01 09:59:59.580457957      3
    """
    pass


@copy_method(aggregations.functions.ob_snapshot_flat)
def ob_snapshot_flat(self, *args, **kwargs):
    r"""
    Examples
    --------
    >>> data = otp.DataSource(db='CME_SAMPLE', tick_type='PRL_FULL', symbols=r'NQ\H24')  # doctest: +SKIP
    >>> data = data.ob_snapshot_flat(max_levels=3)                                       # doctest: +SKIP
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 10), end=otp.dt(2024, 2, 1, 10))          # doctest: +SKIP
                     Time  BID_PRICE1  BID_SIZE1              BID_UPDATE_TIME1  ASK_PRICE1  ASK_SIZE1 ...
    0 2024-02-01 10:00:00    17351.25          1 2024-02-01 09:59:59.867609851    17351.75          1 ...
    """
    pass


@copy_method(aggregations.functions.ob_summary)
def ob_summary(self, *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.DataSource(db='CME_SAMPLE', tick_type='PRL_FULL', symbols=r'NQ\\H24')  # doctest: +SKIP
    >>> data = data.ob_summary(max_levels=3)                                              # doctest: +SKIP
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 10), end=otp.dt(2024, 2, 1, 10))           # doctest: +SKIP
                     Time  BID_SIZE      BID_VWAP  BEST_BID_PRICE  WORST_BID_PRICE  NUM_BID_LEVELS  ASK_SIZE \
                             ASK_VWAP  BEST_ASK_PRICE  WORST_ASK_PRICE  NUM_ASK_LEVELS
    0 2024-02-01 10:00:00         9  17350.972222        17351.25         17350.75               3         7 \
                         17352.071429        17351.75         17352.25               3
    """
    pass


@copy_method(aggregations.functions.ob_size)
def ob_size(self, *args, **kwargs):
    r"""
    Examples
    --------
    >>> data = otp.DataSource(db='CME_SAMPLE', tick_type='PRL_FULL', symbols=r'NQ\H24')  # doctest: +SKIP
    >>> data = data.ob_size(bucket_interval=otp.Minute(5), max_levels=3).apply(data)     # doctest: +SKIP
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 10), end=otp.dt(2024, 2, 1, 11))          # doctest: +SKIP
                      Time  ASK_VALUE  BID_VALUE
    0  2024-02-01 10:05:00       12.0       10.0
    1  2024-02-01 10:10:00       12.0        5.0
    2  2024-02-01 10:15:00       11.0       13.0
    ...
    """
    pass


@copy_method(aggregations.functions.ob_vwap)
def ob_vwap(self, *args, **kwargs):
    r"""
    Examples
    --------
    >>> data = otp.DataSource(db='CME_SAMPLE', tick_type='PRL_FULL', symbols=r'NQ\H24')  # doctest: +SKIP
    >>> data = data.ob_vwap(bucket_interval=otp.Minute(5)).apply(data)                   # doctest: +SKIP
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 10), end=otp.dt(2024, 2, 1, 11))          # doctest: +SKIP
                      Time     ASK_VALUE     BID_VALUE
    0  2024-02-01 10:05:00  17493.087642  17013.839286
    1  2024-02-01 10:10:00  17486.863024  17006.515027
    2  2024-02-01 10:15:00  17494.471485  17014.829879
    ...
    """
    pass


@copy_method(aggregations.functions.ob_num_levels)
def ob_num_levels(self, *args, **kwargs):
    r"""
    Examples
    --------
    >>> data = otp.DataSource(db='CME_SAMPLE', tick_type='PRL_FULL', symbols=r'NQ\H24')  # doctest: +SKIP
    >>> data = otp.agg.ob_num_levels(bucket_interval=otp.Second(300)).apply(data)        # doctest: +SKIP
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 10), end=otp.dt(2024, 2, 1, 11))          # doctest: +SKIP
                      Time  ASK_VALUE  BID_VALUE
    0  2024-02-01 10:05:00      743.0      830.0
    1  2024-02-01 10:10:00      753.0      820.0
    2  2024-02-01 10:15:00      741.0      831.0
    ...
    """
    pass


@copy_method(aggregations.functions.ranking)
def ranking(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.percentile)
def percentile(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.find_value_for_percentile)
def find_value_for_percentile(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.exp_w_average)
def exp_w_average(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.exp_tw_average)
def exp_tw_average(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.standardized_moment)
def standardized_moment(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.portfolio_price)
def portfolio_price(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.multi_portfolio_price)
def multi_portfolio_price(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.return_ep)
def return_ep(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.implied_vol)
def implied_vol(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.option_price)
def option_price(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.linear_regression)
def linear_regression(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.partition_evenly_into_groups)
def partition_evenly_into_groups(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@inplace_operation
def process_by_group(
    self: 'Source', process_source_func, group_by=None, source_name=None, num_threads=None, query_parameters=None,
    symbol_name_field=None, out_of_order_output_tick_policy=None, added_field_name_suffix=None, inplace=False,
) -> Union['Source', tuple['Source', ...], None]:
    """
    Groups data by ``group_by`` and run ``process_source_func`` for each group and merge outputs for every group.
    Note ``process_source_func`` will be converted to Onetick object and passed to query,
    that means that python callable will be called only once.

    Parameters
    ----------
    process_source_func: callable
        ``process_source_func`` should take :class:`Source` apply necessary logic and return it
        or tuple of :class:`Source` in this case all of them should have a common root that is the
        input :class:`Source`.
        The number of sources returned by this method is the same as the number of sources
        returned by ``process_source_func``.
    group_by: list
        A list of field names to group input ticks by.

        If group_by is None then no group_by fields are defined
        and logic of ``process_source_func`` is applied to all input ticks
        at once
    source_name: str
        A name for the source that represents all of group_by sources. Can be passed here or as a name
        of the inner sources; if passed by both ways, should be consistent
    num_threads: int
        If specified and not zero, turns on asynchronous processing mode
        and specifies number of threads to be used for processing input ticks.
        If this parameter is not specified or zero, then input ticks are processed synchronously.
    query_parameters: dict, optional
        Dict of parameters names and values of the query to be executed returned by ``process_source_func``.
    symbol_name_field: str, optional
        If the parameter value is not empty, the unbound symbol name of the called query is overwritten
        by the value from the field specified in this parameter. If the field does not contain a database name,
        it is taken from the tick type (if possible) or the **LOCAL::** database name is used.
        If this parameter is not set, **_SYMBOL_NAME** is used, in case if the latter is empty,
        the **_EMPTY** symbol is used.
    added_field_name_suffix: str, optional
        The suffix for the names of appended key field names.
    out_of_order_output_tick_policy: str, optional
        Specifies policy for out of order ticks, produced by created groups.
        Possible values are: **throw_exception** and **discard_tick**.

        Default: **throw_exception**
    inplace: bool
        If True - nothing will be returned and changes will be applied to current query
        otherwise changes query will be returned.
        Error is raised if ``inplace`` is set to True
        and multiple sources returned by ``process_source_func``.

    Returns
    -------
    :class:`Source`, tuple[:class:`Source`] or None:

    See Also
    --------
    **GROUP_BY** OneTick event processor

    Examples
    --------

    >>> # OTdirective: snippet-name: Arrange.group.single output;
    >>> t = otp.Ticks(X=[1, 1, 2, 2],
    ...               Y=[1, 2, 3, 4])
    >>>
    >>> def func(source):
    ...     return source.first()
    >>>
    >>> data = t.process_by_group(func, group_by=['X'])
    >>> otp.run(data)
                         Time  Y  X
    0 2003-12-01 00:00:00.000  1  1
    1 2003-12-01 00:00:00.002  3  2

    Set asynchronous processing:

    >>> data = t.process_by_group(func, group_by=['X'], num_threads=2)
    >>> otp.run(data)
                         Time  Y  X
    0 2003-12-01 00:00:00.000  1  1
    1 2003-12-01 00:00:00.002  3  2

    Return multiple outputs, each with unique grouping logic:

    >>> t = otp.Ticks(X=[1, 1, 2, 2],
    ...               Y=[1, 2, 1, 3])
    >>>
    >>> def func(source):
    ...     source2 = source.copy()
    ...     source2['LAST_X'] = source['X']
    ...     source2 = source2.last()
    ...     source = source.first()
    ...     source['FIRST_X'] = source['X']
    ...     return source, source2
    >>> # OTdirective: snippet-name: Arrange.group.multiple output;
    >>> group_1, group_2 = t.process_by_group(func, group_by=['Y'])
    >>> otp.run(group_1)
                         Time  X  FIRST_X  Y
    0 2003-12-01 00:00:00.000  1        1  1
    1 2003-12-01 00:00:00.001  1        1  2
    2 2003-12-01 00:00:00.003  2        2  3
    >>> otp.run(group_2)    # OTdirective: skip-snippet:;
                         Time  X  LAST_X  Y
    0 2003-12-01 00:00:00.001  1       1  2
    1 2003-12-01 00:00:00.002  2       2  1
    2 2003-12-01 00:00:00.003  2       2  3
    """

    if group_by is None:
        group_by = []

    if inplace:
        main_source = self
    else:
        main_source = self.copy()

    input_schema = main_source.columns(skip_meta_fields=True)
    for field in group_by:
        if field not in input_schema:
            raise ValueError(f"Group by field name {field} not present in input source schema")

    if out_of_order_output_tick_policy and out_of_order_output_tick_policy not in ['throw_exception', 'discard_tick']:
        raise ValueError(
            'Incorrect value of `out_of_order_output_tick_policy` passed: '
            f'expected `throw_exception` or `discard_tick`, got `{out_of_order_output_tick_policy}`'
        )

    process_source_root = otp.DataSource(tick_type="ANY", schema_policy="manual", schema=input_schema)
    if source_name:
        process_source_root.set_name(source_name)
    process_sources = process_source_func(process_source_root)

    if isinstance(process_sources, otp.Source):
        # returned one source
        process_sources = [process_sources]
    elif len(process_sources) == 1:
        # returned one source as an iterable
        pass
    else:
        # returned multiple sources
        if inplace:
            raise ValueError("Cannot use inplace=True with multi-source processing function!")

    for num_source, process_source in enumerate(process_sources):
        output_schema = process_source.columns(skip_meta_fields=True)

        if process_source.get_name():
            if not process_source_root.get_name():
                process_source_root.set_name(process_source.get_name())
            if process_source_root.get_name() != process_source.get_name():
                warnings.warn(
                    "Different strings passed as names for the root source used in "
                    f"process_by_group: '{process_source.get_name()}' "
                    f"and '{process_source_root.get_name()}'"
                )

        # removing key fields from output schema since they will be
        # added by the GROUP_BY EP
        process_source.drop([field for field in group_by if field in output_schema], inplace=True)
        process_source.sink(otq.Passthrough().node_name(f"OUT_{num_source}"))
        process_source_root.node().add_rules(process_source.node().copy_rules())
        main_source._merge_tmp_otq(process_source)

    query_name = process_source_root._store_in_tmp_otq(
        main_source._tmp_otq, operation_suffix="group_by", add_passthrough=False,
        # set default symbol, even if it's not set by user, symbol's value doesn't matter in this case
        symbols=otp.config.get('default_symbol', 'ANY')
    )
    process_path = f'THIS::{query_name}'
    num_outputs = len(process_sources)

    # we shouldn't set named outputs if GROUP_BY EP has only one output due to onetick behaviour
    if num_outputs == 1:
        outputs = ""
    else:
        outputs = ",".join([f"OUT_{i}" for i in range(num_outputs)])

    kwargs = {}
    if num_threads is not None:
        if num_threads < 0:
            raise ValueError("Parameter 'num_threads' can't be negative.")
        kwargs['num_threads'] = num_threads

    if query_parameters:
        kwargs['otq_parameters'] = ','.join(f'{k}={ott.value2str(v)}' for k, v in query_parameters.items())

    if symbol_name_field is not None:
        kwargs['symbol_name_field'] = symbol_name_field

    if out_of_order_output_tick_policy:
        kwargs['out_of_order_output_tick_policy'] = out_of_order_output_tick_policy.upper()

    if added_field_name_suffix:
        kwargs['added_field_name_suffix'] = added_field_name_suffix

    main_source.sink(otq.GroupBy(key_fields=",".join(group_by), query_name=process_path, outputs=outputs, **kwargs))

    output_sources = []
    for num_output in range(num_outputs):
        if num_outputs == 1 and inplace:
            output_source = main_source
        else:
            output_source = main_source.copy()

        if num_outputs > 1:
            output_source.node().out_pin(f"OUT_{num_output}")

        # setting schema after processing
        output_schema = process_sources[num_output].columns(skip_meta_fields=True)
        for field in group_by:
            output_schema[field] = input_schema[field]
        for field, field_type in output_schema.items():
            output_source.schema[field] = field_type
        output_source = output_source[list(output_schema)]
        output_source._merge_tmp_otq(main_source)
        output_sources.append(output_source)

    if num_outputs == 1:
        return output_sources[0]
    else:
        return tuple(output_sources)


@copy_method(aggregations.functions.tw_spread)
def tw_spread(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.order_by_aggr)
def order_by_aggr(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@copy_method(aggregations.functions.correlation_by_rank)
def correlation_by_rank(self: 'Source', *args, **kwargs):
    # method implementation is copied by decorator
    pass


@docstring(parameters=[
    _bucket_interval_doc,
    _bucket_units_doc,
    _bucket_time_doc,
    _bucket_end_condition_doc,
    _boundary_tick_bucket_doc,
    _running_doc,
])
def prevailing_price(
    self: 'Source',
    quotes: Optional['Source'] = None,
    /,
    *,
    input_field_name: str | None = None,
    output_field_name: str = 'VALUE',
    backfill_flag: bool = True,
    # common aggregation parameters
    bucket_interval: int | ott.OTPBaseTimeOffset = 0,
    bucket_units: str | None = None,
    bucket_time: str = 'end',
    bucket_end_condition: Operation | None = None,
    boundary_tick_bucket: str = 'new',
    running: bool = False,
) -> 'Source':
    """
    Computes prevailing security price using either:

    * trade prices
    * quote prices
    * both trade and quote prices
    * closing price from the previous business day.

    If a time series of trades is the only input,
    then the *latest trade price* is considered to be the prevailing price.
    This time series must contain field **PRICE** or ``input_field_name``.

    If a time series of quotes is the only input,
    then the *latest mid-quote price* is considered to be the prevailing price.
    This time series must contain fields **ASK_PRICE** and **BID_PRICE** and be of tick type **QTE**.

    If both trade and quote time series are the inputs,
    then the latest mid-quote price is considered the prevailing price until the first trade tick arrives.
    After the trade tick arrives, the price of the latest trade tick is considered the prevailing price.

    Closing price may come from a symbol parameter **CLOSING_PRICE**.
    Note that in order to be valid, this price must be adjusted for corporate actions
    that happened between corresponding close and start time of the query.
    If the previous day's closing price is set,
    it is considered to be the prevailing price at the start time of the query.

    Parameters
    ----------
    self: :class:`~onetick.py.Source`
        The source of trades or quotes.
    quotes: :class:`~onetick.py.Source`
        Optional source of quotes.
    input_field_name: str
        The name of the input field with the price.
    output_field_name: str
        The name of the output field with the resulting prevailing price.
    backfill_flag: bool
        If set to True, the prevailing price at the query start time is assumed to be
        the price of the very first tick in this input time series.

    See Also
    --------
    **PREVAILING_PRICE** OneTick event processor

    Examples
    --------

    Getting hourly prevailing price from trades only:

    >>> trd = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')
    >>> trd = trd.prevailing_price(bucket_interval=otp.Hour(1), output_field_name='PREVAIL')
    >>> otp.run(trd, symbols='AAPL',
    ...         start=otp.dt(2024, 2, 1, 9, 30), end=otp.dt(2024, 2, 1, 16), timezone='America/New_York')
                     Time   PREVAIL
    0 2024-02-01 09:30:00  186.1100
    1 2024-02-01 10:30:00  186.1100
    2 2024-02-01 11:30:00  185.4000
    3 2024-02-01 12:30:00  185.8957
    4 2024-02-01 13:30:00  185.7350
    5 2024-02-01 14:30:00  185.9781
    6 2024-02-01 15:30:00  186.6512
    7 2024-02-01 16:00:00  186.8312

    Getting hourly prevailing price from quotes only:

    >>> qte = otp.DataSource('US_COMP_SAMPLE', tick_type='QTE')
    >>> qte = qte.prevailing_price(bucket_interval=otp.Hour(1), output_field_name='PREVAIL')
    >>> otp.run(qte, symbols='AAPL',
    ...         start=otp.dt(2024, 2, 1, 9, 30), end=otp.dt(2024, 2, 1, 16), timezone='America/New_York')
                     Time  PREVAIL
    0 2024-02-01 09:30:00  184.070
    1 2024-02-01 10:30:00  186.000
    2 2024-02-01 11:30:00  185.400
    3 2024-02-01 12:30:00  188.000
    4 2024-02-01 13:30:00  185.750
    5 2024-02-01 14:30:00  185.975
    6 2024-02-01 15:30:00  188.750
    7 2024-02-01 16:00:00  186.895

    Getting hourly prevailing price from trades and quotes:

    >>> trd = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD')
    >>> qte = otp.DataSource('US_COMP_SAMPLE', tick_type='QTE')
    >>> data = trd.prevailing_price(qte, bucket_interval=otp.Hour(1), output_field_name='PREVAIL')
    >>> otp.run(data, symbols='AAPL',
    ...         start=otp.dt(2024, 2, 1, 9, 30), end=otp.dt(2024, 2, 1, 16), timezone='America/New_York')
                     Time   PREVAIL
    0 2024-02-01 09:30:00  186.1100
    1 2024-02-01 10:30:00  186.1100
    2 2024-02-01 11:30:00  185.4000
    3 2024-02-01 12:30:00  185.8957
    4 2024-02-01 13:30:00  185.7350
    5 2024-02-01 14:30:00  185.9781
    6 2024-02-01 15:30:00  186.6512
    7 2024-02-01 16:00:00  186.8312
    """
    output_type = type(self)

    if isinstance(bucket_interval, ott.OTPBaseTimeOffset):
        bucket_interval, bucket_units = get_bucket_interval_from_datepart(bucket_interval)

    ep = otq.PrevailingPrice(
        bucket_interval=bucket_interval,
        bucket_interval_units=bucket_units.upper() if bucket_units is not None else '',
        bucket_time=f'BUCKET_{bucket_time.upper()}',
        bucket_end_criteria=str(bucket_end_condition) if bucket_end_condition is not None else '',
        boundary_tick_bucket=boundary_tick_bucket.upper(),
        is_running_aggr=running,
        input_field_name=input_field_name or '',
        output_field_name=output_field_name,
        backfill_flag=backfill_flag,
    )

    if quotes is None:
        result = self.copy()
        result.sink(ep)
    else:
        result = output_type(node=ep)
        __copy_sources_on_merge_or_join(result, (self, quotes), output_type_index=0)

    result.schema.set(**{output_field_name: float})
    return result


@docstring(parameters=[
    _bucket_interval_doc,
    _bucket_units_doc,
    _bucket_time_doc,
    _bucket_end_condition_doc,
    _boundary_tick_bucket_doc,
    _running_doc,
    _group_by_doc,
    _groups_to_display_doc,
    _end_condition_per_group_doc,
])
def ts_subtract(
    self: 'Source',
    other: 'Source',
    /,
    input_field1_name: str | None = None,
    input_field2_name: str | None = None,
    *,
    output_field_name: str = 'VALUE',
    keep_zero_duration_ticks: bool = False,
    # common aggregation parameters
    bucket_interval: int | ott.OTPBaseTimeOffset = 0,
    bucket_units: str | None = None,
    bucket_time: str = 'end',
    bucket_end_condition: Operation | None = None,
    boundary_tick_bucket: str = 'new',
    running: bool = False,
    group_by: str | list[str] | None = None,
    groups_to_display: str = 'all',
    end_condition_per_group: bool = False,
) -> 'Source':
    """
    Computes the difference of the latest values of some attribute between two input time series.

    Parameters
    ----------
    self: :class:`~onetick.py.Source`
        The source to subtract from.
    other: :class:`~onetick.py.Source`
        The source which is subtracted.
    input_field1_name: str
        The name of the input field from the first source.
        Default is 'PRICE'.
    input_field2_name: str
        The name of the input field from the second source.
        Default is 'PRICE'.
    output_field_name: str
        The name of the output field with the resulting value.
        Default is 'VALUE'.
    keep_zero_duration_ticks: bool
        When set to False (default), output ticks that last 0 time are discarded from the output.

    See Also
    --------
    **TS_SUBTRACT** OneTick event processor

    Examples
    --------

    Get the difference between hourly latest PRICEs from two sources:

    >>> msft = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD', symbols='MSFT')
    >>> aapl = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD', symbols='AAPL')
    >>> data = msft.ts_subtract(aapl, bucket_interval=otp.Hour(1))
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 9, 30), end=otp.dt(2024, 2, 1, 16), timezone='America/New_York')
                               Time     VALUE
    0 2024-02-01 10:29:59.997936089  220.5120
    1 2024-02-01 11:29:59.858866634  218.5100
    2 2024-02-01 12:29:59.718284221  217.2611
    3 2024-02-01 13:29:59.705246762  218.1350
    4 2024-02-01 14:29:59.530457056  218.1838
    5 2024-02-01 15:29:59.918287654  217.1988
    6 2024-02-01 15:59:59.990260269  216.9000

    Get the difference in hourly total traded volume (sum of SIZE) between two symbols:

    >>> msft = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD', symbols='MSFT')
    >>> msft = msft.agg({'VOLUME': otp.agg.sum('SIZE')}, bucket_interval=otp.Hour(1))
    >>> aapl = otp.DataSource('US_COMP_SAMPLE', tick_type='TRD', symbols='AAPL')
    >>> aapl = aapl.agg({'VOLUME': otp.agg.sum('SIZE')}, bucket_interval=otp.Hour(1))
    >>> data = msft.ts_subtract(aapl, bucket_interval=otp.Hour(1), keep_zero_duration_ticks=True,
    ...                         input_field1_name='VOLUME', input_field2_name='VOLUME', output_field_name='VOLUME_DIFF')
    >>> otp.run(data, start=otp.dt(2024, 2, 1, 9, 30), end=otp.dt(2024, 2, 1, 16), timezone='America/New_York')
                     Time  VOLUME_DIFF
    0 2024-02-01 10:30:00   -1381839.0
    1 2024-02-01 11:30:00   -1915864.0
    2 2024-02-01 12:30:00   -2303645.0
    3 2024-02-01 13:30:00   -2140783.0
    4 2024-02-01 14:30:00   -2811234.0
    5 2024-02-01 15:30:00   -3847929.0
    6 2024-02-01 16:00:00   -4147889.0
    """

    if isinstance(bucket_interval, ott.OTPBaseTimeOffset):
        bucket_interval, bucket_units = get_bucket_interval_from_datepart(bucket_interval)

    ep = otq.TsSubtract(
        bucket_interval=bucket_interval,
        bucket_interval_units=bucket_units.upper() if bucket_units is not None else '',
        bucket_time=f'BUCKET_{bucket_time.upper()}',
        bucket_end_criteria=str(bucket_end_condition) if bucket_end_condition is not None else '',
        boundary_tick_bucket=boundary_tick_bucket.upper(),
        is_running_aggr=running,
        group_by=','.join(list(map(str, group_by or []))),
        groups_to_display=groups_to_display.upper(),
        bucket_end_per_group=end_condition_per_group,
        input_field1_name=input_field1_name or '',
        input_field2_name=input_field2_name or '',
        output_field_name=output_field_name,
        keep_zero_duration_ticks=keep_zero_duration_ticks,
    )

    output_type = type(self)

    result = output_type(node=ep)
    __copy_sources_on_merge_or_join(result, (self, other), output_type_index=0)

    result.schema.set(**{output_field_name: float})
    return result


@copy_method(aggregations.functions.average)
def average(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.average('X')
    >>> otp.run(data)
            Time    X
    0 2003-12-04  2.5
    """
    pass


@copy_method(aggregations.functions.correlation)
def correlation(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(P=[1, 2, 3, 4], S=[10, 20, 30, 40])
    >>> data = data.correlation('P', 'S')
    >>> otp.run(data)
            Time  CORRELATION
    0 2003-12-04          1.0
    """
    pass


@copy_method(aggregations.functions.count)
def num_ticks(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.num_ticks()
    >>> otp.run(data)
            Time  VALUE
    0 2003-12-04      4
    """
    pass


@copy_method(aggregations.functions.first_time)
def first_time(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[0, 1000, 1500, 3000])
    >>> data = data.first_time()
    >>> otp.run(data)
            Time      VALUE
    0 2003-12-04 2003-12-01
    """
    pass


@copy_method(aggregations.functions.last_time)
def last_time(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[0, 1000, 1500, 3000])
    >>> data = data.last_time()
    >>> otp.run(data)
            Time               VALUE
    0 2003-12-04 2003-12-01 00:00:03
    """
    pass


@copy_method(aggregations.functions.max)
def max(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.max('X')
    >>> otp.run(data)
            Time  X
    0 2003-12-04  4
    """
    pass


@copy_method(aggregations.functions.min)
def min(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.min('X')
    >>> otp.run(data)
            Time  X
    0 2003-12-04  1
    """
    pass


@copy_method(aggregations.functions.median)
def median(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.median('X')
    >>> otp.run(data)
            Time    X
    0 2003-12-04  2.5
    """
    pass


@copy_method(aggregations.functions.stddev)
def stddev(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.stddev('X')
    >>> otp.run(data)
            Time         X
    0 2003-12-04  1.118034
    """
    pass


@copy_method(aggregations.functions.sum)
def sum(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4])
    >>> data = data.sum('X')
    >>> otp.run(data)
            Time   X
    0 2003-12-04  10
    """
    pass


@copy_method(aggregations.functions.tw_average)
def tw_average(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 4], offset=[0, 1000, 1500, 3000])
    >>> data = data.tw_average('X')
    >>> otp.run(data, start=otp.dt(2023, 4, 25), end=otp.dt(2023, 4, 25) + otp.Second(4))
                     Time      X
    0 2023-04-25 00:00:04  2.625
    """
    pass


@copy_method(aggregations.functions.variance)
def variance(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(X=[1, 2, 3, 3, 4])
    >>> data = data.variance('X', biased=False)
    >>> otp.run(data)
            Time  VARIANCE
    0 2003-12-04       1.3

    >>> data = otp.Ticks(X=[1, 2, 3, 3, 4])
    >>> data = data.variance('X', biased=True)
    >>> otp.run(data)
            Time  VARIANCE
    0 2003-12-04      1.04
    """
    pass


@copy_method(aggregations.functions.vwap)
def vwap(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks(P=[1, 2, 3, 4], S=[10, 20, 30, 40])
    >>> data = data.vwap('P', 'S')
    >>> otp.run(data)
            Time  VWAP
    0 2003-12-04   3.0
    """
    pass


@copy_method(aggregations.functions.generic)
def generic(self: 'Source', *args, **kwargs):
    """
    Examples
    --------
    >>> data = otp.Ticks({'A': [1, 2, 3]})
    >>> def agg_fun(source):
    ...     return source.agg({'X': otp.agg.count()})
    >>> data = data.generic(agg_fun)
    >>> otp.run(data)
            Time  X
    0 2003-12-04  3
    """
    pass
