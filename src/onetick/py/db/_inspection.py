import itertools
import warnings
import zoneinfo
from collections import defaultdict
from typing import Union, Optional, Literal
from datetime import date as dt_date, datetime, timedelta, timezone as dt_timezone
from functools import wraps

import pandas as pd

import onetick.py as otp
from onetick.py import configuration, utils
from onetick.py.core import db_constants
from onetick.py.otq import otq
from ..log import get_logger


LOGGER = get_logger(__name__)


def _datetime2date(dt: Union[dt_date, datetime]) -> dt_date:
    """ Convert datetime and date explicitly into the datetime.date """
    return dt_date(dt.year, dt.month, dt.day)


def _method_cache(meth):
    """
    Cache the output of class method.
    Cache is created inside of the self object (in self.__cache property)
    and will be deleted when self object is destroyed.

    This is a rewrite of functools.cache,
    but it doesn't add self argument to cache key and thus doesn't keep reference to self forever.
    """
    @wraps(meth)
    def wrapper(self, *args, **kwargs):

        # cache key is a tuple of all arguments
        key = args
        for kw_tup in kwargs.items():
            key += kw_tup
        key = hash(key)

        if not hasattr(self, '__cache'):
            self.__cache = defaultdict(dict)

        method_cache = self.__cache[meth.__name__]

        miss = object()
        result = method_cache.get(key, miss)
        if result is miss:
            result = meth(self, *args, **kwargs)
            method_cache[key] = result
        return result

    return wrapper


def _check_common_run_kwargs(**kwargs) -> dict:
    for k in kwargs:
        if k not in ('username', 'alternative_username', 'password'):
            raise ValueError(f"Parameter '{k}' is not supported")
    return kwargs


class DB:

    """
    An object of available databases that the :py:func:`otp.databases() <onetick.py.databases>` function returns.
    It helps to make initial analysis on the database level: available tick types,
    dates with data, symbols, tick schema, etc.
    """

    def __init__(self, name, description='', context=utils.default):
        self.name = name
        self.description = description
        if context is utils.default or context is None:
            self.context = otp.config.context
        else:
            self.context = context
        self._locator_date_ranges = None

    def __eq__(self, obj):
        return all((
            self.name == obj.name,
            self.description == obj.description,
            self.context == obj.context,
        ))

    def __lt__(self, obj):
        return str(self) < str(obj)

    def __str__(self):
        return self.name

    @_method_cache
    def access_info(self, deep_scan=False, username=None, query_properties=None,
                    **run_kwargs) -> Union[pd.DataFrame, dict]:
        """
        Get access info for this database and ``username``.

        All dates are returned in GMT timezone.

        Parameters
        ----------
        deep_scan:
            If False (default) then the access fields are returned from the configuration of the database
            (basically the same fields as specified in the locator) and the dictionary is returned.
            If True then access fields are returned for each available remote host and time interval
            and the :pandas:`pandas.DataFrame` object is returned.

            .. warning::

                Setting this flag may introduce significant delay for query execution
                in some OneTick configurations and environments,
                because it has to check all accessible remote servers.
        username:
            Can be used to specify the user for which the query will be executed.
            By default the query is executed for the current user.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        See also
        --------
        **ACCESS_INFO** OneTick event processor

        Examples
        --------

        By default access fields from the basic configuration of the database are returned:

        >>> db = otp.databases()['US_COMP_SAMPLE']  # doctest: +SKIP
        >>> db.access_info()                        # doctest: +SKIP
        {'DB_NAME': 'US_COMP_SAMPLE',
         'READ_ACCESS': 1,
         'WRITE_ACCESS': 0,
         'MIN_AGE_SET': 0,
         'MIN_AGE_MSEC': 0,
         'MAX_AGE_SET': 0,
         'MAX_AGE_MSEC': 0,
         'MIN_START_DATE_SET': 0,
         'MIN_START_DATE_MSEC': Timestamp('1970-01-01 00:00:00'),
         'MAX_END_DATE_SET': 0,
         'MAX_END_DATE_MSEC': Timestamp('1970-01-01 00:00:00'),
         'MAX_QUERY_DURATION_SET': 0,
         'MAX_QUERY_DURATION': '',
         'MIN_AGE_DB_DAYS': 0,
         'MIN_AGE_DB_DAYS_SET': 0,
         'MAX_AGE_DB_DAYS': 0,
         'MAX_AGE_DB_DAYS_SET': 0,
         'CEP_ACCESS': 1,
         'DESTROY_ACCESS': 0,
         'MEMDB_ACCESS': 1}

        Set parameter ``deep_scan`` to True to return access fields from each available host and time interval:

        >>> db.access_info(deep_scan=True)  # doctest: +SKIP
                  DB_NAME  READ_ACCESS  WRITE_ACCESS  MIN_AGE_SET  MIN_AGE_MSEC  MAX_AGE_SET  ... \
                      CEP_ACCESS  DESTROY_ACCESS MEMDB_ACCESS         SERVER_ADDRESS INTERVAL_START  INTERVAL_END
        0  US_COMP_SAMPLE            1             0            0             0            0  ... \
                               1               0            1                    ...     2024-01-01    2038-01-01
        """
        LOGGER.info('access_info')
        # get parent name for derived databases, only parent databases will be listed by AccessInfo
        name, _, _ = self.name.partition('//')
        data = otp.AccessInfo('databases', deep_scan=deep_scan, db=None)
        data = data.where(data['DB_NAME'] == name)
        safe_params = _get_safe_params_for_running(self)
        if query_properties:
            safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties

        run_kwargs = _check_common_run_kwargs(**run_kwargs)

        df = otp.run(data, username=username, **safe_params, **run_kwargs)
        if not df.empty:
            df = df.drop(columns='Time')
        if deep_scan:
            return df
        return dict(df.iloc[0] if not df.empty else {})

    def show_config(self, config_type: Literal['locator_entry', 'db_time_intervals'] = 'locator_entry',
                    query_properties: Optional[dict] = None,
                    **run_kwargs) -> dict:
        """
        Shows the specified configuration for a database.

        Parameters
        ----------
        config_type: str
            If **'locator_entry'** is specified, a string representing db's locator entry along with VDB_FLAG
            (this flag equals 1 when the database is virtual and 0 otherwise) will be returned.

            If **'db_time_intervals'** is specified,
            then time intervals configured in the locator file will be propagated
            including additional information, such as
            LOCATION, ARCHIVE_DURATION, DAY_BOUNDARY_TZ, DAY_BOUNDARY_OFFSET, ALTERNATIVE_LOCATIONS, etc.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        See also
        --------
        **DB/SHOW_CONFIG** OneTick event processor

        Examples
        --------

        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> print(db.show_config()['LOCATOR_STRING'])  # doctest: +SKIP
        <DB ARCHIVE_COMPRESSION_TYPE="NATIVE_PLUS_GZIP" DAY_BOUNDARY_TZ="America/New_York" ... ID="US_COMP_SAMPLE" ...>
        <LOCATIONS >
            <LOCATION ACCESS_METHOD="file" END_TIME="20380101000000" LOCATION="..." ... />
        </LOCATIONS>
        <RAW_DATA />
        </DB>

        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.show_config(config_type='db_time_intervals')  # doctest: +ELLIPSIS
        {'START_DATE': 1704067200000,
         'END_DATE': 2145916800000,
         'GROWABLE_ARCHIVE_FLAG': 0,
         'ARCHIVE_DURATION': 0,
         'LOCATION': '...',
         'DAY_BOUNDARY_TZ': 'EST5EDT',
         'DAY_BOUNDARY_OFFSET': -12600,
         'ALTERNATIVE_LOCATIONS': '...'}
        """
        data = otp.DbShowConfig(db_name=self.name, config_type=config_type)
        safe_params = _get_safe_params_for_running(self)
        if query_properties:
            safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties

        run_kwargs = _check_common_run_kwargs(**run_kwargs)

        df = otp.run(data, **safe_params, **run_kwargs)
        if df.empty:
            raise ValueError(f"Can't get config for database '{self.name}'")
        df = df.drop(columns='Time')
        return dict(df.iloc[0])

    def show_realtime_stats(self, query_properties: Optional[dict] = None, **run_kwargs) -> dict:
        """
        Shows real-time database statistics.

        The dictionary with the following fields is returned:

        * **REALTIME_DB_PRESENT_FLAG** - 1 if there is data in the real-time (in-memory) part of the database,
          0 otherwise.
        * **LATEST_TICK_TV_SEC** - the timestamp of the latest tick in the real-time part of the database,
          as the number of seconds since the epoch (UTC).
        * **LATEST_TICK_TV_USEC** - the fractional part of the timestamp of the latest tick, in microseconds.

        Parameters
        ----------
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        See also
        --------
        **DB/SHOW_REALTIME_STATS** OneTick event processor

        Examples
        --------

        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.show_realtime_stats()
        {'REALTIME_DB_PRESENT_FLAG': 0, 'LATEST_TICK_TV_SEC': 0, 'LATEST_TICK_TV_USEC': 0}
        """
        data = otp.DbShowRealtimeStats()
        safe_params = _get_safe_params_for_running(self)
        if query_properties:
            safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties

        run_kwargs = _check_common_run_kwargs(**run_kwargs)

        df = otp.run(data, **safe_params, **run_kwargs)
        df = df.drop(columns='Time')
        return dict(df.iloc[0])

    @property
    def min_acl_start_date(self) -> Optional[dt_date]:
        """
        Minimum start date set in ACL for current user.
        Returns None if not set.
        """
        return self._min_acl_start_date()

    def _min_acl_start_date(self, **run_kwargs) -> Optional[dt_date]:
        access_info = self.access_info(**run_kwargs)
        if not access_info:
            return None
        if access_info['MIN_START_DATE_SET'] == 0:
            return None
        return _datetime2date(access_info['MIN_START_DATE_MSEC'])

    @property
    def max_acl_end_date(self) -> Optional[dt_date]:
        """
        Maximum end date set in ACL for current user.
        Returns None if not set.
        """
        return self._max_acl_end_date()

    def _max_acl_end_date(self, **run_kwargs) -> Optional[dt_date]:
        access_info = self.access_info(**run_kwargs)
        if not access_info:
            return None
        if access_info['MAX_END_DATE_SET'] == 0:
            return None
        return _datetime2date(access_info['MAX_END_DATE_MSEC'])

    def _fit_time_interval_in_acl(self, start, end, timezone='GMT', **run_kwargs) -> tuple[datetime, datetime]:
        """
        Returns the part of time interval between ``start`` and ``end`` that fits ACL start/end time rules.
        ``start`` and ``end`` objects are considered to be timezone-naive and will be localized in ``timezone``.

        If it's not possible to find such interval, raises ValueError.
        """
        # convert to GMT, because ACL timestamps are in GMT
        start = otp.dt(utils.convert_timezone(start, timezone, 'GMT'))
        end = otp.dt(utils.convert_timezone(end, timezone, 'GMT'))

        min_acl_start_date = self._min_acl_start_date(**run_kwargs)
        if min_acl_start_date is not None:
            if end < otp.dt(min_acl_start_date):
                # fully not intersecting intervals
                raise ValueError(f'Date {start.date()} {timezone} violates ACL rules for the database {self.name}:'
                                 f' minimum start time is {otp.dt(min_acl_start_date)} GMT.')
            # partly intersecting intervals, choose the part not violating ACL
            start = max(start, otp.dt(min_acl_start_date))

        max_acl_end_date = self._max_acl_end_date(**run_kwargs)
        if max_acl_end_date is not None:
            if start >= otp.dt(max_acl_end_date):
                # fully not intersecting intervals
                raise ValueError(f'Date {start.date()} {timezone} violates ACL rules for the database {self.name}:'
                                 f' maximum (exclusive) end time is {otp.dt(max_acl_end_date)} GMT.')
            # partly intersecting intervals, choose the part not violating ACL
            end = min(end, otp.dt(max_acl_end_date))

        # convert back to timezone
        start = utils.convert_timezone(start, 'GMT', timezone)
        end = utils.convert_timezone(end, 'GMT', timezone)
        return start, end

    def _fit_date_in_acl(self, date, timezone='GMT', **run_kwargs) -> tuple[datetime, datetime]:
        """
        Returns the part of ``date`` time interval that fits ACL start/end time rules.
        ``date`` object is considered to be timezone-naive and will be localized in ``timezone``.

        If it's not possible to find such interval, raises ValueError.
        """
        date = _datetime2date(date)
        start = otp.dt(date)
        end = start + otp.Day(1)
        return self._fit_time_interval_in_acl(start, end, timezone, **run_kwargs)

    @_method_cache
    def _show_configured_time_ranges(self, **run_kwargs):
        LOGGER.info('_show_configured_time_ranges')
        graph = otq.GraphQuery(otq.DbShowConfiguredTimeRanges(db_name=self.name).tick_type("ANY")
                               >> otq.Table(fields='long START_DATE, long END_DATE'))

        run_kwargs = _check_common_run_kwargs(**run_kwargs)
        result = otp.run(graph,
                         symbols=f'{self.name}::',
                         # start and end time and timezone don't matter for this query, use some constants
                         start=db_constants.DEFAULT_START_DATE,
                         end=db_constants.DEFAULT_END_DATE,
                         timezone='GMT',
                         context=self.context,
                         **_get_params_to_ignore_acl_violation(),
                         **run_kwargs)
        return result

    def _show_last_tick_descriptor(
        self,
        *,
        tick_type: str,
        date=None,
        timezone: Optional[str] = None,
        use_cache: bool = True,
        include_memdb: bool = True,
        show_inaccessible_data_start: Optional[bool] = None,
        query_properties: Optional[dict] = None,
        **run_kwargs,
    ) -> pd.DataFrame:
        """
        This event processor shows the last tick descriptor for the given ``tick_type``.

        If multiple descriptors exist for the last day on which a matching descriptor for a tick type was found,
        it will return the union of the fields of all descriptors.

        Parameters
        ----------
        tick_type: str
            Tick type name in the database to get the tick descriptor from.
        date: :class:`otp.dt <onetick.py.datetime>`
            Date to get tick descriptor from.
            By default the last available tick descriptor is returned.
        timezone: str
            Timezone for ``date`` if it's specified.
            By default :py:attr:`otp.config.tz <onetick.py.configuration.Config.tz>` is used.
        use_cache:
            If set to True, the event processor will use the cached results if available
            (see the META_DATA_CACHE_FILE description in the OneTick Installation and Administration Guide).
            If the cache is available only up to some point, the rest of the data will be calculated first.

            If set to False, all the data will be re-calculated even if cache is available.

            Under no circumstances will the cache be updated.

            Default is True.
        include_memdb: bool
            Search memory databases or not.

            Default is True.
        show_inaccessible_data_start: bool
            If set to True and the data is not accessible from any point within the requested range,
            an additional tick will be displayed with the following special values
            and with timestamp set to the start of inaccessible data start time:

            ::

                FIELD_NAME="INACCESSIBLE_DATA_START"
                FIELD_SIZE=0
                FIELD_TYPE_NAME="TYPE_INT32"
                SCHEMA_INDEX=-1

            Default is False.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.
        """
        LOGGER.info('_show_last_tick_descriptor')

        ep_kwargs = {}
        if use_cache is not None:
            ep_kwargs['use_cache'] = use_cache
        if include_memdb is not None:
            ep_kwargs['include_memdb'] = include_memdb
        if show_inaccessible_data_start is not None:
            ep_kwargs['show_inaccessible_data_start'] = show_inaccessible_data_start

        # supported since OTDEV-37283
        ep = otq.DbShowLastTickDescriptor(**ep_kwargs).tick_type(tick_type)
        if date:
            kwargs = {'date': date, 'timezone': timezone}
        else:
            # getting last locator interval to get the last available date range
            start, end = self._get_last_locator_interval()
            kwargs = {'start': start, 'end': end, 'timezone': 'GMT'}

        safe_params = _get_params_to_ignore_acl_violation()
        if query_properties:
            safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties

        run_kwargs = _check_common_run_kwargs(**run_kwargs)
        return otp.run(otq.GraphQuery(ep),
                       symbols=f'{self.name}::',
                       **kwargs,
                       context=self.context,
                       **safe_params,
                       **run_kwargs)

    def _set_intervals(self, **run_kwargs):
        """
        Finds all date ranges from locators.
        These intervals are required to find all possible dates with data.
        It is only possible by querying the DB_SHOW_LOADED_TIME_RANGE
        against the largest possible query date range.
        """

        if self._locator_date_ranges is None:
            result = self._show_configured_time_ranges(**run_kwargs)
            date_ranges = []

            tz_gmt = zoneinfo.ZoneInfo('GMT')
            for inx in range(len(result)):
                start_date = result['START_DATE'][inx]
                # On Windows datetime.fromtimestamp throws an OSError for negative values
                start_date = max(start_date, 0)
                start = datetime.fromtimestamp(start_date / 1000, tz=tz_gmt)
                start = start.replace(tzinfo=None)
                try:
                    end = datetime.fromtimestamp(result['END_DATE'][inx] / 1000, tz=tz_gmt)
                except (ValueError, OSError):
                    # this may happen if value exceeds 9999-12-31 23:59:59.999999
                    end = datetime.max
                end = end.replace(tzinfo=None)

                date_ranges.append((start, end))

            # merge ranges if necessary to reduce number of queries
            # for `dates` property then
            self._locator_date_ranges = []
            start, end = None, None

            for t_start, t_end in date_ranges:
                if start is None:
                    start = t_start
                if end is None:
                    end = t_end
                else:
                    if t_start == end:
                        end = t_end
                    else:
                        self._locator_date_ranges.append((start, end))
                        start, end = t_start, t_end

            if start and end:
                self._locator_date_ranges.append((start, end))

    def _show_loaded_time_ranges(self, start, end, only_last=False, prefer_speed_over_accuracy=False, **run_kwargs):
        LOGGER.info('_show_loaded_time_ranges')
        kwargs = {}
        # PY-1421: we aim to make this query as fast as possible
        # There are two problems with this EP:
        #   1. executing this query without using cache
        #      and/or without setting prefer_speed_over_accuracy parameter
        #      may be very slow for big time range
        #   2. using cache sometimes returns not precise results
        # So in case prefer_speed_over_accuracy parameter is available we are disabling cache.
        if prefer_speed_over_accuracy:
            kwargs['prefer_speed_over_accuracy'] = True
            kwargs['use_cache'] = False
        else:
            kwargs['use_cache'] = True

        data = otp.DbShowLoadedTimeRanges(**kwargs)
        data = data.where(data['NUM_LOADED_PARTITIONS'] > 0)
        if only_last:
            data = data.last()

        run_kwargs = _check_common_run_kwargs(**run_kwargs)
        result = otp.run(data,
                         symbols=f'{self.name}::',
                         start=start,
                         end=end,
                         # self._locator_date_ranges are in GMT
                         timezone='GMT',
                         context=self.context,
                         **_get_params_to_ignore_acl_violation(),
                         **run_kwargs)

        dates = []
        # every record contains consequent intervals of data on disk
        for inx in range(len(result)):
            start = datetime.strptime(str(result['START_DATE'][inx]), '%Y%m%d')
            end = datetime.strptime(str(result['END_DATE'][inx]), '%Y%m%d')
            if only_last:
                return [_datetime2date(end)]
            while start <= end:
                dt_start = _datetime2date(start)
                # PY-1575: in case of memory db partitions this EP returns overlapping dates
                if not dates or dt_start > dates[-1]:
                    dates.append(dt_start)
                start += timedelta(days=1)

        return dates

    def __split_loaded_time_ranges(self, locator_start, locator_end, only_last, **run_kwargs):
        # locator date range can be very big, so splitting it in smaller parts
        # (because _show_loaded_time_ranges() can be very slow for big time ranges)
        # it is especially useful when we only need the last date
        dates = []
        start = end = locator_end
        delta = 1 if only_last else 365
        while locator_start < start:
            start = end - timedelta(days=delta)
            start = max(locator_start, start)
            loaded_dates = self._show_loaded_time_ranges(start, end, only_last=only_last, **run_kwargs)
            if only_last and loaded_dates:
                return [loaded_dates[-1]]
            dates = loaded_dates + dates
            end = start
            # if we are not getting data, then increasing time range to find it faster
            if not loaded_dates:
                delta *= 2
        return dates

    def __get_dates(self, only_last=False, respect_acl=False, check_index_file=utils.adaptive, **run_kwargs):
        """ Returns list of dates in GMT timezone with data """
        self._set_intervals(**run_kwargs)

        dates = []
        today = datetime.now(tz=dt_timezone.utc).date()
        today = datetime(today.year, today.month, today.day)
        tomorrow = today + timedelta(days=1)
        # searching in reversed order in case we need only_last date
        for locator_start, locator_end in reversed(self._locator_date_ranges):
            # future is not loaded yet
            if locator_start >= tomorrow:
                continue
            locator_end = min(locator_end, tomorrow)

            if respect_acl:
                try:
                    locator_start, locator_end = self._fit_time_interval_in_acl(locator_start, locator_end,
                                                                                **run_kwargs)
                except ValueError:
                    # fully not intersecting intervals, trying next locator date range
                    continue

            if check_index_file is utils.adaptive or check_index_file is None:
                prefer_speed_over_accuracy = True
            else:
                prefer_speed_over_accuracy = not check_index_file
            try:
                loaded_dates = self._show_loaded_time_ranges(locator_start, locator_end,
                                                             only_last=only_last,
                                                             prefer_speed_over_accuracy=prefer_speed_over_accuracy,
                                                             **run_kwargs)
            except Exception as e:
                # parameter prefer_speed_over_accuracy is not supported on all OneTick versions and servers
                if check_index_file is not utils.adaptive:
                    raise ValueError(
                        "Parameter 'check_index_file' is not supported by the API or OneTick server"
                    ) from e
                # in this case we fall back to splitting the locator range into smaller parts to increase speed
                loaded_dates = self.__split_loaded_time_ranges(locator_start, locator_end, only_last, **run_kwargs)

            if only_last and loaded_dates:
                return loaded_dates[-1]
            dates = loaded_dates + dates

        if only_last and len(dates) == 0:
            return None  # no data on disk

        return dates

    def dates(self, respect_acl=False, check_index_file=utils.adaptive, **run_kwargs):
        """
        Returns list of dates in GMT timezone for which data is available.

        Parameters
        ----------
        respect_acl: bool
            If True then only the dates that current user has access to will be returned
        check_index_file: bool
            If True, then file *index* will be searched for to determine if a database is loaded for a date.
            This check may be expensive, in terms of time it takes,
            when the file resides on NFS or on object storage, such as S3.
            If this parameter is set to False, then only the database directory for a date will be searched.
            This will increase performance, but may also return the days that are configured
            but where there is actually no data.
            By default this option is set to False if it is supported by API and the server,
            otherwise it is set to True.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        Returns
        -------
        ``datetime.date`` or ``None``
            Returns ``None`` when there is no data in the database

        Examples
        --------
        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.dates()  # doctest: +ELLIPSIS
        [datetime.date(2024, 1, 2), ..., datetime.date(2024, 3, 28)]
        """
        return self.__get_dates(respect_acl=respect_acl, check_index_file=check_index_file, **run_kwargs)

    def last_not_empty_date(self, last_date, days_back, timezone=None, tick_type=None, include_memdb=True,
                            **run_kwargs):
        """
        Find first day that has data
        starting from ``last_date`` and going ``days_back`` number of days back.
        """
        min_locator_date = self.min_locator_date(**run_kwargs)
        for i in range(days_back + 1):
            date = _datetime2date(last_date - timedelta(days=i))
            if date < min_locator_date:
                break
            try:
                tick_types = self.tick_types(date, timezone=timezone, include_memdb=include_memdb, **run_kwargs)
            except ValueError:
                # acl date violation
                break
            if tick_type is None and tick_types:
                return date
            if tick_type is not None and tick_type in tick_types:
                return date
        return None

    @property
    def last_date(self):
        """
        The latest date in GMT timezone on which db has data and the current user has access to.

        Returns
        -------
        ``datetime.date`` or ``None``
            Returns ``None`` when there is no data in the database

        Examples
        --------
        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.last_date
        datetime.date(2024, 3, 28)
        """
        return self.get_last_date()

    def get_last_date(self, tick_type=None, timezone=None, show_warnings=True, check_index_file=utils.adaptive,
                      include_memdb: bool = True,
                      **run_kwargs):
        last_date = self.__get_dates(only_last=True, respect_acl=True, check_index_file=check_index_file, **run_kwargs)
        if last_date is None:
            return None
        # It might happen that database loading processes is configured
        # to work over weekends and holidays and therefore
        # there are days that are configured but have no data, tick types and schema.
        # We want to find the closest not empty day because
        # we want to expose the most actual schema to end user.
        # For example, this is a case of OneTick Cloud US_COMP database.
        # We only scan 5 previous days to cover weekends + possible conjuncted holidays.
        # According to the official NYSE calendar there are no more than 5 closed days.
        date = self.last_not_empty_date(last_date, days_back=5, tick_type=tick_type, timezone=timezone,
                                        include_memdb=include_memdb, **run_kwargs)
        if date is None:
            if show_warnings:
                warnings.warn(
                    "Can't find not empty day for the last 5 days, using last configured day. "
                    "Try to use .last_not_empty_date() function to find older not empty days."
                )
            return last_date
        return date

    def tick_types(self, date=None, timezone=None, query_properties: Optional[dict] = None,
                   include_memdb: bool = True,
                   **run_kwargs) -> list[str]:
        """
        Returns list of tick types for the ``date``.

        Parameters
        ----------
        date: :class:`otp.dt <onetick.py.datetime>`, :py:class:`datetime.datetime`, optional
            Date for the tick types look up. ``None`` means the :attr:`last_date`
        timezone: str, optional
            Timezone for the look up. ``None`` means the default timezone.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        include_memdb: bool
            Setting this parameter to True will return result from memory databases too.
            Otherwise only the archive databases will be used.
            Default is True.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        Returns
        -------
        list
            List with string values of available tick types.

        Examples
        --------
        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.tick_types(date=otp.dt(2024, 2, 1))
        ['DAY', 'IND', 'LULD', 'MKT', 'NBBO', 'QTE', 'STAT', 'TRD']
        """
        if date is None:
            date = self.get_last_date(timezone=timezone, include_memdb=include_memdb, **run_kwargs)

        if timezone is None:
            timezone = configuration.config.tz

        if date is None:
            # in the usual case it would mean that there is no data in the database,
            # but _show_loaded_time_ranges doesn't return dates for database views
            # in this case let's just try to get the database schema with default time range
            # also it seems that show_schema=True doesn't work for views either
            show_schema = False
        else:
            show_schema = True

        # PY-458: don't use cache, it can return different result in some cases
        result = self._show_tick_types(use_cache=False, date=date, timezone=timezone, show_schema=show_schema,
                                       query_properties=query_properties, include_memdb=include_memdb,
                                       **run_kwargs)
        if len(result) == 0:
            return []

        return result['TICK_TYPE_NAME'].unique().tolist()

    def min_locator_date(self, **run_kwargs):
        self._set_intervals(**run_kwargs)
        min_date = min(obj[0] for obj in self._locator_date_ranges)
        return _datetime2date(min_date)

    def _get_first_locator_interval(self, **run_kwargs) -> tuple:
        self._set_intervals(**run_kwargs)
        return self._locator_date_ranges[0]

    def _get_last_locator_interval(self, **run_kwargs) -> tuple:
        self._set_intervals(**run_kwargs)
        return self._locator_date_ranges[-1]

    @_method_cache
    def _show_tick_types(self, date, timezone, use_cache, show_schema, query_properties=None, include_memdb=True,
                         **run_kwargs):
        LOGGER.info('_show_tick_types')
        data = otp.DbShowTickTypes(use_cache=use_cache,
                                   show_schema=show_schema,
                                   include_memdb=include_memdb)
        safe_params = _get_params_to_ignore_acl_violation()
        if query_properties:
            safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties

        run_kwargs = _check_common_run_kwargs(**run_kwargs)
        return otp.run(data,
                       symbols=f'{self.name}::',
                       date=date,
                       timezone=timezone,
                       context=self.context,
                       **safe_params,
                       **run_kwargs)

    def schema(self, date=None, tick_type=None, timezone=None, check_index_file=utils.adaptive,
               query_properties: Optional[dict] = None,
               include_memdb: bool = True,
               **run_kwargs) -> dict[str, type]:
        """
        Gets the schema of the database.

        Parameters
        ----------
        date: :class:`otp.dt <onetick.py.datetime>`, :py:class:`datetime.datetime`, optional
            Date for the schema. ``None`` means the :attr:`last_date`
        tick_type: str, optional
            Specifies a tick type for schema. ``None`` means use the one available
            tick type, if there are multiple tick types then it raises the ``Exception``.
            It uses the :meth:`tick_types` method.
        timezone: str, optional
            Allows to specify a timezone for searching tick types.
        check_index_file: bool
            If True, then file *index* will be searched for to determine if a database is loaded for a date.
            This check may be expensive, in terms of time it takes,
            when the file resides on NFS or on object storage, such as S3.
            If this parameter is set to False, then only the database directory for a date will be searched.
            This will increase performance, but may also return the days that are configured
            but where there is actually no data.
            By default this option is set to False if it is supported by API and the server,
            otherwise it is set to True.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        include_memdb: bool
            Setting this parameter to True will return result from memory databases too.
            Otherwise only the archive databases will be used.
            Default is True.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        Returns
        -------
        dict
            Dict where keys are field names and values are ``onetick.py`` :ref:`types <schema concept>`.
            It's compatible with the :attr:`onetick.py.Source.schema` methods.

        Examples
        --------
        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.schema(tick_type='TRD', date=otp.dt(2024, 2, 1))
        {'COND': string[4],
         'CORR': <class 'onetick.py.types._int'>,
         'DELETED_TIME': <class 'onetick.py.types.msectime'>,
         'EXCHANGE': string[1],
         'OMDSEQ': <class 'onetick.py.types.uint'>,
         'PARTICIPANT_TIME': <class 'onetick.py.types.nsectime'>,
         'PRICE': <class 'float'>, 'SEQ_NUM': <class 'int'>,
         'SIZE': <class 'int'>, 'SOURCE': string[1],
         'STOP_STOCK': string[1],
         'TICKER': string[16],
         'TICK_STATUS': <class 'onetick.py.types._int'>,
         'TRADE_ID': string[20],
         'TRF': string[1],
         'TRF_TIME': <class 'onetick.py.types.nsectime'>,
         'TTE': string[1]}
        """
        # faster EP that can be used when tick type is known and it doesn't need a date (but may use it)
        if tick_type:
            try:
                result = self._show_last_tick_descriptor(tick_type=tick_type,
                                                         date=date,
                                                         timezone=timezone,
                                                         include_memdb=include_memdb,
                                                         **run_kwargs)
            except Exception:
                # DbShowLastTickDescriptor is not supported on client or server
                pass
            else:
                if not result.empty:
                    return self._get_schema_dict_from_dataframe(result)

        orig_date = date

        if date is None:
            date = self.get_last_date(tick_type=tick_type, timezone=timezone, check_index_file=check_index_file,
                                      include_memdb=include_memdb, **run_kwargs)
        if timezone is None:
            timezone = configuration.config.tz
        if tick_type is None:
            tick_types = self.tick_types(date=date, timezone=timezone, **run_kwargs)
            if len(tick_types) == 0:
                raise ValueError("No tick types has found and specified")
            if len(tick_types) > 1:
                raise ValueError("Database has multiple tick types, please specify using the `tick_type` parameter")

            tick_type = tick_types[0]

        if date is None:
            # it might happen when a database has no data on disks
            return {}

        # Convert explicitly into the datetime.date, because min_date and date
        # could be date or datetime types, and datetime is not comparable with datetime.date
        date = _datetime2date(date)

        kwargs = dict(
            date=date, timezone=timezone, show_schema=True, query_properties=query_properties,
            include_memdb=include_memdb,
        )
        # PY-458, BEXRTS-1220, PY-1421
        # the results of the query may vary depending on using use_cache parameter, so we are trying both
        result = self._show_tick_types(use_cache=False, **kwargs, **run_kwargs)
        if result.empty:
            result = self._show_tick_types(use_cache=True, **kwargs, **run_kwargs)

        if not result.empty:
            result = result[result['TICK_TYPE_NAME'] == tick_type]
            # filter schema by date
            date_to_filter = None
            if orig_date:
                # if date is passed as a parameter -- then use it
                date_to_filter = date
            else:
                # otherwise use the closest date
                date_to_filter = result['Time'].max()

            result = result[(result['Time'] >= pd.Timestamp(date_to_filter))]
            return self._get_schema_dict_from_dataframe(result)
        else:
            return {}

    @staticmethod
    def _get_schema_dict_from_dataframe(df: pd.DataFrame) -> dict:
        if df.empty:
            return {}

        fields = zip(df['FIELD_NAME'].tolist(),
                     df['FIELD_TYPE_NAME'].tolist(),
                     df['FIELD_SIZE'].tolist())

        schema = {}

        for fname, ftype, fsize in fields:
            dtype: type

            if 'UINT32' in ftype:
                dtype = otp.uint
            elif 'UINT64' in ftype:
                dtype = otp.ulong
            elif 'INT32' in ftype:
                dtype = otp.int
            elif 'INT64' in ftype:
                # otp.long can be used too, but we use int for backward compatibility
                dtype = int
            elif 'INT8' in ftype:
                dtype = otp.byte
            elif 'INT16' in ftype:
                dtype = otp.short
            elif 'INT' in ftype:
                dtype = int
            elif 'MSEC' in ftype:
                dtype = otp.msectime
            elif 'NSEC' in ftype:
                dtype = otp.nsectime
            elif 'DOUBLE' in ftype or 'FLOAT' in ftype:
                dtype = float
            elif 'DECIMAL' in ftype:
                dtype = otp.decimal
            elif 'VARSTRING' in ftype:
                dtype = otp.varstring
            elif 'STRING' in ftype:
                if fsize == 64:
                    dtype = str
                else:
                    dtype = otp.string[fsize]
            else:
                warnings.warn(
                    f"Unsupported field type '{ftype}' for field '{fname}'. "
                    "Note that this field will be ignored "
                    "and will not be added to the python schema, "
                    "but will still remain in the OneTick schema."
                )
                continue

            schema[fname] = dtype

        return schema

    def default_schema(
        self,
        tick_type: Optional[str] = None,
        query_properties: Optional[dict] = None,
        **run_kwargs,
    ) -> Union[dict[str, type], dict[str, dict[str, type]]]:
        """
        Returns default schemas for the specified (or all) tick types of the database.

        These schemas are created and modified using **DB/MODIFY_DEFAULT_TICK_TYPES** event processor.
        They are recorded in the directory pointed to by the ``DEFAULT_SCHEMA_DIR`` locator parameter
        for this database.
        These schemas are used in the queries that have *Apply default db schema* query property enabled.
        In those queries, the default schema configured for a tick type of a database
        overrides tick descriptors of ticks extracted from that tick type of that database.

        Parameters
        ----------
        tick_type: str, optional
            If specified, only the default schema of this tick type will be returned.
            By default schemas of all tick types are returned.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        Returns
        -------
        dict
            If ``tick_type`` is specified, the default schema of this tick type:
            dict where keys are field names and values are ``onetick.py``
            :ref:`types <schema concept>`, the same as in :meth:`schema` method.
            Empty dict is returned if there is no default schema for this tick type.

            Otherwise, dict where keys are tick type names and values are schemas of these tick types.

        Note
        ----
        The database must have ``DEFAULT_SCHEMA_DIR`` locator parameter configured,
        otherwise an exception is raised.

        See also
        --------
        **DB/SHOW_DEFAULT_TICK_TYPES** OneTick event processor

        Examples
        --------

        Get default schemas of all tick types of the database:

        >>> db = otp.databases()['SOME_DB']  # doctest: +SKIP
        >>> db.default_schema()  # doctest: +SKIP
        {'TT1': {'PRICE': <class 'float'>, 'SIZE': <class 'onetick.py.types._int'>},
         'TT2': {'QTY': <class 'int'>}}

        Get default schema of the specific tick type:

        >>> db.default_schema(tick_type='TT2')  # doctest: +SKIP
        {'QTY': <class 'int'>}
        """
        data = otp.DbShowDefaultTickTypes(tick_type_name=tick_type)
        safe_params = _get_safe_params_for_running(self)
        if query_properties:
            safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties

        run_kwargs = _check_common_run_kwargs(**run_kwargs)

        df = otp.run(data, **safe_params, **run_kwargs)
        df = df.rename(columns={'TYPE': 'FIELD_TYPE_NAME', 'SIZE': 'FIELD_SIZE'})
        schemas = {
            tick_type_name: self._get_schema_dict_from_dataframe(tick_type_df)
            for tick_type_name, tick_type_df in df.groupby('TICK_TYPE', sort=False)
        }
        if tick_type:
            return schemas.get(tick_type, {})
        return schemas

    def symbols(self, date=None, timezone=None, tick_type=None, pattern='.*',
                query_properties: Optional[dict] = None,
                include_memdb: bool = True,
                **run_kwargs) -> list[str]:
        """
        Finds a list of available symbols in the database

        Parameters
        ----------
        date: :class:`otp.dt <onetick.py.datetime>`, :py:class:`datetime.datetime`, optional
            Date for the symbols look up. ``None`` means the :attr:`last_date`
        tick_type: str, optional
            Tick type for symbols. ``None`` means union across all tick types.
        timezone: str, optional
            Timezone for the lookup. ``None`` means the default timezone.
        pattern: str
            Regular expression to select symbols.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        include_memdb: bool
            Setting this parameter to True will return result from memory databases too.
            Otherwise only the archive databases will be used.
            Default is True.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        Examples
        --------
        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.symbols(date=otp.dt(2024, 2, 1), tick_type='TRD', pattern='^AA.*')
        ['AAL', 'AAPL']
        """
        LOGGER.info('symbols')

        run_kwargs = _check_common_run_kwargs(**run_kwargs)

        if date is None:
            date = self.get_last_date(timezone=timezone, include_memdb=include_memdb, **run_kwargs)
        if timezone is None:
            timezone = configuration.config.tz
        if tick_type is None:
            tick_type = ''

        eps = otq.FindDbSymbols(pattern='%', tick_type_field=tick_type) \
            >> otq.AddField(field='varstring SYMBOL', value='regex_replace(SYMBOL_NAME, ".*::", "")') \
            >> otq.WhereClause(where=f'regex_match(SYMBOL, "{pattern}")') \
            >> otq.Table(fields='SYMBOL')

        result = otp.run(eps,
                         symbols=f'{self.name}::',
                         start=date,
                         end=date + timedelta(days=1),
                         timezone=timezone,
                         context=self.context,
                         query_properties=query_properties,
                         **run_kwargs)

        if len(result) == 0:
            return []

        return result['SYMBOL'].tolist()

    def show_archive_stats(
        self,
        start=utils.adaptive,
        end=utils.adaptive,
        date=None,
        timezone='GMT',
        query_properties: Optional[dict] = None,
        **run_kwargs,
    ) -> pd.DataFrame:
        """
        This method shows various stats about the queried symbol,
        as well as an archive as a whole for each day within the queried interval.

        Accelerator databases are not supported.
        Memory databases will be ignored even within their life hours.

        Archive stats returned:

            * COMPRESSION_TYPE - archive compression type.
              In older archives native compression flag is not stored,
              so for example for gzip compression this field may say "GZIP or NATIVE_PLUS_GZIP".
              The meta_data_upgrader.exe tool can be used to determine and inject that information in such cases
              in order to get a more precise result in this field.
            * TIME_RANGE_VALIDITY - whether lowest and highest loaded timestamps (see below) are known.
              Like native compression flag, this information is missing in older archives
              and can be added using meta_data_upgrader.exe tool.
            * LOWEST_LOADED_DATETIME - the lowest loaded timestamp for the queried interval (across all symbols)
            * HIGHEST_LOADED_DATETIME - the highest loaded timestamp for the queried interval (across all symbols)
            * TOTAL_TICKS - the number of ticks for the queried interval (across all symbols).
              Also missing in older archives and can be added using meta_data_upgrader.exe.
              If not available, -1 will be returned.
            * SYMBOL_DATA_SIZE - the size of the symbol in archive in bytes.
              This information is also missing in older archives, however the other options, it cannot later be added.
              In such cases -1 will be returned.
            * TOTAL_SYMBOLS - the number of symbols for the queried interval
            * TOTAL_SIZE - archive size in bytes for the queried interval
              (including the garbage potentially accumulated during appends).

        Parameters
        ----------
        start: :class:`otp.dt <onetick.py.datetime>`, optional
            Start of the query time range.
        end: :class:`otp.dt <onetick.py.datetime>`, optional
            End of the query time range.
        date: :class:`otp.dt <onetick.py.datetime>`, optional
            Date to query. Can be set instead of ``start`` and ``end``.
        timezone: str
            Timezone for the query. Default is GMT.
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        See also
        --------
        **SHOW_ARCHIVE_STATS** OneTick event processor

        Examples
        --------

        Show stats for a particular date for a database *US_COMP_SAMPLE*:

        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.show_archive_stats(date=otp.dt(2024, 2, 1), timezone='America/New_York')  # doctest: +ELLIPSIS
                         Time  TOTAL_TICKS  TOTAL_SYMBOLS   TOTAL_SIZE ARCHIVE_MODIFICATION_TIME  \
        NATIVE_COMPR_HEADERS_SIZE      DATE  COMPRESSION_TYPE TIME_RANGE_VALIDITY LOWEST_LOADED_DATETIME \
         HIGHEST_LOADED_DATETIME  SYMBOL_DATA_SIZE
        0 2024-02-01 00:00:00    826170303           3308  10603315515       2025-11-05 01:08:18  \
                               -1  20240201  NATIVE_PLUS_GZIP               VALID             2024-02-01 \
             2024-02-01 20:15:00                -1
        1 2024-02-01 20:30:00    785761810           3289  10168367056       2025-11-05 01:06:43  \
                               -1  20240202  NATIVE_PLUS_GZIP               VALID             2024-02-02 \
             2024-02-02 20:15:00                -1
        """
        data = otp.ShowArchiveStats()

        run_kwargs = _check_common_run_kwargs(**run_kwargs)
        df = otp.run(data,
                     symbols=f'{self.name}::',
                     start=start,
                     end=end,
                     date=date,
                     timezone=timezone,
                     context=self.context,
                     query_properties=query_properties,
                     **run_kwargs)
        return df

    def ref_data(
        self,
        ref_data_type: str,
        symbol_date=None,
        start=utils.adaptive,
        end=utils.adaptive,
        date=None,
        timezone=utils.default,
        symbol: str = '',
        query_properties: Optional[dict] = None,
        **run_kwargs,
    ) -> pd.DataFrame:
        """
        Shows reference data for the specified security and reference data type.

        It can be used to view corporation actions,
        symbol name changes,
        primary exchange info and symbology mapping for a securities,
        as well as the list of symbologies,
        names of custom adjustment types for corporate actions present in a reference database
        as well as names of continuous contracts in database symbology.

        Parameters
        ----------
        ref_data_type: str
            Type of reference data to be queried. Possible values are:

                * corp_actions
                * symbol_name_history
                * primary_exchange
                * symbol_calendar
                * symbol_currency
                * symbology_mapping
                * symbology_list
                * custom_adjustment_type_list
                * all_calendars
                * all_continuous_contract_names
        symbol_date:
            This parameter must be specified for some reference data types to be queried.
        symbol:
            Symbol name for the query (may be useful for some ``ref_data_type``).
        query_properties: dict, optional
            Query properties passed to :py:func:`otp.run <onetick.py.run>`,
            see OneTick server documentation for available options.
        run_kwargs:
            Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
            Only ``username``, ``alternative_username`` and ``password`` are supported.

        See also
        --------
        **REF_DATA** OneTick event processor

        Examples
        --------

        Show calendars for a database US_COMP_SAMPLE in the given range:

        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.ref_data('all_calendars',
        ...             date=otp.dt(2024, 1, 1),
        ...             symbol='AAPL',
        ...             timezone='America/New_York',
        ...             symbol_date=otp.dt(2024, 1, 1))  # doctest: +ELLIPSIS
                  Time END_DATETIME       CALENDAR_NAME SESSION_NAME SESSION_FLAGS DAY_PATTERN  START_HHMMSS  \
            END_HHMMSS          TIMEZONE  PRIORITY                    DESCRIPTION
        0   2024-01-01   2024-01-02  BBG_EQUITY_EXCH_US     DAY_TYPE             R   0.0.12345             0  \
                240000  America/New_York         0                    @US_DEFAULT
        1   2024-01-01   2024-01-02  BBG_EQUITY_EXCH_US   PRE_MARKET             b   0.0.12345         40000  \
                 93000  America/New_York         0                    @US_DEFAULT
        2   2024-01-01   2024-01-02  BBG_EQUITY_EXCH_US       MARKET             r   0.0.12345         93000  \
                160000  America/New_York         0                    @US_DEFAULT
        3   2024-01-01   2024-01-02  BBG_EQUITY_EXCH_US  POST_MARKET             a   0.0.12345        160000  \
                200000  America/New_York         0                    @US_DEFAULT
        4   2024-01-01   2024-01-02  BBG_EQUITY_EXCH_US      HOLIDAY             H       1.3.1             0  \
                240000  America/New_York         1  MARTIN_LUTHER_KING@US_DEFAULT
        ..         ...          ...                 ...          ...           ...         ...           ...  \
                   ...               ...       ...                            ...

        Set symbol name with ``symbol`` parameter:

        >>> db = otp.databases()['US_COMP_SAMPLE']
        >>> db.ref_data(ref_data_type='corp_actions',
        ...             start=otp.dt(2024, 1, 1),
        ...             end=otp.dt(2024, 3, 1),
        ...             symbol_date=otp.dt(2024, 1, 1),
        ...             symbol='AAPL',
        ...             timezone='America/New_York')
                Time  MULTIPLICATIVE_ADJUSTMENT  ADDITIVE_ADJUSTMENT ADJUSTMENT_TYPE
        0 2024-02-09                   1.000000                 0.24   CASH_DIVIDEND
        1 2024-02-09                   0.998726                 0.00  MULTI_ADJ_CASH
        """
        ref_data_type = ref_data_type.upper()
        node = otq.RefData(ref_data_type=ref_data_type)
        graph = otq.GraphQuery(node)

        run_kwargs = _check_common_run_kwargs(**run_kwargs)
        df = otp.run(graph,
                     symbols=f'{self.name}::{symbol}',
                     symbol_date=symbol_date,
                     start=start,
                     end=end,
                     date=date,
                     timezone=timezone,
                     context=self.context,
                     query_properties=query_properties,
                     **run_kwargs)
        return df


def _get_safe_params_for_running(db=None, context=utils.default):
    """
    This function returns parameters to use when running queries which do not require setting symbols or time range,
    so we can run this query successfully and return the result in all cases.

    We need this because OneTick raises exception if specified time range is not configured in locator,
    or if time range violates ACL rules.

    This query may run *one* additional query to get the time range from the database configuration.

    If parameter ``db`` is not set, we are running against otp.config.default_db.
    If it's not set, we are running against LOCAL.
    """
    start = end = timezone = None
    if db is None:
        # if default database is not set, then we are running against LOCAL available everywhere
        db = otp.config.get('default_db', 'LOCAL')
        # if default database is set, then we are using default start and end times when running query
        start, end, timezone = (
            otp.config.get('default_start_time'), otp.config.get('default_end_time'), otp.config.get('tz')
        )
    if isinstance(db, str):
        db = DB(db, context=context)

    if db.name == 'LOCAL':
        # if we are using LOCAL, time range can be anything, let's use some constants
        return dict(
            symbols=f'{db.name}::',
            start=db_constants.DEFAULT_START_DATE,
            end=db_constants.DEFAULT_END_DATE,
            timezone='GMT',
            context=db.context,
        )

    if start is None or end is None:
        # if time range is not set, we can't set it randomly,
        # because onetick may return an error if locator is not configured for this time range,
        # so we will have to call additional query to get locator time range
        start, end = db._get_first_locator_interval()
        # and timezone is GMT, because timestamps in locator are in GMT
        timezone = 'GMT'

    return dict(
        symbols=f'{db.name}::',
        start=start,
        end=end,
        timezone=timezone,
        context=db.context,
        **_get_params_to_ignore_acl_violation(),
    )


def _get_params_to_ignore_acl_violation() -> dict:
    """
    This function returns parameters to use when running queries that may violate ACL rules.
    We ignore these errors and do not print them so we do not confuse the user.
    """
    return dict(
        # OneTick can return ACL violation error if we use database name as symbol
        query_properties={'IGNORE_TICKS_IN_UNENTITLED_TIME_RANGE': 'TRUE'},
        # don't print symbol errors from onetick about start/end time adjusted due to entitlement checks
        print_symbol_errors=False,
    )


def databases(
    context=utils.default,
    derived: bool | dict = False,
    readable_only: bool = False,
    fetch_description: Optional[bool] = None,
    as_table: bool = False,
    query_properties: Optional[dict] = None,
    db: Optional[str] = None,
    **run_kwargs,
) -> Union[dict[str, DB], pd.DataFrame]:
    """
    Gets all available databases in the ``context``.

    Parameters
    ----------
    context: str, optional
        Context to run the query.
        If not set then default :py:attr:`context<onetick.py.configuration.Config.context>` is used.
        See :ref:`guide about switching contexts <switching contexts>` for examples.
    derived: bool, dict
        If False (default) then derived databases are not returned.
        Otherwise derived databases names are added to the result after the non-derived databases.
        If set to dict then its items used as parameters to :py:func:`~onetick.py.derived_databases`.
        If set to True then default parameters for :py:func:`~onetick.py.derived_databases` are used.
    readable_only: bool
        If set to True, then return only the databases with read-access for the current user.
        If set to False (default), return all databases visible from the current process.

        .. warning::

            Setting this flag may introduce significant delay for query execution
            in some OneTick configurations and environments,
            because it has to check all accessible remote servers.

    fetch_description: bool
        If set to True, retrieves descriptions for databases and puts them into ``description`` property of
        :py:class:`~onetick.py.DB` objects in a returned dict.
    as_table: bool
        If False (default), this function returns a dictionary of database names and database objects.
        If True, returns a :pandas:`pandas.DataFrame` table where each row contains the info for each database.
    query_properties: dict, optional
        Query properties passed to :py:func:`otp.run <onetick.py.run>`,
        see OneTick server documentation for available options.
    db: str
        Specifies database name to use when running the query, otherwise
        :py:attr:`otp.config.default_db <onetick.py.configuration.Config.default_db>` or ``LOCAL`` is used.
    run_kwargs:
        Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
        Only ``username``, ``alternative_username`` and ``password`` are supported.

    See also
    --------
    | **SHOW_DB_LIST** OneTick event processor
    | **ACCESS_INFO** OneTick event processor
    | :py:func:`derived_databases`

    Returns
    -------
    Dict where keys are database names and values are :class:`DB <onetick.py.db._inspection.DB>` objects
    or :pandas:`pandas.DataFrame` object depending on ``as_table`` parameter.

    Examples
    --------

    Get the dictionary of database names and objects:

    >>> otp.databases()  # doctest: +SKIP
    {'ABU_DHABI': <onetick.py.db._inspection.DB at 0x7f9413a5e8e0>,
     'ABU_DHABI_BARS': <onetick.py.db._inspection.DB at 0x7f9413a5ef40>,
     'ABU_DHABI_DAILY': <onetick.py.db._inspection.DB at 0x7f9413a5eac0>,
     'ALPHA': <onetick.py.db._inspection.DB at 0x7f9413a5e940>,
     'ALPHA_X': <onetick.py.db._inspection.DB at 0x7f9413a5e490>,
     ...
    }

    Get a table with database info:

    >>> otp.databases(as_table=True)  # doctest: +SKIP
               Time            DB_NAME  READ_ACCESS  WRITE_ACCESS         ...
    0    2003-01-01          ABU_DHABI            1             0         ...
    1    2003-01-01     ABU_DHABI_BARS            1             1         ...
    2    2003-01-01    ABU_DHABI_DAILY            1             1         ...
    3    2003-01-01              ALPHA            1             1         ...
    4    2003-01-01            ALPHA_X            1             1         ...
    ...         ...                ...          ...           ...         ...
    """
    show_description = bool(fetch_description) and otp.compatibility._is_show_db_list_show_description_supported()
    left = otp.ShowDbList(show_description=show_description, db=None)

    # PY-1540: using deep_scan=True leads to significant delay in query execution,
    # so setting it only if we want to get only readable databases
    # (without deep_scan=True parameter we may get wrong READ_ACCESS values)
    deep_scan = readable_only
    right = otp.AccessInfo('databases', deep_scan=deep_scan, db=None)
    # if deep_scan=True, ACCESS_INFO may return several ticks
    # for the same database with different SERVER_ADDRESS values
    # so we get only the first tick
    right = right.agg({'NUM_TICKS': otp.agg.count()}, running=True, all_fields=True, group_by=['DB_NAME'])
    right = right.where(right['NUM_TICKS'] == 1)
    right.drop('NUM_TICKS', inplace=True)
    if readable_only:
        right = right.where(right['READ_ACCESS'] == 1)
    if deep_scan:
        # times bigger than datetime.max are not representable in python
        max_dt = datetime.max
        for field in ('INTERVAL_START', 'INTERVAL_END'):
            right = right.update({field: max_dt}, where=right[field] > max_dt)

    data = otp.join(left, right, on=left['DATABASE_NAME'] == right['DB_NAME'], how='left_outer',
                    # keeping fields from SHOW_DB_LIST not listed in the schema (may differ in OneTick builds)
                    keep_fields_not_in_schema=True)

    # sort alphabetically
    data.sort('DATABASE_NAME', inplace=True)

    run_kwargs = _check_common_run_kwargs(**run_kwargs)

    safe_params = _get_safe_params_for_running(db=db, context=context)
    if query_properties:
        safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties
    dbs = otp.run(data, **safe_params, **run_kwargs)
    if as_table:
        return dbs

    # WebAPI returns empty DataFrame (no columns) if there are no databases
    if len(dbs) == 0:
        return {}

    db_list = list(dbs['DB_NAME'])
    db_description_list = dbs['DESCRIPTION'] if 'DESCRIPTION' in dbs else itertools.repeat('')
    merged_db_list = list(zip(db_list, db_description_list))

    db_dict = {
        db_name: DB(db_name, description=db_description, context=context)
        for db_name, db_description in merged_db_list
    }

    if derived:
        kwargs: dict = derived if isinstance(derived, dict) else {}
        kwargs.setdefault('context', context)
        db_dict.update(
            derived_databases(**kwargs, **run_kwargs)
        )
    return db_dict


def derived_databases(
    context=utils.default,
    start=None, end=None,
    selection_criteria='all',
    db=None,
    db_discovery_scope='query_host_only',
    as_table: bool = False,
    query_properties: Optional[dict] = None,
    **run_kwargs,
) -> dict[str, DB]:
    """
    Gets available derived databases.

    Parameters
    ----------
    context: str, optional
        Context to run the query.
        If not set then default :py:attr:`context<onetick.py.configuration.Config.context>` is used.
        See :ref:`guide about switching contexts <switching contexts>` for examples.
    start: :py:class:`otp.datetime <onetick.py.datetime>`, optional
        If both ``start`` and ``end`` are set, then listing databases in this range only.
        Otherwise list databases from all configured time ranges for databases.

        If ``db`` is set, then
        :py:attr:`otp.config.default_start_time <onetick.py.configuration.Config.default_start_time>`
        is used by default.
    end: :py:class:`otp.datetime <onetick.py.datetime>`, optional
        If both ``start`` and ``end`` are set, then listing databases in this range only.
        Otherwise list databases from all configured time ranges for databases.

        If ``db`` is set, then
        :py:attr:`otp.config.default_end_time <onetick.py.configuration.Config.default_end_time>` is used by default.
    selection_criteria: str
        Possible values: *all*, *derived_from_current_db*, *direct_children_of_current_db*.
    db: str, optional
       Specifies database name if ``selection_criteria`` is set to
       *derived_from_current_db* or *direct_children_of_current_db*.
       Must be set in this case.
       Also specifies symbol name to use when running the query, otherwise
       :py:attr:`otp.config.default_db <onetick.py.configuration.Config.default_db>` is used.
    db_discovery_scope: str
        When *query_host_and_all_reachable_hosts* is specified,
        an attempt will be performed to get derived databases from all reachable hosts.
        When *query_host_only* is specified,
        only derived databases from the host on which the query is performed will be returned.
    as_table: bool
        If False (default), this function returns a dictionary of database names and database objects.
        If True, returns a :pandas:`pandas.DataFrame` table where each row contains the info for each database.
    query_properties: dict, optional
        Query properties passed to :py:func:`otp.run <onetick.py.run>`,
        see OneTick server documentation for available options.
    run_kwargs:
        Parameters passed directly to :py:func:`otp.run <onetick.py.run>`.
        Only ``username``, ``alternative_username`` and ``password`` are supported.

    See also
    --------
    **SHOW_DERIVED_DB_LIST** OneTick event processor

    Returns
    -------
    Dict where keys are database names and values are :class:`DB <onetick.py.db._inspection.DB>` objects
    or :pandas:`pandas.DataFrame` object depending on ``as_table`` parameter.
    """
    if selection_criteria != 'all' and not db:
        raise ValueError(f"Parameter 'db' must be set when parameter 'selection_criteria' is '{selection_criteria}'")

    data = otp.ShowDerivedDbList(
        time_range='query_time_interval' if start and end else 'configured_time_interval',
        selection_criteria=selection_criteria,
        db_discovery_scope=db_discovery_scope,
        db=db or otp.config.get('default_db', 'LOCAL'),
    )

    run_kwargs = _check_common_run_kwargs(**run_kwargs)

    if start and end:
        dbs = otp.run(data, start=start, end=end, context=context,
                      query_properties=query_properties, **run_kwargs)
    else:
        safe_params = _get_safe_params_for_running(db, context)
        # the database is already bound to the source as a part of the symbol
        safe_params.pop('symbols')
        if query_properties:
            safe_params['query_properties'] = safe_params.get('query_properties', {}) | query_properties
        dbs = otp.run(data, **safe_params, **run_kwargs)
    if as_table:
        return dbs
    if len(dbs) == 0:
        return {}
    db_list = list(dbs['DERIVED_DB_NAME'])
    return {db_name: DB(db_name, context=context) for db_name in db_list}
