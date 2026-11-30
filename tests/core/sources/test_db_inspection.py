import pytest

import onetick.py as otp


DB_NAME = 'TEST_DB_INSPECTION_DB'
LOCATIONS = [
    (otp.dt(2002, 1, 1), otp.dt(2003, 1, 1)),
    (otp.dt(2003, 1, 1), otp.dt(2100, 1, 1)),
]

LOADED_DB_NAME = 'TEST_DB_INSPECTION_LOADED_DB'
LOADED_DATES = [otp.dt(2003, 12, 1), otp.dt(2003, 12, 2), otp.dt(2003, 12, 5)]

TICK_TYPES_DB_NAME = 'TEST_DB_INSPECTION_TICK_TYPES_DB'


@pytest.fixture(scope='module', autouse=True)
def session(m_session):
    db = otp.DB(
        DB_NAME,
        db_locations=[dict(start_time=start, end_time=end) for start, end in LOCATIONS],
    )
    m_session.use(db)

    loaded_db = otp.DB(LOADED_DB_NAME)
    for date in LOADED_DATES:
        loaded_db.add(otp.Ticks(A=[1], start=date, end=date + otp.Day(1)), symbol='S', tick_type='TT', date=date)
    m_session.use(loaded_db)

    tick_types_db = otp.DB(TICK_TYPES_DB_NAME)
    day1, day2 = otp.dt(2003, 12, 1), otp.dt(2003, 12, 2)
    tick_types_db.add(otp.Ticks(A=[1], start=day1, end=day2), symbol='S', tick_type='TT1', date=day1)
    tick_types_db.add(otp.Ticks(A=[1.5], B=['b'], start=day2, end=day2 + otp.Day(1)),
                      symbol='S', tick_type='TT1', date=day2)
    tick_types_db.add(otp.Ticks(X=[1], start=day2, end=day2 + otp.Day(1)), symbol='S', tick_type='TT2', date=day2)
    m_session.use(tick_types_db)

    yield m_session


def check_schema(src, df):
    assert set(df.columns) - {'Time'} == set(src.schema)


def drop_date(df):
    # newer OneTick builds return DATE field in SHOW_ARCHIVE_STATS, it is not in the schema of the source
    return df.drop(columns='DATE', errors='ignore')


class TestDbShowConfig:
    def test_locator_entry(self):
        src = otp.DbShowConfig()
        df = otp.run(src, symbols=f'{DB_NAME}::')
        check_schema(src, df)
        assert len(df) == 1
        assert f'ID="{DB_NAME}"' in df['LOCATOR_STRING'][0]

    def test_db_time_intervals(self):
        src = otp.DbShowConfig(config_type='db_time_intervals')
        df = otp.run(src, symbols=f'{DB_NAME}::')
        check_schema(src, df)
        assert len(df) == len(LOCATIONS)
        assert list(zip(df['START_DATE'], df['END_DATE'])) == [
            (start.timestamp() * 1000, end.timestamp() * 1000) for start, end in LOCATIONS
        ]

    def test_db_name(self):
        src = otp.DbShowConfig(db_name=DB_NAME, db=LOADED_DB_NAME)
        df = otp.run(src)
        assert f'ID="{DB_NAME}"' in df['LOCATOR_STRING'][0]

    def test_errors(self):
        with pytest.raises(ValueError, match="Unsupported value for parameter 'config_type'"):
            otp.DbShowConfig(config_type='unknown')
        with pytest.raises(ValueError, match="can't have the database name"):
            otp.DbShowConfig(db=DB_NAME, symbol=f'{DB_NAME}::S')
        with pytest.raises(ValueError, match="must have the database name"):
            otp.DbShowConfig(symbol='S')
        with pytest.raises(ValueError, match="'db' can't be set if parameter 'symbol' is not a string"):
            otp.DbShowConfig(db=DB_NAME, symbol=otp.Ticks(SYMBOL_NAME=['S']))


class TestDbShowLoadedTimeRanges:
    RUN_KWARGS = dict(start=otp.dt(2003, 11, 29), end=otp.dt(2003, 12, 8))

    def test_default(self):
        src = otp.DbShowLoadedTimeRanges(db=LOADED_DB_NAME)
        df = otp.run(src, **self.RUN_KWARGS)
        check_schema(src, df)
        df = df[df['NUM_LOADED_PARTITIONS'] > 0]
        assert list(zip(df['START_DATE'], df['END_DATE'])) == [(20031201, 20031202), (20031205, 20031205)]

    def test_params(self):
        src = otp.DbShowLoadedTimeRanges(
            use_cache=False,
            max_possible_loaded_date='end_date',
            prefer_speed_over_accuracy=True,
        )
        df = otp.run(src, symbols=f'{LOADED_DB_NAME}::', **self.RUN_KWARGS)
        check_schema(src, df)

    def test_errors(self):
        with pytest.raises(ValueError, match="Unsupported value for parameter 'max_possible_loaded_date'"):
            otp.DbShowLoadedTimeRanges(max_possible_loaded_date='unknown')
        with pytest.raises(ValueError, match="can't have the database name"):
            otp.DbShowLoadedTimeRanges(db=LOADED_DB_NAME, symbol=f'{LOADED_DB_NAME}::S')
        with pytest.raises(ValueError, match="must have the database name"):
            otp.DbShowLoadedTimeRanges(symbol='S')
        with pytest.raises(ValueError, match="'db' can't be set if parameter 'symbol' is not a string"):
            otp.DbShowLoadedTimeRanges(db=LOADED_DB_NAME, symbol=otp.Ticks(SYMBOL_NAME=['S']))


class TestDbShowTickTypes:
    RUN_KWARGS = dict(start=otp.dt(2003, 12, 1), end=otp.dt(2003, 12, 3))

    def test_default(self):
        src = otp.DbShowTickTypes(db=TICK_TYPES_DB_NAME)
        df = otp.run(src, **self.RUN_KWARGS)
        check_schema(src, df)
        assert list(df['TICK_TYPE_NAME']) == ['TT1', 'TT2']

    def test_show_schema(self):
        src = otp.DbShowTickTypes(show_schema=True)
        df = otp.run(src, symbols=f'{TICK_TYPES_DB_NAME}::', **self.RUN_KWARGS)
        check_schema(src, df)
        assert list(zip(df['TICK_TYPE_NAME'], df['FIELD_NAME'])) == [('TT1', 'A'), ('TT1', 'B'), ('TT2', 'X')]

    def test_each_schema(self):
        src = otp.DbShowTickTypes(show_schema=True, schemas_to_show='each_schema')
        df = otp.run(src, symbols=f'{TICK_TYPES_DB_NAME}::', **self.RUN_KWARGS)
        check_schema(src, df)
        assert 'SCHEMA_INDEX' in src.schema
        df = df[df['FIELD_NAME'] == 'A']
        assert set(df['FIELD_TYPE_NAME']) == {'TYPE_INT64', 'TYPE_DOUBLE'}

    def test_errors(self):
        with pytest.raises(ValueError, match="Unsupported value for parameter 'schemas_to_show'"):
            otp.DbShowTickTypes(schemas_to_show='unknown')
        with pytest.raises(ValueError, match="can't have the database name"):
            otp.DbShowTickTypes(db=TICK_TYPES_DB_NAME, symbol=f'{TICK_TYPES_DB_NAME}::S')
        with pytest.raises(ValueError, match="must have the database name"):
            otp.DbShowTickTypes(symbol='S')
        with pytest.raises(ValueError, match="'db' can't be set if parameter 'symbol' is not a string"):
            otp.DbShowTickTypes(db=TICK_TYPES_DB_NAME, symbol=otp.Ticks(SYMBOL_NAME=['S']))


class TestShowArchiveStats:
    RUN_KWARGS = dict(start=otp.dt(2003, 11, 29), end=otp.dt(2003, 12, 8))

    def test_default(self):
        src = otp.ShowArchiveStats(db=LOADED_DB_NAME)
        df = drop_date(otp.run(src, **self.RUN_KWARGS))
        check_schema(src, df)
        assert list(df['TOTAL_TICKS']) == [1, 1, 1]
        assert list(df['TOTAL_SYMBOLS']) == [1, 1, 1]

    def test_db_from_symbol(self):
        src = otp.ShowArchiveStats()
        df = otp.run(src, symbols=f'{LOADED_DB_NAME}::S', **self.RUN_KWARGS)
        assert list(df['TOTAL_TICKS']) == [1, 1, 1]
