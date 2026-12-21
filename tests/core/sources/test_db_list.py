import pytest

import onetick.py as otp


DB_NAME = 'TEST_SHOW_DB_LIST_DB'
DB_DESCRIPTION = 'TEST'

BASE_DB_NAME = 'TEST_DERIVED_BASE_DB'
DERIVED_DB_NAME = f'{BASE_DB_NAME}//CHILD'
DERIVED_2X_DB_NAME = f'{DERIVED_DB_NAME}//GRANDCHILD'


@pytest.fixture(scope='module', autouse=True)
def session(m_session):
    m_session.use(otp.DB(DB_NAME, db_properties={'description': DB_DESCRIPTION}))

    m_session.use(otp.DB(BASE_DB_NAME))
    for name, date in ((DERIVED_DB_NAME, otp.dt(2003, 12, 1)), (DERIVED_2X_DB_NAME, otp.dt(2003, 12, 10))):
        db = otp.DB(name)
        m_session.use(db)
        db.add(otp.Ticks(A=[1], start=date, end=date + otp.Day(1)), symbol='S', tick_type='TT', date=date)
    yield m_session


def check_schema(src, df, optional_fields=()):
    assert set(df.columns) - {'Time', *optional_fields} == set(src.schema)


class TestShowDbList:
    # some OneTick builds return fields that are not in the schema
    OPTIONAL_FIELDS = ('REF_DATA_DB',)

    def test_default(self):
        src = otp.ShowDbList()
        df = otp.run(src)
        check_schema(src, df, self.OPTIONAL_FIELDS)
        assert DB_NAME in set(df['DATABASE_NAME'])

    def test_db(self):
        src = otp.ShowDbList(db=DB_NAME)
        df = otp.run(src)
        assert DB_NAME in set(df['DATABASE_NAME'])

    @pytest.mark.skipif(not otp.compatibility._is_show_db_list_show_description_supported(),
                        reason="show_description is not supported")
    def test_show_description(self):
        src = otp.ShowDbList(show_description=True)
        df = otp.run(src)
        check_schema(src, df, self.OPTIONAL_FIELDS)
        assert df[df['DATABASE_NAME'] == DB_NAME]['DESCRIPTION'].tolist() == [DB_DESCRIPTION]


class TestShowDerivedDbList:
    RUN_KWARGS = dict(start=otp.dt(2003, 12, 1), end=otp.dt(2003, 12, 2))

    def test_default(self):
        src = otp.ShowDerivedDbList()
        df = otp.run(src, symbols=f'{BASE_DB_NAME}::', **self.RUN_KWARGS)
        check_schema(src, df)
        assert {DERIVED_DB_NAME, DERIVED_2X_DB_NAME} <= set(df['DERIVED_DB_NAME'])

    def test_params(self):
        src = otp.ShowDerivedDbList(
            db_discovery_scope='query_host_and_all_reachable_hosts',
            time_range='query_time_interval',
            selection_criteria='direct_children_of_current_db',
            db=BASE_DB_NAME,
        )
        df = otp.run(src, **self.RUN_KWARGS)
        check_schema(src, df)
        assert list(df['DERIVED_DB_NAME']) == [DERIVED_DB_NAME]

    def test_errors(self):
        with pytest.raises(ValueError, match="Unsupported value for parameter 'db_discovery_scope'"):
            otp.ShowDerivedDbList(db_discovery_scope='unknown')
        with pytest.raises(ValueError, match="Unsupported value for parameter 'time_range'"):
            otp.ShowDerivedDbList(time_range='unknown')
        with pytest.raises(ValueError, match="Unsupported value for parameter 'selection_criteria'"):
            otp.ShowDerivedDbList(selection_criteria='unknown')
        with pytest.raises(ValueError, match="can't have the database name"):
            otp.ShowDerivedDbList(db=BASE_DB_NAME, symbol=f'{BASE_DB_NAME}::S')
        with pytest.raises(ValueError, match="must have the database name"):
            otp.ShowDerivedDbList(symbol='S')
        with pytest.raises(ValueError, match="'db' can't be set if parameter 'symbol' is not a string"):
            otp.ShowDerivedDbList(db=BASE_DB_NAME, symbol=otp.Ticks(SYMBOL_NAME=['S']))
