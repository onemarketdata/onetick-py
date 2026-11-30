import pytest

import onetick.py as otp


DB_NAME = 'TEST_ACCESS_INFO_DB'


@pytest.fixture(scope='module', autouse=True)
def session(m_session):
    m_session.use(otp.DB(DB_NAME))
    yield m_session


def run(src):
    return otp.run(src)


def check_schema(src, df, optional_fields=()):
    optional_fields = set(optional_fields)
    assert set(df.columns) - {'Time'} - optional_fields == set(src.schema) - optional_fields


# these fields are in the schema, but older OneTick builds don't return them
DATABASES_OPTIONAL_FIELDS = ('MAX_QUERY_DURATION_SET', 'MAX_QUERY_DURATION')


def test_databases():
    src = otp.AccessInfo()
    df = run(src)
    check_schema(src, df, DATABASES_OPTIONAL_FIELDS)
    assert DB_NAME in set(df['DB_NAME'])


def test_db():
    src = otp.AccessInfo(db=DB_NAME)
    df = run(src)
    check_schema(src, df, DATABASES_OPTIONAL_FIELDS)
    assert DB_NAME in set(df['DB_NAME'])


@pytest.mark.parametrize('info_type,name_field', [
    ('features', 'FEATURE_NAME'),
    ('event_processors', 'EP_NAME'),
    ('resources', 'RESOURCE_NAME'),
    ('variables', 'VARIABLE_NAME'),
    ('graph_tick_functions', 'FUNCTION_NAME'),
])
@pytest.mark.parametrize('show_for_all_users', [False, True])
def test_items(info_type, name_field, show_for_all_users):
    src = otp.AccessInfo(info_type, show_for_all_users=show_for_all_users)
    assert name_field in src.schema
    assert ('PARAMETERS' in src.schema) is show_for_all_users
    assert ('PROPERTY' in src.schema) is not show_for_all_users
    df = run(src)
    check_schema(src, df)


def test_paths():
    src = otp.AccessInfo('paths')
    df = run(src)
    check_schema(src, df)
    assert set(df['TYPE']) <= {'CSV', 'OTQ', 'DATA'}


def test_roles():
    src = otp.AccessInfo('roles')
    df = run(src)
    check_schema(src, df)


def test_errors():
    with pytest.raises(ValueError, match="Unsupported value for parameter 'info_type'"):
        otp.AccessInfo('unknown')
    with pytest.raises(ValueError, match="'deep_scan' can be set to True only"):
        otp.AccessInfo('roles', deep_scan=True)
    with pytest.raises(ValueError, match="can't be set to True together"):
        otp.AccessInfo('databases', deep_scan=True, show_for_all_users=True)
    with pytest.raises(ValueError, match="'show_for_all_users' can't be set to True"):
        otp.AccessInfo('paths', show_for_all_users=True)
