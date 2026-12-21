import argparse

import pytest

for _mod in ('pyodbc', 'ctds', 'faster_fifo'):  # the replayer package imports these at import time
    pytest.importorskip(_mod)

from replayer.utils import (  # noqa: E402
    get_pyodbc_conn_string_from_opts,
    parse_sql_default,
    quote_fq_table_name,
    quote_identifier,
    sanitize_for_temp_table_name,
)


def _opts(**kw):
    base = dict(target_db_server='srv', target_db_database='db', target_db_user='u', target_db_password='pw')
    base.update(kw)
    return argparse.Namespace(**base)


def test_quote_identifier_escapes_closing_bracket():
    assert quote_identifier(' a]b ') == '[a]]b]'
    assert quote_fq_table_name('dbo', 'x]; DROP TABLE y;--') == '[dbo].[x]]; DROP TABLE y;--]'


def test_temp_table_names_are_word_characters_only():
    assert sanitize_for_temp_table_name('a b].c;') == 'a_b__c_'


def test_conn_string_escapes_values_and_validates_cert_by_default():
    cs = get_pyodbc_conn_string_from_opts(_opts(target_db_password='a;b}c'))
    assert 'PWD={a;b}}c};' in cs
    assert cs.endswith('TrustServerCertificate=no;')


def test_conn_string_trust_cert_is_opt_in():
    assert get_pyodbc_conn_string_from_opts(_opts(target_db_trust_server_certificate=True)).endswith(
        'TrustServerCertificate=yes;')


@pytest.mark.parametrize('raw,expected', [
    (None, None), ('', None), ('(NULL)', None), ("(N'it''s')", "it's"), ("('x')", 'x'),
    ('((5))', 5), ('(1.5)', 1.5), ('(getdate())', None),
])
def test_parse_sql_default(raw, expected):
    assert parse_sql_default(raw) == expected
