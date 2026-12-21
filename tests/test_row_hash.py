import datetime
import decimal
import subprocess
import sys

from cdc_kafka.tracked_tables import TrackedTable

NAMES = ['id', 'name', 'amount', 'created']


def _cols(**overrides):
    cols = {'id': 1, 'name': 'a', 'amount': decimal.Decimal('1.50'), 'created': datetime.datetime(2026, 1, 2, 3, 4, 5)}
    cols.update(overrides)
    return [cols[n] for n in NAMES]


def _hash(cols, table='dbo.t', names=NAMES):
    return TrackedTable.compute_row_hash(table, names, cols)


def test_same_content_gives_same_hash():
    assert _hash(_cols()) == _hash(_cols())


def test_different_content_gives_different_hash():
    base = _hash(_cols())
    assert _hash(_cols(id=2)) != base
    assert _hash(_cols(name='b')) != base
    assert _hash(_cols(name=None)) != base
    assert _hash(_cols(amount=decimal.Decimal('1.51'))) != base


def test_table_and_column_names_matter():
    base = _hash(_cols())
    assert _hash(_cols(), table='dbo.other') != base
    assert _hash(_cols(), names=['id', 'nom', 'amount', 'created']) != base


def test_hash_is_stable_across_processes():
    # Guards against hashing anything process-specific (e.g. an object's repr containing its memory address).
    code = ("from cdc_kafka.tracked_tables import TrackedTable;"
            "print(TrackedTable.compute_row_hash('dbo.t', ['id', 'name'], [1, 'a']))")
    outs = {subprocess.run(  # noqa: S603  # fixed argv, no untrusted input
        [sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
            for _ in range(3)}
    assert len(outs) == 1
    assert outs == {TrackedTable.compute_row_hash('dbo.t', ['id', 'name'], [1, 'a']) + '\n'}
