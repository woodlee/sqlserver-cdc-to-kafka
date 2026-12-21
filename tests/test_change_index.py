import pytest

from cdc_kafka.change_index import HIGHEST_CHANGE_INDEX, LOWEST_CHANGE_INDEX, ChangeIndex
from cdc_kafka.constants import CDC_OPERATION_NAME_TO_ID


def _ci(lsn: int = 1, cmd: int = 1, seq: int = 1, op: int = 2) -> ChangeIndex:
    return ChangeIndex(lsn.to_bytes(10, 'big'), cmd, seq.to_bytes(10, 'big'), op)


def test_ordering_is_lsn_then_command_then_seqval_then_operation():
    assert _ci(lsn=1) < _ci(lsn=2)
    assert _ci(lsn=1, cmd=2) < _ci(lsn=2, cmd=1)
    assert _ci(cmd=1) < _ci(cmd=2)
    assert _ci(seq=1) < _ci(seq=2)
    assert _ci(op=1) < _ci(op=2)
    assert _ci() == _ci()
    assert not (_ci() < _ci())


def test_sentinels_bound_everything():
    assert LOWEST_CHANGE_INDEX < _ci() < HIGHEST_CHANGE_INDEX


def test_dict_round_trip():
    original = _ci(lsn=0x35000172B00036, cmd=5, seq=0xABCDEF, op=4)
    assert ChangeIndex.from_dict(original.as_dict()) == original


def test_operation_accepts_name_and_rejects_other_types():
    name, op_id = next(iter(CDC_OPERATION_NAME_TO_ID.items()))
    assert ChangeIndex(b'\x00' * 10, 1, b'\x00' * 10, name).operation == op_id  # type: ignore[arg-type]
    with pytest.raises(Exception, match='Unrecognized type'):
        ChangeIndex(b'\x00' * 10, 1, b'\x00' * 10, 1.5)  # type: ignore[arg-type]
