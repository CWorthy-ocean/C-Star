import pytest

from cstar.roms.namelist import long_child_name_problems
from cstar.roms.outputs import child_name_problems


@pytest.mark.parametrize("name", ["monterey", "salish-sea", "a" * 20])
def test_child_name_accepted(name):
    assert child_name_problems(name) == []


@pytest.mark.parametrize("name", ["salish_sea", "a" * 21, "-x", "1x", ""])
def test_child_name_rejected(name):
    assert len(child_name_problems(name)) == 1


@pytest.mark.parametrize("ref", ["0.17.1", "v0.18.0"])
def test_long_child_names_pass_on_ucla_roms_0_17_1_and_later(ref):
    assert long_child_name_problems(["a" * 20], ref) == []


def test_long_child_names_are_refused_before_ucla_roms_0_17_1():
    assert long_child_name_problems(["a" * 12], "0.17.0") == []
    (problem,) = long_child_name_problems(["monterey", "a" * 13], "0.17.0")
    assert "a" * 13 in problem
    assert "monterey" not in problem


@pytest.mark.parametrize("ref", ["main", "abc1234", None])
def test_long_child_names_warn_for_a_pin_that_is_not_a_release(ref):
    with pytest.warns(UserWarning, match="is 0.17.1 or later"):
        assert long_child_name_problems(["a" * 13], ref) == []
