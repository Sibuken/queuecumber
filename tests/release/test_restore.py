# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-704. Run IDs alone cannot prove recovery of a journal."""

import pytest

from tests.release.pitr import check_boundary
from tests.release.restore import compare


def test_ac704_same_runs_different_history() -> None:
    expected = {"runs": [2, "same"], "history": [6, "original"]}
    compare(expected, dict(expected))
    for restored in (
        {"runs": [2, "same"]},
        dict(expected, history=[5, "original"]),
        dict(expected, history=[6, "changed"]),
    ):
        with pytest.raises(ValueError, match="history"):
            compare(expected, restored)


def test_ac704_pitr_boundary() -> None:
    check_boundary({"early"}, {"early"}, "late")
    for actual in (set(), {"late"}, {"early", "late"}, {"early", "extra"}):
        with pytest.raises(ValueError, match="boundary"):
            check_boundary({"early"}, actual, "late")
