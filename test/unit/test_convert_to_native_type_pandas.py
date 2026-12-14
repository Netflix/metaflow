"""
Unit tests for pandas DataFrame handling in card native-type conversion.

pandas >= 3.0 changed ``DataFrame.__module__`` from ``pandas.core.frame`` to
``pandas``, which shifted the type string that card serialization keys on and
broke ``Table.from_dataframe`` (it rendered "Object type pandas.DataFrame not
supported"). These tests pin the observable behavior so DataFrame detection
stays version-agnostic.
"""

import unittest

import pytest

pd = pytest.importorskip("pandas")

from metaflow.plugins.cards.card_modules.components import Table
from metaflow.plugins.cards.card_modules.convert_to_native_type import TaskToDict

_CANONICAL_DATAFRAME_TYPE = "pandas.core.frame.DataFrame"


def _obj_with_type(module, qualname):
    """Return an instance whose type reports ``module``/``qualname``.

    Lets us exercise a given pandas version's DataFrame class path (which
    ``object_type`` keys on) without installing that pandas version.
    """
    cls = type(qualname, (), {})
    cls.__module__ = module
    cls.__qualname__ = qualname
    return cls()


class TestPandasDataframeConversion(unittest.TestCase):
    """Card serialization must recognize pandas DataFrames on any pandas version."""

    def test_object_type_resolves_installed_dataframe(self):
        """A real DataFrame resolves to the canonical type name."""
        self.assertEqual(
            TaskToDict().object_type(pd.DataFrame([{"a": 1}])),
            _CANONICAL_DATAFRAME_TYPE,
        )

    def test_object_type_is_version_agnostic(self):
        """Both the pandas>=3.0 (``pandas.DataFrame``) and pandas<3.0
        (``pandas.core.frame.DataFrame``) class paths resolve to the canonical
        name, so detection is stable across pandas versions and older pandas
        keeps its exact behavior."""
        task_to_dict = TaskToDict()
        self.assertEqual(
            task_to_dict.object_type(_obj_with_type("pandas", "DataFrame")),
            _CANONICAL_DATAFRAME_TYPE,
        )
        self.assertEqual(
            task_to_dict.object_type(_obj_with_type("pandas.core.frame", "DataFrame")),
            _CANONICAL_DATAFRAME_TYPE,
        )

    def test_table_from_dataframe_renders_rows(self):
        """Table.from_dataframe renders the data instead of an
        "Object type ... not supported" placeholder."""
        df = pd.DataFrame(
            [{"metric": "MAE", "value": 1.5}, {"metric": "RMSE", "value": 2.0}]
        )
        rendered = Table.from_dataframe(df).render()

        self.assertEqual(rendered["type"], "table")
        self.assertIn("metric", rendered["columns"])
        self.assertIn("value", rendered["columns"])
        # An unrecognized type would render a single "Object type ... not
        # supported" column instead of the data.
        self.assertFalse(
            any("not supported" in str(col) for col in rendered["columns"])
        )
        self.assertEqual(len(rendered["data"]), len(df))


class TestFromDataframeDoesNotMutateInput(unittest.TestCase):
    """Table.from_dataframe must not modify the caller's DataFrame."""

    def _build_df(self):
        import numpy as np

        return pd.DataFrame(
            {
                "int_nullable": pd.array([1, 2, None, 4, 5], dtype="Int64"),
                "float_with_nan": [1.1, np.nan, 3.3, 4.4, 5.5],
                "str_with_none": pd.array(
                    ["alpha", None, "charlie", "delta", "echo"], dtype="string"
                ),
                "categorical": pd.Categorical(["a", "b", "a", "c", "b"]),
            }
        )

    def _assert_not_mutated(self, df, truncate):
        original = df.copy()
        Table.from_dataframe(df, truncate=truncate)
        pd.testing.assert_frame_equal(df, original)

    def test_truncate_false_preserves_input(self):
        self._assert_not_mutated(self._build_df(), truncate=False)

    def test_truncate_true_preserves_input(self):
        self._assert_not_mutated(self._build_df(), truncate=True)


@pytest.mark.parametrize(
    "dtype",
    ["object", "string"],
    ids=["object_dtype", "string_dtype"],
)
def test_table_truncates_only_long_cells_in_column(dtype):
    """Short strings and null placeholders must not get '...' when another cell > 30."""
    exact_30 = "a" * 30
    long_31 = "b" * 31
    df = pd.DataFrame(
        {
            "text": pd.Series(["short", exact_30, long_31, None], dtype=dtype),
        }
    )

    rendered = Table.from_dataframe(df, truncate=False).render()
    col_values = [row[1] for row in rendered["data"]]

    assert col_values == ["short", exact_30, "b" * 30 + "...", "null"]


def test_table_truncates_only_long_cells_in_categorical_and_index():
    long_cat = "c" * 35
    long_idx = "i" * 32
    df = pd.DataFrame(
        {"cat": pd.Categorical(["ok", long_cat])},
        index=pd.Index(["idx", long_idx]),
    )

    rendered = Table.from_dataframe(df, truncate=False).render()

    assert rendered["data"] == [
        ["idx", "ok"],
        ["i" * 30 + "...", "c" * 30 + "..."],
    ]


def test_truncate_long_objects_preserves_na_and_empty_series():
    mixed = pd.Series(["ok", "x" * 35, pd.NA], dtype="string")
    truncated = TaskToDict._truncate_long_objects(mixed)

    assert truncated.iloc[0] == "ok"
    assert truncated.iloc[1] == "x" * 30 + "..."
    assert pd.isna(truncated.iloc[2])

    empty = pd.Series([], dtype="object")
    assert len(TaskToDict._truncate_long_objects(empty)) == 0
