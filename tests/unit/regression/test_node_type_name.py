from tabular_manner.engine.application.nodes.builtin.transform import ZScoreNormalize


def test_operator_type_matches_registry_key():
    assert ZScoreNormalize(columns=["a"]).type == "zscore_normalize"
