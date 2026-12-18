import pytest

from tabular_manner.engine.application.nodes.registry import NodeRegistry
from tabular_manner.engine.domain.models.operator import Operator


class _Dummy(Operator):
    pass


@pytest.fixture
def registry():
    return NodeRegistry()


class TestBuiltinKeys:
    @pytest.mark.test_id("UT-235")
    def test_select_is_registered_as_builtin(self, registry):
        assert "select" in registry.keys()
        assert registry.is_builtin("select")

    @pytest.mark.test_id("UT-236")
    def test_get_returns_operator_class(self, registry):
        assert registry.get("select").__name__ == "Select"

    @pytest.mark.test_id("UT-237")
    def test_get_unknown_key_raises(self, registry):
        with pytest.raises(KeyError, match="Unknown node type"):
            registry.get("does_not_exist")

    @pytest.mark.test_id("UT-238")
    def test_register_duplicate_builtin_key_raises(self, registry):
        with pytest.raises(ValueError, match="already registered"):
            NodeRegistry.register("select")(_Dummy)


class TestDynamicRegistration:
    @pytest.mark.test_id("UT-239")
    def test_register_dynamic_adds_key(self, registry):
        registry.register_dynamic("dummy", _Dummy)
        assert "dummy" in registry.keys()
        assert not registry.is_builtin("dummy")

    @pytest.mark.test_id("UT-240")
    def test_register_dynamic_duplicate_raises(self, registry):
        registry.register_dynamic("dummy", _Dummy)
        with pytest.raises(ValueError, match="already registered"):
            registry.register_dynamic("dummy", _Dummy)

    @pytest.mark.test_id("UT-241")
    def test_unregister_dynamic_removes_key(self, registry):
        registry.register_dynamic("dummy", _Dummy)
        registry.unregister_dynamic("dummy")
        assert "dummy" not in registry.keys()

    @pytest.mark.test_id("UT-242")
    def test_unregister_dynamic_unknown_key_raises(self, registry):
        with pytest.raises(KeyError):
            registry.unregister_dynamic("does_not_exist")

    @pytest.mark.test_id("UT-243")
    def test_unregister_dynamic_builtin_raises(self, registry):
        with pytest.raises(ValueError, match="Cannot unregister built-in"):
            registry.unregister_dynamic("select")

    @pytest.mark.test_id("UT-244")
    def test_dynamic_registration_is_isolated_per_instance(self):
        a = NodeRegistry()
        b = NodeRegistry()
        a.register_dynamic("dummy", _Dummy)

        assert "dummy" in a.keys()
        assert "dummy" not in b.keys()
        with pytest.raises(KeyError):
            b.get("dummy")
