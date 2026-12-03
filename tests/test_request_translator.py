"""
Unit tests for request_translator module, focusing on agent validation logic.
"""

import time
import asyncio
import pytest
from datetime import timedelta
from unittest.mock import Mock, MagicMock, patch
from collections import Counter
from bitarray import bitarray

from quantnet_controller.common.request_translator import (
    _validate_agent_requirements,
    match_agent_to_exp,
)
from quantnet_controller.common.experimentdefinitions import Experiment, AgentSequences
from quantnet_controller.common.plugin import Path


# Mock classes for testing
class MockSequence:
    """Mock Sequence class for testing."""
    def __init__(self, name, duration_ms=100):
        from datetime import timedelta
        self.name = name
        self.duration_ms = duration_ms
        self.duration = timedelta(milliseconds=duration_ms)
        self.class_name = name


class MockAgentSequence:
    """Mock AgentSequence class for testing."""
    def __init__(self, name, node_type, sequences=None):
        self.name = name
        self.node_type = node_type
        self.sequences = sequences or [MockSequence(f"{name}_seq")]


class MockExperiment:
    """Mock Experiment class for testing."""
    def __init__(self, name, agent_sequences):
        self.name = name
        self.agent_sequences = agent_sequences


class MockSystemSettings:
    """Mock SystemSettings class for testing."""
    def __init__(self, node_id, node_type):
        self.ID = node_id
        self.type = node_type


class MockNode:
    """Mock Node class for testing."""
    def __init__(self, node_id, node_type, last_seen=None):
        self.systemSettings = MockSystemSettings(node_id, node_type)
        self.last_seen = last_seen


# Test fixtures
@pytest.fixture
def qnode_sequence():
    """Create a QNode agent sequence."""
    return MockAgentSequence("QNode_seq", "QNode")


@pytest.fixture
def mnode_sequence():
    """Create an MNode agent sequence."""
    return MockAgentSequence("MNode_seq", "MNode")


@pytest.fixture
def simple_experiment(qnode_sequence, mnode_sequence):
    """Create a simple experiment requiring QNode and MNode."""
    return MockExperiment("SimpleExp", [qnode_sequence, mnode_sequence])


@pytest.fixture
def dual_qnode_experiment(qnode_sequence):
    """Create an experiment requiring two QNodes."""
    return MockExperiment("DualQNodeExp", [qnode_sequence, qnode_sequence])


@pytest.fixture
def qnode_mnode_qnode_experiment(qnode_sequence, mnode_sequence):
    """Create an experiment requiring QNode, MNode, QNode."""
    return MockExperiment(
        "ComplexExp",
        [qnode_sequence, mnode_sequence, qnode_sequence]
    )


# Tests for _validate_agent_requirements()
class TestValidateAgentRequirements:
    """Test suite for _validate_agent_requirements function."""

    def test_all_agents_available(self, simple_experiment):
        """Test validation passes when all required agents are available."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
        ]
        
        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(simple_experiment, nodes)
        
        # Verify nodes are reachable (function returns them)
        assert len(reachable_nodes) == 2
        available_types = [
            x if isinstance(x, str) else x.systemSettings.type
            for x in reachable_nodes
        ]
        assert sorted(available_types) == ["MNode", "QNode"]

    def test_missing_agent_type(self, simple_experiment):
        """Test validation fails when required agent type is missing."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        
        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(simple_experiment, nodes)
        
        assert "Agent validation failed" in str(exc_info.value)
        assert "MNode" in str(exc_info.value)

    def test_insufficient_agent_count(self, dual_qnode_experiment):
        """Test validation fails when insufficient agents of required type."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        
        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(dual_qnode_experiment, nodes)
        
        assert "Agent validation failed" in str(exc_info.value)
        assert "QNode" in str(exc_info.value)

    def test_extra_agents_ok(self, simple_experiment):
        """Test validation passes with extra agents beyond requirements."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
            MockNode("node_3", "QNode", last_seen=now),  # Extra QNode
        ]
        
        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(simple_experiment, nodes)
        
        # Verify all 3 nodes are reachable
        assert len(reachable_nodes) == 3

    def test_complex_agent_requirements(self, qnode_mnode_qnode_experiment):
        """Test validation with complex requirements (QNode, MNode, QNode)."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
            MockNode("node_3", "QNode", last_seen=now),
        ]
        
        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(qnode_mnode_qnode_experiment, nodes)
        
        # Verify all 3 nodes are reachable
        assert len(reachable_nodes) == 3

    def test_empty_path(self, simple_experiment):
        """Test validation fails with empty path."""
        nodes = []
        
        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(simple_experiment, nodes)
        
        assert "Agent validation failed" in str(exc_info.value)

    def test_empty_experiment(self):
        """Test validation passes with empty experiment requirements."""
        exp = MockExperiment("EmptyExp", [])
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        
        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(exp, nodes)
        
        # Verify node is reachable (validation succeeded)
        assert len(reachable_nodes) == 1

    def test_string_node_ids(self, simple_experiment):
        """Test validation with string node IDs instead of node objects."""
        nodes = ["QNode", "MNode"]
        
        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(simple_experiment, nodes)
        
        # Verify both nodes are reachable
        assert sorted(reachable_nodes) == ["MNode", "QNode"]

    def test_mixed_node_types(self, simple_experiment):
        """Test validation with mixed node objects and string IDs."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            "MNode",
        ]
        
        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(simple_experiment, nodes)
        
        # Extract available types from reachable nodes
        available_types = [
            x if isinstance(x, str) else x.systemSettings.type
            for x in reachable_nodes
        ]
        assert sorted(available_types) == ["MNode", "QNode"]

    def test_error_message_contains_details(self, dual_qnode_experiment):
        """Test that error message contains detailed information about missing agents."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        
        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(dual_qnode_experiment, nodes)
        
        error_msg = str(exc_info.value)
        assert "required" in error_msg.lower()
        assert "available" in error_msg.lower()


# Tests for match_agent_to_exp()
class TestMatchAgentToExp:
    """Test suite for match_agent_to_exp function."""

    def test_successful_match_with_validation(self, simple_experiment):
        """Test successful agent matching with validation enabled."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
        ]
        path = Mock()
        path.hops = nodes
        
        result = match_agent_to_exp(simple_experiment, path, validate=True)
        
        assert result == ["node_1", "node_2"]

    def test_validation_failure_raises_exception(self, simple_experiment):
        """Test that validation failure raises ValueError."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        path = Mock()
        path.hops = nodes
        
        with pytest.raises(ValueError):
            match_agent_to_exp(simple_experiment, path, validate=True)

    def test_backward_compatibility_validate_false(self, simple_experiment):
        """Test backward compatibility with validate=False."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        path = Mock()
        path.hops = nodes
        
        # Should not raise exception even though MNode is missing
        result = match_agent_to_exp(simple_experiment, path, validate=False)
        
        # Should return partial mapping
        assert "node_1" in result

    def test_non_mutating_behavior(self, simple_experiment):
        """Test that match_agent_to_exp doesn't mutate the original nodes list."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
        ]
        original_length = len(nodes)
        path = Mock()
        path.hops = nodes
        
        match_agent_to_exp(simple_experiment, path, validate=True)
        
        # Original list should not be modified
        assert len(nodes) == original_length

    def test_order_preservation(self, qnode_mnode_qnode_experiment):
        """Test that agents are matched in the order required by experiment."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
            MockNode("node_3", "QNode", last_seen=now),
        ]
        path = Mock()
        path.hops = nodes
        
        result = match_agent_to_exp(qnode_mnode_qnode_experiment, path, validate=True)
        
        # Should match in order: QNode, MNode, QNode
        assert result == ["node_1", "node_2", "node_3"]

    def test_optical_switch_filtered(self, simple_experiment):
        """Test that OpticalSwitch nodes are filtered out."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("switch_1", "OpticalSwitch", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
        ]
        path = Mock()
        path.hops = nodes
        
        result = match_agent_to_exp(simple_experiment, path, validate=True)
        
        assert result == ["node_1", "node_2"]
        assert "switch_1" not in result

    def test_path_as_list(self, simple_experiment):
        """Test match_agent_to_exp with path as list instead of Path object."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
        ]
        
        result = match_agent_to_exp(simple_experiment, nodes, validate=True)
        
        assert result == ["node_1", "node_2"]

    def test_path_as_string_list(self, simple_experiment):
        """Test match_agent_to_exp with path as list of string IDs."""
        nodes = ["QNode", "MNode"]
        
        result = match_agent_to_exp(simple_experiment, nodes, validate=True)
        
        assert result == ["QNode", "MNode"]

    def test_none_path(self, simple_experiment):
        """Test match_agent_to_exp with None path."""
        path = Mock()
        path.hops = None
        
        with pytest.raises(ValueError):
            match_agent_to_exp(simple_experiment, path, validate=True)

    def test_default_validate_true(self, simple_experiment):
        """Test that validate=True is the default behavior."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        path = Mock()
        path.hops = nodes
        
        # Should raise ValueError because MNode is missing
        with pytest.raises(ValueError):
            match_agent_to_exp(simple_experiment, path)  # validate defaults to True


# Integration tests
class TestIntegration:
    """Integration tests for validation workflow."""

    def test_validation_workflow_success(self, simple_experiment):
        """Test complete validation workflow with valid path."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
        ]
        path = Mock()
        path.hops = nodes
        
        # Should not raise exception
        result = match_agent_to_exp(simple_experiment, path, validate=True)
        
        assert len(result) == 2
        assert result[0] == "node_1"
        assert result[1] == "node_2"

    def test_validation_workflow_failure(self, simple_experiment):
        """Test complete validation workflow with invalid path."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        path = Mock()
        path.hops = nodes
        
        # Should raise ValueError with details
        with pytest.raises(ValueError) as exc_info:
            match_agent_to_exp(simple_experiment, path, validate=True)
        
        error_msg = str(exc_info.value)
        assert "MNode" in error_msg
        assert "required" in error_msg.lower()

    def test_multiple_missing_agents(self):
        """Test validation with multiple missing agent types."""
        now = time.time()
        exp = MockExperiment(
            "MultiExp",
            [
                MockAgentSequence("QNode_seq", "QNode"),
                MockAgentSequence("MNode_seq", "MNode"),
                MockAgentSequence("BSM_seq", "BSMNode"),
            ]
        )
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        path = Mock()
        path.hops = nodes
        
        with pytest.raises(ValueError) as exc_info:
            match_agent_to_exp(exp, path, validate=True)
        
        error_msg = str(exc_info.value)
        assert "MNode" in error_msg
        assert "BSMNode" in error_msg

    def test_count_mismatch_error_details(self, dual_qnode_experiment):
        """Test that count mismatch error includes required and available counts."""
        now = time.time()
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        path = Mock()
        path.hops = nodes
        
        with pytest.raises(ValueError) as exc_info:
            match_agent_to_exp(dual_qnode_experiment, path, validate=True)
        
        error_msg = str(exc_info.value)
        # Should indicate need for 2 QNodes but only 1 available
        assert "2" in error_msg or "required" in error_msg.lower()


# Edge case tests
class TestEdgeCases:
    """Test edge cases and boundary conditions."""

    def test_very_large_path(self, simple_experiment):
        """Test validation with very large path."""
        now = time.time()
        nodes = [
            MockNode(f"node_{i}", "QNode" if i % 2 == 0 else "MNode", last_seen=now)
            for i in range(1000)
        ]
        path = Mock()
        path.hops = nodes
        
        result = match_agent_to_exp(simple_experiment, path, validate=True)
        
        assert len(result) == 2

    def test_duplicate_agent_types_in_sequence(self):
        """Test experiment with many duplicate agent types."""
        now = time.time()
        exp = MockExperiment(
            "ManyQNodes",
            [MockAgentSequence(f"QNode_{i}", "QNode") for i in range(10)]
        )
        nodes = [MockNode(f"node_{i}", "QNode", last_seen=now) for i in range(10)]
        path = Mock()
        path.hops = nodes
        
        result = match_agent_to_exp(exp, path, validate=True)
        
        assert len(result) == 10

    def test_case_sensitive_node_types(self, simple_experiment):
        """Test that node type matching is case-sensitive."""
        now = time.time()
        nodes = [
            MockNode("node_1", "qnode", last_seen=now),  # lowercase
            MockNode("node_2", "MNode", last_seen=now),
        ]
        path = Mock()
        path.hops = nodes
        
        # Should fail because "qnode" != "QNode"
        with pytest.raises(ValueError):
            match_agent_to_exp(simple_experiment, path, validate=True)

    def test_whitespace_in_node_types(self):
        """Test handling of whitespace in node types."""
        now = time.time()
        exp = MockExperiment(
            "WhitespaceExp",
            [MockAgentSequence("QNode_seq", "QNode ")]  # trailing space
        )
        nodes = [MockNode("node_1", "QNode", last_seen=now)]
        path = Mock()
        path.hops = nodes
        
        # Should fail because "QNode " != "QNode"
        with pytest.raises(ValueError):
            match_agent_to_exp(exp, path, validate=True)


# Tests for heartbeat timeout / last_seen validation
class TestHeartbeatTimeout:
    """Test suite for last_seen heartbeat timeout filtering in _validate_agent_requirements."""

    def test_recent_heartbeat_passes(self, simple_experiment):
        """Test that nodes with recent last_seen pass validation."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now),
        ]

        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(
            simple_experiment, nodes
        )

        available_types = [
            x if isinstance(x, str) else x.systemSettings.type
            for x in reachable_nodes
        ]
        assert "QNode" in available_types
        assert "MNode" in available_types

    def test_stale_heartbeat_excluded(self, simple_experiment):
        """Test that nodes with stale last_seen are excluded."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now - 120),  # 2 minutes ago
        ]

        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(simple_experiment, nodes)

        error_msg = str(exc_info.value)
        assert "MNode" in error_msg
        assert "stale" in error_msg.lower()

    def test_no_last_seen_treated_as_stale(self, simple_experiment):
        """Test that nodes without last_seen attribute are treated as stale."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode"),  # no last_seen
        ]

        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(simple_experiment, nodes)

        assert "Agent validation failed" in str(exc_info.value)

    def test_custom_heartbeat_timeout(self, simple_experiment):
        """Test validation with a custom heartbeat timeout."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now - 30),  # 30s ago
            MockNode("node_2", "MNode", last_seen=now - 30),
        ]

        # With 60s timeout, should pass (function returns reachable_nodes)
        reachable_nodes = _validate_agent_requirements(
            simple_experiment, nodes, heartbeat_timeout=60
        )
        assert len(reachable_nodes) == 2

        # With strict 10s timeout, should fail
        with pytest.raises(ValueError):
            _validate_agent_requirements(
                simple_experiment, nodes, heartbeat_timeout=10
            )

    def test_all_nodes_stale_fails(self, simple_experiment):
        """Test that validation fails when all nodes are stale."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now - 300),  # 5 min ago
            MockNode("node_2", "MNode", last_seen=now - 300),
        ]

        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(simple_experiment, nodes)

        assert "Agent validation failed" in str(exc_info.value)

    def test_string_nodes_bypass_heartbeat_check(self, simple_experiment):
        """Test that string node IDs bypass the heartbeat check."""
        nodes = ["QNode", "MNode"]

        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(simple_experiment, nodes)
        assert len(reachable_nodes) == 2

    def test_stale_error_includes_node_ids(self, simple_experiment):
        """Test that the error message includes stale node IDs."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("stale_mnode", "MNode", last_seen=now - 300),
        ]

        with pytest.raises(ValueError) as exc_info:
            _validate_agent_requirements(simple_experiment, nodes)

        error_msg = str(exc_info.value)
        assert "stale_mnode" in error_msg

    def test_boundary_exactly_at_timeout(self, simple_experiment):
        """Test node just past the timeout boundary is excluded."""
        now = time.time()
        nodes = [
            MockNode("node_1", "QNode", last_seen=now),
            MockNode("node_2", "MNode", last_seen=now - 60.001),  # just over 60s
        ]

        with pytest.raises(ValueError):
            _validate_agent_requirements(
                simple_experiment, nodes, heartbeat_timeout=60
            )

    def test_mixed_stale_and_fresh_same_type(self):
        """Test that stale nodes of a type don't block fresh ones of the same type."""
        exp = MockExperiment(
            "SingleQNode",
            [MockAgentSequence("QNode_seq", "QNode")]
        )
        now = time.time()
        nodes = [
            MockNode("stale_q", "QNode", last_seen=now - 300),
            MockNode("fresh_q", "QNode", last_seen=now),
        ]

        # Function returns reachable_nodes on success (raises ValueError on failure)
        reachable_nodes = _validate_agent_requirements(exp, nodes)
        
        # Only the fresh node should be reachable
        assert len(reachable_nodes) == 1
        assert reachable_nodes[0].systemSettings.type == "QNode"


# Tests for prefill expressed as sequences
class TestPrefillAsSequences:
    """Test that prefill expressed as sequences works through normal flow."""

    def test_prefill_sequence_timeslot_count(self):
        """A prefill sequence with duration N*SLOTSIZE produces N timeslots."""
        from quantnet_controller.common.experimentdefinitions import get_num_timeslot
        from quantnet_controller.common.constants import Constants

        prefill = MockSequence("entanglement_prefill", duration_ms=600)  # 6 * 100ms
        assert get_num_timeslot(prefill) == 6

    def test_prefill_sequence_in_timeslot_mask(self):
        """Prefill sequence contributes to timeslot mask like any other sequence."""
        from quantnet_controller.common.experimentdefinitions import get_timeslot_mask

        prefill = MockSequence("entanglement_prefill", duration_ms=200)  # 2 slots
        gate = MockSequence("Block_0_gate", duration_ms=100)             # 1 slot
        mask = get_timeslot_mask([prefill, gate])
        assert mask == "111"  # 2 + 1

    def test_experiment_with_no_prefill_unchanged(self):
        """Experiments without prefill sequences work identically."""
        from quantnet_controller.common.experimentdefinitions import get_timeslot_mask

        gate = MockSequence("Block_0_gate", duration_ms=100)
        mask = get_timeslot_mask([gate])
        assert mask == "1"


class TestFindCommonSlotWithPrefillSequences:
    """Test that find_common_slot handles prefill expressed as sequences."""

    def test_slot_width_includes_prefill_sequence(self):
        """Prefill sequence adds to the timeslot mask, widening the search."""
        from quantnet_controller.common.request_translator import RequestTranslator
        from quantnet_controller.common.constants import Constants

        translator = RequestTranslator.__new__(RequestTranslator)

        prefill = MockSequence("entanglement_prefill", duration_ms=200)  # 2 slots
        gate = MockSequence("test_seq", duration_ms=100)                 # 1 slot
        agent_seq = MockAgentSequence("seq", "QNode", [prefill, gate])
        exp = MockExperiment("exp", [agent_seq])

        avail_str = "111" + "0" * (Constants.MAX_TIMESLOTS - 3)
        availabilities = {"agent1": avail_str}
        agent_ids = ["agent1"]

        slots = translator.find_common_slot(agent_ids, availabilities, exp)
        assert len(slots["agent1"]) == 3  # 2 prefill + 1 gate

    def test_no_prefill_sequence_unchanged(self):
        """Without prefill sequence, slot width matches experiment sequences only."""
        from quantnet_controller.common.request_translator import RequestTranslator
        from quantnet_controller.common.constants import Constants

        translator = RequestTranslator.__new__(RequestTranslator)

        gate = MockSequence("test_seq", duration_ms=100)
        agent_seq = MockAgentSequence("seq", "QNode", [gate])
        exp = MockExperiment("exp", [agent_seq])

        avail_str = "1" * Constants.MAX_TIMESLOTS
        availabilities = {"agent1": avail_str}
        agent_ids = ["agent1"]

        slots = translator.find_common_slot(agent_ids, availabilities, exp)
        assert len(slots["agent1"]) == 1

    def test_mixed_agents_different_prefill(self):
        """Different agents can have different prefill sequence durations."""
        from quantnet_controller.common.request_translator import RequestTranslator
        from quantnet_controller.common.constants import Constants

        translator = RequestTranslator.__new__(RequestTranslator)

        # Agent1: 3-slot prefill + 1-slot gate = 4 total
        prefill1 = MockSequence("entanglement_prefill", duration_ms=300)
        gate1 = MockSequence("test_seq", duration_ms=100)
        agent_seq1 = MockAgentSequence("seq1", "QNode", [prefill1, gate1])

        # Agent2: 1-slot prefill + 1-slot gate = 2 total
        prefill2 = MockSequence("entanglement_prefill", duration_ms=100)
        gate2 = MockSequence("test_seq", duration_ms=100)
        agent_seq2 = MockAgentSequence("seq2", "QNode", [prefill2, gate2])

        exp = MockExperiment("exp", [agent_seq1, agent_seq2])

        avail_str = "1" * Constants.MAX_TIMESLOTS
        availabilities = {"agent1": avail_str, "agent2": avail_str}
        agent_ids = ["agent1", "agent2"]

        slots = translator.find_common_slot(agent_ids, availabilities, exp)
        assert len(slots["agent1"]) == 4
        assert len(slots["agent2"]) == 2


class TestRequestExperimentData:
    """Test Request.experiment_data property used by spgQuery/bsmQuery/egpQuery."""

    def test_experiment_data_returns_agent_result_list(self):
        from quantnet_controller.common.request import Request, RequestType
        from quantnet_mq import Code

        req = Request(RequestType.EXPERIMENT, {}, rid="req-123")
        assert req.status.code == Code.RUNNING.value
        assert req.status.value == "RUNNING"
        assert req.experiment_data is None

        req.result = {
            "LBNL-Q": {
                "agentId": "LBNL-Q",
                "status": {"code": 0, "value": "OK"},
                "result": {"status": "done", "exp_type": "spg", "photons_detected": 842},
            },
            "reason": None,
        }
        data = req.experiment_data
        assert isinstance(data, list)
        assert len(data) == 1
        assert data[0]["agentId"] == "LBNL-Q"
        assert data[0]["result"]["exp_type"] == "spg"

    def test_execute_request_sets_running_then_ok_and_publishes_updates(self):
        from quantnet_controller.common.request import Request, RequestManager, RequestType
        from quantnet_mq import Code
        from unittest.mock import AsyncMock

        observed_statuses = []

        async def _fake_start_experiment(params, handle_result=None):
            observed_statuses.append(
                (req.status.code, req.status.value, db_snapshots[-1]["status"]["value"])
            )
            return Code.OK

        db_snapshots = []
        mock_db = MagicMock()
        mock_db.upsert.side_effect = lambda flt, doc: db_snapshots.append(doc)

        published = []
        mock_msgclient = MagicMock()
        mock_msgclient.publish = AsyncMock(side_effect=lambda topic, msg: published.append((topic, msg)))

        mgr = object.__new__(RequestManager)
        mgr.ctx = MagicMock(msgclient=mock_msgclient)
        mgr.request_type = RequestType.EXPERIMENT
        mgr.db_handler = mock_db
        mgr.translator = MagicMock()
        mgr.translator.start_experiment = AsyncMock(side_effect=_fake_start_experiment)

        req = Request(RequestType.EXPERIMENT, {"exp_name": "Entanglement Generation", "path": ["LBNL-Q", "UCB-Q"]}, rid="exp-run-1")
        req.payload = MagicMock(cmd="egpRequest")

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            rc = loop.run_until_complete(mgr._execute_request(req))
        finally:
            loop.close()
            asyncio.set_event_loop(asyncio.new_event_loop())
        assert rc == Code.OK
        # While start_experiment was running, status in memory and DB was RUNNING (Code.RUNNING = 8)
        assert observed_statuses == [(Code.RUNNING.value, "RUNNING", "RUNNING")]
        # After completion, status is OK (Code.OK = 0)
        assert req.status.code == Code.OK.value
        assert req.status.value == "OK"
        assert db_snapshots[-1]["status"]["value"] == "OK"
        # Published both RUNNING and OK updates on experiment-{id}
        assert len(published) == 2
        assert published[0][0] == "experiment-exp-run-1"
        assert published[0][1]["status"]["value"] == "RUNNING"
        assert published[1][0] == "experiment-exp-run-1"
        assert published[1][1]["status"]["value"] == "OK"



if __name__ == "__main__":
    pytest.main([__file__, "-v"])
