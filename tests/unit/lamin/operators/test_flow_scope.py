from __future__ import annotations

import pytest
from airflow.exceptions import AirflowException
from airflow.sdk import DAG, TaskGroup, task
from airflow.serialization.serialized_objects import DagSerialization

from airflow.providers.lamin import LaminFlow
from airflow.providers.lamin.exceptions import LaminFlowWarning
from airflow.providers.lamin.operators import LaminFlowFinishOperator, LaminFlowInitOperator

INIT, FINISH = "lamin_flow_init", "lamin_flow_finish"


def noop(x=None):
    return x


def pair(x=None, y=None):
    return x, y


def venv(task_id: str, **kwargs):
    return task.lamin_virtualenv(noop, task_id=task_id, **kwargs)


def test_steps_are_standalone_by_default() -> None:
    with DAG("d", schedule=None) as dag:
        venv("a")()
        venv("b", track=False)()
        venv("m").expand(x=[1, 2])

    assert set(dag.task_ids) == {"a", "b", "m"}  # no flow tasks are added
    assert dag.get_task("a").lamin_scope is None
    assert dag.get_task("m").partial_kwargs.get("lamin_scope") is None


def test_flow_operators_alone_parent_nothing() -> None:
    with DAG("d", schedule=None) as dag, LaminFlowInitOperator() >> LaminFlowFinishOperator():
        venv("a")()

    assert dag.get_task("a").lamin_scope is None
    assert dag.get_task(INIT).lamin_scope == ""  # the operators open the default scope's run, no more


def test_scope_adds_a_wired_setup_teardown_pair() -> None:
    with DAG("d", schedule=None) as dag, LaminFlow():
        a = venv("a")()
        venv("b")(a)

    assert set(dag.task_ids) == {"a", "b", INIT, FINISH}
    init, finish = dag.get_task(INIT), dag.get_task(FINISH)
    assert type(init) is LaminFlowInitOperator
    assert init.is_setup
    assert type(finish) is LaminFlowFinishOperator
    assert finish.is_teardown
    assert init.downstream_task_ids == {"a", FINISH}
    assert finish.upstream_task_ids == {"b", INIT}
    assert dag.get_task("a").lamin_scope == dag.get_task("b").lamin_scope == ""


def test_only_tasks_created_in_the_block_are_members() -> None:
    with DAG("d", schedule=None) as dag:
        outside = venv("outside")()
        with LaminFlow():
            venv("inside")(outside)
        after = venv("after")()
        after >> dag.get_task("inside")  # wired in later: still not a member

    assert dag.get_task("outside").lamin_scope is None
    assert dag.get_task("after").lamin_scope is None
    assert dag.get_task("inside").lamin_scope == ""
    assert dag.get_task(INIT).downstream_task_ids == {"inside", FINISH}
    assert dag.get_task(FINISH).lamin_members == ["inside"]
    assert "outside" not in dag.get_task(FINISH).upstream_task_ids


def test_pre_decorated_callables_are_members_when_called_in_the_block() -> None:
    decorated = task.lamin_virtualenv(noop)
    with DAG("d", schedule=None) as dag:
        decorated.override(task_id="alone")()
        with LaminFlow():
            decorated.override(task_id="scoped")()

    assert dag.get_task("alone").lamin_scope is None
    assert dag.get_task("scoped").lamin_scope == ""


def test_plain_and_untracked_tasks_are_in_the_lifecycle_but_not_tracked() -> None:
    with DAG("d", schedule=None) as dag, LaminFlow():
        a = venv("a")()
        plain = task(noop, task_id="plain")(a)
        untracked = venv("untracked", track=False)(plain)
        venv("b")(untracked)

    init, finish = dag.get_task(INIT), dag.get_task(FINISH)
    assert init.downstream_task_ids == {"a", FINISH}
    assert finish.upstream_task_ids == {"b", INIT}
    assert finish.lamin_members == [
        "a",
        "plain",
        "untracked",
        "b",
    ]  # a plain failure fails the flow run too
    assert dag.get_task("a").lamin_scope == dag.get_task("b").lamin_scope == ""
    assert dag.get_task("untracked").lamin_scope is None  # nothing is recorded, so no parent
    assert not hasattr(dag.get_task("plain"), "lamin_scope")


def test_roots_and_leaves_only_look_at_members() -> None:
    with DAG("d", schedule=None) as dag:
        outside = task(noop, task_id="outside")()
        with LaminFlow():
            a = venv("a")(outside)
            b = venv("b")(a)
            c = venv("c")(a)
            pair_op = task(pair, task_id="join")(b, c)

    init, finish = dag.get_task(INIT), dag.get_task(FINISH)
    assert init.downstream_task_ids == {"a", FINISH}  # outside is upstream of a but not a member
    assert finish.upstream_task_ids == {"join", INIT}
    assert pair_op.operator.task_id == "join"
    dag.check_cycle()


def test_mapped_invocations_join_with_no_extra_lifecycle_tasks() -> None:
    with DAG("d", schedule=None) as dag, LaminFlow():
        produce = task(noop, task_id="produce")()
        venv("m").expand(x=produce)
        with TaskGroup("group"):
            venv("k").expand_kwargs([{"x": 1}, {"x": 2}])
        task.lamin_virtualenv(pair, task_id="partial").partial(x=1).expand(y=[1])
        venv("override").override(retries=2).expand(x=[1])

    steps = {"m", "group.k", "partial", "override"}
    assert set(dag.task_ids) == steps | {"produce", INIT, FINISH}
    init, finish = dag.get_task(INIT), dag.get_task(FINISH)
    assert init.downstream_task_ids == {"produce", "group.k", "partial", "override", FINISH}
    assert finish.upstream_task_ids == steps | {INIT}
    assert dag.get_task("m").is_mapped
    for step in steps:
        assert dag.get_task(step).partial_kwargs["lamin_scope"] == ""
    assert finish.lamin_members == ["produce", "m", "group.k", "partial", "override"]
    dag.check_cycle()


def test_task_groups_keep_their_task_ids_and_the_flow_tasks_the_enclosing_group() -> None:
    with DAG("d", schedule=None) as dag, TaskGroup("outer"), LaminFlow(), TaskGroup("inner"):
        venv("a")()

    assert set(dag.task_ids) == {"outer.inner.a", f"outer.{INIT}", f"outer.{FINISH}"}
    assert dag.get_task(f"outer.{INIT}").downstream_task_ids == {"outer.inner.a", f"outer.{FINISH}"}


def test_an_empty_scope_adds_no_flow_run() -> None:
    with (
        pytest.warns(LaminFlowWarning, match="has no tasks; it adds no flow run"),
        DAG("d", schedule=None) as dag,
        LaminFlow(),
    ):
        pass

    assert dag.task_ids == []


def test_flow_operators_outside_a_scope_warn_that_they_group_nothing() -> None:
    """`with init >> finish:` used to make the block's tasks children of the flow run."""
    with (
        pytest.warns(LaminFlowWarning, match="not part of a LaminFlow, so no task is a child") as record,
        DAG("d", schedule=None) as dag,
        LaminFlowInitOperator() >> LaminFlowFinishOperator(),
    ):
        venv("a")()

    assert len(record) == 2  # init and finish
    assert dag.get_task("a").lamin_scope is None  # standalone, as the warning says


def test_flow_operators_of_a_scope_dont_warn(recwarn) -> None:
    with DAG("d", schedule=None), LaminFlow():
        venv("a")()

    assert not [w for w in recwarn if issubclass(w.category, LaminFlowWarning)]


@pytest.mark.parametrize(
    "default_args",
    [{"auto_flow": True}, {"auto_flow": False}],
)
def test_auto_flow_from_default_args_fails_instead_of_being_dropped(default_args) -> None:
    with (
        pytest.raises(TypeError, match="auto_flow was removed"),
        DAG("d", schedule=None, default_args=default_args),
    ):
        venv("a")()


def test_auto_flow_from_a_task_groups_default_args_fails_too() -> None:
    with (
        pytest.raises(TypeError, match="auto_flow was removed"),
        DAG("d", schedule=None),
        TaskGroup("g", default_args={"auto_flow": True}),
    ):
        venv("a")()


def test_lamin_scope_from_default_args_fails() -> None:
    with (
        pytest.raises(TypeError, match="lamin_scope can't be set through default_args"),
        DAG("d", schedule=None, default_args={"lamin_scope": ""}),
    ):
        venv("a")()


def test_mapped_steps_reject_auto_flow_from_default_args_when_unmapped() -> None:
    """Mapped steps are only created when they run, so the check happens then, with the same error."""
    with DAG("d", schedule=None, default_args={"auto_flow": True}) as dag:
        task.lamin_virtualenv(noop, task_id="m").expand(x=[1])

    with pytest.raises(TypeError, match="auto_flow was removed"):
        dag.get_task("m").unmap({"op_kwargs": {"x": 1}})


def test_sibling_scopes_need_distinct_ids_and_have_task_ids_of_their_own() -> None:
    with DAG("d", schedule=None) as dag:
        with LaminFlow():
            venv("a")()
        with LaminFlow("enrich"):
            venv("b")()
        with LaminFlow("load-2"):
            venv("c")()

    assert {INIT, FINISH, "lamin_flow_init_enrich", "lamin_flow_finish_enrich"} <= set(dag.task_ids)
    assert dag.get_task("a").lamin_scope == ""
    assert dag.get_task("b").lamin_scope == "enrich"
    assert dag.get_task("c").lamin_scope == "load-2"
    assert dag.get_task("lamin_flow_init_enrich").downstream_task_ids == {"b", "lamin_flow_finish_enrich"}
    assert dag.get_task("lamin_flow_finish_enrich").lamin_members == ["b"]
    assert dag.get_task("lamin_flow_init_enrich").lamin_scope == "enrich"


def test_a_second_default_scope_is_rejected() -> None:
    with DAG("d", schedule=None):
        with LaminFlow():
            venv("a")()
        with pytest.raises(AirflowException, match=r"already has a default LaminFlow.*scope_id"):
            LaminFlow().__enter__()


def test_a_reused_scope_id_is_rejected() -> None:
    with DAG("d", schedule=None):
        with LaminFlow("enrich"):
            venv("a")()
        with pytest.raises(AirflowException, match="scope_id 'enrich' is already used"):
            LaminFlow("enrich").__enter__()


def test_the_same_scope_id_may_be_used_in_another_dag() -> None:
    for dag_id in ("one", "two"):
        with DAG(dag_id, schedule=None) as dag, LaminFlow("enrich"):
            venv("a")()
        assert "lamin_flow_init_enrich" in dag.task_ids


@pytest.mark.parametrize("scope_id", ["", "has space", "dot.ted", "slash/ed", "ü", "x" * 65])
def test_invalid_scope_ids_are_rejected(scope_id) -> None:
    with pytest.raises(ValueError, match="scope_id"):
        LaminFlow(scope_id)


def test_scope_ids_that_make_the_reference_too_long_are_rejected_not_truncated() -> None:
    with (
        DAG("d" * 100, schedule=None),
        pytest.raises(ValueError, match="too long for the flow run reference"),
    ):
        LaminFlow("s" * 64).__enter__()


def test_nested_scopes_are_rejected_and_the_outer_one_stays_usable() -> None:
    with DAG("d", schedule=None) as dag:
        with LaminFlow():
            venv("a")()
            with pytest.raises(AirflowException, match="can't be nested"):
                LaminFlow("inner").__enter__()
            venv("b")()
        with LaminFlow("later"):
            venv("c")()

    assert dag.get_task(INIT).downstream_task_ids == {"a", "b", FINISH}


def test_a_scope_outside_a_dag_is_rejected() -> None:
    with pytest.raises(AirflowException, match="inside a DAG"):
        LaminFlow().__enter__()


def test_reserved_arguments_cannot_be_passed() -> None:
    with pytest.raises(TypeError, match="sets lamin_scope, task_id itself"):
        LaminFlow(task_id="x", lamin_scope="y")


def test_an_exception_resets_the_scope_and_wires_nothing() -> None:
    def failing_scope() -> None:
        with LaminFlow():
            venv("a")()
            raise RuntimeError("boom")

    with DAG("d", schedule=None) as dag:
        with pytest.raises(RuntimeError, match="boom"):
            failing_scope()

        assert set(dag.task_ids) == {"a"}  # not wired, and no lifecycle tasks
        assert dag.get_task("a").lamin_scope is None
        with LaminFlow():  # the failed scope left no state behind
            venv("b")()

    assert dag.get_task("b").lamin_scope == ""
    assert dag.get_task(INIT).downstream_task_ids == {"b", FINISH}


def test_scope_operators_get_the_scope_arguments_and_nothing_from_the_steps() -> None:
    with (
        DAG("d", schedule=None, default_args={"lamin_instance": "dag/default"}) as dag,
        LaminFlow(
            lamindb_version="2.11.0", lamin_conn_id=None, python_version="3.11", requirements=["pandas"]
        ),
    ):
        venv("a", lamin_instance="owner/step", python_version="3.12", lamindb_version="2.11.1")()

    for task_id, cls in ((INIT, LaminFlowInitOperator), (FINISH, LaminFlowFinishOperator)):
        op = dag.get_task(task_id)
        assert type(op) is cls
        assert op.lamindb_version == "2.11.0"
        assert op.lamin_conn_id is None
        assert op.python_version == "3.11"
        assert op.requirements == ["pandas"]
        assert op.lamin_instance == "dag/default"  # DAG default_args, not the step's setting
    assert dag.get_task("a").lamin_instance == "owner/step"
    assert dag.get_task("a").python_version == "3.12"


def test_scope_operators_are_templated_for_the_scope_and_members() -> None:
    assert {"lamin_scope"} <= set(LaminFlowInitOperator.template_fields)
    assert {"lamin_scope", "lamin_members"} <= set(LaminFlowFinishOperator.template_fields)
    assert "lamin_scope" in type(task.lamin_virtualenv(noop)(noop).operator).template_fields


def test_scope_identity_survives_serialization_and_unmapping() -> None:
    with DAG("d", schedule=None) as dag:
        with LaminFlow():
            venv("plain_step")()
            venv("m").expand(x=[1, 2])
        with LaminFlow("enrich"):
            task.lamin_virtualenv(pair, task_id="n").partial(x=1).expand(y=[1])
        venv("alone")()
        venv("alone_mapped").expand(x=[1])

    restored = DagSerialization.deserialize_dag(DagSerialization.serialize_dag(dag))

    assert restored.get_task("plain_step").lamin_scope == ""
    assert restored.get_task("m").partial_kwargs["lamin_scope"] == ""
    assert restored.get_task("n").partial_kwargs["lamin_scope"] == "enrich"
    assert restored.get_task(FINISH).lamin_members == ["plain_step", "m"]
    assert restored.get_task("lamin_flow_init_enrich").lamin_scope == "enrich"
    assert getattr(restored.get_task("alone"), "lamin_scope", None) is None
    assert "lamin_scope" not in restored.get_task("alone_mapped").partial_kwargs

    # what the task runner does on the worker: unmap with the scope in the partial kwargs
    before = set(dag.task_ids)
    unmapped = dag.get_task("m").unmap({"op_kwargs": {"x": 1}})
    assert unmapped.lamin_scope == ""
    assert dag.get_task("n").unmap({"op_kwargs": {"x": 1, "y": 1}}).lamin_scope == "enrich"
    assert dag.get_task("alone_mapped").unmap({"op_kwargs": {"x": 1}}).lamin_scope is None
    assert set(dag.task_ids) == before  # unmapping adds no lifecycle tasks


def test_flow_operators_without_a_scope_use_the_default_ids() -> None:
    init, finish = LaminFlowInitOperator(), LaminFlowFinishOperator()
    assert (init.task_id, finish.task_id) == (INIT, FINISH)
    scoped = LaminFlowInitOperator(lamin_scope="enrich")
    assert scoped.task_id == "lamin_flow_init_enrich"
    assert LaminFlowFinishOperator(lamin_scope="enrich").task_id == "lamin_flow_finish_enrich"
    assert LaminFlowInitOperator(task_id="mine", lamin_scope="enrich").task_id == "mine"


def dag_task_operator():
    with DAG("tmp", schedule=None) as tmp:
        task.lamin_virtualenv(noop, task_id="t")()
    return tmp.get_task("t")


def test_auto_flow_is_rejected_with_a_migration_hint() -> None:
    with pytest.raises(TypeError, match=r"auto_flow was removed.*with LaminFlow\(\)"):
        task.lamin_virtualenv(auto_flow=True)
    with pytest.raises(TypeError, match=r"auto_flow was removed"):
        task.lamin_virtualenv(auto_flow=False)
    step = dag_task_operator()
    with pytest.raises(TypeError, match=r"auto_flow was removed"):
        type(step)(task_id="b", python_callable=noop, auto_flow=True)


def test_auto_flow_is_rejected_for_pod_steps() -> None:
    pytest.importorskip("airflow.providers.cncf.kubernetes")
    with pytest.raises(TypeError, match=r"auto_flow was removed"):
        task.lamin_kubernetes(image="python:3.12", auto_flow=True)


def test_partial_and_override_stay_standard_task_decorators() -> None:
    from airflow.sdk.bases.decorator import _TaskDecorator

    decorated = task.lamin_virtualenv(noop)
    assert type(decorated) is _TaskDecorator
    assert type(decorated.partial(x=1)) is _TaskDecorator
    assert type(decorated.override(task_id="other")) is _TaskDecorator
    with pytest.raises(ImportError):
        __import__("airflow.providers.lamin.decorators.base")
