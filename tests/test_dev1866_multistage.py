"""DEV-1866 — per-stage population inference, end to end through engine.execute.

Design §1: inference runs for the main query and each named stage independently,
before bundle construction. A non-final stage may omit source_model and be
inferred; a stage whose dims anchor at a SIBLING stage's name is inferred over that stage.
"""

from __future__ import annotations

from slayer.core.query import SlayerQuery

from tests._dev1866_fixtures import make_chain_exec_engine


async def test_nonfinal_stage_inferred_independently() -> None:
    """A named non-final stage omits source_model and is inferred (→ customers),
    then feeds the root — the whole DAG executes."""
    async for engine in make_chain_exec_engine("sqlite"):
        s1 = SlayerQuery.model_validate({
            "name": "s1",
            "dimensions": ["customers.region"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
        })
        root = SlayerQuery.model_validate({
            "population": "s1",
            "metrics": [{"metric": "sum(s1.rev)", "alias": "total"}],
        })
        resp = await engine.execute([s1, root])
        assert resp.data  # executed end to end ⇒ s1's population was inferred
        # No break: the loop's next step resumes the generator so its finally (aclose + tempdir) runs at test scope.


async def test_sibling_anchored_stage_is_inferred_via_execute() -> None:
    """The final stage omits ``population`` and anchors a dimension at sibling ``s1``: it reads the stage."""
    async for engine in make_chain_exec_engine("sqlite"):
        s1 = SlayerQuery.model_validate({
            "name": "s1",
            "population": "orders",
            "dimensions": ["orders.status"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
        })
        root = SlayerQuery.model_validate({"dimensions": ["s1.status"]})
        inferred = await engine.execute([s1, root])
        named = await engine.execute([s1, root.model_copy(update={"population": "s1"})])
        assert (inferred.population, inferred.population_inferred) == ("s1", True)
        assert inferred.data == named.data != []
