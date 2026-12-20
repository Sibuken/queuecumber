"""Choose cuts that minimize the unused length of one steel bar."""

from examples.application import app
from queuecumber import WorkflowContext

BAR_MM = 12_000


def best_fit(lengths: list[int], capacity: int) -> list[int]:
    """Solve a bounded subset sum. Lengths include the saw allowance."""
    if not 0 < capacity <= BAR_MM or len(lengths) > 100 or any(n <= 0 for n in lengths):
        raise ValueError("Expected up to 100 positive lengths and one bar")
    # Each reachable total records the last piece used to reach it.
    last = [0] * (capacity + 1)
    for length in lengths:
        # Descending order prevents using the same request twice.
        for total in range(capacity, length - 1, -1):
            if not last[total] and (total == length or last[total - length]):
                last[total] = length
    remaining = max((i for i, piece in enumerate(last) if piece), default=0)
    cuts = []
    while remaining:
        piece = last[remaining]
        cuts.append(piece)
        remaining -= piece
    return cuts[::-1]


@app.activity(name="mill.optimize.v1", pool="isolated", idempotent=True)
def optimize(lengths: list[int]) -> list[int]:
    return best_fit(lengths, BAR_MM)


@app.workflow(name="mill.plan.v1")
async def plan(ctx: WorkflowContext, lengths: list[int]) -> list[int]:
    return await optimize(lengths)
