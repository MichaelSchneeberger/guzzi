from collections.abc import Generator

from guzzi_do import do
import guzzi_flowable as gf
from guzzi_flowable.flowable.flowable import DefaultTypedFlowable, Flowable
from guzzi_multicast.shared_context.shared_context import SharedContext
from guzzi_multicast.shared_context.state import SharedContextState
from guzzi_lambdatrace.typing import LambdaTraceError


@do()
def create_shared_context() -> Generator[None, None, SharedContext[DefaultTypedFlowable[int, LambdaTraceError]]]:
    shared = yield from gf.share(gf.from_iterable(range(3)))
    zipped = gf.zip([shared, shared])
    return gf.shared_context(zipped)


source = create_shared_context()

state, flowable = source.apply(SharedContextState(count=0))

result = gf.run(flowable)
print(result)


