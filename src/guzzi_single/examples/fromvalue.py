from guzzi_do import do

# from guzzi_single.single_tree.sources.fromvalue import init_from_value
# from guzzi_single.single_tree.run import run
from guzzi_lambdatrace import init_empty_lambda_stack
import guzzi_single as gs
from guzzi_single.single_tree.operators.flat_map import init_flat_map

# source = init_from_value("hello", stacks=tuple())
# result = run(source)

# def func2(_):
#     raise Exception("velo exception")
#
# def func1(_):
#     return init_flat_map(gs.from_value("hello"), func2)
#
# source = init_flat_map(gs.from_value("hello"), func1)

@do()
def gen_error():
    _ = yield from gs.from_value("hello 1")
    _ = yield from gs.from_value("hello 2")
    raise Exception("velo exception")

source = gen_error()

if __name__ == "__main__":
    result = gs.run(source)
    print(result)
