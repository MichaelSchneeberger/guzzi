from guzzi_do import do
import guzzi_single as gs


@do()
def gen_error():
    _ = yield from gs.from_value("hello 1")
    _ = yield from gs.from_value("hello 2")
    raise Exception("velo exception")


source = gen_error()

if __name__ == "__main__":
    result = gs.run(source)
    print(result)


# source = init_from_value("hello", stacks=tuple())
# result = run(source)

# def func2(_):
#     raise Exception("velo exception")
#
# def func1(_):
#     return init_flat_map(gs.from_value("hello"), func2)
#
# source = init_flat_map(gs.from_value("hello"), func1)
