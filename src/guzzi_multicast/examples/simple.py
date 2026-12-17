import guzzi_flowable as gf
import guzzi_multicast as gm


source = gm.empty().map(lambda _: gf.from_value(4))
result = gm.run(source)
print(result)
