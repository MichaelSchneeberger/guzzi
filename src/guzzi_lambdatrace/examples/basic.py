import sys
import os
import traceback
import guzzi_lambdatrace as gl


print(os.path.dirname(gl.__file__))

def f1():
    def f2():
        return (gl.capture_stack_summary(),)

    return f2()
stacks = f1()

def f3():
    try:
        raise Exception("f1f2")

    except Exception as exception:

        n_stacks = stacks
        # n_stacks = stacks + (gl.capture_stack_summary(name='f1f2'),)
        # n_stacks = stacks + (gl.capture_lambda_stack(),)

        tb = gl.format_lambda_traceback(
            name='f1f2',
            exception=exception,
            lambda_stack=n_stacks,
        )
        # Explicitly grab the exception type, value, and the current traceback frame
        # tb = traceback.format_exception(type(exception), exception, sys._getframe())
        print(tb)

f3()

