import guzzi_lambdatrace as gl
from guzzi_lambdatrace.typing import LambdaTrace

def capture_lambda_trace(
    stack: LambdaTrace,

):
    return gl.capture_lambda_stack(
        stack=stack,
    )

