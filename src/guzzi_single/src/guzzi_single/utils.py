import guzzi_lambdatrace as gl
from guzzi_lambdatrace.typing import LambdaStackSummary

def capture_lambda_trace(
    stack: LambdaStackSummary,

):
    return gl.capture_lambda_stack(
        stack=stack,
    )

