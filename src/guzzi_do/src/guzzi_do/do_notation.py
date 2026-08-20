from __future__ import annotations

import ast
from collections.abc import Generator
from dataclasses import dataclass
from functools import wraps
import inspect
import textwrap
from typing import Callable
import warnings


@dataclass
class _Instructions:
    instr: list[ast.stmt]


@dataclass
class _Returned(_Instructions): ...


class do:
    # def __new__(cls, *args, **kwargs):
    #     # Support @do without parentheses
    #     if len(args) == 1 and callable(args[0]) and not kwargs:
    #         return cls()(args[0])
    #     return super().__new__(cls)

    def __init__(
        self,
        print_code: bool = False,
    ):
        self.print_code = print_code

    def __call__[**P, U, V](
        self,
        func: Callable[P, Generator[U, None, V]] | Callable[P, V],
    ) -> Callable[P, V]:
        if not inspect.isgeneratorfunction(func):
            return func

        try:
            func_source = textwrap.dedent(inspect.getsource(func))
        except OSError as e:
            raise OSError(
                f"Could not retrieve source code for function '{func.__name__}'. "
                "This can happen if the function is defined in a REPL or dynamically."
            ) from e

        func_ast = ast.parse(func_source).body[0]
        func_name = func_ast.name

        # Adjust the line number in the AST to align with the original AST structure
        func_source_lines = func_source.splitlines()
        def_line_index = 0
        for i, line in enumerate(func_source_lines):
            stripped = line.strip()
            if stripped.startswith("def ") or stripped.startswith("async def "):
                def_line_index = i
                break

        orig_def_lineno = func.__code__.co_firstlineno
        try:
            with open(func.__code__.co_filename, "r", encoding="utf-8") as f:
                file_lines = f.readlines()
            for offset in (0, 1, 2, 3, 4, -1, -2, -3, -4):
                idx = func.__code__.co_firstlineno - 1 + offset
                if 0 <= idx < len(file_lines):
                    line = file_lines[idx].strip()
                    if line.startswith("def ") or line.startswith("async def "):
                        orig_def_lineno = idx + 1
                        break
        except Exception:
            pass

        func_lineno = orig_def_lineno - (def_line_index + 1)
        ast.increment_lineno(func_ast, func_lineno)

        # # Rewrite while loops first
        # rewritten_body, _ = _rewrite_statement_list(func_ast.body, 0)
        # func_ast.body = rewritten_body

        def rewrite_statement_list(
            current_scope_instr: list,
            outer_scope_instr: list | None = None,
            nesting_index: int = 0,
        ) -> _Instructions:
            """Recursively rewrite a sequence of AST statements into do-notation.

            This function is the core of the AST transformation. It traverses a list
            of statements, replacing every ``yield`` or ``yield from`` expression with
            a continuation-passing representation using nested helper functions and
            ``flat_map`` calls.

            Parameters
            ----------
            current_scope_instr
                Statements belonging to the current statement block (e.g., the body of
                the if statement)

            outer_scope_instr
                Statements that should execute after the current block completes. These
                are appended when recursively rewriting nested control-flow blocks (e.g.,
                the remaining code after the if statement)

            nesting_index
                Depth of continuation nesting. This value is used solely to generate
                unique helper function and temporary variable names.

            Returns
            -------
            _Instructions
                Container holding the rewritten AST statements.

            _Returned
                A specialized subclass indicating that every execution path of the
                rewritten block terminates (via ``return`` or ``raise``). This allows
                enclosing recursive calls to stop processing subsequent statements.
            """
            if outer_scope_instr is None:
                outer_scope_instr = []

            n_body = []

            def _case_yield(
                yield_value, lineno, arg_name="_", n_body=n_body, assign_instr=None
            ):
                if assign_instr is None:
                    assign_instr = []
                if (
                    len(outer_scope_instr) == 0
                    and instr_index == len(current_scope_instr) - 1
                ):
                    return_value = ast.Return(
                        value=yield_value,
                        lineno=lineno,  # lineno of `yield from` instruction
                        col_offset=0,
                    )
                    return _Returned(n_body + [return_value])

                # collect all subsequent instructions and put them inside a local function
                # called '_donotation_flatmap_func_[index]'
                n_current_scope_instr = (
                    current_scope_instr[instr_index + 1 :] + outer_scope_instr
                )
                func_body = rewrite_statement_list(
                    current_scope_instr=n_current_scope_instr,
                    nesting_index=nesting_index + 1,
                ).instr
                nested_func_name = f"_donotation_flatmap_func_{nesting_index}"

                n_body.append(
                    ast.FunctionDef(
                        name=nested_func_name,
                        args=ast.arguments(
                            posonlyargs=[],
                            args=[
                                ast.arg(
                                    arg=arg_name,
                                    lineno=lineno,
                                    col_offset=0,
                                    end_lineno=lineno,
                                    end_col_offset=0,
                                )
                            ],
                            kwonlyargs=[],
                            kw_defaults=[],
                            defaults=[],
                        ),
                        body=assign_instr + func_body,
                        decorator_list=[],
                        type_params=[],
                        lineno=lineno,
                        col_offset=0,
                        end_lineno=lineno,
                        end_col_offset=0,
                    )
                )

                # call the flat_map method with the '_donotation_flatmap_func_[index]' function as an argument
                flat_map_ast = ast.Call(
                    func=ast.Attribute(
                        value=yield_value,
                        attr="flat_map",
                        ctx=ast.Load(),
                        lineno=lineno,
                        col_offset=0,
                        end_lineno=lineno,
                        end_col_offset=0,
                    ),
                    args=[
                        ast.Name(
                            id=nested_func_name,
                            ctx=ast.Load(),
                            lineno=lineno,
                            col_offset=0,
                            end_lineno=lineno,
                            end_col_offset=0,
                        ),
                    ],
                    keywords=[],
                    lineno=lineno,
                    col_offset=0,
                    end_lineno=lineno,
                    end_col_offset=0,
                )

                return_flat_map_call = ast.Return(
                    value=flat_map_ast,
                    lineno=lineno,  # lineno of `yield from` instruction
                    col_offset=0,
                    end_lineno=lineno,
                    end_col_offset=0,
                )
                return _Returned(n_body + [return_flat_map_call])

            for instr_index, instr in enumerate(current_scope_instr):
                match instr:
                    case ast.Expr(
                        value=ast.Yield(value=yield_value, lineno=lineno)
                        | ast.YieldFrom(value=yield_value, lineno=lineno)
                    ):
                        return _case_yield(yield_value, lineno)

                    case ast.Assign(
                        targets=[ast.Name(arg_name), *_],
                        value=ast.Yield(value=yield_value)
                        | ast.YieldFrom(value=yield_value),
                        lineno=lineno,
                    ):
                        return _case_yield(yield_value, lineno, arg_name)

                    case ast.Assign(
                        targets=targets,
                        value=ast.Yield(value=yield_value)
                        | ast.YieldFrom(value=yield_value),
                        lineno=lineno,
                    ):
                        arg_name = f"_donotation_arg_name_{nesting_index}"
                        assign_instr = ast.Assign(
                            targets=targets,
                            value=ast.Name(
                                arg_name,
                                lineno=0,
                                col_offset=0,
                                ctx=ast.Load(),
                            ),
                        )
                        ast.copy_location(assign_instr, instr)

                        return _case_yield(
                            yield_value,
                            lineno,
                            f"_donotation_arg_name_{nesting_index}",
                            assign_instr=[assign_instr],
                        )

                    case ast.If(test, body, orelse):
                        n_outer_scope_instr = (
                            current_scope_instr[instr_index + 1 :] + outer_scope_instr
                        )

                        body_instr = rewrite_statement_list(
                            current_scope_instr=body,
                            outer_scope_instr=n_outer_scope_instr,
                            nesting_index=nesting_index,
                        )
                        orelse_instr = rewrite_statement_list(
                            current_scope_instr=orelse,
                            outer_scope_instr=n_outer_scope_instr,
                            nesting_index=nesting_index,
                        )

                        n_instr = ast.If(
                            test=test,
                            body=body_instr.instr,
                            orelse=orelse_instr.instr,
                        )
                        ast.copy_location(n_instr, instr)
                        n_body.append(n_instr)

                        match (body_instr, orelse_instr):
                            case (_Returned(), _Returned()):
                                return _Returned(instr=n_body)

                    case ast.Match(subject=subject, cases=cases):
                        n_outer_scope_instr = (
                            current_scope_instr[instr_index + 1 :] + outer_scope_instr
                        )

                        all_returned = [True]

                        def gen_cases():
                            for case in cases:
                                match case:
                                    case ast.match_case(
                                        pattern=pattern, guard=guard, body=body
                                    ):
                                        match_instr = rewrite_statement_list(
                                            current_scope_instr=body,
                                            outer_scope_instr=n_outer_scope_instr,
                                            nesting_index=nesting_index,
                                        )

                                        if not isinstance(match_instr, _Returned):
                                            all_returned[0] = False

                                        n_case = ast.match_case(
                                            pattern=pattern,
                                            guard=guard,
                                            body=match_instr.instr,
                                        )
                                        ast.copy_location(n_case, case)
                                        yield n_case

                        n_instr = ast.Match(subject=subject, cases=list(gen_cases()))
                        ast.copy_location(n_instr, instr)
                        n_body.append(n_instr)

                        if all_returned[0]:
                            return _Returned(instr=n_body)

                    case ast.For():
                        warnings.warn(
                            (
                                f"Do not use for loops directly within the `do`-decorated generator function '{func.__name__}'. "
                                "Instead, encapsulate the for loop inside a separate function."
                            ),
                            UserWarning,
                            stacklevel=2,
                        )
                        n_body.append(instr)

                    case ast.While():
                        warnings.warn(
                            (
                                f"Do not use while loops directly within the `do`-decorated generator function '{func.__name__}'. "
                                "Instead, encapsulate the while loop inside a separate function."
                            ),
                            UserWarning,
                            stacklevel=2,
                        )
                        n_body.append(instr)

                    case ast.Return() | ast.Raise():
                        n_body.append(instr)
                        return _Returned(instr=n_body)

                    case _:
                        n_body.append(instr)

            if len(outer_scope_instr) == 0:
                raise ValueError(
                    (
                        f"No return statement was found when traversing the AST of function '{func.__name__}'. "
                        "Ensure the function either returns an object that implements a `flat_map` method "
                        "or uses a yield operation as its final instruction."
                    )
                )

            return _Instructions(n_body)

        body = rewrite_statement_list(func_ast.body).instr

        dec_func_ast = ast.FunctionDef(
            name=func_name,
            args=func_ast.args,
            body=body,
            decorator_list=[],  # ignore decorators
            type_params=func_ast.type_params,
        )
        ast.copy_location(dec_func_ast, func_ast)

        module = ast.Module(
            body=[dec_func_ast],
            type_ignores=[],
        )
        ast.fix_missing_locations(module)

        if self.print_code:
            print(ast.unparse(module))

        source_file = inspect.getsourcefile(func) or "<do-notation>"
        code = compile(
            module,
            filename=source_file,
            mode="exec",
        )

        frame = inspect.currentframe()
        locals_dict = (
            frame.f_back.f_locals
            if frame is not None and frame.f_back is not None
            else {}
        )

        if locals_dict is func.__globals__:
            globals_dict = func.__globals__
        else:
            globals_dict = func.__globals__ | locals_dict

        exec(code, globals_dict)
        dec_func = globals_dict[func_name]

        if inspect.isgeneratorfunction(dec_func):
            raise TypeError(
                f'Unsupported yielding detected in the body of the function "{func_name}" yields not supported. '
                "Yielding operations are only allowed within if-else statements."
            )

        if globals_dict is not func.__globals__:
            locals_keys = set(locals_dict.keys())

            @wraps(func)
            def wrapper(*args, **kwargs):
                globals_dict.update(
                    {k: v for k, v in func.__globals__.items() if k not in locals_keys}
                )
                return dec_func(*args, **kwargs)

            return wrapper

        return wraps(func)(dec_func)
