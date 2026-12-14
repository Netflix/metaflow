import inspect
import ast
import re

from itertools import chain
from types import FunctionType, MethodType


from .util import to_pod


def deindent_docstring(doc):
    if doc:
        # Find the indent to remove from the docstring. We consider the following possibilities:
        # Option 1:
        #  """This is the first line
        #    This is the second line
        #  """
        # Option 2:
        #  """
        # This is the first line
        # This is the second line
        # """
        # Option 3:
        #  """
        #     This is the first line
        #     This is the second line
        #  """
        #
        # In all cases, we can find the indent to remove by doing the following:
        #  - Check the first non-empty line, if it has an indent, use that as the base indent
        #  - If it does not have an indent and there is a second line, check the indent of the
        #    second line and use that
        saw_first_line = False
        matched_indent = None
        for line in doc.splitlines():
            if line:
                matched_indent = re.match("[\t ]+", line)
                if matched_indent is not None or saw_first_line:
                    break
                saw_first_line = True
        if matched_indent:
            return re.sub(r"\n" + matched_indent.group(), "\n", doc).strip()
        else:
            return doc
    else:
        return ""


def _ast_literal_value(node):
    """Extract the literal value from the `.value` of an `ast.keyword`.

    `node` is the value node of a keyword argument (e.g. the node for
    `"items"` in `foreach="items"`), so unwrapping is two levels:
        ast.keyword(arg="foreach", value=ast.Constant(value="items"))
                                          ^node           ^node.value

    ast.Str (and the .s alias on ast.Constant) was deprecated in Python 3.8
    and removed in 3.14; ast.Constant.value holds the literal value on all
    supported versions. Returns None for non-literal nodes (e.g. ast.Name).
    """
    if hasattr(ast, "Str") and isinstance(node, ast.Str):
        return node.s
    if isinstance(node, ast.Constant):
        return node.value
    return None


# ---------------------------------------------------------------------------
# Note on "sourceless" DAGNodes (used by FunctionSpec)
# ---------------------------------------------------------------------------
# FunctionSpec is an upcoming FlowSpec-like construct, currently shipped as an
# out-of-tree extension, that represents a single-computation spec (one
# `@step(start=True, end=True)` method synthesized by a metaclass). Because
# the synthetic step is built dynamically (typically via compile()+exec()),
# `inspect.getsourcelines()` on the resulting function fails and we cannot
# feed it to ast.parse().
#
# To support FunctionSpec without pulling it into core, DAGNode accepts
# optional `name` and `num_args` kwargs and tolerates `func_ast=None`:
# callers that have an AST (the common @step path) use the AST branch;
# callers that don't (FunctionSpec-style synthesized single steps) supply
# the attributes directly. This is safe for single-step flows because they
# have no `self.next()` transitions to analyze.
#
# `FunctionSpecMeta` sets `_function_spec_step_name` on the generated class
# so step decorators applied at the class level (e.g. `@retry`) can find the
# synthetic step. See also `_create_sourceless_single_step_node` below and
# `_base_step_decorator` in decorators.py.
#
# These hooks may become unnecessary if FunctionSpec is folded into core;
# they are intentionally minimal and narrowly scoped for now.
# ---------------------------------------------------------------------------


class DAGNode(object):
    def __init__(
        self,
        func_ast,
        decos,
        wrappers,
        config_decorators,
        doc,
        source_file,
        lineno,
        is_start_step=False,
        is_end_step=False,
        node_info=None,
        name=None,
        num_args=None,
    ):
        # `name` and `num_args` are optional fallbacks used when `func_ast`
        # is None (e.g. for FunctionSpec-synthesized steps — see the module
        # comment above). The normal @step path always passes a `func_ast`
        # and both values are derived from it.
        if func_ast is None and name is None:
            raise ValueError("name is required when func_ast is None")

        # Prefer explicit `name` (the attribute name under which the step was
        # discovered) over the AST-derived `def` name. This matters when a
        # metaclass renames a function via __name__ — the attribute name is
        # what getattr(cls, node.name) later looks up in FlowSpec._init_graph.
        self.name = name if name is not None else func_ast.name
        self.source_file = source_file
        # lineno is the start line of decorators in source_file
        # func_ast.lineno is lines from decorators start to def of function
        if func_ast is not None:
            self.func_lineno = lineno + func_ast.lineno - 1
        else:
            self.func_lineno = lineno
        self.decorators = decos
        self.wrappers = wrappers
        self.config_decorators = config_decorators
        self.doc = deindent_docstring(doc)
        self.parallel_step = any(getattr(deco, "IS_PARALLEL", False) for deco in decos)
        # Explicit start/end annotations from @step(start=True) / @step(end=True)
        self.is_start_step = is_start_step
        self.is_end_step = is_end_step
        # Generic metadata dict for extensions to attach extra info to this node.
        # Serialized to _graph_info via to_pod; live references accessible via flow._graph.
        self.node_info = node_info or {}

        # these attributes are populated by _parse
        self.tail_next_lineno = 0
        self.type = None
        self.out_funcs = []
        self.has_tail_next = False
        self.invalid_tail_next = False
        # num_args: derived from the AST by _parse() in the normal @step path;
        # passed in explicitly by callers that synthesize a step without an AST
        # (see module comment above).
        self.num_args = 0 if num_args is None else num_args
        self.switch_cases = {}
        self.condition = None
        self.foreach_param = None
        self.num_parallel = 0
        self.parallel_foreach = False
        self.assigned_attrs = {}
        if func_ast is not None:
            self._parse(func_ast, lineno)

        # these attributes are populated by _traverse_graph
        self.in_funcs = set()
        self.split_parents = []
        self.split_branches = []
        self.matching_join = None
        # these attributes are populated by _postprocess
        self.is_inside_foreach = False

    def _expr_str(self, expr):
        return "%s.%s" % (expr.value.id, expr.attr)

    def _parse_switch_dict(self, dict_node):
        switch_cases = {}

        if isinstance(dict_node, ast.Dict):
            for key, value in zip(dict_node.keys, dict_node.values):
                case_key = None

                # handle string literals
                if hasattr(ast, "Str") and isinstance(key, ast.Str):
                    case_key = key.s
                elif isinstance(key, ast.Constant):
                    case_key = key.value
                elif isinstance(key, ast.Attribute):
                    if isinstance(key.value, ast.Attribute) and isinstance(
                        key.value.value, ast.Name
                    ):
                        # This handles self.config.some_key
                        if key.value.value.id == "self":
                            config_var = key.value.attr
                            config_key = key.attr
                            case_key = f"config:{config_var}.{config_key}"
                        else:
                            return None
                    else:
                        return None

                # handle variables or other dynamic expressions - not allowed
                elif isinstance(key, ast.Name):
                    return None
                else:
                    # can't statically analyze this key
                    return None

                if case_key is None:
                    return None

                # extract the step name from the value
                if isinstance(value, ast.Attribute) and isinstance(
                    value.value, ast.Name
                ):
                    if value.value.id == "self":
                        step_name = value.attr
                        switch_cases[case_key] = step_name
                    else:
                        return None
                else:
                    return None

        return switch_cases if switch_cases else None

    def _collect_self_assignments(self, func_ast, base_lineno):
        """Return a mapping of ``self.<attr>`` names assigned in *func_ast* to
        the first source line number where each assignment occurs.

        Nested functions and classes are skipped because their ``self`` refers
        to a different scope, and statements inside a ``try`` block whose
        ``except`` handlers catch ``AttributeError`` are skipped so explicit
        runtime mutability checks are not rejected statically.
        """
        pos_args = list(getattr(func_ast.args, "posonlyargs", ())) + list(
            func_ast.args.args
        )
        if not pos_args:
            return {}
        self_name = pos_args[0].arg

        def _extract_target_attrs(target):
            if isinstance(target, ast.Attribute):
                if isinstance(target.value, ast.Name) and target.value.id == self_name:
                    yield target.attr, base_lineno + target.lineno - 1
            elif isinstance(target, (ast.Tuple, ast.List)):
                for elt in target.elts:
                    for item in _extract_target_attrs(elt):
                        yield item
            elif isinstance(target, ast.Starred):
                for item in _extract_target_attrs(target.value):
                    yield item

        def _is_attr_error_type(expr):
            if isinstance(expr, ast.Name):
                return expr.id in ("AttributeError", "Exception", "BaseException")
            if isinstance(expr, ast.Attribute):
                return (
                    isinstance(expr.value, ast.Name)
                    and expr.value.id == "builtins"
                    and expr.attr in ("AttributeError", "Exception", "BaseException")
                )
            if isinstance(expr, ast.Tuple):
                return any(_is_attr_error_type(elt) for elt in expr.elts)
            return False

        def _catches_attr_error(handler):
            if handler.type is None:
                return True
            return _is_attr_error_type(handler.type)

        def _record_comp_target(target, guarded, shadowed):
            if isinstance(target, ast.Attribute):
                if (
                    not shadowed
                    and not guarded
                    and isinstance(target.value, ast.Name)
                    and target.value.id == self_name
                ):
                    assigned.setdefault(target.attr, base_lineno + target.lineno - 1)
                return shadowed
            if isinstance(target, ast.Name):
                return shadowed or target.id == self_name
            if isinstance(target, (ast.Tuple, ast.List)):
                for elt in target.elts:
                    shadowed = _record_comp_target(elt, guarded, shadowed)
                return shadowed
            if isinstance(target, ast.Starred):
                return _record_comp_target(target.value, guarded, shadowed)
            return shadowed

        try_types = (ast.Try, ast.TryStar) if hasattr(ast, "TryStar") else (ast.Try,)
        comp_types = (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)
        assigned = {}

        def _record(target):
            for attr, line_no in _extract_target_attrs(target):
                assigned.setdefault(attr, line_no)

        def _visit(node, guarded=False, shadowed=False):
            if shadowed or isinstance(
                node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
            ):
                return
            if isinstance(node, ast.Lambda):
                for default in (
                    *node.args.defaults,
                    *(d for d in node.args.kw_defaults if d is not None),
                ):
                    _visit(default, guarded, shadowed=shadowed)
                lambda_args = [
                    *(a.arg for a in getattr(node.args, "posonlyargs", ())),
                    *(a.arg for a in node.args.args),
                    *(a.arg for a in node.args.kwonlyargs),
                ]
                if node.args.vararg is not None:
                    lambda_args.append(node.args.vararg.arg)
                if node.args.kwarg is not None:
                    lambda_args.append(node.args.kwarg.arg)
                _visit(
                    node.body,
                    guarded,
                    shadowed=shadowed or (self_name in lambda_args),
                )
                return
            if isinstance(node, comp_types):
                comp_shadowed = False
                for gen in node.generators:
                    _visit(gen.iter, guarded, shadowed=comp_shadowed)
                    comp_shadowed = _record_comp_target(
                        gen.target, guarded, comp_shadowed
                    )
                    for cond in gen.ifs:
                        _visit(cond, guarded, shadowed=comp_shadowed)
                for field_name in ("elt", "key", "value"):
                    sub = getattr(node, field_name, None)
                    if sub is not None:
                        _visit(sub, guarded, shadowed=comp_shadowed)
                return
            if isinstance(node, try_types):
                body_guarded = guarded or any(
                    _catches_attr_error(h) for h in node.handlers
                )
                for stmt in node.body:
                    _visit(stmt, body_guarded)
                for h in node.handlers:
                    for stmt in h.body:
                        _visit(stmt, guarded)
                for stmt in node.orelse:
                    _visit(stmt, guarded)
                for stmt in node.finalbody:
                    _visit(stmt, guarded)
                return
            if not guarded:
                if isinstance(node, ast.Assign):
                    for target in node.targets:
                        _record(target)
                elif isinstance(node, ast.AugAssign):
                    _record(node.target)
                elif isinstance(node, ast.AnnAssign) and node.value is not None:
                    _record(node.target)
                elif isinstance(node, (ast.For, ast.AsyncFor)):
                    _record(node.target)
                elif isinstance(node, (ast.With, ast.AsyncWith)):
                    for item in node.items:
                        if item.optional_vars is not None:
                            _record(item.optional_vars)
                elif isinstance(node, ast.Delete):
                    for target in node.targets:
                        _record(target)
            for child in ast.iter_child_nodes(node):
                _visit(child, guarded)

        for stmt in func_ast.body:
            _visit(stmt, guarded=False)
        return assigned

    def _parse(self, func_ast, lineno):
        self.num_args = len(func_ast.args.args)
        self.assigned_attrs = self._collect_self_assignments(func_ast, lineno)
        tail = func_ast.body[-1]

        # Note: type assignment for start/end steps is handled by
        # FlowGraph._identify_start_end() based on graph structure,
        # not by name.

        # ensure that the tail an expression
        if not isinstance(tail, ast.Expr):
            return

        # determine the type of self.next transition
        try:
            if not self._expr_str(tail.value.func) == "self.next":
                return

            self.has_tail_next = True
            self.invalid_tail_next = True
            self.tail_next_lineno = lineno + tail.lineno - 1

            # Check if first argument is a dictionary (switch case)
            if (
                len(tail.value.args) == 1
                and isinstance(tail.value.args[0], ast.Dict)
                and any(k.arg == "condition" for k in tail.value.keywords)
            ):
                # This is a switch statement
                switch_cases = self._parse_switch_dict(tail.value.args[0])
                condition_name = None

                # Get condition parameter
                for keyword in tail.value.keywords:
                    if keyword.arg == "condition":
                        value = _ast_literal_value(keyword.value)
                        if isinstance(value, str):
                            condition_name = value
                        break

                if switch_cases and condition_name:
                    self.type = "split-switch"
                    self.condition = condition_name
                    self.switch_cases = switch_cases
                    self.out_funcs = list(switch_cases.values())
                    self.invalid_tail_next = False
                    return

            else:
                self.out_funcs = [e.attr for e in tail.value.args]

            keywords = dict(
                (k.arg, _ast_literal_value(k.value)) for k in tail.value.keywords
            )
            if len(keywords) == 1:
                if "foreach" in keywords:
                    # TYPE: foreach
                    self.type = "foreach"
                    if len(self.out_funcs) == 1:
                        self.foreach_param = keywords["foreach"]
                        self.invalid_tail_next = False
                elif "num_parallel" in keywords:
                    self.type = "foreach"
                    self.parallel_foreach = True
                    if len(self.out_funcs) == 1:
                        self.num_parallel = keywords["num_parallel"]
                        self.invalid_tail_next = False
            elif len(keywords) == 0:
                if len(self.out_funcs) > 1:
                    # TYPE: split
                    self.type = "split"
                    self.invalid_tail_next = False
                elif len(self.out_funcs) == 1:
                    # TYPE: linear (or join)
                    # Note: "start" type is assigned later by
                    # FlowGraph._identify_start_end() based on structure.
                    if self.num_args > 1:
                        self.type = "join"
                    else:
                        self.type = "linear"
                    self.invalid_tail_next = False
        except AttributeError:
            return

    def __str__(self):
        return """*[{0.name} {0.type} ({0.source_file} line {0.func_lineno})]*
    in_funcs={in_funcs}
    out_funcs={out_funcs}
    split_parents={parents}
    split_branches={branches}
    matching_join={matching_join}
    is_inside_foreach={is_inside_foreach}
    decorators={decos}
    num_args={0.num_args}
    has_tail_next={0.has_tail_next} (line {0.tail_next_lineno})
    invalid_tail_next={0.invalid_tail_next}
    foreach_param={0.foreach_param}
    condition={0.condition}
    parallel_step={0.parallel_step}
    parallel_foreach={0.parallel_foreach}
    -> {out}""".format(
            self,
            matching_join=self.matching_join and "[%s]" % self.matching_join,
            is_inside_foreach=self.is_inside_foreach,
            out_funcs=", ".join("[%s]" % x for x in self.out_funcs),
            in_funcs=", ".join("[%s]" % x for x in self.in_funcs),
            parents=", ".join("[%s]" % x for x in self.split_parents),
            branches=", ".join("[%s]" % x for x in self.split_branches),
            decos=" | ".join(map(str, self.decorators)),
            out=", ".join("[%s]" % x for x in self.out_funcs),
        )


class FlowGraph(object):
    def __init__(self, flow):
        self.name = flow.__name__
        self.class_attrs, self.parameters = self._collect_class_attrs(flow)
        self.nodes = self._create_nodes(flow)
        self.doc = deindent_docstring(flow.__doc__)
        # nodes sorted in topological order.
        self.sorted_nodes = []
        self._identify_start_end()
        self._traverse_graph()
        self._postprocess()

    def _collect_class_attrs(self, flow):
        """Return ``(class_attrs, parameters)`` defined on the flow class."""
        non_params = getattr(flow, "_NON_PARAMETERS", set())
        param_names = set()
        if hasattr(flow, "_get_parameters"):
            for var, _ in flow._get_parameters():
                param_names.add(var)

        class_attrs = set()
        for var in dir(flow):
            if var[0] == "_" or var in non_params or var in param_names:
                continue
            try:
                val = getattr(flow, var)
            except Exception:
                continue
            if isinstance(val, (MethodType, FunctionType, property, type)):
                continue
            class_attrs.add(var)
        return class_attrs, param_names

    def _identify_start_end(self):
        """
        Determine the start and end steps.

        Uses explicit @step(start=True) / @step(end=True) annotations if present.
        Falls back to steps named "start" / "end" for backward compatibility.
        Sets self.start_step and self.end_step to step name strings, or None
        if the graph is malformed (validated later by lint).
        """

        def _resolve(attr, fallback_name):
            """Find the unique annotated step, or fall back to a named step."""
            annotated = [
                name for name, node in self.nodes.items() if getattr(node, attr)
            ]
            if len(annotated) == 1:
                return annotated[0]
            if len(annotated) == 0:
                return fallback_name if fallback_name in self.nodes else None
            return None  # Multiple annotated, lint will catch.

        self.start_step = _resolve("is_start_step", "start")
        self.end_step = _resolve("is_end_step", "end")

        # Single-step flow ergonomics: if the flow has exactly one step, that
        # step is implicitly both the entry and terminal node. Lets users write
        # a bare @step on the single-step case instead of requiring
        # @step(start=True, end=True). Skipped when more than one step exists,
        # so the explicit-annotation contract still holds for real DAGs.
        if len(self.nodes) == 1:
            (only_step,) = self.nodes
            self.start_step = self.end_step = only_step

        # Assign node types for graph traversal.
        # Only upgrade "linear" -> "start" for the entry point; do NOT override
        # "split", "foreach", etc. since those types are needed for
        # split/join balance checking.
        if self.start_step and self.start_step == self.end_step:
            # Single-step flow: terminal node that is also the entry point.
            self.nodes[self.start_step].type = "end"
        else:
            if self.start_step:
                node = self.nodes[self.start_step]
                if node.type in (None, "linear"):
                    node.type = "start"
            if self.end_step:
                self.nodes[self.end_step].type = "end"

    def _create_sourceless_single_step_node(
        self, name, func, is_start_step, is_end_step
    ):
        """Create a DAGNode for a dynamically-generated single-step method.

        When ``inspect.getsourcelines()`` fails (e.g. for steps synthesized
        via ``compile()`` + ``exec()`` by extension metaclasses like
        ``FunctionSpecMeta``), this method builds a DAGNode without AST
        parsing.  This is safe because single-step flows (``start=True,
        end=True``) have no ``self.next()`` transitions to analyze.

        See the module-level comment on DAGNode for the broader FunctionSpec
        context. This path may be removed once FunctionSpec is folded into
        core; it's intentionally narrow to keep the core FlowSpec path
        unaffected.
        """
        code = getattr(func, "__code__", None)
        source_file = inspect.getsourcefile(func) or inspect.getfile(func)
        lineno = getattr(code, "co_firstlineno", 0)

        try:
            num_args = len(inspect.signature(func).parameters)
        except (TypeError, ValueError):
            num_args = getattr(code, "co_argcount", 0)

        return DAGNode(
            None,
            func.decorators,
            func.wrappers,
            func.config_decorators,
            func.__doc__,
            source_file,
            lineno,
            is_start_step=is_start_step,
            is_end_step=is_end_step,
            node_info=getattr(func, "node_info", None),
            name=name,
            num_args=num_args,
        )

    def _create_nodes(self, flow):
        nodes = {}
        for element in dir(flow):
            func = getattr(flow, element)
            if callable(func) and hasattr(func, "is_step"):
                is_start = getattr(func, "is_start_step", False)
                is_end = getattr(func, "is_end_step", False)

                try:
                    source_file = inspect.getsourcefile(func) or inspect.getfile(func)
                    source_lines, lineno = inspect.getsourcelines(func)
                except OSError:
                    # No readable source — only tolerated for synthesized
                    # single-step methods (see DAGNode module comment for
                    # the FunctionSpec context). Any other @step without a
                    # source file is genuinely broken, so re-raise.
                    if is_start and is_end:
                        node = self._create_sourceless_single_step_node(
                            element, func, is_start, is_end
                        )
                    else:
                        raise
                else:
                    # This also works for code (strips out leading whitespace based on
                    # first line)
                    source_code = deindent_docstring("".join(source_lines))
                    function_ast = ast.parse(source_code).body[0]
                    node = DAGNode(
                        function_ast,
                        func.decorators,
                        func.wrappers,
                        func.config_decorators,
                        func.__doc__,
                        source_file,
                        lineno,
                        is_start_step=is_start,
                        is_end_step=is_end,
                        node_info=getattr(func, "node_info", None),
                        name=element,
                    )
                nodes[element] = node
        return nodes

    def _postprocess(self):
        # any node who has a foreach as any of its split parents
        # has is_inside_foreach=True *unless* all of those `foreach`s
        # are joined by the node
        for node in self.nodes.values():
            foreaches = [
                p for p in node.split_parents if self.nodes[p].type == "foreach"
            ]
            if [f for f in foreaches if self.nodes[f].matching_join != node.name]:
                node.is_inside_foreach = True

    def _traverse_graph(self):
        def traverse(node, seen, split_parents, split_branches):
            add_split_branch = False
            try:
                self.sorted_nodes.remove(node.name)
            except ValueError:
                pass
            self.sorted_nodes.append(node.name)
            if node.type in ("split", "foreach"):
                node.split_parents = split_parents
                node.split_branches = split_branches
                add_split_branch = True
                split_parents = split_parents + [node.name]
            elif node.type == "split-switch":
                node.split_parents = split_parents
                node.split_branches = split_branches
            elif node.type == "join":
                # ignore joins without splits
                if split_parents:
                    self[split_parents[-1]].matching_join = node.name
                    node.split_parents = split_parents
                    node.split_branches = split_branches[:-1]
                    split_parents = split_parents[:-1]
                    split_branches = split_branches[:-1]
            else:
                node.split_parents = split_parents
                node.split_branches = split_branches

            for n in node.out_funcs:
                # graph may contain loops - ignore them
                if n not in seen:
                    # graph may contain unknown transitions - ignore them
                    if n in self:
                        child = self[n]
                        child.in_funcs.add(node.name)
                        traverse(
                            child,
                            seen + [n],
                            split_parents,
                            split_branches + ([n] if add_split_branch else []),
                        )

        if self.start_step and self.start_step in self:
            traverse(self[self.start_step], [], [], [])

        # fix the order of in_funcs
        for node in self.nodes.values():
            node.in_funcs = sorted(node.in_funcs)

    def __getitem__(self, x):
        return self.nodes[x]

    def __contains__(self, x):
        return x in self.nodes

    def __iter__(self):
        return iter(self.nodes.values())

    def __str__(self):
        return "\n".join(str(self[n]) for n in self.sorted_nodes)

    def output_dot(self):
        def edge_specs():
            for node in self.nodes.values():
                if node.type == "split-switch":
                    # Label edges for switch cases
                    for case_value, step_name in node.switch_cases.items():
                        yield (
                            '{0} -> {1} [label="{2}" color="blue" fontcolor="blue"];'.format(
                                node.name, step_name, case_value
                            )
                        )
                else:
                    for edge in node.out_funcs:
                        yield "%s -> %s;" % (node.name, edge)

        def node_specs():
            for node in self.nodes.values():
                if node.type == "split-switch":
                    # Hexagon shape for switch nodes
                    condition_label = (
                        f"switch: {node.condition}" if node.condition else "switch"
                    )
                    yield (
                        '"{0.name}" '
                        '[ label = <<b>{0.name}</b><br/><font point-size="9">{condition}</font>> '
                        '  fontname = "Helvetica" '
                        '  shape = "hexagon" '
                        '  style = "filled" fillcolor = "lightgreen" ];'
                    ).format(node, condition=condition_label)
                else:
                    nodetype = "join" if node.num_args > 1 else node.type
                    yield '"{0.name}"' '[ label = <<b>{0.name}</b> | <font point-size="10">{type}</font>> ' '  fontname = "Helvetica" ' '  shape = "record" ];'.format(
                        node, type=nodetype
                    )

        return (
            "digraph {0.name} {{\n"
            "{nodes}\n"
            "{edges}\n"
            "}}".format(
                self, nodes="\n".join(node_specs()), edges="\n".join(edge_specs())
            )
        )

    def output_steps(self):
        steps_info = {}
        graph_structure = []

        def node_to_type(node):
            if node.type in ["linear", "start", "end", "join"]:
                return node.type
            elif node.type == "split":
                return "split-static"
            elif node.type == "foreach":
                if node.parallel_foreach:
                    return "split-parallel"
                return "split-foreach"
            elif node.type == "split-switch":
                return "split-switch"
            return "unknown"  # Should never happen

        def node_to_dict(name, node):
            d = {
                "name": name,
                "type": node_to_type(node),
                "line": node.func_lineno,
                "source_file": node.source_file,
                "doc": node.doc,
                "decorators": [
                    {
                        "name": deco.name,
                        "attributes": to_pod(deco.attributes),
                        "statically_defined": deco.statically_defined,
                        "inserted_by": deco.inserted_by,
                    }
                    for deco in node.decorators
                    if not deco.name.startswith("_")
                ]
                + [
                    {
                        "name": deco.decorator_name,
                        "attributes": to_pod({"_args": deco._args, **deco._kwargs}),
                        "statically_defined": deco.statically_defined,
                        "inserted_by": deco.inserted_by,
                    }
                    for deco in chain(node.wrappers, node.config_decorators)
                ],
                "next": node.out_funcs,
                "node_info": to_pod(node.node_info),
            }
            if d["type"] == "split-foreach":
                d["foreach_artifact"] = node.foreach_param
            elif d["type"] == "split-parallel":
                d["num_parallel"] = node.num_parallel
            elif d["type"] == "split-switch":
                d["condition"] = node.condition
                d["switch_cases"] = node.switch_cases
            if node.matching_join:
                d["matching_join"] = node.matching_join
            return d

        def populate_block(start_name, end_name):
            cur_name = start_name
            resulting_list = []
            while cur_name != end_name:
                cur_node = self.nodes[cur_name]
                node_dict = node_to_dict(cur_name, cur_node)

                steps_info[cur_name] = node_dict
                resulting_list.append(cur_name)

                node_type = node_to_type(cur_node)
                if node_type in ("split-static", "split-foreach"):
                    resulting_list.append(
                        [
                            populate_block(s, cur_node.matching_join)
                            for s in cur_node.out_funcs
                        ]
                    )
                    cur_name = cur_node.matching_join
                elif node_type == "split-switch":
                    all_paths = [
                        populate_block(s, end_name)
                        for s in cur_node.out_funcs
                        if s != cur_name
                    ]
                    resulting_list.append(all_paths)
                    cur_name = end_name
                else:
                    # handles only linear, start, and join steps.
                    if cur_node.out_funcs:
                        cur_name = cur_node.out_funcs[0]
                    else:
                        # handles terminal nodes or when we jump to 'end_name'.
                        break
            return resulting_list

        if self.start_step is None or self.end_step is None:
            missing = []
            if self.start_step is None:
                missing.append("start")
            if self.end_step is None:
                missing.append("end")
            raise ValueError(
                "Cannot compute graph structure: no %s step identified. "
                "Use @step(start=True)/@step(end=True) or name your steps "
                "'start'/'end'." % " or ".join(missing)
            )

        if self.start_step == self.end_step:
            # Single-step flow
            graph_structure = []
        else:
            graph_structure = populate_block(self.start_step, self.end_step)

        steps_info[self.end_step] = node_to_dict(
            self.end_step, self.nodes[self.end_step]
        )
        graph_structure.append(self.end_step)

        return steps_info, graph_structure
