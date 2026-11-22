package nes.calcite.rules;

import java.util.ArrayList;
import java.util.List;
import nes.calcite.logical.NesAsyncStage;
import nes.calcite.sql.NesFunctions;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;

/**
 * Lifts the calls of async functions (NesFunctions.Async) out of filters and projections into async stages
 * (NesAsyncStage), which evaluate them outside the pipeline:
 *
 * <pre>
 *   projection (sync, computed arguments)  ->  async stage (the calls)  ->  [filter]  ->  projection (the query's)
 * </pre>
 *
 * <ul>
 *   <li>The conditions of a filter without async calls filter before the stages.</li>
 *   <li>A stage reads fields and constants; an argument that is computed (e.g. CONCAT(data, '!')) is a field of the
 *   projection below it.</li>
 *   <li>Directly nested calls (f(g(x))) run in one stage, the inner one feeding the outer one. Sync work between two
 *   calls (f(CONCAT(g(x), y))) needs a stage per call, with the sync work in the projection between them.</li>
 *   <li>Equal calls of one filter and projection are evaluated once: a filter and the projection above it are lifted
 *   together, so the projection reads the results of the filter's calls.</li>
 *   <li>ASYNC_OUTPUT(call, i) reads the i-th value of a call (a stage has a field per value).</li>
 * </ul>
 *
 * It runs after Calcite's rules, which do not move or copy the calls (they are not deterministic, see
 * NesFunctions.Async), and the stages are a barrier for the rules after it: Calcite's rules do not know them.
 */
public final class AsyncLifting {
    private AsyncLifting() {}

    /** The plan with the async calls of its filters and projections in async stages. */
    public static RelNode lift(RelNode node) {
        return lift(node, new int[1]);
    }

    /// counter: the next number of a helper field (__ASYNC_ARG_n, __ASYNC_CALL_n), unique in the plan.
    private static RelNode lift(RelNode node, int[] counter) {
        if (node instanceof Project project && project.getInput() instanceof Filter filter
            && (NesFunctions.containsAsync(filter.getCondition()) || project.getProjects().stream().anyMatch(NesFunctions::containsAsync))) {
            return lifted(lift(filter.getInput(), counter), filter.getCondition(), project.getProjects(),
                project.getRowType().getFieldNames(), counter);
        }
        if (node instanceof Filter filter && NesFunctions.containsAsync(filter.getCondition())) {
            return lifted(lift(filter.getInput(), counter), filter.getCondition(), null, filter.getRowType().getFieldNames(), counter);
        }
        if (node instanceof Project project && project.getProjects().stream().anyMatch(NesFunctions::containsAsync)) {
            return lifted(lift(project.getInput(), counter), null, project.getProjects(), project.getRowType().getFieldNames(), counter);
        }
        List<RelNode> inputs = node.getInputs().stream().map(input -> lift(input, counter)).toList();
        return inputs.equals(node.getInputs()) ? node : node.copy(node.getTraitSet(), inputs);
    }

    /** Fails if the plan still calls an async function, e.g. in a join condition: only filters and projections may. */
    public static void rejectUnlifted(RelNode node) {
        node.getInputs().forEach(AsyncLifting::rejectUnlifted);
        if (node instanceof NesAsyncStage) {
            return;
        }
        node.accept(new RexShuttle() {
            @Override
            public RexNode visitCall(RexCall call) {
                if (NesFunctions.isAsync(call)) {
                    throw new UnsupportedOperationException("an async function (" + call.getOperator().getName()
                        + ") can only be called in SELECT and WHERE, not in " + node.getRelTypeName() + ": " + call);
                }
                return super.visitCall(call);
            }
        });
    }

    /**
     * The filter (condition, null if none) and projection (projects over the input, null: the input's fields) of the
     * input, with their async calls lifted into stages, one per nesting depth.
     */
    private static RelNode lifted(RelNode input, RexNode condition, List<RexNode> projects, List<String> names, int[] counter) {
        int width = input.getRowType().getFieldCount();
        /// The conditions without async calls filter before the stages: they are cheap, and the stages call less often.
        if (condition != null) {
            List<RexNode> conjuncts = org.apache.calcite.plan.RelOptUtil.conjunctions(condition);
            List<RexNode> sync = conjuncts.stream().filter(conjunct -> !NesFunctions.containsAsync(conjunct)).toList();
            if (!sync.isEmpty()) {
                org.apache.calcite.rex.RexBuilder rexBuilder = input.getCluster().getRexBuilder();
                input = LogicalFilter.create(input, org.apache.calcite.rex.RexUtil.composeConjunction(rexBuilder, sync));
                List<RexNode> async = conjuncts.stream().filter(NesFunctions::containsAsync).toList();
                condition = async.isEmpty() ? null : org.apache.calcite.rex.RexUtil.composeConjunction(rexBuilder, async);
            }
        }
        RelNode filtered = input;
        List<RexNode> expressions = new ArrayList<>(projects != null ? projects
            : java.util.stream.IntStream.range(0, width).mapToObj(i -> (RexNode) RexInputRef.of(i, filtered.getRowType())).toList());
        if (condition != null) {
            expressions.add(condition);
        }
        RelNode current = input;
        /// Each stage keeps the fields of the operator below it first: the expressions' field references stay valid.
        while (expressions.stream().anyMatch(NesFunctions::containsAsync)) {
            List<RexNode> calls = new ArrayList<>();
            expressions.forEach(expression -> collectReady(expression, calls));
            List<RexNode> computed = new ArrayList<>();
            calls.forEach(call -> collectComputed(call, computed));

            /// The projection below the stage: the fields so far, then the computed arguments.
            int below = current.getRowType().getFieldCount();
            RelNode pre = current;
            if (!computed.isEmpty()) {
                List<RexNode> fields = new ArrayList<>();
                for (int i = 0; i < below; i++) {
                    fields.add(RexInputRef.of(i, current.getRowType()));
                }
                fields.addAll(computed);
                List<String> fieldNames = new ArrayList<>(current.getRowType().getFieldNames());
                for (int i = 0; i < computed.size(); i++) {
                    fieldNames.add("__ASYNC_ARG_" + counter[0]++);
                }
                pre = LogicalProject.create(current, List.of(), fields,
                    org.apache.calcite.sql.validate.SqlValidatorUtil.uniquify(fieldNames, true), java.util.Set.of());
            }
            RelNode preInput = pre;
            RexShuttle readArguments = new RexShuttle() {
                @Override
                public RexNode visitCall(RexCall call) {
                    int index = computed.indexOf(call);
                    return index >= 0 ? RexInputRef.of(below + index, preInput.getRowType()) : super.visitCall(call);
                }
            };
            List<String> callNames = new ArrayList<>();
            calls.forEach(call -> callNames.add("__ASYNC_CALL_" + counter[0]++));
            NesAsyncStage stage = new NesAsyncStage(input.getCluster(), input.getTraitSet(), pre,
                calls.stream().map(call -> call.accept(readArguments)).toList(), callNames);

            /// The expressions read each call's value fields instead (ASYNC_OUTPUT(call, i): its i-th).
            List<Integer> offsets = new ArrayList<>();
            int offset = pre.getRowType().getFieldCount();
            for (RexNode call : calls) {
                offsets.add(offset);
                offset += NesAsyncStage.outputs(call);
            }
            RexShuttle readResults = new RexShuttle() {
                @Override
                public RexNode visitCall(RexCall call) {
                    if (call.getOperator() == NesFunctions.ASYNC_OUTPUT && calls.indexOf(call.getOperands().get(0)) >= 0) {
                        RexNode of = call.getOperands().get(0);
                        int value = index(call, NesAsyncStage.outputs(of));
                        return RexInputRef.of(offsets.get(calls.indexOf(of)) + value, stage.getRowType());
                    }
                    int index = calls.indexOf(call);
                    return index >= 0 ? RexInputRef.of(offsets.get(index), stage.getRowType()) : super.visitCall(call);
                }
            };
            expressions = new ArrayList<>(expressions.stream().map(expression -> expression.accept(readResults)).toList());
            current = stage;
        }
        if (condition != null) {
            current = LogicalFilter.create(current, expressions.remove(expressions.size() - 1));
        }
        return LogicalProject.create(current, List.of(), expressions, names, java.util.Set.of());
    }

    /**
     * A call whose arguments are each free of async calls or ready calls themselves: it and the calls it reads run in one
     * stage. Sync work between two calls ends such a chain, as the stage cannot evaluate it.
     */
    private static boolean isReady(RexNode expression) {
        return NesFunctions.isAsync(expression) && ((RexCall) expression).getOperands().stream()
            .allMatch(argument -> !NesFunctions.containsAsync(argument) || isReady(argument));
    }

    /** The outermost ready calls, each once (of ASYNC_OUTPUT(call, i), the call). */
    private static void collectReady(RexNode expression, List<RexNode> calls) {
        if (isReady(expression)) {
            RexNode call = ((RexCall) expression).getOperator() == NesFunctions.ASYNC_OUTPUT
                ? ((RexCall) expression).getOperands().get(0) : expression;
            if (!NesFunctions.isAsync(call) || ((RexCall) call).getOperator() == NesFunctions.ASYNC_OUTPUT) {
                throw new UnsupportedOperationException("ASYNC_OUTPUT reads a value of an async call, not of " + call);
            }
            if (!calls.contains(call)) {
                calls.add(call);
            }
            return;
        }
        if (expression instanceof RexCall call) {
            call.getOperands().forEach(operand -> collectReady(operand, calls));
        }
    }

    /** The arguments of a call chain that the projection below the stage computes: neither fields nor constants. */
    private static void collectComputed(RexNode call, List<RexNode> computed) {
        for (RexNode argument : ((RexCall) call).getOperands()) {
            if (NesFunctions.isAsync(argument)) {
                collectComputed(argument, computed);
            } else if (!(argument instanceof RexInputRef || argument instanceof RexLiteral) && !computed.contains(argument)) {
                computed.add(argument);
            }
        }
    }

    /** The value index of ASYNC_OUTPUT(call, i): a constant below the call's number of values. */
    private static int index(RexCall output, int values) {
        if (!(output.getOperands().get(1) instanceof RexLiteral literal) || literal.getValueAs(Integer.class) == null) {
            throw new UnsupportedOperationException("ASYNC_OUTPUT needs a constant value index: " + output);
        }
        int index = literal.getValueAs(Integer.class);
        if (index < 0 || index >= values) {
            throw new UnsupportedOperationException("ASYNC_OUTPUT reads value " + index + " of a call with " + values + " values: " + output);
        }
        return index;
    }
}
