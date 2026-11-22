package nes.calcite.logical;

import java.util.List;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import nes.calcite.sql.NesFunctions;

/**
 * Evaluates async calls (NesFunctions.Async) outside the pipeline, e.g. in a source thread that waits for many calls at
 * once (AsyncLifting makes it). Its output is its input's fields, then each value of each call (Async.outputs). A call
 * reads fields and constants of the input, or the result of a call nested in it; computed arguments come from the
 * projection below.
 */
public final class NesAsyncStage extends SingleRel implements PassesRows {
    public final List<RexNode> calls;
    /// The name of each call's first value; further values append _1, _2, ...
    public final List<String> names;

    public NesAsyncStage(RelOptCluster cluster, RelTraitSet traits, RelNode input, List<RexNode> calls, List<String> names) {
        super(cluster, traits, input);
        this.calls = List.copyOf(calls);
        this.names = List.copyOf(names);
    }

    /** The values of a call: 1, or those of its async function. */
    public static int outputs(RexNode call) {
        return ((org.apache.calcite.rex.RexCall) call).getOperator() instanceof NesFunctions.Async async ? async.outputs : 1;
    }

    @Override
    protected RelDataType deriveRowType() {
        RelDataTypeFactory.Builder row = getCluster().getTypeFactory().builder().addAll(input.getRowType().getFieldList());
        for (int i = 0; i < calls.size(); i++) {
            for (int value = 0; value < outputs(calls.get(i)); value++) {
                row.add(names.get(i) + (value == 0 ? "" : "_" + value), calls.get(i).getType());
            }
        }
        return row.uniquify().build();
    }

    @Override
    public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
        return new NesAsyncStage(getCluster(), traitSet, sole(inputs), calls, names);
    }

    @Override
    public RelNode accept(RexShuttle shuttle) {
        List<RexNode> visited = calls.stream().map(call -> call.accept(shuttle)).toList();
        return visited.equals(calls) ? this : new NesAsyncStage(getCluster(), traitSet, input, visited, names);
    }

    @Override
    public RelWriter explainTerms(RelWriter pw) {
        RelWriter writer = super.explainTerms(pw);
        for (int i = 0; i < calls.size(); i++) {
            writer.item(names.get(i), calls.get(i));
        }
        return writer;
    }
}
