package nes.calcite.rules;

import nes.calcite.logical.PassesRows;
import nes.calcite.logical.WindowOperator;
import nes.calcite.logical.NesSource;
import nes.calcite.logical.AnonymousSources;
import nes.calcite.logical.NesLogical;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rex.RexInputRef;

/**
 * Puts the watermark assigner of each window input (of our window operators, and of TUMBLE/HOP: by its descriptor) directly after its sources, before placement. So the assigner is the
 * first operator after the source (on the source's worker), and every row of the source, also one that a later filter
 * drops, advances the watermark. As our own optimizer places it.
 */
public final class Watermarks {
    private Watermarks() {}

    public static RelNode assign(RelNode plan) {
        Map<RelNode, Integer> timeFields = new IdentityHashMap<>();
        collect(plan, timeFields);
        if (timeFields.isEmpty()) {
            return plan;
        }
        return plan.accept(new RelHomogeneousShuttle() {
            @Override
            public RelNode visit(RelNode other) {
                Integer timeField = timeFields.get(other);
                RelNode node = super.visit(other);
                return timeField == null ? node : new NesLogical.WatermarkAssigner(node.getCluster(), node.getTraitSet(), node, timeField);
            }
        });
    }

    /** For each window input, the sources and the column of each that its time field passes on. */
    private static void collect(RelNode node, Map<RelNode, Integer> timeFields) {
        node.getInputs().forEach(input -> collect(input, timeFields));
        if (node instanceof WindowOperator window) {
            for (int i = 0; i < window.getInputs().size(); i++) {
                sources(window.getInput(i), window.timeField(i), timeFields);
            }
        }
        Integer timeField = windowTimeField(node);
        if (timeField != null) {
            sources(node.getInput(0), timeField, timeFields);
        }
    }

    /** The time column of TUMBLE/HOP (its DESCRIPTOR) in its input, or null for any other operator. */
    private static Integer windowTimeField(RelNode node) {
        if (node instanceof TableFunctionScan scan && scan.getInputs().size() == 1 && scan.getCall() instanceof RexCall call) {
            nes.calcite.proto.WindowAggregate.Builder spec = nes.calcite.proto.WindowAggregate.newBuilder();
            return WindowAggregateRule.parseWindow(call, spec) ? spec.getTimeField() : null;
        }
        return null;
    }

    /**
     * Adds the sources whose column the field passes on, unchanged, through filters, projections and unions. Rows from another
     * window operator or a join have its watermarks. If the field is computed (e.g. the constant time of a GLOBAL window), or a source
     * is assigned another time field already, nothing is added: the window gets its assigner directly before it
     * (NesPhysical.watermarked).
     */
    private static void sources(RelNode input, int field, Map<RelNode, Integer> timeFields) {
        Map<RelNode, Integer> found = new IdentityHashMap<>();
        if (trace(input, field, found) && found.entrySet().stream()
            .allMatch(e -> timeFields.getOrDefault(e.getKey(), e.getValue()).equals(e.getValue()))) {
            timeFields.putAll(found);
        }
    }

    private static boolean trace(RelNode rel, int field, Map<RelNode, Integer> found) {
        if (rel instanceof NesSource) {
            found.put(rel, field);
            return true;
        }
        /// Rows of a window operator or a join (JoinRules) have its watermarks.
        if (rel instanceof WindowOperator || rel instanceof org.apache.calcite.rel.core.Join) {
            return true;
        }
        /// Passes its input's fields on at their positions (and maybe appends others, which are computed, as TUMBLE/HOP
        /// its window columns).
        if (rel instanceof Filter || rel instanceof PassesRows || windowTimeField(rel) != null) {
            return field < rel.getInput(0).getRowType().getFieldCount() && trace(rel.getInput(0), field, found);
        }
        if (rel instanceof Project project) {
            return project.getProjects().get(field) instanceof RexInputRef ref && trace(project.getInput(), ref.getIndex(), found);
        }
        if (rel instanceof Union union) {
            List<RelNode> inputs = union.getInputs();
            return inputs.stream().allMatch(input -> trace(input, field, found));
        }
        return false;
    }
}
