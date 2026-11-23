package nes.calcite.physical;

import java.util.ArrayList;
import java.util.List;
import nes.calcite.logical.NesAsyncStage;
import nes.calcite.logical.NesLogical;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeFamily;

/**
 * Splits each placed async stage (NesAsyncStage) as the async framework does: its input becomes a part of its own on the
 * stage's worker, which hands its rows off over a channel (a Handoff sink), and the stage becomes the Async source
 * that starts the rest of its part. The handed-off rows already have the stage's fields: the part reserves an empty field
 * for each value of each call, which the Async source fills in, so both ends of the channel have the same rows and layout.
 */
public final class AsyncStages {
    private AsyncStages() {}

    /** The parts with every async stage split: the producer part of a stage comes before the part with its Async source. */
    public static List<Placement.Part> split(List<Placement.Part> parts) {
        List<Placement.Part> split = new ArrayList<>();
        for (Placement.Part part : parts) {
            List<Placement.Part> producers = new ArrayList<>();
            RelNode plan = cut(part.plan(), part.host(), producers);
            split.addAll(producers);
            split.add(new Placement.Part(part.host(), plan, part.channel(), part.downstreamHost(), part.sink()));
        }
        return split;
    }

    private static RelNode cut(RelNode node, String host, List<Placement.Part> producers) {
        List<RelNode> inputs = node.getInputs().stream().map(input -> cut(input, host, producers)).toList();
        RelNode copy = inputs.equals(node.getInputs()) ? node : node.copy(node.getTraitSet(), inputs);
        if (!(copy instanceof NesAsyncStage stage)) {
            return copy;
        }
        RelNode input = stage.getInput();
        RexBuilder rexBuilder = stage.getCluster().getRexBuilder();
        List<RexNode> fields = new ArrayList<>();
        for (int i = 0; i < input.getRowType().getFieldCount(); i++) {
            fields.add(RexInputRef.of(i, input.getRowType()));
        }
        for (int i = input.getRowType().getFieldCount(); i < stage.getRowType().getFieldCount(); i++) {
            fields.add(empty(rexBuilder, stage.getRowType().getFieldList().get(i).getType()));
        }
        String channel = java.util.UUID.randomUUID().toString();
        producers.add(new Placement.Part(host, LogicalProject.create(input, List.of(), fields, stage.getRowType().getFieldNames(),
            java.util.Set.of()), channel, host, Channels.handoff(channel)));
        return new NesLogical.AsyncSource(stage.getCluster(), stage.getTraitSet(), stage.getRowType(), channel, stage.calls,
            nes.calcite.metadata.NesMetadataQuery.watermarked(input));
    }

    /** The empty value of a reserved field: '' for text, 0 for numbers (as the async framework), else NULL. */
    private static RexNode empty(RexBuilder rexBuilder, RelDataType type) {
        if (SqlTypeFamily.CHARACTER.contains(type)) {
            return rexBuilder.makeLiteral("", type, true);
        }
        if (SqlTypeFamily.NUMERIC.contains(type)) {
            return rexBuilder.makeZeroLiteral(type);
        }
        return rexBuilder.makeNullLiteral(type);
    }
}
