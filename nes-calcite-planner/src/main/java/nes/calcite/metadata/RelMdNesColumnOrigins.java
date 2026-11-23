package nes.calcite.metadata;

import java.util.Set;
import nes.calcite.logical.NesAsyncStage;
import nes.calcite.logical.NesModelInference;
import nes.calcite.rules.WindowAggregateRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.metadata.BuiltInMetadata;
import org.apache.calcite.rel.metadata.MetadataDef;
import org.apache.calcite.rel.metadata.MetadataHandler;
import org.apache.calcite.rel.metadata.ReflectiveRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelColumnOrigin;
import org.apache.calcite.rel.metadata.RelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexCall;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Column origins (Calcite's RelMdColumnOrigins) for the operators that Calcite cannot see through: TUMBLE/HOP has no
 * column mappings, and our operators that pass their rows on are not Calcite's. Each passes its input's columns on at
 * their positions and appends computed ones (the window columns, the values of async calls or of a model).
 */
/// Not a BuiltInMetadata.ColumnOrigin.Handler: that would need a method for every operator, which would answer for
/// Calcite's own handlers, too. The provider finds these methods by their name and parameters.
public final class RelMdNesColumnOrigins implements MetadataHandler<BuiltInMetadata.ColumnOrigin> {
    /** The provider, chained before Calcite's (CachingMetadataHandlerProvider). */
    public static final RelMetadataProvider SOURCE =
        ReflectiveRelMetadataProvider.reflectiveSource(new RelMdNesColumnOrigins(), BuiltInMetadata.ColumnOrigin.Handler.class);

    private RelMdNesColumnOrigins() {}

    @Override
    public MetadataDef<BuiltInMetadata.ColumnOrigin> getDef() {
        return BuiltInMetadata.ColumnOrigin.DEF;
    }

    /// The input's origins of an input column; none (computed) for an appended column.
    private static @Nullable Set<RelColumnOrigin> passedOn(RelNode rel, RelMetadataQuery mq, int column) {
        RelNode input = rel.getInput(0);
        return column < input.getRowType().getFieldCount() ? mq.getColumnOrigins(input, column) : Set.of();
    }

    public @Nullable Set<RelColumnOrigin> getColumnOrigins(TableFunctionScan scan, RelMetadataQuery mq, int column) {
        if (scan.getInputs().size() != 1 || !(scan.getCall() instanceof RexCall call)
            || !WindowAggregateRule.parseWindow(call, nes.calcite.proto.WindowAggregate.newBuilder())) {
            return null;
        }
        return passedOn(scan, mq, column);
    }

    public @Nullable Set<RelColumnOrigin> getColumnOrigins(NesAsyncStage stage, RelMetadataQuery mq, int column) {
        return passedOn(stage, mq, column);
    }

    public @Nullable Set<RelColumnOrigin> getColumnOrigins(NesModelInference inference, RelMetadataQuery mq, int column) {
        return passedOn(inference, mq, column);
    }
}
