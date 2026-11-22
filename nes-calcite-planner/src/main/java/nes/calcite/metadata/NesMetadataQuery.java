package nes.calcite.metadata;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.metadata.MetadataHandlerProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Calcite's metadata, and ours (WindowColumns). The planner's clusters create it (Planner). */
public final class NesMetadataQuery extends RelMetadataQuery {
    private WindowColumns.Handler windowColumns;

    public NesMetadataQuery(MetadataHandlerProvider provider) {
        super(provider);
        windowColumns = handler(WindowColumns.Handler.class);
    }

    /** The window columns of the operator's output, or null if it has none (see WindowColumns). */
    public WindowColumns.@Nullable Window getWindowColumns(RelNode rel) {
        for (;;) {
            try {
                return windowColumns.getWindowColumns(rel, this);
            } catch (MetadataHandlerProvider.NoHandler e) {
                windowColumns = revise(WindowColumns.Handler.class);
            }
        }
    }

    /** The window columns of the operator's output, from its cluster's metadata query. */
    public static WindowColumns.@Nullable Window windowColumns(RelNode rel) {
        return ((NesMetadataQuery) rel.getCluster().getMetadataQuery()).getWindowColumns(rel);
    }
}
