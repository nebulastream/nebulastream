package nes.calcite.metadata;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.metadata.MetadataHandlerProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Calcite's metadata, and ours (WindowColumns, Watermarked). The planner's clusters create it (Planner). */
public final class NesMetadataQuery extends RelMetadataQuery {
    private WindowColumns.Handler windowColumns;
    private Watermarked.Handler watermarked;

    public NesMetadataQuery(MetadataHandlerProvider provider) {
        super(provider);
        windowColumns = handler(WindowColumns.Handler.class);
        watermarked = handler(Watermarked.Handler.class);
    }

    /** Whether the operator's rows carry watermarks (see Watermarked). */
    public boolean isWatermarked(RelNode rel) {
        for (;;) {
            try {
                return Boolean.TRUE.equals(watermarked.isWatermarked(rel, this));
            } catch (MetadataHandlerProvider.NoHandler e) {
                watermarked = revise(Watermarked.Handler.class);
            }
        }
    }

    /** Whether the operator's rows carry watermarks, from its cluster's metadata query. */
    public static boolean watermarked(RelNode rel) {
        return ((NesMetadataQuery) rel.getCluster().getMetadataQuery()).isWatermarked(rel);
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
