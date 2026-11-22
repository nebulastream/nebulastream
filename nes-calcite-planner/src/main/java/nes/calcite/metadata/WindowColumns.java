package nes.calcite.metadata;

import java.util.List;
import org.apache.calcite.linq4j.tree.Types;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.metadata.Metadata;
import org.apache.calcite.rel.metadata.MetadataDef;
import org.apache.calcite.rel.metadata.MetadataHandler;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Metadata: the window columns of an operator's output, as Flink's window properties (FlinkRelMdWindowProperties): which
 * columns are the start and the end of which window. The window table functions (TUMBLE, HOP) and our window operators
 * start them; the handler (RelMdWindowColumns) passes them on through the other operators. Ask NesMetadataQuery.
 */
public interface WindowColumns extends Metadata {
    MetadataDef<WindowColumns> DEF = MetadataDef.of(WindowColumns.class, Handler.class,
        Types.lookupMethod(WindowColumns.class, "getWindowColumns"));

    /** The window columns of the output, or null if it has none. */
    @Nullable Window getWindowColumns();

    /** Handler: one method per operator class (RelMdWindowColumns). */
    interface Handler extends MetadataHandler<WindowColumns> {
        @Nullable Window getWindowColumns(RelNode rel, RelMetadataQuery mq);

        @Override
        default MetadataDef<WindowColumns> getDef() {
            return DEF;
        }
    }

    /**
     * A window, by its kind, size and slide in milliseconds (GLOBAL: one window over the whole finite input), and the
     * columns that are its start and its end; a column of the start or the end of every row's window.
     */
    record Window(nes.calcite.proto.WindowAggregate.Kind kind, long sizeMs, long slideMs, List<Integer> starts, List<Integer> ends) {
        public Window {
            starts = List.copyOf(starts);
            ends = List.copyOf(ends);
        }

        /** The same window (kind, size, slide), whichever its columns. */
        public boolean sameWindow(Window other) {
            return kind == other.kind && sizeMs == other.sizeMs && slideMs == other.slideMs;
        }

        boolean isEmpty() {
            return starts.isEmpty() && ends.isEmpty();
        }

        Window withColumns(List<Integer> starts, List<Integer> ends) {
            return new Window(kind, sizeMs, slideMs, starts, ends);
        }

        Window shifted(int by) {
            return withColumns(starts.stream().map(i -> i + by).toList(), ends.stream().map(i -> i + by).toList());
        }

        @Override
        public String toString() {
            return (kind == nes.calcite.proto.WindowAggregate.Kind.TUMBLING ? "TUMBLE " + sizeMs + " ms"
                : "HOP " + sizeMs + " ms, slide " + slideMs + " ms") + ": start " + starts + ", end " + ends;
        }
    }
}
