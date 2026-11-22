package nes.calcite.metadata;

import java.util.ArrayList;
import java.util.List;
import nes.calcite.logical.NesLogical;
import nes.calcite.logical.NesWindowJoin;
import nes.calcite.logical.PassesRows;
import nes.calcite.proto.WindowAggregate;
import nes.calcite.rules.WindowAggregateRule;
import org.apache.calcite.plan.volcano.RelSubset;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.metadata.MetadataDef;
import org.apache.calcite.rel.metadata.ReflectiveRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * The handler of WindowColumns: Calcite calls the method for the operator's class (ReflectiveRelMetadataProvider).
 * TUMBLE/HOP start the window columns (their last two columns), and our window operators their own; projections that
 * pass a column on, filters, operators that pass their rows on, the group keys of an aggregation and both sides of a
 * join keep them (an outer join not those of the side it pads with NULLs).
 */
public final class RelMdWindowColumns implements WindowColumns.Handler {
    /** The provider of WindowColumns, chained before Calcite's (CachingMetadataHandlerProvider). */
    public static final RelMetadataProvider SOURCE =
        ReflectiveRelMetadataProvider.reflectiveSource(new RelMdWindowColumns(), WindowColumns.Handler.class);

    private RelMdWindowColumns() {}

    @Override
    public MetadataDef<WindowColumns> getDef() {
        return WindowColumns.DEF;
    }

    private static WindowColumns.@Nullable Window of(RelNode rel, RelMetadataQuery mq) {
        return ((NesMetadataQuery) mq).getWindowColumns(rel);
    }

    private static WindowColumns.@Nullable Window nonEmpty(WindowColumns.@Nullable Window window) {
        return window == null || window.isEmpty() ? null : window;
    }

    /** Any other operator: one that passes its rows on keeps its input's; else none. */
    @Override
    public WindowColumns.@Nullable Window getWindowColumns(RelNode rel, RelMetadataQuery mq) {
        return rel instanceof PassesRows || rel instanceof NesLogical.WatermarkAssigner ? of(rel.getInput(0), mq) : null;
    }

    public WindowColumns.@Nullable Window getWindowColumns(RelSubset subset, RelMetadataQuery mq) {
        RelNode best = subset.getBest();
        return of(best != null ? best : subset.getOriginal(), mq);
    }

    /** TUMBLE/HOP: the last two columns, window_start and window_end. */
    public WindowColumns.@Nullable Window getWindowColumns(TableFunctionScan scan, RelMetadataQuery mq) {
        if (!(scan.getCall() instanceof RexCall call)) {
            return null;
        }
        WindowAggregate.Builder spec = WindowAggregate.newBuilder();
        if (!WindowAggregateRule.parseWindow(call, spec)) {
            return null;
        }
        int width = scan.getRowType().getFieldCount();
        return new WindowColumns.Window(spec.getKind(), spec.getSizeMs(), spec.getSlideMs(), List.of(width - 2), List.of(width - 1));
    }

    public WindowColumns.@Nullable Window getWindowColumns(NesLogical.WindowAggregation aggregation, RelMetadataQuery mq) {
        WindowAggregate spec = aggregation.spec;
        return spec.getKind() == WindowAggregate.Kind.GLOBAL ? null : new WindowColumns.Window(spec.getKind(), spec.getSizeMs(),
            spec.getSlideMs(), List.of(aggregation.probeColumns.indexOf(0)), List.of(aggregation.probeColumns.indexOf(1)));
    }

    public WindowColumns.@Nullable Window getWindowColumns(NesWindowJoin join, RelMetadataQuery mq) {
        return join.spec.getKind() == WindowAggregate.Kind.GLOBAL ? null
            : new WindowColumns.Window(join.spec.getKind(), join.spec.getSizeMs(), join.spec.getSlideMs(), List.of(0), List.of(1));
    }

    /** A column that only references a window column stays one. */
    public WindowColumns.@Nullable Window getWindowColumns(Project project, RelMetadataQuery mq) {
        WindowColumns.Window input = of(project.getInput(), mq);
        if (input == null) {
            return null;
        }
        List<Integer> starts = new ArrayList<>();
        List<Integer> ends = new ArrayList<>();
        for (int i = 0; i < project.getProjects().size(); i++) {
            RexNode expression = project.getProjects().get(i);
            if (expression instanceof RexInputRef ref) {
                if (input.starts().contains(ref.getIndex())) {
                    starts.add(i);
                }
                if (input.ends().contains(ref.getIndex())) {
                    ends.add(i);
                }
            }
        }
        return nonEmpty(input.withColumns(starts, ends));
    }

    public WindowColumns.@Nullable Window getWindowColumns(Filter filter, RelMetadataQuery mq) {
        return of(filter.getInput(), mq);
    }

    /** A group key that is a window column stays one. */
    public WindowColumns.@Nullable Window getWindowColumns(Aggregate aggregate, RelMetadataQuery mq) {
        WindowColumns.Window input = of(aggregate.getInput(), mq);
        if (input == null) {
            return null;
        }
        List<Integer> keys = aggregate.getGroupSet().asList();
        List<Integer> starts = new ArrayList<>();
        List<Integer> ends = new ArrayList<>();
        for (int i = 0; i < keys.size(); i++) {
            if (input.starts().contains(keys.get(i))) {
                starts.add(i);
            }
            if (input.ends().contains(keys.get(i))) {
                ends.add(i);
            }
        }
        return nonEmpty(input.withColumns(starts, ends));
    }

    /** Both sides' window columns if they have the same window; an outer join not those of the side it pads. */
    public WindowColumns.@Nullable Window getWindowColumns(Join join, RelMetadataQuery mq) {
        WindowColumns.Window left = join.getJoinType().generatesNullsOnLeft() ? null : of(join.getLeft(), mq);
        WindowColumns.Window right = join.getJoinType().generatesNullsOnRight() || !join.getJoinType().projectsRight() ? null
            : of(join.getRight(), mq);
        if (right != null) {
            right = right.shifted(join.getLeft().getRowType().getFieldCount());
        }
        if (left == null || right == null) {
            return left != null ? left : right;
        }
        if (!left.sameWindow(right)) {
            return null;
        }
        List<Integer> starts = new ArrayList<>(left.starts());
        starts.addAll(right.starts());
        List<Integer> ends = new ArrayList<>(left.ends());
        ends.addAll(right.ends());
        return left.withColumns(starts, ends);
    }

    /** The window columns that all inputs have. */
    public WindowColumns.@Nullable Window getWindowColumns(Union union, RelMetadataQuery mq) {
        WindowColumns.Window first = of(union.getInput(0), mq);
        return union.getInputs().stream().allMatch(input -> java.util.Objects.equals(of(input, mq), first)) ? first : null;
    }
}
