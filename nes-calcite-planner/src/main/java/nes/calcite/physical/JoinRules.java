package nes.calcite.physical;

import java.util.ArrayList;
import java.util.List;
import nes.calcite.metadata.NesMetadataQuery;
import nes.calcite.metadata.WindowColumns;
import nes.calcite.physical.NesPhysical.JoinBuild;
import nes.calcite.physical.NesPhysical.JoinProbe;
import nes.calcite.physical.NesPhysical.JoinState;
import nes.calcite.physical.NesPhysical.Retain;
import nes.calcite.physical.NesPhysical.WatermarkAssigner;
import nes.calcite.proto.WindowAggregate;
import nes.calcite.proto.WindowJoin;
import nes.calcite.rules.RuleConfig;
import nes.calcite.rules.WindowAggregateRule;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.hep.HepRelVertex;
import org.apache.calcite.plan.volcano.RelSubset;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.convert.ConverterRule;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import static nes.calcite.physical.NesPhysical.GLOBAL_WINDOW_SIZE_MS;
import static nes.calcite.physical.NesPhysical.NES;

/**
 * The physical rules of joins, as Flink converts its window joins: the logical plan keeps Calcite's Join over the window
 * table functions (TUMBLE/HOP) until here, and a rule turns it into our operators: per side a JoinBuild (which assigns
 * the windows, so the window function has no operator of its own), a JoinProbe over both, and a Retain that lays the
 * probe's row out as the Join's.
 *
 * <p>A side of a window join is a stream (the window function, whose input the build stores) or an aggregated stream (an
 * input whose rows carry their tumbling window, WindowColumns metadata: the build stores it whole, with its window start
 * as event time). Both sides need the same window and the condition left.window_start = right.window_start (or
 * window_end). With finite inputs, a join of two inputs without a window is a join over one GLOBAL window.
 *
 * <p>The implementation is a rule each: a hash join (HASH) for a condition with leftField = rightField keys, a
 * nested-loop join (NESTED_LOOP) otherwise, or for every join if the query asks for it (join_strategy NESTED_LOOP_JOIN).
 */
public final class JoinRules {
    private JoinRules() {}

    /** The rules of a plan: the nested-loop rule only, or for joins with keys the hash rule; GLOBAL joins with finite inputs. */
    public static List<RelOptRule> rules(boolean nestedLoopOnly, boolean finiteInputs) {
        return nestedLoopOnly ? List.of(rule("NesNestedLoopJoinRule", false, true, finiteInputs))
            : List.of(rule("NesHashJoinRule", true, false, finiteInputs), rule("NesNestedLoopJoinRule", false, false, finiteInputs));
    }

    private static RelOptRule rule(String name, boolean hash, boolean alsoWithKeys, boolean finiteInputs) {
        return RuleConfig.of(name, b -> b.operand(Join.class).predicate(join -> join.getConvention() == org.apache.calcite.plan.Convention.NONE).anyInputs(),
            config -> new Rule(config, hash, alsoWithKeys, finiteInputs)).toRule();
    }

    /** A rule of this class handles every join (windowed or GLOBAL) with one implementation. */
    public static final class Rule extends RelRule<RuleConfig> implements ExplainedRule {
        private final boolean hash;
        /// NESTED_LOOP: also for a condition with keys (else the hash rule takes those).
        private final boolean alsoWithKeys;
        private final boolean finiteInputs;

        Rule(RuleConfig config, boolean hash, boolean alsoWithKeys, boolean finiteInputs) {
            super(config);
            this.hash = hash;
            this.alsoWithKeys = alsoWithKeys;
            this.finiteInputs = finiteInputs;
        }

        @Override
        public void onMatch(RelOptRuleCall call) {
            Join join = call.rel(0);
            Analysis analysis = analyze(join, finiteInputs);
            if (analysis == null || analysis.hasKeys() != hash && !(alsoWithKeys && !hash)) {
                return;
            }
            call.transformTo(JoinRules.convert(join, analysis, hash));
        }

        @Override
        public String reason(RelNode logical, List<RelNode> produced) {
            Analysis analysis = analyze((Join) logical, finiteInputs);
            List<String> keys = analysis == null ? List.of() : analysis.keyNames((Join) logical);
            String implementation = hash ? "HASH_JOIN, as the condition has keys: " + keys
                : keys.isEmpty() ? "NESTED_LOOP_JOIN, as the condition has no key (no left field = right field)"
                : "NESTED_LOOP_JOIN, as requested (join_strategy NESTED_LOOP_JOIN), although the condition has keys: " + keys;
            String window = analysis == null || analysis.kind == WindowAggregate.Kind.GLOBAL
                ? "over one GLOBAL window (finite inputs)"
                : "over " + analysis.left.window + " (the window functions fold into the builds, which assign the windows)";
            boolean casts = hash && produced.stream().anyMatch(n -> n instanceof NesPhysical.Map && n.getInput(0) instanceof RelSubset);
            return "a join of type " + ((Join) logical).getJoinType() + " " + window + ", as " + implementation + ". A JoinBuild per"
                + " side ends its pipeline and stores the rows, a JoinProbe starts a pipeline and joins the closed windows; a"
                + " Retain lays its rows out as the Join's."
                + (casts ? " A Map casts keys of different types to one type, as the hash table needs equal keys." : "");
        }
    }

    /**
     * One side of a join, as its build stores it: the logical input of the build, its event time (-1: GLOBAL, a constant
     * time appended to the stored row), and per join column its stored column or -1 for a window column (0: start, 1:
     * end, in windowColumn).
     */
    record Side(RelNode build, int timeField, int storedWidth, int[] stored, int[] windowColumn, WindowColumns.Window window) {}

    /**
     * A join that the rules can convert: its sides, window, and the rest of its condition (without the window equality)
     * over [left stored row..., right stored row...], an ASOF join's match condition over the same row (else null);
     * output[i]: the probe column of join column i.
     */
    record Analysis(Side left, Side right, WindowJoin.Type type, WindowAggregate.Kind kind, long sizeMs, long slideMs,
                    RexNode condition, RexNode matchCondition, int[] output) {
        boolean hasKeys() {
            return condition != null && !JoinInfo.of(stored(left), stored(right), condition).leftKeys.isEmpty();
        }

        /// The leftField = rightField conjuncts, by the join's column names.
        List<String> keyNames(Join join) {
            List<String> names = join.getRowType().getFieldNames();
            List<String> keys = new ArrayList<>();
            if (condition == null) {
                return keys;
            }
            JoinInfo info = JoinInfo.of(stored(left), stored(right), condition);
            for (int i = 0; i < info.leftKeys.size(); i++) {
                keys.add(names.get(joinColumn(left, info.leftKeys.get(i), 0)) + " = "
                    + names.get(joinColumn(right, info.rightKeys.get(i), left.stored.length)));
            }
            return keys;
        }

        private static int joinColumn(Side side, int stored, int offset) {
            for (int i = 0; i < side.stored.length; i++) {
                if (side.stored[i] == stored) {
                    return offset + i;
                }
            }
            throw new IllegalStateException("no join column for stored column " + stored);
        }
    }

    /// The stored row of a side (before the casts of a hash join), for JoinInfo: the build's input, plus the GLOBAL time.
    private static RelNode stored(Side side) {
        return side.timeField < 0 ? new StoredRow(side.build, side.storedWidth) : side.build;
    }

    /** A stand-in with the width of a GLOBAL side's stored row (its input and the time), for JoinInfo. */
    private static final class StoredRow extends org.apache.calcite.rel.AbstractRelNode {
        StoredRow(RelNode input, int width) {
            super(input.getCluster(), input.getTraitSet());
            RelDataTypeFactory types = input.getCluster().getTypeFactory();
            RelDataTypeFactory.Builder row = types.builder().addAll(input.getRowType().getFieldList());
            row.add("global_window_time", types.createSqlType(SqlTypeName.UBIGINT));
            this.rowType = row.uniquify().build();
            assert rowType.getFieldCount() == width;
        }
    }

    /** Whether the rules convert the join as a window join (not a GLOBAL one). */
    public static boolean isWindowJoin(Join join) {
        return analyze(join, false) != null;
    }

    /** The join as the rules convert it, or null: not a window join (nor, with finite inputs, a GLOBAL one). */
    public static Analysis analyze(Join join, boolean finiteInputs) {
        WindowJoin.Type type = switch (join.getJoinType()) {
            case INNER -> WindowJoin.Type.INNER;
            case LEFT -> WindowJoin.Type.LEFT;
            case RIGHT -> WindowJoin.Type.RIGHT;
            case FULL -> WindowJoin.Type.FULL;
            case ASOF -> WindowJoin.Type.ASOF;
            case LEFT_ASOF -> WindowJoin.Type.LEFT_ASOF;
            default -> null;
        };
        if (type == null) {
            return null;
        }
        NesMetadataQuery mq = (NesMetadataQuery) join.getCluster().getMetadataQuery();
        Side left = side(join.getLeft(), mq);
        Side right = side(join.getRight(), mq);
        int leftWidth = join.getLeft().getRowType().getFieldCount();
        RexNode match = join instanceof org.apache.calcite.rel.core.AsofJoin asof ? asof.getMatchCondition() : null;
        if (left.window == null && right.window == null) {
            if (!finiteInputs) {
                return null;
            }
            /// GLOBAL: the stored rows are the inputs and their constant times.
            RexShuttle toStored = new RexShuttle() {
                @Override
                public RexNode visitInputRef(RexInputRef ref) {
                    return ref.getIndex() < leftWidth ? ref : new RexInputRef(ref.getIndex() + 1, ref.getType());
                }
            };
            RexNode condition = join.getCondition().isAlwaysTrue() ? null : join.getCondition().accept(toStored);
            int[] output = new int[join.getRowType().getFieldCount()];
            for (int i = 0; i < output.length; i++) {
                output[i] = 2 + (i < leftWidth ? i : i + 1);
            }
            return new Analysis(left, right, type, WindowAggregate.Kind.GLOBAL, 0, 0, condition,
                match == null ? null : match.accept(toStored), output);
        }
        if (left.window == null || right.window == null || !left.window.sameWindow(right.window)) {
            return null;
        }
        int[] windowColumn = new int[join.getRowType().getFieldCount()];
        int[] storedColumn = new int[windowColumn.length];
        for (int i = 0; i < windowColumn.length; i++) {
            Side side = i < leftWidth ? left : right;
            int column = i < leftWidth ? i : i - leftWidth;
            windowColumn[i] = side.windowColumn[column];
            storedColumn[i] = side == left ? side.stored[column] : left.storedWidth + side.stored[column];
        }
        if (match != null && RelOptUtil.InputFinder.bits(match).asList().stream().anyMatch(i -> windowColumn[i] >= 0)) {
            return null;
        }
        boolean joinsOnWindow = false;
        List<RexNode> remaining = new ArrayList<>();
        for (RexNode conjunct : RelOptUtil.conjunctions(join.getCondition())) {
            if (isWindowEquality(conjunct, leftWidth, windowColumn)) {
                joinsOnWindow = true;
            } else if (RelOptUtil.InputFinder.bits(conjunct).asList().stream().anyMatch(i -> windowColumn[i] >= 0)) {
                return null; // another condition on the window columns: the probe has one START and END only
            } else {
                remaining.add(conjunct);
            }
        }
        if (!joinsOnWindow) {
            return null;
        }
        RexShuttle toStored = new RexShuttle() {
            @Override
            public RexNode visitInputRef(RexInputRef ref) {
                return new RexInputRef(storedColumn[ref.getIndex()], ref.getType());
            }
        };
        RexNode condition = remaining.isEmpty() ? null
            : RexUtil.composeConjunction(join.getCluster().getRexBuilder(), remaining).accept(toStored);
        int[] output = new int[windowColumn.length];
        for (int i = 0; i < output.length; i++) {
            output[i] = windowColumn[i] >= 0 ? windowColumn[i] : 2 + storedColumn[i];
        }
        WindowColumns.Window window = left.window;
        return new Analysis(left, right, type, window.kind(), window.sizeMs(), window.slideMs(), condition,
            match == null ? null : match.accept(toStored), output);
    }

    /**
     * A side: a window function (a stream: the build stores its input), an input with a tumbling window in its rows (an
     * aggregated stream: the build stores it whole, with its first window start as event time), or an input without a
     * window (GLOBAL: the build stores it whole, with a constant time).
     */
    private static Side side(RelNode input, NesMetadataQuery mq) {
        RelNode rel = logical(input);
        int width = input.getRowType().getFieldCount();
        WindowColumns.Window window = mq.getWindowColumns(rel);
        int[] identity = java.util.stream.IntStream.range(0, width).toArray();
        int[] windowColumn = new int[width];
        java.util.Arrays.fill(windowColumn, -1);
        if (window != null) {
            window.starts().forEach(i -> windowColumn[i] = 0);
            window.ends().forEach(i -> windowColumn[i] = 1);
        }
        TableFunctionScan scan = windowFunction(input);
        if (window != null && scan != null) {
            WindowAggregate.Builder spec = WindowAggregate.newBuilder();
            WindowAggregateRule.parseWindow((RexCall) scan.getCall(), spec);
            RelNode build = scan.getInputs().get(0);
            int buildWidth = build.getRowType().getFieldCount();
            /// Through the projections: each column's column of the window function, which passes its input's on.
            int[] stored = java.util.stream.IntStream.range(0, width).map(i -> {
                int column = windowFunctionColumn(input, i);
                return column < buildWidth ? column : -1;
            }).toArray();
            return new Side(build, spec.getTimeField(), buildWidth, stored, windowColumn, window);
        }
        if (window != null) {
            if (window.kind() != WindowAggregate.Kind.TUMBLING || window.starts().isEmpty()) {
                return new Side(input, -1, width, identity, windowColumn, null);
            }
            return new Side(input, window.starts().get(0), width, identity, windowColumn, window);
        }
        return new Side(input, -1, width + 1, identity, windowColumn, null);
    }

    /**
     * The window function (TUMBLE/HOP) of a stream side: the side itself, or below projections of plain columns; null if
     * the side is none. Its builds store the window function's input, so the window function has no operator of its own.
     */
    public static TableFunctionScan windowFunction(RelNode side) {
        RelNode rel = logical(side);
        while (rel instanceof org.apache.calcite.rel.core.Project project
            && project.getProjects().stream().allMatch(e -> e instanceof RexInputRef)) {
            rel = logical(project.getInput());
        }
        return rel instanceof TableFunctionScan scan && scan.getInputs().size() == 1 && scan.getCall() instanceof RexCall call
            && WindowAggregateRule.parseWindow(call, WindowAggregate.newBuilder()) ? scan : null;
    }

    /// The column of the side's window function that column i of the side is (through its projections).
    private static int windowFunctionColumn(RelNode side, int i) {
        RelNode rel = logical(side);
        while (rel instanceof org.apache.calcite.rel.core.Project project) {
            i = ((RexInputRef) project.getProjects().get(i)).getIndex();
            rel = logical(project.getInput());
        }
        return i;
    }

    /** left.window_start = right.window_start or left.window_end = right.window_end. */
    private static boolean isWindowEquality(RexNode conjunct, int leftWidth, int[] windowColumn) {
        if (conjunct.getKind() != SqlKind.EQUALS
            || !(((RexCall) conjunct).getOperands().get(0) instanceof RexInputRef a)
            || !(((RexCall) conjunct).getOperands().get(1) instanceof RexInputRef b)) {
            return false;
        }
        boolean oneLeftOneRight = (a.getIndex() < leftWidth) != (b.getIndex() < leftWidth);
        return oneLeftOneRight && windowColumn[a.getIndex()] >= 0 && windowColumn[a.getIndex()] == windowColumn[b.getIndex()];
    }

    /** The logical operator behind a planner's placeholder (Volcano's subsets: the operator as registered). */
    static RelNode logical(RelNode node) {
        if (node instanceof HepRelVertex vertex) {
            return vertex.getCurrentRel();
        }
        if (node instanceof RelSubset subset) {
            for (RelNode rel : subset.getRelList()) {
                if (!(rel instanceof NesPhysical.NesRel) && !(rel instanceof RelSubset)) {
                    return rel;
                }
            }
            RelNode original = subset.getOriginal();
            return original != null ? original : node;
        }
        return node;
    }

    /** The physical operators of the join, as a hash join (on the keys of the condition) or a nested-loop join. */
    private static RelNode convert(Join join, Analysis analysis, boolean hash) {
        RelOptCluster cluster = join.getCluster();
        RelTraitSet traits = join.getTraitSet().replace(NES);
        RexBuilder rexBuilder = cluster.getRexBuilder();
        RelDataTypeFactory types = cluster.getTypeFactory();
        boolean global = analysis.kind == WindowAggregate.Kind.GLOBAL;

        RelNode left = buildInput(cluster, traits, analysis.left);
        RelNode right = buildInput(cluster, traits, analysis.right);
        int leftWidth = left.getRowType().getFieldCount();
        int leftTime = global ? leftWidth - 1 : analysis.left.timeField;
        int rightTime = global ? right.getRowType().getFieldCount() - 1 : analysis.right.timeField;

        /// The probe's row: START, END, the left stored row, the right stored row (nullable for the side an outer join pads).
        boolean leftNullable = analysis.type == WindowJoin.Type.RIGHT || analysis.type == WindowJoin.Type.FULL;
        boolean rightNullable = analysis.type == WindowJoin.Type.LEFT || analysis.type == WindowJoin.Type.FULL
            || analysis.type == WindowJoin.Type.LEFT_ASOF;
        RelDataType windowType = global ? types.createSqlType(SqlTypeName.BIGINT) : windowType(join, analysis);
        RelDataTypeFactory.Builder probeRow = types.builder().add("START", windowType).add("END", windowType);
        for (RelDataTypeField field : left.getRowType().getFieldList()) {
            probeRow.add(field.getName(), types.createTypeWithNullability(field.getType(), leftNullable || field.getType().isNullable()));
        }
        for (RelDataTypeField field : right.getRowType().getFieldList()) {
            probeRow.add(field.getName(), types.createTypeWithNullability(field.getType(), rightNullable || field.getType().isNullable()));
        }
        RelDataType probeRowType = probeRow.uniquify().build();
        List<String> names = probeRowType.getFieldNames();

        /// A hash join compares its keys in one type: a key whose side has another type gets a column cast to it.
        PhysicalRules.Assignments leftCasts = new PhysicalRules.Assignments(left);
        PhysicalRules.Assignments rightCasts = new PhysicalRules.Assignments(right);
        List<Integer> leftKeys = new ArrayList<>();
        List<Integer> rightKeys = new ArrayList<>();
        RexNode condition = analysis.condition;
        List<RexNode> residual = List.of();
        if (hash) {
            JoinInfo info = JoinInfo.of(left, right, condition);
            residual = info.nonEquiConditions;
            for (int i = 0; i < info.leftKeys.size(); i++) {
                RelDataType l = left.getRowType().getFieldList().get(info.leftKeys.get(i)).getType();
                RelDataType r = right.getRowType().getFieldList().get(info.rightKeys.get(i)).getType();
                RelDataType common = l.equals(r) ? l : types.leastRestrictive(List.of(l, r));
                if (common == null) {
                    throw new UnsupportedOperationException("cannot join keys of types " + l + " and " + r);
                }
                int leftKey = info.leftKeys.get(i);
                int rightKey = info.rightKeys.get(i);
                leftKeys.add(l.equals(common) ? leftKey : leftCasts.add(rexBuilder.makeAbstractCast(common,
                    new RexInputRef(leftKey, l), false), names.get(2 + leftKey) + "_KEY"));
                rightKeys.add(r.equals(common) ? rightKey : rightCasts.add(rexBuilder.makeAbstractCast(common,
                    new RexInputRef(rightKey, r), false), names.get(2 + leftWidth + rightKey) + "_KEY"));
            }
        }
        left = leftCasts.map(cluster, traits);
        right = rightCasts.map(cluster, traits);
        RelDataType leftStored = stored(types, left, names.subList(2, 2 + leftWidth));
        RelDataType rightStored = stored(types, right, names.subList(2 + leftWidth, names.size()));
        int leftStoredWidth = leftStored.getFieldCount();
        /// The condition and residual read [left stored row..., right stored row...], which the casts widened.
        RexShuttle toStored = new RexShuttle() {
            @Override
            public RexNode visitInputRef(RexInputRef ref) {
                return ref.getIndex() < leftWidth ? ref : new RexInputRef(ref.getIndex() - leftWidth + leftStoredWidth, ref.getType());
            }
        };
        residual = residual.stream().map(r -> r.accept(toStored)).toList();
        RexNode matchCondition = analysis.matchCondition == null ? null : analysis.matchCondition.accept(toStored);
        if (hash) {
            List<RexNode> equalities = new ArrayList<>();
            for (int i = 0; i < leftKeys.size(); i++) {
                equalities.add(rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                    new RexInputRef(leftKeys.get(i), leftStored.getFieldList().get(leftKeys.get(i)).getType()),
                    new RexInputRef(leftStoredWidth + rightKeys.get(i), rightStored.getFieldList().get(rightKeys.get(i)).getType())));
            }
            condition = RexUtil.composeConjunction(rexBuilder, equalities);
        } else {
            condition = condition == null ? null : condition.accept(toStored);
            /// The columns the condition reads, per side (our nested-loop join takes them as its keys).
            if (condition != null) {
                RelOptUtil.InputFinder.bits(condition).asList()
                    .forEach(i -> (i < leftStoredWidth ? leftKeys : rightKeys).add(i < leftStoredWidth ? i : i - leftStoredWidth));
            }
        }

        WindowJoin spec = WindowJoin.newBuilder()
            .setKind(analysis.kind)
            .setSizeMs(global ? GLOBAL_WINDOW_SIZE_MS : analysis.sizeMs)
            .setSlideMs(global ? GLOBAL_WINDOW_SIZE_MS : analysis.slideMs)
            .setLeftTimeField(leftTime)
            .setRightTimeField(rightTime)
            .setType(analysis.type)
            .setImplementation(hash ? WindowJoin.Implementation.HASH_JOIN : WindowJoin.Implementation.NESTED_LOOP_JOIN)
            .build();
        JoinState state = new JoinState(spec, leftStored, rightStored, leftKeys, rightKeys);
        RelNode leftBuild = new JoinBuild(cluster, traits, left, state, false, leftTime, all(left));
        RelNode rightBuild = new JoinBuild(cluster, traits, right, state, true, rightTime, all(right));
        RelNode probe = new JoinProbe(cluster, traits, List.of(leftBuild, rightBuild), state, condition, residual, matchCondition,
            probeRowType);

        /// The Join's row: each column from the probe (a window column from START or END), cast where its type differs
        /// (e.g. the window columns of the side an outer join pads, which Calcite types nullable).
        PhysicalRules.Assignments casts = new PhysicalRules.Assignments(probe);
        List<Integer> fields = new ArrayList<>();
        for (int i = 0; i < analysis.output.length; i++) {
            int column = analysis.output[i];
            RelDataType have = probe.getRowType().getFieldList().get(column).getType();
            RelDataType want = join.getRowType().getFieldList().get(i).getType();
            fields.add(have.equals(want) ? column
                : casts.add(rexBuilder.makeAbstractCast(want, new RexInputRef(column, have), false), join.getRowType().getFieldNames().get(i)));
        }
        return new Retain(cluster, traits, casts.map(cluster, traits), fields);
    }

    /** The physical input of a side's build: with watermarks from its event time, or (GLOBAL) a constant time appended. */
    private static RelNode buildInput(RelOptCluster cluster, RelTraitSet traits, Side side) {
        if (side.timeField >= 0) {
            return PhysicalRules.watermarked(cluster, traits, side.build, side.timeField);
        }
        /// GLOBAL: event time 0 for every row, so that the window [0, size) holds every row and only the end of the
        /// stream closes it.
        RexBuilder rexBuilder = cluster.getRexBuilder();
        RelNode converted = ConverterRule.convert(side.build, traits);
        PhysicalRules.Assignments time = new PhysicalRules.Assignments(converted);
        int field = time.add(rexBuilder.makeAbstractCast(rexBuilder.getTypeFactory().createSqlType(SqlTypeName.UBIGINT),
            rexBuilder.makeExactLiteral(java.math.BigDecimal.ZERO), false), "global_window_time");
        RelNode timed = time.map(cluster, traits);
        return nes.calcite.metadata.NesMetadataQuery.watermarked(side.build) ? timed : new WatermarkAssigner(cluster, traits, timed, field);
    }

    /** The type of the window columns: never null, as every joined row has its window. */
    private static RelDataType windowType(Join join, Analysis analysis) {
        for (int i = 0; i < analysis.output.length; i++) {
            if (analysis.output[i] < 2) {
                return join.getCluster().getTypeFactory().createTypeWithNullability(join.getRowType().getFieldList().get(i).getType(), false);
            }
        }
        throw new IllegalStateException("a window join without window columns: " + join);
    }

    /// The row type of the input with the given names for its first columns, and for the rest (cast keys) their names
    /// in the input, unless another stored column has that name.
    private static RelDataType stored(RelDataTypeFactory types, RelNode input, List<String> names) {
        List<String> all = new ArrayList<>(names);
        while (all.size() < input.getRowType().getFieldCount()) {
            String name = input.getRowType().getFieldNames().get(all.size());
            all.add(all.stream().anyMatch(name::equalsIgnoreCase) ? PhysicalRules.freshName(name, all) : name);
        }
        return types.createStructType(input.getRowType().getFieldList().stream().map(RelDataTypeField::getType).toList(), all);
    }

    private static List<Integer> all(RelNode node) {
        return java.util.stream.IntStream.range(0, node.getRowType().getFieldCount()).boxed().toList();
    }
}
