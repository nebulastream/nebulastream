package nes.calcite.logical;

import java.util.List;
import java.util.Set;
import nes.calcite.metadata.NesMetadataQuery;
import nes.calcite.metadata.WindowColumns;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexNode;

/**
 * An outer window join (LEFT, RIGHT, FULL) as Calcite's Join, but its window columns are never null: every joined row
 * has its window, also a row that the join pads with NULLs (JoinRules give both sides' window columns the probe's START
 * and END). Calcite types the window columns of a padded side nullable, so COALESCE(l.window_start, r.window_start)
 * would stay nullable, unlike the sink's column.
 */
public final class NesOuterWindowJoin extends Join {
    public NesOuterWindowJoin(RelOptCluster cluster, RelTraitSet traits, RelNode left, RelNode right, RexNode condition,
                              JoinRelType joinType) {
        super(cluster, traits, List.of(), left, right, condition, Set.of(), joinType);
    }

    @Override
    protected RelDataType deriveRowType() {
        RelDataType calcite = super.deriveRowType();
        NesMetadataQuery mq = (NesMetadataQuery) getCluster().getMetadataQuery();
        WindowColumns.Window left = mq.getWindowColumns(getLeft());
        WindowColumns.Window right = mq.getWindowColumns(getRight());
        int leftWidth = getLeft().getRowType().getFieldCount();
        java.util.Set<Integer> window = new java.util.HashSet<>();
        if (left != null) {
            window.addAll(left.starts());
            window.addAll(left.ends());
        }
        if (right != null) {
            right.starts().forEach(i -> window.add(leftWidth + i));
            right.ends().forEach(i -> window.add(leftWidth + i));
        }
        RelDataTypeFactory types = getCluster().getTypeFactory();
        RelDataTypeFactory.Builder row = types.builder();
        List<RelDataTypeField> fields = calcite.getFieldList();
        for (int i = 0; i < fields.size(); i++) {
            RelDataType type = fields.get(i).getType();
            row.add(fields.get(i).getName(), window.contains(i) ? types.createTypeWithNullability(type, false) : type);
        }
        return row.build();
    }

    @Override
    public Join copy(RelTraitSet traitSet, RexNode conditionExpr, RelNode left, RelNode right, JoinRelType joinType,
                     boolean semiJoinDone) {
        return new NesOuterWindowJoin(getCluster(), traitSet, left, right, conditionExpr, joinType);
    }

    /**
     * The plan with each outer window join (JoinRules.analyze) as a NesOuterWindowJoin, below a projection that casts its
     * window columns to Calcite's nullable types again, so that the operators above it stay valid; the planner removes
     * these casts at the result row (Planner.nonNullResults).
     */
    public static RelNode retype(RelNode plan, java.util.function.Predicate<Join> isWindowJoin) {
        return plan.accept(new org.apache.calcite.rel.RelHomogeneousShuttle() {
            @Override
            public RelNode visit(RelNode other) {
                RelNode node = super.visit(other);
                if (!(node instanceof Join join) || node instanceof NesOuterWindowJoin || join.getJoinType() == JoinRelType.INNER
                    || !join.getJoinType().projectsRight() || !isWindowJoin.test(join)) {
                    return node;
                }
                RelNode retyped = new NesOuterWindowJoin(join.getCluster(), join.getTraitSet(), join.getLeft(), join.getRight(),
                    join.getCondition(), join.getJoinType());
                return org.apache.calcite.plan.RelOptUtil.createCastRel(retyped, join.getRowType(), false);
            }
        });
    }
}
