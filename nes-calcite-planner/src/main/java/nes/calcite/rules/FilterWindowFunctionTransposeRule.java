package nes.calcite.rules;

import java.util.ArrayList;
import java.util.List;
import nes.calcite.metadata.NesMetadataQuery;
import nes.calcite.metadata.WindowColumns;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.tools.RelBuilder;

/**
 * Moves the conjuncts of a Filter above TUMBLE/HOP below it, when they do not read the window columns (WindowColumns):
 * the window function passes the other columns on at the same positions. Calcite's FilterTableFunctionTransposeRule
 * needs column mappings, which the window functions do not have. Then the window functions are directly below the joins,
 * as the physical join rules expect; conjuncts on window_start/window_end stay above.
 */
public final class FilterWindowFunctionTransposeRule extends RelRule<RuleConfig> {
    public static final RelOptRule INSTANCE = RuleConfig.of("NesFilterWindowFunctionTransposeRule",
        b -> b.operand(Filter.class).oneInput(b1 -> b1.operand(TableFunctionScan.class).anyInputs()),
        FilterWindowFunctionTransposeRule::new).toRule();

    private FilterWindowFunctionTransposeRule(RuleConfig config) {
        super(config);
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        Filter filter = call.rel(0);
        TableFunctionScan window = call.rel(1);
        WindowColumns.Window columns = ((NesMetadataQuery) call.getMetadataQuery()).getWindowColumns(window);
        if (columns == null || window.getInputs().size() != 1) {
            return;
        }
        List<RexNode> pushed = new ArrayList<>();
        List<RexNode> kept = new ArrayList<>();
        for (RexNode conjunct : RelOptUtil.conjunctions(filter.getCondition())) {
            boolean readsWindow = RelOptUtil.InputFinder.bits(conjunct).asList().stream()
                .anyMatch(i -> columns.starts().contains(i) || columns.ends().contains(i));
            (readsWindow ? kept : pushed).add(conjunct);
        }
        if (pushed.isEmpty()) {
            return;
        }
        RelBuilder builder = call.builder();
        builder.push(window.getInputs().get(0)).filter(pushed);
        builder.push(window.copy(window.getTraitSet(), List.of(builder.build())));
        builder.filter(kept);
        call.transformTo(builder.build());
    }
}
