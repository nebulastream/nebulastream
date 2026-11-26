package nes.calcite.steps;

import nes.calcite.sql.InterpretingRexExecutor;
import java.util.ArrayList;
import java.util.List;
import nes.calcite.proto.PlanStep;
import nes.calcite.proto.RuleApplication;
import org.apache.calcite.plan.RelOptListener;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.rel.RelNode;

/**
 * The plan after each step of the planner, for inspection (PlanResponse.steps; on stderr with -Dnes.calcite.trace=true).
 * detailed: also a graph per step, and the plan after each rule of the rule-based steps.
 */
public final class Steps {
    private static final boolean TRACE = Boolean.getBoolean("nes.calcite.trace");

    private final boolean detailed;
    private final List<PlanStep> steps = new ArrayList<>();
    /// The plan after the last step, to mark what a step changed (see changes).
    private RelNode previous;

    public Steps(boolean detailed) {
        this.detailed = detailed;
    }

    public List<PlanStep> list() {
        return steps;
    }

    /** A step that rebuilds the plan (no rules): its result shares identical subtrees again (see Sharing). */
    public RelNode add(String name, String origin, RelNode plan) {
        RelNode sharedPlan = Sharing.share(plan);
        add(name, origin, RelOptUtil.toString(sharedPlan), detailed ? PlanGraph.of(sharedPlan, changes()) : "", List.of(),
            detailed ? input(sharedPlan) : "");
        previous = sharedPlan;
        return sharedPlan;
    }

    public boolean detailed() {
        return detailed;
    }

    /** A step that rebuilds the plan, with the views it expanded (PlanStep.views). */
    public RelNode add(String name, String origin, RelNode plan, List<nes.calcite.proto.ExpandedView> views) {
        RelNode result = add(name, origin, plan);
        int last = steps.size() - 1;
        steps.set(last, steps.get(last).toBuilder().addAllViews(views).build());
        return result;
    }

    /** A view (a query source) as a graph for PlanStep.views, without marks. */
    public static nes.calcite.proto.ExpandedView view(String source, String sql, RelNode plan) {
        RelNode shared = Sharing.share(plan);
        return nes.calcite.proto.ExpandedView.newBuilder().setSource(source).setSql(sql.strip())
            .setPlan(RelOptUtil.toString(shared)).setDot(PlanGraph.of(shared, node -> false)).build();
    }

    /** A step whose result is in parts, e.g. one per worker. */
    public void add(String name, String origin, List<PlanGraph.Part> parts, boolean pipelines) {
        add(name, origin, parts, pipelines, List.of());
    }

    /** A step whose result is in parts, with the plan after each rule (see rules). */
    public void add(String name, String origin, List<PlanGraph.Part> parts, boolean pipelines, List<RuleApplication> rules) {
        StringBuilder text = new StringBuilder();
        for (PlanGraph.Part part : parts) {
            String output = part.output() == null ? "" : part.output().channel() == null ? ", into the sink"
                : java.util.Objects.equals(part.output().downstreamHost(), part.worker()) ? ", handed off to an async stage"
                : ", to " + part.output().downstreamHost();
            text.append(part.worker() == null && output.isEmpty() ? "" : "on " + part.worker() + output + ":\n")
                .append(RelOptUtil.toString(part.plan()));
        }
        add(name, origin, text.toString(), detailed ? PlanGraph.of(parts, node -> false, pipelines) : "", rules, "");
    }

    /** Runs the rules of the program; with detailed, records the plan after each rule that changes it. */
    public RelNode rules(String name, String origin, HepProgram program, RelNode plan) {
        HepPlanner planner = new HepPlanner(program);
        /// Rules fold constants with their planner's executor, and without one with Calcite's compiling RexUtil.EXECUTOR.
        planner.setExecutor(InterpretingRexExecutor.INSTANCE);
        List<RuleApplication> applied = new ArrayList<>();
        if (detailed) {
            planner.addListener(new RelOptListener() {
                /// The plan before the rule that is about to change it, with the operators it matched marked, and its
                /// operators (each by itself, Sharing.local): the rule's output marks those that this plan lacks.
                private String input = "";
                private java.util.Set<String> before = java.util.Set.of();

                @Override
                public void ruleProductionSucceeded(RuleProductionEvent event) {
                    if (event.isBefore()) {
                        java.util.Set<String> matched = new java.util.HashSet<>();
                        for (RelNode rel : event.getRuleCall().rels) {
                            matched.add(RelOptUtil.toString(materialize(rel)));
                        }
                        RelNode plan = materialize(planner.getRoot());
                        input = PlanGraph.input(plan, node -> matched.contains(RelOptUtil.toString(node)));
                        before = Sharing.locals(plan);
                        return;
                    }
                    RelNode now = materialize(planner.getRoot());
                    /// As a step's output (changes): every operator the plan before the rule lacks, not only the root of what
                    /// the rule produced (e.g. a window aggregation and the projection below it, too).
                    java.util.Set<String> lacked = before;
                    org.apache.calcite.plan.RelOptRule rule = event.getRuleCall().getRule();
                    applied.add(RuleApplication.newBuilder().setRule(rule.toString())
                        .setOurs(rule.getClass().getName().startsWith("nes.calcite."))
                        .setPlan(RelOptUtil.toString(now))
                        .setDot(PlanGraph.of(now, node -> !lacked.contains(Sharing.local(node))))
                        .setInputDot(input).build());
                }

                @Override
                public void relEquivalenceFound(RelEquivalenceEvent event) {}

                @Override
                public void ruleAttempted(RuleAttemptedEvent event) {}

                @Override
                public void relDiscarded(RelDiscardedEvent event) {}

                @Override
                public void relChosen(RelChosenEvent event) {}
            });
        }
        planner.setRoot(plan);
        RelNode result = planner.findBestExp();
        add(name, origin, RelOptUtil.toString(result), detailed ? PlanGraph.of(result, changes()) : "", applied,
            detailed ? input(result) : "");
        previous = result;
        return result;
    }

    /**
     * The operators a step changed: those that the plan before the step lacks, each compared by itself (Sharing.local,
     * without its inputs). A removed operator is no longer there; the operator that took its place is marked.
     */
    private java.util.function.Predicate<RelNode> changes() {
        if (previous == null) {
            return node -> false;
        }
        java.util.Set<String> before = Sharing.locals(previous);
        return node -> !before.contains(Sharing.local(node));
    }

    /**
     * The plan before the step (the result of the step before) as a graph, with the operators that the step removes or
     * replaces marked: those that the result lacks, each compared by itself (the counterpart of changes). Empty for the
     * first step.
     */
    private String input(RelNode result) {
        if (previous == null) {
            return "";
        }
        java.util.Set<String> after = Sharing.locals(result);
        return PlanGraph.input(previous, node -> !after.contains(Sharing.local(node)));
    }

    private void add(String name, String origin, String plan, String dot, List<RuleApplication> rules, String inputDot) {
        steps.add(PlanStep.newBuilder().setName(name).setOrigin(origin).setPlan(plan).setDot(dot).addAllRules(rules)
            .setInputDot(inputDot).build());
        if (TRACE) {
            System.err.println("== " + name + "\n" + plan);
            rules.forEach(rule -> System.err.println("  -- " + rule.getRule() + "\n" + rule.getPlan()));
        }
    }

    /** A copy of HepPlanner's current plan (or a part of it) without its vertices. */
    private static RelNode materialize(RelNode node) {
        RelNode current = PlanGraph.unwrap(node);
        List<RelNode> inputs = current.getInputs().stream().map(Steps::materialize).toList();
        return inputs.isEmpty() ? current : current.copy(current.getTraitSet(), inputs);
    }
}
