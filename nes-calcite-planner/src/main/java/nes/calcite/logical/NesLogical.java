package nes.calcite.logical;

import nes.calcite.Planner;
import java.util.ArrayList;
import java.util.List;
import nes.calcite.proto.PhysicalSource;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.AbstractRelNode;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;

/**
 * Logical operators for placement (Placement), in Calcite's logical convention: the plan is placed before it becomes
 * physical operators, operator by operator, as our own optimizer places logical operators.
 */
public final class NesLogical {
    private NesLogical() {}

    /**
     * Reads one physical source of a logical source; it runs on the source's worker. A TableScan of the logical source's
     * table, so that Calcite's rules and metadata handle it as a table (e.g. RelFieldTrimmer trims its unused columns,
     * column origins find its columns).
     */
    public static final class PhysicalSourceScan extends TableScan implements NesSource, nes.calcite.physical.NesLeaf {
        public final PhysicalSource physicalSource;

        PhysicalSourceScan(RelOptCluster cluster, RelTraitSet traits, RelOptTable table, PhysicalSource physicalSource) {
            super(cluster, traits, List.of(), table);
            this.physicalSource = physicalSource;
        }

        @Override
        public String host() {
            if (physicalSource.getHost().isEmpty()) {
                throw new nes.calcite.PlacementFailure("physical source " + physicalSource.getId() + " has no host");
            }
            return physicalSource.getHost();
        }

        @Override
        public String label() {
            return "SOURCE(" + getTable().getQualifiedName().get(getTable().getQualifiedName().size() - 1) + ")";
        }

        @Override
        public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
            return new PhysicalSourceScan(getCluster(), traitSet, table, physicalSource);
        }

        @Override
        public RelNode physicalLeaf(RelTraitSet traits) {
            return new nes.calcite.physical.NesPhysical.Source(getCluster(), traits, table, physicalSource);
        }

        @Override
        public String reason() {
            return "reads physical source " + physicalSource.getId() + " on " + physicalSource.getHost();
        }

        @Override
        public double estimateRowCount(org.apache.calcite.rel.metadata.RelMetadataQuery mq) {
            return 100;
        }

        @Override
        public RelWriter explainTerms(RelWriter pw) {
            return super.explainTerms(pw).item("physicalSource", physicalSource.getId());
        }
    }

    /**
     * A windowed aggregation as the placement and the physical operators see it (Windows.lower makes it from a
     * NesWindowAggregate after the rules): it reads the rows of the window, with the window in spec. The output is the
     * NesWindowAggregate's. The engine's probe emits window start, window end, the keys and the aggregates (spec's order,
     * maybe with an extra COUNT(*)); probeColumns is the probe column of each output column.
     */
    public static final class WindowAggregation extends org.apache.calcite.rel.SingleRel implements WindowOperator {
        public final nes.calcite.proto.WindowAggregate spec;
        public final List<Integer> probeColumns;

        WindowAggregation(RelOptCluster cluster, RelTraitSet traits, RelNode rows, nes.calcite.proto.WindowAggregate spec,
                          List<Integer> probeColumns, RelDataType rowType) {
            super(cluster, traits, rows);
            this.spec = spec;
            this.probeColumns = List.copyOf(probeColumns);
            this.rowType = rowType;
        }

        @Override
        public int timeField(int input) {
            return spec.getTimeField();
        }

        @Override
        public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
            return new WindowAggregation(getCluster(), traitSet, sole(inputs), spec, probeColumns, rowType);
        }

        @Override
        public RelWriter explainTerms(RelWriter pw) {
            return super.explainTerms(pw).item("spec", com.google.protobuf.TextFormat.printer().emittingSingleLine(true).printToString(spec));
        }
    }

    /** The plan with each NesWindowAggregate as a WindowAggregation. */
    public static RelNode lowerWindows(RelNode plan) {
        return plan.accept(new org.apache.calcite.rel.RelHomogeneousShuttle() {
            @Override
            public RelNode visit(RelNode other) {
                RelNode node = super.visit(other);
                if (!(node instanceof NesWindowAggregate aggregate)) {
                    return node;
                }
                nes.calcite.proto.WindowAggregate spec = aggregate.spec();
                int keys = spec.getGroupKeysCount();
                List<Integer> probeColumns = new ArrayList<>();
                for (int i = 0; i < keys; i++) {
                    probeColumns.add(2 + i);
                }
                if (!aggregate.global) {
                    probeColumns.add(0);
                    probeColumns.add(1);
                }
                for (int i = 0; i < aggregate.getAggCallList().size(); i++) {
                    probeColumns.add(2 + keys + i);
                }
                return new WindowAggregation(aggregate.getCluster(), aggregate.getTraitSet(), aggregate.rows(), spec, probeColumns,
                    aggregate.getRowType());
            }
        });
    }

    /**
     * Sets the watermarks of the rows of one source from their event time in timeField. It is the first operator after
     * the source (Watermarks.assign), so it runs on the source's worker (Placement) and every row of the source, also one
     * that a later filter drops, advances the watermark.
     */
    public static final class WatermarkAssigner extends org.apache.calcite.rel.SingleRel implements Pinned, CarriesWatermarks {
        public final int timeField;

        public WatermarkAssigner(RelOptCluster cluster, RelTraitSet traits, RelNode input, int timeField) {
            super(cluster, traits, input);
            this.timeField = timeField;
        }

        /** The worker of its source: it belongs to reading the source (and, as the source, costs no capacity). */
        @Override
        public String host() {
            return input instanceof NesSource source ? source.host() : null;
        }

        @Override
        public String label() {
            return "the watermark assigner after " + (input instanceof NesSource source ? source.label() : "its input");
        }

        @Override
        public boolean watermarked() {
            return true;
        }

        @Override
        public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
            return new WatermarkAssigner(getCluster(), traitSet, inputs.get(0), timeField);
        }

        @Override
        public RelWriter explainTerms(RelWriter pw) {
            return super.explainTerms(pw).item("time", getRowType().getFieldNames().get(timeField));
        }
    }

    /** The rows that another worker sends over a network channel: the receiving end of a cut between two workers. */
    public static final class NetworkSource extends AbstractRelNode implements CarriesWatermarks, nes.calcite.physical.NesLeaf {
        public final String channel;
        public final String upstreamHost;
        /// Whether the sent rows carry watermarks (from an assigner after their sources or from a window operator), which
        /// must not be reassigned.
        public final boolean watermarked;
        /// The engine's source of the channel (a Network source, Channels.networkSource).
        public final nes.calcite.proto.AnonymousSource descriptor;

        public NetworkSource(RelOptCluster cluster, RelTraitSet traits, RelDataType rowType, String channel, String upstreamHost,
            boolean watermarked, nes.calcite.proto.AnonymousSource descriptor) {
            super(cluster, traits);
            this.rowType = rowType;
            this.channel = channel;
            this.upstreamHost = upstreamHost;
            this.watermarked = watermarked;
            this.descriptor = descriptor;
        }

        @Override
        public boolean watermarked() {
            return watermarked;
        }

        @Override
        public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
            return new NetworkSource(getCluster(), traitSet, rowType, channel, upstreamHost, watermarked, descriptor);
        }

        /** The rows arrive in the native format. */
        @Override
        public RelNode physicalLeaf(RelTraitSet traits) {
            return nes.calcite.physical.NesPhysical.Source.channel(getCluster(), traits, descriptor, rowType, channel,
                java.util.Map.of("from", upstreamHost));
        }

        @Override
        public String reason() {
            return "receives the rows of " + upstreamHost;
        }

        @Override
        public RelWriter explainTerms(RelWriter pw) {
            return super.explainTerms(pw).item("from", upstreamHost).item("channel", channel).itemIf("watermarked", true, watermarked);
        }
    }

    /**
     * The consumer half of an async stage (NesAsyncStage), split off after the placement (AsyncStages.split): receives the
     * rows that the stage's producer part hands off over the channel on the same worker, with an empty field reserved for
     * each value of each call, and fills these fields with the calls' values. The rows keep their watermarks.
     */
    public static final class AsyncSource extends AbstractRelNode implements CarriesWatermarks, nes.calcite.physical.NesLeaf {
        public final String channel;
        /// Over the handed-off row; call i fills the fields of its values, after those of the calls before it.
        public final List<RexNode> calls;
        public final boolean watermarked;

        public AsyncSource(RelOptCluster cluster, RelTraitSet traits, RelDataType rowType, String channel, List<RexNode> calls,
                           boolean watermarked) {
            super(cluster, traits);
            this.rowType = rowType;
            this.channel = channel;
            this.calls = List.copyOf(calls);
            this.watermarked = watermarked;
        }

        @Override
        public boolean watermarked() {
            return watermarked;
        }

        @Override
        public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
            return new AsyncSource(getCluster(), traitSet, rowType, channel, calls, watermarked);
        }

        @Override
        public RelNode physicalLeaf(RelTraitSet traits) {
            return nes.calcite.physical.NesPhysical.Source.channel(getCluster(), traits,
                nes.calcite.physical.Channels.asyncSource(channel, calls, rowType.getFieldNames()), rowType, channel,
                java.util.Map.of("calls", calls));
        }

        @Override
        public String reason() {
            return "receives the rows that the async stage's producer part hands off on this worker, and evaluates its "
                + calls.size() + " call(s) outside the pipeline";
        }

        @Override
        public RelWriter explainTerms(RelWriter pw) {
            RelWriter writer = super.explainTerms(pw).item("channel", channel);
            List<String> names = rowType.getFieldNames();
            int field = names.size() - calls.stream().mapToInt(NesAsyncStage::outputs).sum();
            for (RexNode call : calls) {
                writer.item(names.get(field), call);
                field += NesAsyncStage.outputs(call);
            }
            return writer;
        }
    }

    /** Holds the parts of a placed plan, so that the planner turns all of them into physical operators at once. */
    public static final class Parts extends AbstractRelNode {
        private List<RelNode> inputs;

        public Parts(RelOptCluster cluster, RelTraitSet traits, List<RelNode> inputs) {
            super(cluster, traits);
            this.inputs = new ArrayList<>(inputs);
            this.rowType = cluster.getTypeFactory().builder().build();
        }

        @Override
        public List<RelNode> getInputs() {
            return inputs;
        }

        @Override
        public void replaceInput(int ordinalInParent, RelNode p) {
            inputs.set(ordinalInParent, p);
        }

        @Override
        public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
            return new Parts(getCluster(), traitSet, inputs);
        }

        @Override
        public RelWriter explainTerms(RelWriter pw) {
            for (int i = 0; i < inputs.size(); i++) {
                pw.input("part#" + i, inputs.get(i));
            }
            return pw;
        }
    }

    /** Replaces each scan of a logical source by a scan of each of its physical sources (a UNION ALL of several). */
    public static RelNode expandSources(RelNode plan) {
        return plan.accept(new org.apache.calcite.rel.RelHomogeneousShuttle() {
            /// Also the tables of subqueries, which are expressions until Calcite removes them.
            private final org.apache.calcite.rex.RexShuttle subqueries = new org.apache.calcite.rex.RexShuttle() {
                @Override
                public org.apache.calcite.rex.RexNode visitSubQuery(org.apache.calcite.rex.RexSubQuery subQuery) {
                    org.apache.calcite.rex.RexSubQuery visited = (org.apache.calcite.rex.RexSubQuery) super.visitSubQuery(subQuery);
                    RelNode expanded = expandSources(visited.rel);
                    return expanded == visited.rel ? visited : visited.clone(expanded);
                }
            };

            @Override
            public RelNode visit(RelNode other) {
                /// Our sources are table scans, too, but already expanded.
                if (other instanceof TableScan scan && !(scan instanceof PhysicalSourceScan)
                    && !(scan instanceof AnonymousSources.NesAnonymousSource)) {
                    return expand(scan);
                }
                return super.visit(other).accept(subqueries);
            }
        });
    }

    private static RelNode expand(TableScan scan) {
        Planner.SourceTable table = scan.getTable().unwrapOrThrow(Planner.SourceTable.class);
        if (table.physicalSources().isEmpty()) {
            throw new UnsupportedOperationException("logical source " + table.name() + " has no physical source");
        }
        List<RelNode> scans = table.physicalSources().stream()
            .map(source -> (RelNode) new PhysicalSourceScan(scan.getCluster(), scan.getTraitSet(), scan.getTable(), source))
            .toList();
        return scans.size() == 1 ? scans.get(0) : LogicalUnion.create(scans, true);
    }
}
