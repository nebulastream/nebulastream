package nes.calcite.physical;

import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;

/**
 * A logical operator without inputs whose rows an engine operator produces: a physical source, an anonymous source, the
 * receiving end of a network channel, an async stage's source. One rule converts them all (PhysicalRules.LeafRule): the
 * engine operator, and a Scan that reads its rows. A new kind of leaf implements this interface and needs no rule.
 */
public interface NesLeaf extends RelNode {
    /** The engine operator that produces the rows (a Source: of the catalog, in FROM, or a channel's), in the physical traits. */
    RelNode physicalLeaf(RelTraitSet traits);

    /** What the leaf reads, for the step report (e.g. "reads physical source 1 on worker-1"). */
    String reason();
}
