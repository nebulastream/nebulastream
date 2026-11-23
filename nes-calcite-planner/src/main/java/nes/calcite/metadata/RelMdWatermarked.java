package nes.calcite.metadata;

import nes.calcite.logical.CarriesWatermarks;
import nes.calcite.logical.PassesRows;
import org.apache.calcite.plan.hep.HepRelVertex;
import org.apache.calcite.plan.volcano.RelSubset;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.metadata.MetadataDef;
import org.apache.calcite.rel.metadata.ReflectiveRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;

/**
 * The handler of Watermarked: Calcite calls the method for the operator's class (ReflectiveRelMetadataProvider).
 */
public final class RelMdWatermarked implements Watermarked.Handler {
    /** The provider of Watermarked, chained before Calcite's (CachingMetadataHandlerProvider). */
    public static final RelMetadataProvider SOURCE =
        ReflectiveRelMetadataProvider.reflectiveSource(new RelMdWatermarked(), Watermarked.Handler.class);

    private RelMdWatermarked() {}

    @Override
    public MetadataDef<Watermarked> getDef() {
        return Watermarked.DEF;
    }

    private static boolean of(RelNode rel, RelMetadataQuery mq) {
        return ((NesMetadataQuery) mq).isWatermarked(rel);
    }

    /// The inputs all carry watermarks (an operator without inputs carries none).
    private static boolean inputs(RelNode rel, RelMetadataQuery mq) {
        return !rel.getInputs().isEmpty() && rel.getInputs().stream().allMatch(input -> of(input, mq));
    }

    /** Any other operator: one that says so itself (CarriesWatermarks), or passes the rows of its inputs on; else not. */
    @Override
    public Boolean isWatermarked(RelNode rel, RelMetadataQuery mq) {
        if (rel instanceof CarriesWatermarks carrier) {
            return carrier.watermarked();
        }
        return rel instanceof PassesRows && inputs(rel, mq);
    }

    /** Equivalent alternatives carry the same rows: if one of them carries watermarks, all do. */
    public Boolean isWatermarked(RelSubset subset, RelMetadataQuery mq) {
        return subset.getRelList().stream().anyMatch(alternative -> !(alternative instanceof RelSubset) && of(alternative, mq));
    }

    public Boolean isWatermarked(HepRelVertex vertex, RelMetadataQuery mq) {
        return of(vertex.getCurrentRel(), mq);
    }

    /** A join (JoinRules: over windows, or one GLOBAL window): its rows carry the ends of its windows. */
    public Boolean isWatermarked(Join join, RelMetadataQuery mq) {
        return true;
    }

    public Boolean isWatermarked(Filter filter, RelMetadataQuery mq) {
        return inputs(filter, mq);
    }

    public Boolean isWatermarked(Project project, RelMetadataQuery mq) {
        return inputs(project, mq);
    }

    public Boolean isWatermarked(Union union, RelMetadataQuery mq) {
        return inputs(union, mq);
    }
}
