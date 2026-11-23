package nes.calcite.metadata;

import org.apache.calcite.linq4j.tree.Types;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.metadata.Metadata;
import org.apache.calcite.rel.metadata.MetadataDef;
import org.apache.calcite.rel.metadata.MetadataHandler;
import org.apache.calcite.rel.metadata.RelMetadataQuery;

/**
 * Metadata: whether an operator's rows carry watermarks, so that a window operator needs no assigner before it (and must
 * not get one: their event times are not in order). The assigners after the sources and the window operators give them,
 * and a channel keeps them (its source says so, CarriesWatermarks); a join's rows carry the ends of its windows; filters,
 * projections and unions keep their inputs'. The handler is RelMdWatermarked; ask NesMetadataQuery.
 */
public interface Watermarked extends Metadata {
    MetadataDef<Watermarked> DEF = MetadataDef.of(Watermarked.class, Handler.class,
        Types.lookupMethod(Watermarked.class, "isWatermarked"));

    Boolean isWatermarked();

    /** Handler: one method per operator class (RelMdWatermarked). */
    interface Handler extends MetadataHandler<Watermarked> {
        Boolean isWatermarked(RelNode rel, RelMetadataQuery mq);

        @Override
        default MetadataDef<Watermarked> getDef() {
            return DEF;
        }
    }
}
