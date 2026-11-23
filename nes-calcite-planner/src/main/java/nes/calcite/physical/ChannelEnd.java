package nes.calcite.physical;

/**
 * An end of a channel (Channels): between two workers (a Network sink sends, a Network source receives; see Placement), or
 * within an async stage (a Handoff sink, an Async source; see AsyncStages). A Sink or Source that is no channel's end has
 * no channel.
 */
public interface ChannelEnd extends NesOperator {
    /** The channel, or null if the operator is no channel's end (the query's sink, a source of the catalog). */
    String channel();

    /** Whether it sends over the channel (else it receives). */
    boolean sends();
}
