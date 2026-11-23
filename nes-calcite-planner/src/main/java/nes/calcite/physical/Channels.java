package nes.calcite.physical;

import java.util.ArrayList;
import java.util.List;
import nes.calcite.logical.NesAsyncStage;
import nes.calcite.proto.AnonymousSink;
import nes.calcite.proto.AnonymousSource;
import nes.calcite.proto.NetworkSettings;
import nes.calcite.sql.NesFunctions;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;

/**
 * The descriptors of the channels the planner makes, as NebulaStream's placement makes them (QueryDecomposition): each end
 * of a channel is an anonymous source or sink of the engine, configured by its options.
 * <ul>
 *   <li>Network: between two workers, a Network sink on the sending worker and a Network source on the receiving one.</li>
 *   <li>Async: within an async stage (NesAsyncStage), a Handoff sink and an Async source on one worker. The source
 *   evaluates the stage's calls; its options describe them (CALLS, as JSON).</li>
 * </ul>
 * The source of a channel runs on its part's worker (the engine takes the part's worker as its HOST).
 */
public final class Channels {
    private Channels() {}

    public static final String NETWORK = "Network";
    public static final String HANDOFF = "Handoff";
    public static final String ASYNC = "Async";

    /** The receiving end of a network channel, on the worker with this data address (which it binds). */
    public static AnonymousSource networkSource(String channel, String dataAddress, NetworkSettings settings) {
        AnonymousSource.Builder source = AnonymousSource.newBuilder().setType(NETWORK).putFormatOptions("TYPE", "NATIVE")
            .putSourceOptions("channel", channel);
        putIfSet(source::putSourceOptions, "bind", dataAddress);
        if (settings.hasReceiverQueueSize()) {
            source.putSourceOptions("receiver_queue_size", Long.toString(settings.getReceiverQueueSize()));
        }
        return source.build();
    }

    /** The sending end of a network channel: from the worker with data address bind to the one with dataEndpoint. */
    public static AnonymousSink networkSink(String channel, String bind, String dataEndpoint, NetworkSettings settings) {
        AnonymousSink.Builder sink = AnonymousSink.newBuilder().setType(NETWORK).putOptions("channel", channel)
            .putOptions("output_format", "NATIVE");
        putIfSet(sink::putOptions, "bind", bind);
        putIfSet(sink::putOptions, "data_endpoint", dataEndpoint);
        if (settings.hasMaxPendingAcks()) {
            sink.putOptions("max_pending_acks", Long.toString(settings.getMaxPendingAcks()));
        }
        if (settings.hasSenderQueueSize()) {
            sink.putOptions("sender_queue_size", Long.toString(settings.getSenderQueueSize()));
        }
        if (settings.hasBackpressureUpperThreshold()) {
            sink.putOptions("backpressure_upper_threshold", Long.toString(settings.getBackpressureUpperThreshold()));
        }
        if (settings.hasBackpressureLowerThreshold()) {
            sink.putOptions("backpressure_lower_threshold", Long.toString(settings.getBackpressureLowerThreshold()));
        }
        return sink.build();
    }

    /** The producer end of an async stage: hands its buffers to the stage's Async source. */
    public static AnonymousSink handoff(String channel) {
        return AnonymousSink.newBuilder().setType(HANDOFF).putOptions("channel", channel).putOptions("output_format", "NATIVE").build();
    }

    /**
     * The source of an async stage: receives the handed-off rows (fields: their fields in order, the same as its own, with
     * the fields of the calls' values reserved), evaluates the calls (over these fields) and writes their values.
     */
    public static AnonymousSource asyncSource(String channel, List<RexNode> calls, List<String> fields) {
        return AnonymousSource.newBuilder().setType(ASYNC).putFormatOptions("TYPE", "NATIVE")
            .putSourceOptions("channel", channel)
            .putSourceOptions("calls", callsJson(calls, fields))
            .putSourceOptions("input_fields", String.join(",", fields))
            .build();
    }

    /**
     * The calls as the Async source reads them (AsyncCall, a JSON list): per call its function, its configuration, its
     * arguments (a field, a constant, or a value of an earlier call) and the fields its values go to. A call that a later
     * one reads comes first; equal calls are listed once. The stage's call i writes its values into the fields after the
     * handed-off ones, after those of the calls before it.
     */
    static String callsJson(List<RexNode> calls, List<String> fields) {
        List<RexNode> listed = new ArrayList<>();
        List<StringBuilder> described = new ArrayList<>();
        List<List<String>> outputs = new ArrayList<>();
        int field = fields.size() - calls.stream().mapToInt(NesAsyncStage::outputs).sum();
        for (RexNode call : calls) {
            int index = describe(call, fields, listed, described, outputs);
            for (int value = 0; value < NesAsyncStage.outputs(call); value++) {
                outputs.get(index).add("{\"index\":" + value + ",\"field\":" + json(fields.get(field++)) + "}");
            }
        }
        List<String> json = new ArrayList<>();
        for (int i = 0; i < described.size(); i++) {
            json.add("{\"outputs\":[" + String.join(",", outputs.get(i)) + "]," + described.get(i) + "}");
        }
        return "[" + String.join(",", json) + "]";
    }

    /// The index of the call in the list, listing it (after the calls it reads) if it is not yet.
    private static int describe(RexNode call, List<String> fields, List<RexNode> listed, List<StringBuilder> described,
                                List<List<String>> outputs) {
        int known = listed.indexOf(call);
        if (known >= 0) {
            return known;
        }
        RexCall rexCall = (RexCall) call;
        List<String> arguments = new ArrayList<>();
        for (RexNode argument : rexCall.getOperands()) {
            if (argument instanceof RexInputRef ref) {
                arguments.add("{\"field\":" + json(fields.get(ref.getIndex())) + "}");
            } else if (argument instanceof RexLiteral literal) {
                arguments.add("{\"constant\":" + json(constant(literal)) + "}");
            } else if (argument instanceof RexCall output && output.getOperator() == NesFunctions.ASYNC_OUTPUT) {
                int earlier = describe(output.getOperands().get(0), fields, listed, described, outputs);
                int value = ((RexLiteral) output.getOperands().get(1)).getValueAs(Integer.class);
                arguments.add("{\"call\":" + earlier + ",\"output\":" + value + "}");
            } else if (NesFunctions.isAsync(argument)) {
                arguments.add("{\"call\":" + describe(argument, fields, listed, described, outputs) + ",\"output\":0}");
            } else {
                throw new IllegalStateException("an argument of an async call is a field, a constant or an async call: " + argument);
            }
        }
        listed.add(call);
        /// The function as the engine registers it; its configuration (e.g. a constant argument) is the function's own,
        /// which only the engine's async function knows: none here.
        described.add(new StringBuilder("\"function\":" + json(rexCall.getOperator().getName()) + ",\"configuration\":\"\","
            + "\"arguments\":[" + String.join(",", arguments) + "]"));
        outputs.add(new ArrayList<>());
        return listed.size() - 1;
    }

    /// A constant as its value's text (as the engine's constants are), e.g. 'abc' as abc.
    private static String constant(RexLiteral literal) {
        Object value = literal.getValue2();
        return value == null ? "" : value.toString();
    }

    private static String json(String text) {
        StringBuilder quoted = new StringBuilder("\"");
        for (char c : text.toCharArray()) {
            switch (c) {
                case '"' -> quoted.append("\\\"");
                case '\\' -> quoted.append("\\\\");
                case '\n' -> quoted.append("\\n");
                case '\r' -> quoted.append("\\r");
                case '\t' -> quoted.append("\\t");
                default -> {
                    if (c < 0x20) {
                        quoted.append(String.format("\\u%04x", (int) c));
                    } else {
                        quoted.append(c);
                    }
                }
            }
        }
        return quoted.append('"').toString();
    }

    private static void putIfSet(java.util.function.BiConsumer<String, String> put, String key, String value) {
        if (value != null && !value.isEmpty()) {
            put.accept(key, value);
        }
    }
}
