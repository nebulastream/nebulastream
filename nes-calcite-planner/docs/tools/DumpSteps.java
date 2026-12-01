import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import nes.calcite.Planner;
import nes.calcite.proto.Field;
import nes.calcite.proto.FieldType;
import nes.calcite.proto.PhysicalSource;
import nes.calcite.proto.PlanRequest;
import nes.calcite.proto.Worker;

/**
 * Plans queries with every planner step in detail (a graph per step, the plan after each rule) and writes them as JSON,
 * for render_steps.py. Topology: worker localhost:8181 -> worker localhost:8282 (workers are named by their gRPC address),
 * the sink on localhost:8282. events has one physical source (on localhost:8181), events2 two (one on each worker),
 * textStream (id, data VARSIZED) one on localhost:8181, flowers (p1, p2 FLOAT32, ts) one on localhost:8181. The model iris
 * reads p1 and p2 and appends setosa and virginica (MODEL_INFERENCE); the source types File and Generator allow inline
 * sources, e.g. TABLE(FILE(schema => ..., file_path => ..., format => 'CSV', host => 'localhost:8181')).
 *
 * A query prefixed with "finite: " is planned with finite inputs (joins and aggregations without a window get a GLOBAL
 * window).
 *
 * java -cp target/nes-calcite-planner.jar docs/tools/DumpSteps.java <out.json> <sql>...
 *
 * With --requests, it plans the requests that a run wrote to $NES_CALCITE_DUMP_REQUESTS (each `<label>.pb`, e.g. one per
 * systest query; see generate_systest_steps.sh) as they were sent, and records each one's label:
 * java -cp target/nes-calcite-planner.jar docs/tools/DumpSteps.java <out.json> --requests <dir>
 */
public class DumpSteps {
    static nes.calcite.proto.Source source(String name, List<Long> ids, List<String> hosts) {
        var b = nes.calcite.proto.Source.newBuilder().setName(name);
        for (String f : List.of("id", "val", "ts")) b.addFields(Field.newBuilder().setName(f).setType(FieldType.UINT64));
        for (int i = 0; i < ids.size(); i++)
            b.addPhysicalSources(PhysicalSource.newBuilder().setId(ids.get(i)).setHost(hosts.get(i)).addAllFieldNames(List.of("ID", "VAL", "TS")));
        return b.build();
    }

    static String q(String s) {
        StringBuilder out = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\t' -> out.append("\\t");
                default -> out.append(c < 0x20 ? String.format("\\u%04x", (int) c) : String.valueOf(c));
            }
        }
        return out.append('"').toString();
    }

    /** The steps (as JSON) of planning the request, and the error that stopped it; from step `from` on. */
    record Planned(List<String> steps, String error) {}

    static Planned steps(PlanRequest request, Planner planner, int from) {
        List<String> steps = new ArrayList<>();
        String error = null;
        try {
            List<nes.calcite.proto.PlanStep> all;
            try {
                all = planner.plan(request).steps();
            } catch (Planner.Failed failed) {
                /// The steps until the error, e.g. of a plan that the physical operators cannot run yet.
                all = failed.steps;
                error = failed.getMessage();
            }
            for (var step : all.subList(Math.min(from, all.size()), all.size())) {
                List<String> rules = step.getRulesList().stream()
                    .map(r -> "{\"rule\":" + q(r.getRule()) + ",\"ours\":" + r.getOurs() + ",\"plan\":" + q(r.getPlan()) + ",\"dot\":" + q(r.getDot())
                        + ",\"input_dot\":" + q(r.getInputDot()) + "}").toList();
                List<String> views = step.getViewsList().stream()
                    .map(v -> "{\"source\":" + q(v.getSource()) + ",\"sql\":" + q(v.getSql()) + ",\"plan\":" + q(v.getPlan())
                        + ",\"dot\":" + q(v.getDot()) + "}").toList();
                steps.add("{\"name\":" + q(step.getName()) + ",\"origin\":" + q(step.getOrigin()) + ",\"plan\":" + q(step.getPlan()) + ",\"dot\":" + q(step.getDot()) + ",\"input_dot\":" + q(step.getInputDot())
                    + ",\"rules\":[" + String.join(",", rules) + "],\"views\":[" + String.join(",", views) + "]}");
            }
        } catch (Exception e) {
            error = e.getMessage();
        }
        return new Planned(steps, error);
    }

    static String entry(String label, PlanRequest request, Planner planner) {
        Planned planned = steps(request, planner, 0);
        return "{\"label\":" + q(label) + ",\"sql\":" + q(request.getSql())
            + ",\"error\":" + (planned.error() == null ? "null" : q(planned.error())) + ",\"steps\":[" + String.join(",", planned.steps()) + "]";
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 3 && args[1].equals("--requests")) {
            var planner = new Planner();
            List<String> queries = new ArrayList<>();
            try (var files = Files.list(Path.of(args[2]))) {
                for (Path file : files.filter(f -> f.toString().endsWith(".pb")).sorted().toList()) {
                    String label = file.getFileName().toString().replaceFirst("\\.pb$", "");
                    PlanRequest request = PlanRequest.parseFrom(Files.readAllBytes(file)).toBuilder().setDetailedSteps(true).build();
                    queries.add(entry(label, request, planner) + "}");
                }
            }
            Files.writeString(Path.of(args[0]), "[" + String.join(",", queries) + "]");
            return;
        }
        var request = PlanRequest.newBuilder().addAllFunctions(Planner.TEST_FUNCTIONS)
            .addSources(source("events", List.of(1L), List.of("localhost:8181")))
            .addSources(source("events2", List.of(2L, 3L), List.of("localhost:8181", "localhost:8282")))
            .addSources(nes.calcite.proto.Source.newBuilder().setName("textStream")
                .addFields(Field.newBuilder().setName("id").setType(FieldType.UINT64))
                .addFields(Field.newBuilder().setName("data").setType(FieldType.VARSIZED))
                .addPhysicalSources(PhysicalSource.newBuilder().setId(4).setHost("localhost:8181").addAllFieldNames(List.of("ID", "DATA"))))
            .addSources(nes.calcite.proto.Source.newBuilder().setName("flowers")
                .addFields(Field.newBuilder().setName("p1").setType(FieldType.FLOAT32))
                .addFields(Field.newBuilder().setName("p2").setType(FieldType.FLOAT32))
                .addFields(Field.newBuilder().setName("ts").setType(FieldType.UINT64))
                .addPhysicalSources(PhysicalSource.newBuilder().setId(5).setHost("localhost:8181").addAllFieldNames(List.of("P1", "P2", "TS"))))
            .addModels(nes.calcite.proto.Model.newBuilder().setName("iris")
                .addInputs(Field.newBuilder().setName("p1").setType(FieldType.FLOAT32)).addInputs(Field.newBuilder().setName("p2").setType(FieldType.FLOAT32))
                .addOutputs(Field.newBuilder().setName("setosa").setType(FieldType.FLOAT32)).addOutputs(Field.newBuilder().setName("virginica").setType(FieldType.FLOAT32)))
            .addSourceTypes(nes.calcite.proto.SourceType.newBuilder().setName("File").addOptions("FILE_PATH"))
            .addSourceTypes(nes.calcite.proto.SourceType.newBuilder().setName("Generator").addOptions("GENERATOR_SCHEMA").addOptions("SEED"))
            .addFormatOptions("TYPE").addFormatOptions("FIELD_DELIMITER")
            .addTopology(Worker.newBuilder().setHost("localhost:8181").addDownstream("localhost:8282"))
            .addTopology(Worker.newBuilder().setHost("localhost:8282"))
            .setSinkHost("localhost:8282").setDetailedSteps(true);
        var planner = new Planner();
        List<String> queries = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            String sql = args[i];
            boolean finite = sql.startsWith("finite: ");
            sql = finite ? sql.substring("finite: ".length()) : sql;
            queries.add(entry(sql, request.setSql(sql).setFiniteInputs(finite).build(), planner) + "}");
        }
        Files.writeString(Path.of(args[0]), "[" + String.join(",", queries) + "]");
    }
}
