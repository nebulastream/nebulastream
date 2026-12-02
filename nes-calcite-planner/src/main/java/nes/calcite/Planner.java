package nes.calcite;

import nes.calcite.logical.AnonymousSources;
import nes.calcite.physical.AsyncStages;
import nes.calcite.physical.Conversions;
import nes.calcite.rules.AsyncLifting;
import nes.calcite.rules.FilterWindowTransposeRule;
import nes.calcite.rules.GlobalWindowRules;
import nes.calcite.sql.InterpretingRexExecutor;
import nes.calcite.physical.Layouts;
import nes.calcite.rules.ModelInference;
import nes.calcite.physical.NesConverterProvider;
import nes.calcite.sql.NesFunctions;
import nes.calcite.logical.NesLogical;
import nes.calcite.physical.NesPhysical;
import nes.calcite.physical.PhysicalRules;
import nes.calcite.sql.NumericLiterals;
import nes.calcite.rules.OrFactors;
import nes.calcite.physical.Pipelines;
import nes.calcite.physical.Placement;
import nes.calcite.steps.PlanGraph;
import nes.calcite.rules.ProjectWindowTransposeRule;
import nes.calcite.steps.Steps;
import nes.calcite.sql.Unsigned;
import nes.calcite.rules.ValuesFromGenerator;
import nes.calcite.rules.Watermarks;
import nes.calcite.rules.WindowAggregateRule;
import nes.calcite.sql.WindowInputs;
import nes.calcite.physical.JoinRules;
import io.substrait.isthmus.SubstraitRelVisitor;
import io.substrait.plan.Plan;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.Properties;
import nes.calcite.proto.Field;
import nes.calcite.proto.FieldType;
import nes.calcite.proto.Source;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.config.CalciteConnectionConfigImpl;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.ConventionTraitDef;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlKind;
import java.util.ArrayList;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.util.Util;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.sql2rel.RelDecorrelator;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;

/** SQL + source schemas -> optimized Calcite plan -> Substrait. Thread-safe. */
public final class Planner {
    /// steps: the plan after each step of the planner, for inspection (PlanResponse.steps).
    public record Result(Plan plan, String explain, List<nes.calcite.proto.PlanStep> steps) {}

    /// Takes over NebulaStream's PredicatePushdownRule, ProjectionPushdownRule and RedundantProjectionRemovalRule
    /// (see SKIPPED_NES_RULES on the C++ side):
    ///   1. trim unused columns: projections right above the sources, unused aggregates dropped (RelFieldTrimmer);
    ///   2. normalize so that windowed aggregations and joins sit directly on TUMBLE/HOP, and rewrite them
    ///      (WindowAggregateRule; a window join stays a Join, see WINDOW_JOINS);
    ///   3. push filters down through projections, unions and window group keys, and drop identity projections.
    /// Unused-column trimming runs first because the trimmer only understands Calcite's own Aggregate.
    private static final HepProgram REMOVE_SUBQUERIES = HepProgram.builder()
        .addRuleCollection(List.of(
            CoreRules.FILTER_SUB_QUERY_TO_CORRELATE,
            CoreRules.PROJECT_SUB_QUERY_TO_CORRELATE,
            CoreRules.JOIN_SUB_QUERY_TO_CORRELATE))
        .build();

    /// TABLE(MODEL_INFERENCE(...)) becomes our inference operator, TABLE(FILE(...)) etc. an anonymous source.
    private static final HepProgram MODEL_INFERENCE = HepProgram.builder()
        .addRuleInstance(ModelInference.RULE)
        .addRuleInstance(AnonymousSources.RULE)
        .build();

    /// Distinct UNION, INTERSECT and EXCEPT become UNION ALL plus aggregations (Calcite's stock rewrites). Those count
    /// with COUNT() FILTER (WHERE ...), which our aggregations lack: COUNT(CASE WHEN ... THEN 1 END) instead. Our
    /// aggregations have no DISTINCT: COUNT(DISTINCT x) becomes a grouping by x, then COUNT(x); several of them are
    /// computed separately and joined (the variant without joins needs GROUPING SETS).
    private static final HepProgram SET_OPERATIONS_AND_DISTINCT = HepProgram.builder()
        .addRuleCollection(List.of(CoreRules.UNION_TO_DISTINCT, CoreRules.INTERSECT_TO_DISTINCT, CoreRules.MINUS_TO_DISTINCT))
        .addRuleInstance(CoreRules.AGGREGATE_FILTER_TO_CASE)
        .addRuleInstance(CoreRules.AGGREGATE_EXPAND_DISTINCT_AGGREGATES_TO_JOIN)
        .build();

    /// Conditions repeated in every OR branch (e.g. a join key) become conditions of their own (OrFactors); filters move
    /// into the joins; Calcite's stock heuristic join reordering joins connected tables before cross products.
    private static final HepProgram JOINS = HepProgram.builder()
        .addRuleInstance(OrFactors.RULE)
        .addRuleCollection(List.of(CoreRules.FILTER_INTO_JOIN, CoreRules.JOIN_CONDITION_PUSH))
        .addMatchOrder(org.apache.calcite.plan.hep.HepMatchOrder.BOTTOM_UP)
        .addRuleInstance(CoreRules.JOIN_TO_MULTI_JOIN)
        .addRuleInstance(CoreRules.MULTI_JOIN_OPTIMIZE)
        .build();

    /// Filters and projections merged and pushed down, so that windowed aggregations sit directly on TUMBLE/HOP.
    private static final HepProgram MERGE = HepProgram.builder()
        .addMatchOrder(org.apache.calcite.plan.hep.HepMatchOrder.BOTTOM_UP)
        .addRuleCollection(List.of(
            CoreRules.FILTER_MERGE,
            CoreRules.FILTER_PROJECT_TRANSPOSE,
            CoreRules.FILTER_INTO_JOIN,
            CoreRules.PROJECT_MERGE,
            CoreRules.PROJECT_REMOVE,
            CoreRules.AGGREGATE_PROJECT_MERGE,
            ProjectWindowTransposeRule.INSTANCE,
            nes.calcite.rules.FilterWindowFunctionTransposeRule.INSTANCE))
        .build();

    private static final HepProgram WINDOW_AGGREGATES = HepProgram.builder()
        .addMatchOrder(org.apache.calcite.plan.hep.HepMatchOrder.BOTTOM_UP)
        .addRuleInstance(WindowAggregateRule.INSTANCE)
        .build();

    private static final HepProgram GLOBAL_WINDOWS = HepProgram.builder()
        .addRuleInstance(GlobalWindowRules.SINGLE_ROW_OUTER_JOIN)
        .addRuleInstance(GlobalWindowRules.AGGREGATE)
        .build();

    private static final HepProgram PUSHDOWN = HepProgram.builder()
        .addRuleCollection(List.of(
            CoreRules.FILTER_MERGE,
            CoreRules.FILTER_PROJECT_TRANSPOSE,
            CoreRules.FILTER_SET_OP_TRANSPOSE,
            FilterWindowTransposeRule.INSTANCE,
            nes.calcite.rules.FilterWindowFunctionTransposeRule.INSTANCE,
            CoreRules.PROJECT_MERGE,
            CoreRules.PROJECT_REMOVE))
        .build();

    private static final HepProgram PUSH_INTO_SOURCES = HepProgram.builder()
        .addRuleCollection(List.of(
            CoreRules.FILTER_SET_OP_TRANSPOSE,
            CoreRules.PROJECT_SET_OP_TRANSPOSE,
            CoreRules.FILTER_PROJECT_TRANSPOSE,
            CoreRules.FILTER_MERGE,
            CoreRules.PROJECT_MERGE,
            CoreRules.PROJECT_REMOVE))
        .build();

    private static final HepProgram EXPAND_SOURCES = HepProgram.builder().addRuleInstance(NesLogical.EXPAND_SOURCES).build();

    private static final HepProgram LOWER_WINDOWS = HepProgram.builder().addRuleInstance(NesLogical.LOWER_WINDOWS).build();

    private static final HepProgram REMOVE_IDENTITY_PROJECTIONS = HepProgram.builder()
        .addRuleInstance(CoreRules.PROJECT_REMOVE)
        .build();

    /** A converter per set of the engine's functions (the same for all requests of one engine). */
    private final java.util.Map<List<nes.calcite.proto.Function>, NesConverterProvider> providers =
        new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * The plan whose own column names are the query's output names, so that the converter maps each relation to one of
     * our operators and decides nothing: projections that pass their input on unchanged are removed, and a projection
     * renames the columns where needed. A name that differs only in case from its column's name is that column's name
     * (SELECT "value" of a column VALUE); a repeated name (SELECT a, a) gets a suffix.
     */
    /**
     * The output projection with the results that cannot be NULL typed so: a cast that only makes a value that is never
     * NULL nullable is left out, COALESCE of a first value that is never NULL is that value, and a CASE whose results are
     * never NULL is not nullable. E.g. the window start of
     * a full outer join (COALESCE(l.window_start, r.window_start)), which Calcite types nullable as either side may be
     * padded, while our join has one window start for both sides that is never NULL.
     */
    private static RelNode nonNullResults(RelNode rel) {
        if (!(rel instanceof org.apache.calcite.rel.core.Project project)) {
            return rel;
        }
        RexBuilder rexBuilder = project.getCluster().getRexBuilder();
        RexShuttle tighten = new RexShuttle() {
            @Override
            public RexNode visitCall(RexCall call) {
                RexNode visited = super.visitCall(call);
                if (!(visited instanceof RexCall node)) {
                    return visited;
                }
                /// Only a cast to the nullable type: a cast to the same type is explicit for NebulaStream (Unsigned.prepare),
                /// e.g. CHAR_LENGTH, which is UINT64 to us, cast to Calcite's INTEGER.
                if (node.getKind() == SqlKind.CAST && node.getType().isNullable() && !node.getOperands().get(0).getType().isNullable()
                    && org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(node.getType(), node.getOperands().get(0).getType())) {
                    return node.getOperands().get(0);
                }
                if (node.getKind() == SqlKind.COALESCE && !node.getOperands().get(0).getType().isNullable()) {
                    return node.getOperands().get(0);
                }
                /// CASE with results that are never NULL (its THEN values and the ELSE value).
                if (node.getKind() == SqlKind.CASE && node.getType().isNullable()) {
                    List<RexNode> operands = node.getOperands();
                    boolean results = true;
                    for (int i = 1; i < operands.size(); i += 2) {
                        results &= !operands.get(i).getType().isNullable();
                    }
                    results &= !operands.get(operands.size() - 1).getType().isNullable();
                    if (results) {
                        return rexBuilder.makeCall(rexBuilder.getTypeFactory().createTypeWithNullability(node.getType(), false),
                            node.getOperator(), operands);
                    }
                }
                return node;
            }
        };
        List<RexNode> projects = project.getProjects().stream().map(e -> e.accept(tighten)).toList();
        return projects.equals(project.getProjects()) ? rel
            : org.apache.calcite.rel.logical.LogicalProject.create(project.getInput(), List.of(), projects, project.getRowType().getFieldNames(),
                Set.of());
    }

    /**
     * Event-time columns have their source's type again in the output. Calcite's TUMBLE and HOP only accept TIMESTAMP columns,
     * so SourceTable declares each DESCRIPTOR column as TIMESTAMP(3), which our operators store as UINT64. An output column
     * that is such a source column, unchanged, is cast back to the source's type (e.g. INT64), as the logical path types it
     * from the source. Computed columns, e.g. window starts, stay UINT64.
     */
    private static RelRoot sourceTimeTypes(RelRoot root, Steps steps) {
        RelNode rel = root.rel;
        RexBuilder rexBuilder = rel.getCluster().getRexBuilder();
        List<RexNode> columns = new ArrayList<>();
        boolean cast = false;
        for (int i = 0; i < rel.getRowType().getFieldCount(); i++) {
            RelDataType type = rel.getRowType().getFieldList().get(i).getType();
            RexNode column = RexInputRef.of(i, rel.getRowType());
            Field field = type.getSqlTypeName() == SqlTypeName.TIMESTAMP ? sourceColumn(rel, i) : null;
            /// TIMESTAMP is UINT64 to our operators: only other source types need the cast.
            if (field != null && field.getType() != FieldType.TIMESTAMP_MS && field.getType() != FieldType.UINT64) {
                RelDataType sourceType = rexBuilder.getTypeFactory().createTypeWithNullability(
                    relType(rexBuilder.getTypeFactory(), field.getType(), field.getName()), type.isNullable());
                column = rexBuilder.makeAbstractCast(sourceType, column, false);
                cast = true;
            }
            columns.add(column);
        }
        if (!cast) {
            return root;
        }
        return root.withRel(steps.add("event-time columns typed as in their sources", "ours: Planner.sourceTimeTypes",
            org.apache.calcite.rel.logical.LogicalProject.create(rel, List.of(), columns, rel.getRowType().getFieldNames(), Set.of())));
    }

    /**
     * The source column that column i of the relation passes on unchanged, or null: its column origins (Calcite's
     * RelMdColumnOrigins, with ours for TUMBLE/HOP and our operators, RelMdNesColumnOrigins), if none is derived and all
     * are source columns of one type (e.g. of the inputs of a union).
     */
    private static Field sourceColumn(RelNode rel, int i) {
        java.util.Set<org.apache.calcite.rel.metadata.RelColumnOrigin> origins = rel.getCluster().getMetadataQuery().getColumnOrigins(rel, i);
        if (origins == null || origins.isEmpty()) {
            return null;
        }
        Field first = null;
        for (org.apache.calcite.rel.metadata.RelColumnOrigin origin : origins) {
            SourceTable table = origin.isDerived() ? null : origin.getOriginTable().unwrap(SourceTable.class);
            if (table == null) {
                return null;
            }
            Field field = table.source.getFields(origin.getOriginColumnOrdinal());
            if (first != null && field.getType() != first.getType()) {
                return null;
            }
            first = field;
        }
        return first;
    }

    /**
     * The plan of the query's result row, without identity projections. The plan keeps its own column names; only the
     * sink takes the query's names (RelRoot.fields), as the query spells them (unquoted upper case, quoted as written).
     */
    private static RelRoot resultRow(RelRoot root, Steps steps) {
        RelNode rel = nonNullResults(steps.rules("identity projections removed", "rules: Calcite's, selected by us",
            REMOVE_IDENTITY_PROJECTIONS, root.project()));
        return RelRoot.of(rel, root.validatedRowType, root.kind);
    }

    /** The engine's functions for plans without a request (tools and tests), as our engine declares them. */
    public static final List<nes.calcite.proto.Function> TEST_FUNCTIONS = List.of(
        nes.calcite.proto.Function.newBuilder().setName("FROM_BASE64").addOperands("STRING").setResult("VARBINARY").build(),
        nes.calcite.proto.Function.newBuilder().setName("MEDIAN").addOperands("NUMERIC").setResult("DOUBLE").setAggregation(true).build(),
        /// The async functions of the async framework: a remote call, and a delay with a second value (the time it waited).
        nes.calcite.proto.Function.newBuilder().setName("HTTP_CALL").addOperands("STRING").addOperands("STRING").setResult("VARCHAR")
            .setAsync(true).build(),
        nes.calcite.proto.Function.newBuilder().setName("ASYNC_DELAY").addOperands("STRING").addOperands("NUMERIC").setResult("VARCHAR")
            .setAsync(true).setAsyncOutputs(2).build());

    /// A request (PlanRequest): the query, its sources and options.
    /// finite_inputs: joins and aggregations without a window get a GLOBAL window (see GlobalWindowRules).
    /// topology: place the physical plan on these workers, with the sink on sink_host (see Placement), and network: the
    /// settings of its channels. detailed_steps: a graph per step, and the plan after each rule (see Steps).
    /// nested_loop_joins: physical plans join with nested loops only. sink_format, layout_policy: the sink's format and the
    /// policy for the buffers between pipelines (see Layouts).
    public Result plan(nes.calcite.proto.PlanRequest request) throws Exception {
        Steps steps = new Steps(request.getDetailedSteps());
        try {
            return plan(steps, request.getSql(), request.getSourcesList(), request.getFiniteInputs(), request.getTopologyList(),
                request.getSinkHost(), request.getModelsList(), request.getSourceTypesList(), request.getFormatOptionsList(),
                request.getNestedLoopJoins(), request.getFunctionsList(), request.getSinkFormat(), request.getLayoutPolicy(),
                request.getNetwork(), request.getOperatorOptionsMap());
        } catch (Exception | AssertionError e) {
            throw new Failed(e, steps.list());
        }
    }

    /** A planning error, with the steps until it (e.g. a plan that the physical operators cannot run yet). */
    public static final class Failed extends Exception {
        public final List<nes.calcite.proto.PlanStep> steps;

        Failed(Throwable cause, List<nes.calcite.proto.PlanStep> steps) {
            super(cause.getMessage(), cause);
            this.steps = List.copyOf(steps);
        }
    }

    private Result plan(Steps steps, String sql, List<Source> sources, boolean finiteInputs,
                        List<nes.calcite.proto.Worker> topology, String sinkHost,
                        List<nes.calcite.proto.Model> models, List<nes.calcite.proto.SourceType> sourceTypes,
                        List<String> formatOptions, boolean nestedLoopJoins, List<nes.calcite.proto.Function> functions,
                        String sinkFormat, nes.calcite.proto.LayoutPolicy layoutPolicy,
                        nes.calcite.proto.NetworkSettings network,
                        java.util.Map<String, nes.calcite.proto.OperatorOptions> operatorOptions) throws Exception {
        NesConverterProvider provider = providers.computeIfAbsent(List.copyOf(functions), NesConverterProvider::new);
        SqlParser.Config parserConfig = provider.getSqlParserConfig()
            /// As in standard SQL and our own identifiers: unquoted names are upper case, quoted ones keep their case, so the
            /// names Calcite returns tell them apart (see toIdentifier in SubstraitToLogicalPlan.cpp). Lookups ignore case.
            .withUnquotedCasing(Casing.TO_UPPER)
            .withQuotedCasing(Casing.UNCHANGED)
            .withCaseSensitive(false);
        SqlNode parsed = SqlParser.create(sql, parserConfig).parseQuery();
        if (!parsed.isA(SqlKind.QUERY)) {
            throw new UnsupportedOperationException("Only queries are supported, got " + parsed.getKind());
        }

        RelDataTypeFactory typeFactory = provider.typeFactory();
        parsed = NumericLiterals.check(parsed);
        parsed = WindowInputs.wrapSubqueries(parsed);
        Set<String> eventTimeFields = descriptorColumns(parsed);
        /// A query source's DESCRIPTORs, too: its query reads the same tables.
        for (Source source : sources) {
            for (String querySource : source.getQuerySourcesList()) {
                eventTimeFields.addAll(descriptorColumns(SqlParser.create(querySource, parserConfig).parseQuery()));
            }
        }
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        /// Off for a conversion that shows the query before its query sources are expanded (see below).
        java.util.concurrent.atomic.AtomicBoolean expandQuerySources = new java.util.concurrent.atomic.AtomicBoolean(true);
        for (Source source : sources) {
            schema.add(source.getName(), new SourceTable(source, eventTimeFields, expandQuerySources));
        }
        Properties properties = new Properties();
        properties.setProperty(CalciteConnectionProperty.CASE_SENSITIVE.camelName(), "false");
        CalciteCatalogReader catalog =
            new CalciteCatalogReader(schema, List.of(), typeFactory, new CalciteConnectionConfigImpl(properties));

        SqlValidator validator = SqlValidatorUtil.newValidator(
            org.apache.calcite.sql.util.SqlOperatorTables.chain(provider.getSqlOperatorTable(),
                org.apache.calcite.sql.util.SqlOperatorTables.of(new ModelInference.Function(models)),
                org.apache.calcite.sql.util.SqlOperatorTables.of(AnonymousSources.functions(sourceTypes, formatOptions))),
            catalog, typeFactory, SqlValidator.Config.DEFAULT.withIdentifierExpansion(true));
        SqlNode validated = validator.validate(parsed);
        SqlValidator queryValidator = validator;

        /// The rule programs run in their own HepPlanners; the cluster's VolcanoPlanner only chooses physical operators.
        VolcanoPlanner volcano = new VolcanoPlanner();
        volcano.addRelTraitDef(ConventionTraitDef.INSTANCE);
        RelOptCluster cluster = RelOptCluster.create(volcano, new RexBuilder(typeFactory));
        cluster.setMetadataQuerySupplier(() -> new nes.calcite.metadata.NesMetadataQuery(CachingMetadataHandlerProvider.INSTANCE));
        cluster.getPlanner().setExecutor(InterpretingRexExecutor.INSTANCE);
        QuerySources querySources = new QuerySources(parserConfig, () -> SqlValidatorUtil.newValidator(
            queryValidator.getOperatorTable(), catalog, typeFactory, SqlValidator.Config.DEFAULT.withIdentifierExpansion(true)),
            catalog, cluster, provider.getSqlToRelConverterConfig(), steps.detailed() ? expandQuerySources : null);
        SqlToRelConverter converter = new SqlToRelConverter(
            querySources, validator, catalog, cluster, StandardConvertletTable.INSTANCE, provider.getSqlToRelConverterConfig());
        /// The query sources are expanded while the query is converted. With any, the steps show the query before, too: a
        /// second conversion that reads each logical source as one scan.
        boolean withQuerySources = sources.stream().anyMatch(source -> source.getQuerySourcesCount() > 0);
        if (withQuerySources) {
            expandQuerySources.set(false);
            steps.add("converted from SQL", "Calcite: SqlToRelConverter", new SqlToRelConverter(querySources, validator, catalog,
                cluster, StandardConvertletTable.INSTANCE, provider.getSqlToRelConverterConfig())
                .convertQuery(validated, false, true).rel);
            expandQuerySources.set(true);
        }
        RelRoot root = converter.convertQuery(validated, false, true);

        /// IN/EXISTS/scalar subqueries and LATERAL become (semi/anti) joins and aggregations.
        RelBuilder relBuilder = RelFactories.LOGICAL_BUILDER.create(cluster, catalog);
        RelNode optimized = withQuerySources
            ? steps.add("query sources expanded as views", "Calcite: SqlToRelConverter, with our ViewExpander (QuerySources)",
                root.rel, querySources.views())
            : steps.add("converted from SQL", "Calcite: SqlToRelConverter", root.rel);
        optimized = steps.rules("subqueries removed", "rules: Calcite's, selected by us", REMOVE_SUBQUERIES, optimized);
        /// After the subqueries are removed: rules do not look into subqueries, which may call table functions, too.
        optimized = steps.rules("table functions rewritten",
            "rules: ours (ModelInference, AnonymousSources)", MODEL_INFERENCE, optimized);
        /// The plan reads the physical sources: all later steps (e.g. the trimming, the pushdown of filters) see each of them.
        optimized = steps.rules("sources expanded per physical source", "rules: ours (NesLogical.EXPAND_SOURCES)", EXPAND_SOURCES,
            optimized);
        optimized = steps.add("decorrelated", "Calcite: RelDecorrelator", RelDecorrelator.decorrelateQuery(optimized, relBuilder));
        optimized = steps.add("unused fields trimmed", "Calcite: RelFieldTrimmer",
            new org.apache.calcite.sql2rel.RelFieldTrimmer(validator, relBuilder).trim(optimized));
        optimized = steps.rules("set operations and DISTINCT as aggregations", "rules: Calcite's, selected by us",
            SET_OPERATIONS_AND_DISTINCT, optimized);
        optimized = steps.rules("join conditions and join order", "rules: Calcite's and ours (OrFactors), selected by us", JOINS, optimized);
        optimized = steps.rules("filters and projections merged", "rules: Calcite's, selected by us", MERGE, optimized);
        optimized = steps.rules("window aggregations", "rules: ours (WindowAggregateRule)", WINDOW_AGGREGATES, optimized);
        if (finiteInputs) {
            optimized = steps.rules("global windows for finite inputs", "rules: ours (GlobalWindowRules)", GLOBAL_WINDOWS, optimized);
        }
        optimized = steps.rules("filters pushed down", "rules: Calcite's and ours, selected by us", PUSHDOWN, optimized);
        /// Constant rows come from a generator on the sink's worker, else on the worker of a source the query reads.
        String generatorHost = !sinkHost.isEmpty() ? sinkHost : sources.stream()
            .flatMap(source -> source.getPhysicalSourcesList().stream()).map(nes.calcite.proto.PhysicalSource::getHost)
            .filter(host -> !host.isEmpty()).findFirst().orElse(null);
        if (ValuesFromGenerator.applies(optimized)) {
            optimized = steps.rules("constant rows from a generator", "rules: ours (ValuesFromGenerator)",
                HepProgram.builder().addRuleInstance(ValuesFromGenerator.rule(generatorHost)).build(), optimized);
        }
        /// Joins stay Calcite's Join (over the window functions) until the physical operators (JoinRules), as in Flink.
        /// An outer window join's window columns are never null (its rows have the probe's START and END).
        RelNode retyped = nes.calcite.logical.NesOuterWindowJoin.retype(optimized, JoinRules::isWindowJoin);
        if (retyped != optimized) {
            optimized = steps.add("window columns of outer window joins never null", "ours: NesOuterWindowJoin.retype", retyped);
            optimized = steps.rules("projections merged after the outer window joins", "rules: Calcite's, selected by us", PUSHDOWN, optimized);
        }
        /// After Calcite's rules: they neither know the async stages nor move the async calls before.
        RelNode lifted = AsyncLifting.lift(optimized);
        if (lifted != optimized) {
            optimized = steps.add("async calls lifted into async stages", "ours: AsyncLifting", lifted);
        }
        AsyncLifting.rejectUnlifted(optimized);
        optimized = steps.rules("window aggregations lowered", "rules: ours (NesLogical.LOWER_WINDOWS)",
            LOWER_WINDOWS, optimized);
        rejectUnsupported(optimized, finiteInputs);
        optimized = typeCaseResults(optimized);
        optimized = typeUntypedNulls(optimized);
        optimized = NesFunctions.normalize(optimized);
        optimized = steps.add("implicit casts made explicit", "ours: passes over every expression (Planner.typeCaseResults, typeUntypedNulls, NesFunctions.normalize, Unsigned.prepare)", Unsigned.prepare(optimized));
        root = root.withRel(optimized);
        root = resultRow(root, steps);
        root = sourceTimeTypes(root, steps);
        List<Placement.Fragment> fragments = toPhysical(volcano, root, topology, sinkHost, network, steps, sinkFormat, layoutPolicy,
            JoinRules.rules(nestedLoopJoins, finiteInputs));
        return new Result(Plan.builder().executionBehavior(provider.getExecutionBehavior())
            .roots(provider.convertPhysical(fragments, operatorOptions)).build(), describe(fragments), steps.list());
    }

    /**
     * Upper-cased names of all columns used in DESCRIPTOR(...). Calcite's TUMBLE/HOP only accept TIMESTAMP columns,
     * while NebulaStream event time is an integer in milliseconds, so these columns are declared as TIMESTAMP(3).
     */
    private static Set<String> descriptorColumns(SqlNode query) {
        Set<String> columns = new HashSet<>();
        /// alias -> renamed column (`col AS alias`): a time column renamed in a subquery is still the source's column.
        java.util.Map<String, Set<String>> renamed = new java.util.HashMap<>();
        query.accept(new SqlBasicVisitor<Void>() {
            @Override
            public Void visit(SqlCall call) {
                if (call.getOperator().getName().equalsIgnoreCase("DESCRIPTOR")) { // unvalidated: OTHER_FUNCTION
                    for (SqlNode operand : call.getOperandList()) {
                        if (operand instanceof SqlIdentifier identifier) {
                            columns.add(Util.last(identifier.names).toUpperCase(Locale.ROOT));
                        }
                    }
                }
                if (call.getKind() == SqlKind.AS && call.operand(0) instanceof SqlIdentifier column
                    && call.operand(1) instanceof SqlIdentifier alias) {
                    renamed.computeIfAbsent(Util.last(alias.names).toUpperCase(Locale.ROOT), k -> new HashSet<>())
                        .add(Util.last(column.names).toUpperCase(Locale.ROOT));
                }
                return super.visit(call);
            }
        });
        java.util.ArrayDeque<String> pending = new java.util.ArrayDeque<>(columns);
        while (!pending.isEmpty()) {
            for (String column : renamed.getOrDefault(pending.poll(), Set.of())) {
                if (columns.add(column)) {
                    pending.add(column);
                }
            }
        }
        return columns;
    }

    /// -Dnes.calcite.trace=true prints the plan after every stage.

    /// Our CASE requires every result to have the type of the CASE, but our literals carry no type of their own (it is
    /// derived from their value, e.g. 0 is UINT8); so each result that is a literal or of another type gets a CAST.
    private static RelNode typeCaseResults(RelNode rel) {
        RexShuttle castResults = new RexShuttle() {
            @Override
            public RexNode visitCall(RexCall call) {
                RexCall visited = (RexCall) super.visitCall(call);
                if (visited.getKind() != SqlKind.CASE) {
                    return visited;
                }
                RexBuilder rexBuilder = rel.getCluster().getRexBuilder();
                List<RexNode> operands = new ArrayList<>(visited.getOperands());
                for (int i = 0; i < operands.size(); i++) {
                    boolean isResult = i % 2 == 1 || i == operands.size() - 1; // [when, then, ..., else]
                    RexNode operand = operands.get(i);
                    if (isResult && (operand instanceof RexLiteral
                        || operand.getType().getSqlTypeName() != visited.getType().getSqlTypeName())) {
                        operands.set(i, rexBuilder.makeAbstractCast(
                            rexBuilder.getTypeFactory().createTypeWithNullability(visited.getType(), operand.getType().isNullable()),
                            operand, false));
                    }
                }
                return visited.clone(visited.getType(), operands);
            }
        };
        return rel.accept(new RelHomogeneousShuttle() {
            @Override
            public RelNode visit(RelNode other) {
                return super.visit(other).accept(castResults);
            }
        });
    }

    /// A NULL without context, e.g. in NULL < NULL, has Calcite's type NULL, which Substrait lacks. Its value is NULL
    /// whatever its type, so it becomes a NULL of a concrete type.
    private static RelNode typeUntypedNulls(RelNode rel) {
        RexBuilder rexBuilder = rel.getCluster().getRexBuilder();
        RelDataType integer = rexBuilder.getTypeFactory().createTypeWithNullability(
            rexBuilder.getTypeFactory().createSqlType(SqlTypeName.INTEGER), true);
        RexShuttle typeNulls = new RexShuttle() {
            @Override
            public RexNode visitLiteral(RexLiteral literal) {
                return literal.getType().getSqlTypeName() == SqlTypeName.NULL ? rexBuilder.makeNullLiteral(integer) : literal;
            }
        };
        return rel.accept(new RelHomogeneousShuttle() {
            @Override
            public RelNode visit(RelNode other) {
                return super.visit(other).accept(typeNulls);
            }
        });
    }

    /// Joins and aggregations need a window over streams; on finite inputs GlobalWindowRules has converted them already.
    /// Fails on what NebulaStream cannot execute, rather than leaving it to a less helpful error in the conversion.
    private static void rejectUnsupported(RelNode rel, boolean finiteInputs) {
        /// We cannot sort, so ORDER BY, LIMIT and OFFSET fail rather than being ignored. (Calcite itself already drops
        /// ORDER BY without LIMIT/OFFSET in subqueries, where it does not change the result.)
        if (rel instanceof Sort) {
            throw new UnsupportedOperationException("ORDER BY, LIMIT and OFFSET are not supported:\n" + RelOptUtil.toString(rel));
        }
        if (rel instanceof Aggregate) {
            throw new UnsupportedOperationException(rel.getRelTypeName() + " without a window (TUMBLE/HOP) is not supported on streams;"
                + " if all inputs end (e.g. files), set the optimizer option finite_inputs (optimizer.finite_inputs=true):\n" + RelOptUtil.toString(rel));
        }
        if (rel instanceof Join join && JoinRules.analyze(join, finiteInputs) == null) {
            nes.calcite.metadata.NesMetadataQuery mq = (nes.calcite.metadata.NesMetadataQuery) join.getCluster().getMetadataQuery();
            if (mq.getWindowColumns(join.getLeft()) == null && mq.getWindowColumns(join.getRight()) == null
                && join.getJoinType().projectsRight()) {
                throw new UnsupportedOperationException("Join without a window (TUMBLE/HOP) is not supported on streams; if all"
                    + " inputs end (e.g. files), set the optimizer option finite_inputs (optimizer.finite_inputs=true):\n"
                    + RelOptUtil.toString(join));
            }
            throw new UnsupportedOperationException("a join of windowed inputs (TUMBLE/HOP) needs the same window on both sides and"
                + " left.window_start = right.window_start (or window_end) in its condition, with no other condition on the window"
                + " columns:\n" + RelOptUtil.toString(join));
        }
        if (rel instanceof org.apache.calcite.rel.core.TableFunctionScan scan && scan.getCall() instanceof org.apache.calcite.rex.RexCall call
            && WindowAggregateRule.parseWindow(call, nes.calcite.proto.WindowAggregate.newBuilder())) {
            throw new UnsupportedOperationException("a window function (TUMBLE/HOP) needs a window aggregation (GROUP BY window_start,"
                + " window_end) or a window join above it:\n" + RelOptUtil.toString(rel));
        }
        for (RelNode input : rel.getInputs()) {
            /// The window functions of a join fold into its builds (JoinRules).
            org.apache.calcite.rel.core.TableFunctionScan folded = rel instanceof Join ? JoinRules.windowFunction(input) : null;
            (folded != null ? folded.getInputs() : List.of(input)).forEach(below -> rejectUnsupported(below, finiteInputs));
        }
    }

    /**
     * The physical plan, in parts that each run on one worker: the sources are expanded per physical source, the logical
     * operators placed on the workers (Placement; without a topology, all run on one worker), and each part turned into
     * the cheapest physical operators and pipelines. A part writes into the query's sink or into a network channel.
     */
    /** The sink of a part that sends its rows over a channel (Placement.Part.sink): to another worker, or a handoff. */
    private static RelNode channelSink(RelOptCluster cluster, RelTraitSet traits, RelNode input, Placement.Part part) {
        java.util.Map<String, Object> otherEnd = part.handoff() ? java.util.Map.of() : java.util.Map.of("to", part.downstreamHost());
        return NesPhysical.Sink.channel(cluster, traits, List.of(input), part.sink(), part.channel(), otherEnd);
    }

    /** Logical parts as the step graphs draw them, each with where its rows go. */
    private static List<PlanGraph.Part> logicalParts(List<Placement.Part> parts) {
        return parts.stream().map(part -> new PlanGraph.Part(part.host(), part.plan(),
            new PlanGraph.Output(part.channel(), part.downstreamHost()))).toList();
    }

    private static List<Placement.Fragment> toPhysical(VolcanoPlanner volcano, RelRoot root, List<nes.calcite.proto.Worker> topology,
                                                       String sinkHost, nes.calcite.proto.NetworkSettings network,
                                                       Steps steps, String sinkFormat,
                                                       nes.calcite.proto.LayoutPolicy layoutPolicy, List<RelOptRule> joinRules) {
        /// Projections and filters go below the unions of physical sources, so that each source's rows shrink where it runs.
        RelNode logical = steps.rules("filters and projections pushed into each physical source", "rules: Calcite's, selected by us",
            PUSH_INTO_SOURCES, root.project());
        logical = steps.add("watermark assigners added after the sources", "ours: Watermarks.assign", Watermarks.assign(logical));
        List<Placement.Part> parts = topology.isEmpty()
            ? List.of(new Placement.Part(null, logical, null, null, null))
            : Placement.place(logical, topology, sinkHost, network);
        if (!topology.isEmpty()) {
            steps.add("operators placed on workers", "ours: Placement (ILP with ojAlgo)", logicalParts(parts), false);
        }
        /// Each async stage: a producer part that hands its rows off, and an Async source in its place, on its worker.
        List<Placement.Part> split = AsyncStages.split(parts);
        if (split.size() != parts.size()) {
            parts = split;
            steps.add("async stages split into handoff and source", "ours: AsyncStages.split", logicalParts(parts), false);
        }

        /// A worker that only forwards a channel needs no planning; all other parts are planned at once.
        java.util.function.Predicate<Placement.Part> forwards =
            part -> part.channel() != null && !part.handoff() && part.plan() instanceof NesLogical.NetworkSource;
        List<Placement.Part> planned = parts.stream().filter(forwards.negate()).toList();
        PhysicalRules.resetFreshNames();
        PhysicalRules.RULES.forEach(volcano::addRule);
        joinRules.forEach(volcano::addRule);
        Conversions conversions = steps.detailed() ? new Conversions(volcano) : null;
        if (conversions != null) {
            volcano.addListener(conversions);
        }
        RelNode holder = new NesLogical.Parts(logical.getCluster(), logical.getTraitSet(), planned.stream().map(Placement.Part::plan).toList());
        volcano.setRoot(volcano.changeTraits(holder, holder.getTraitSet().replace(NesPhysical.NES)));
        RelNode best;
        try {
            best = Pipelines.strip(volcano.findBestExp());
        } catch (RelOptPlanner.CannotPlanException e) {
            RelNode unsupported = PhysicalRules.unsupported(logical);
            throw new UnsupportedOperationException("not supported in physical plans (yet): " + (unsupported == null
                ? "\n" + RelOptUtil.toString(logical)
                : PhysicalRules.describeUnsupported(unsupported)));
        }

        List<Placement.Fragment> fragments = new ArrayList<>();
        for (Placement.Part part : parts) {
            RelOptCluster cluster = logical.getCluster();
            RelTraitSet traits = logical.getTraitSet().replace(NesPhysical.NES);
            RelNode sink;
            if (forwards.test(part)) {
                NesLogical.NetworkSource source = (NesLogical.NetworkSource) part.plan();
                /// Forwards the buffers as they are.
                RelNode received = source.physicalLeaf(traits);
                sink = channelSink(cluster, traits, received, part);
            } else {
                RelNode physical = Pipelines.strip(best.getInput(planned.indexOf(part)));
                /// The rows go into the sink in the sink's format, or into the network in the native format.
                List<Integer> all = java.util.stream.IntStream.range(0, physical.getRowType().getFieldCount()).boxed().toList();
                RelNode emit = new NesPhysical.Emit(cluster, traits, physical, all);
                sink = part.channel() == null
                    ? new NesPhysical.Sink(cluster, traits, List.of(emit), root.fields.rightList())
                    : channelSink(cluster, traits, emit, part);
            }
            fragments.add(new Placement.Fragment(part.host(), sink));
        }
        /// With detailed steps: the conversions one by one, each with its reason.
        List<nes.calcite.proto.RuleApplication> converted = conversions == null ? List.of() : conversions.replay(
            planned.stream().map(Placement.Part::host).toList(),
            /// Each part's end, drawn as its sink: the query's Sink (no channel), or a channel's (Network, Handoff).
            planned.stream().map(part -> new PlanGraph.Output(part.channel(), part.downstreamHost())).toList());
        steps.add("converted to physical operators", "Calcite: VolcanoPlanner, with our operators and converter rules (NesPhysical)", graphParts(fragments), false, converted);
        fragments = fragments.stream().map(f -> new Placement.Fragment(f.host(), Pipelines.finish(f.root()))).toList();
        steps.add("pipelines formed", "ours: Pipelines.finish", graphParts(fragments), true);
        Layouts.assign(fragments, sinkFormat, layoutPolicy);
        steps.add("memory layouts chosen", "ours: Layouts.assign", graphParts(fragments), true);
        return fragments;
    }

    /**
     * The placed pipelines per worker, for people (EXPLAIN). Channels, joins, windows and physical sources are numbered in the
     * order they appear, as their ids (random UUIDs, identity hash codes, catalog ids) would make the text of the same query
     * differ from run to run.
     */
    private static String describe(List<Placement.Fragment> fragments) {
        StringBuilder text = new StringBuilder();
        for (Placement.Fragment fragment : fragments) {
            text.append(fragment.host() == null ? "" : "on " + fragment.host() + ":\n").append(RelOptUtil.toString(fragment.root()));
        }
        java.util.Map<String, String> channels = new java.util.LinkedHashMap<>();
        java.util.regex.Matcher uuids = java.util.regex.Pattern
            .compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}").matcher(text);
        StringBuilder numbered = new StringBuilder();
        while (uuids.find()) {
            String channel = channels.computeIfAbsent(uuids.group(), uuid -> "channel-" + (channels.size() + 1));
            uuids.appendReplacement(numbered, channel);
        }
        uuids.appendTail(numbered);
        for (String kind : List.of("join", "window", "physicalSource")) {
            java.util.Map<String, String> ids = new java.util.HashMap<>();
            java.util.regex.Matcher states = java.util.regex.Pattern.compile(kind + "=\\[(\\d+)\\]").matcher(numbered.toString());
            StringBuilder renumbered = new StringBuilder();
            while (states.find()) {
                String id = ids.computeIfAbsent(states.group(1), state -> String.valueOf(ids.size() + 1));
                states.appendReplacement(renumbered, kind + "=[" + id + "]");
            }
            states.appendTail(renumbered);
            numbered = renumbered;
        }
        return numbered.toString();
    }

    private static List<PlanGraph.Part> graphParts(List<Placement.Fragment> fragments) {
        return fragments.stream().map(f -> new PlanGraph.Part(f.host(), f.root(), null)).toList();
    }

    private static RelNode run(HepProgram program, RelNode rel) {
        HepPlanner planner = new HepPlanner(program);
        /// Rules fold constants with their planner's executor, and without one with Calcite's compiling RexUtil.EXECUTOR.
        planner.setExecutor(InterpretingRexExecutor.INSTANCE);
        planner.setRoot(rel);
        return planner.findBestExp();
    }

    /** Calcite's type for one of our field types (non-nullable). name: for the error message. */
    public static RelDataType relType(RelDataTypeFactory typeFactory, FieldType fieldType, String name) {
        return switch (fieldType) {
            case INT8 -> typeFactory.createSqlType(SqlTypeName.TINYINT);
            case INT16 -> typeFactory.createSqlType(SqlTypeName.SMALLINT);
            case INT32 -> typeFactory.createSqlType(SqlTypeName.INTEGER);
            case INT64 -> typeFactory.createSqlType(SqlTypeName.BIGINT);
            case UINT8 -> typeFactory.createSqlType(SqlTypeName.UTINYINT);
            case UINT16 -> typeFactory.createSqlType(SqlTypeName.USMALLINT);
            case UINT32 -> typeFactory.createSqlType(SqlTypeName.UINTEGER);
            case UINT64 -> typeFactory.createSqlType(SqlTypeName.UBIGINT);
            case FLOAT32 -> typeFactory.createSqlType(SqlTypeName.REAL);
            case FLOAT64 -> typeFactory.createSqlType(SqlTypeName.DOUBLE);
            case BOOLEAN -> typeFactory.createSqlType(SqlTypeName.BOOLEAN);
            case CHAR -> typeFactory.createSqlType(SqlTypeName.CHAR, 1);
            case VARSIZED -> typeFactory.createSqlType(SqlTypeName.VARCHAR);
            case TIMESTAMP_MS -> typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 3);
            case FIELD_TYPE_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(
                "Field " + name + " has no type");
            case UNSUPPORTED -> throw new IllegalArgumentException("Field " + name + " has no type of the engine");
        };
    }

    /**
     * Converts the query sources of the logical sources (SourceTable.toRel), as Calcite converts views: each query is
     * parsed, validated and converted like the query itself, within the same catalog, so it may read other logical sources
     * and their query sources in turn. A query source that reads its own logical source, directly or through others, is a
     * cycle.
     */
    private static final class QuerySources implements org.apache.calcite.plan.RelOptTable.ViewExpander {
        private final SqlParser.Config parserConfig;
        private final java.util.function.Supplier<SqlValidator> validators;
        private final CalciteCatalogReader catalog;
        private final RelOptCluster cluster;
        private final SqlToRelConverter.Config converterConfig;
        /// The logical sources whose query sources are being converted, outermost first.
        private final List<String> expanding = new ArrayList<>();
        /// To record each query source for the steps (views): SourceTable's switch, which a conversion of the query
        /// source alone turns off, so that the query sources that it reads stay scans. Null: not recorded.
        private final java.util.concurrent.atomic.AtomicBoolean recordWith;
        /// Each query source once, outer ones before the ones they read; null while being converted (or if that failed).
        private final List<nes.calcite.proto.ExpandedView> views = new ArrayList<>();

        QuerySources(SqlParser.Config parserConfig, java.util.function.Supplier<SqlValidator> validators,
                     CalciteCatalogReader catalog, RelOptCluster cluster, SqlToRelConverter.Config converterConfig,
                     java.util.concurrent.atomic.AtomicBoolean recordWith) {
            this.parserConfig = parserConfig;
            this.validators = validators;
            this.catalog = catalog;
            this.cluster = cluster;
            this.converterConfig = converterConfig;
            this.recordWith = recordWith;
        }

        List<nes.calcite.proto.ExpandedView> views() {
            return views.stream().filter(java.util.Objects::nonNull).distinct().toList();
        }

        @Override
        public RelRoot expandView(RelDataType rowType, String queryString, List<String> schemaPath, List<String> viewPath) {
            String name = Util.last(viewPath);
            if (expanding.contains(name)) {
                List<String> cycle = new ArrayList<>(expanding.subList(expanding.indexOf(name), expanding.size()));
                cycle.add(name);
                throw new InvalidQuery("the query sources of logical source " + name + " read it again ("
                    + String.join(" -> ", cycle) + "), which creates a cycle");
            }
            expanding.add(name);
            int slot = views.size();
            views.add(null);
            try {
                SqlNode parsed = SqlParser.create(queryString, parserConfig).parseQuery();
                if (!parsed.isA(SqlKind.QUERY)) {
                    throw new InvalidQuery("a query source of " + name + " must be a query, got " + parsed.getKind());
                }
                parsed = WindowInputs.wrapSubqueries(NumericLiterals.check(parsed));
                SqlValidator validator = validators.get();
                SqlNode validated = validator.validate(parsed);
                RelRoot root = new SqlToRelConverter(this, validator, catalog, cluster, StandardConvertletTable.INSTANCE,
                    converterConfig).convertQuery(validated, false, true);
                if (recordWith != null) {
                    recordWith.set(false);
                    try {
                        views.set(slot, nes.calcite.steps.Steps.view(name, queryString, new SqlToRelConverter(this, validator,
                            catalog, cluster, StandardConvertletTable.INSTANCE, converterConfig).convertQuery(validated, false, true).rel));
                    } finally {
                        recordWith.set(true);
                    }
                }
                return root;
            } catch (org.apache.calcite.sql.parser.SqlParseException e) {
                throw new InvalidQuery("cannot parse a query source of " + name + ": " + e.getMessage(), e);
            } finally {
                expanding.remove(expanding.size() - 1);
            }
        }
    }

    /**
     * A logical source. Its scan reads its physical sources (one LogicalTableScan, which EXPAND_SOURCES expands per physical
     * source); with query sources, a UNION ALL of a scan of each physical source and each query source (converted by
     * QuerySources, as a view).
     */
    public static final class SourceTable extends AbstractTable implements org.apache.calcite.schema.TranslatableTable {
        private final Source source;
        private final Set<String> eventTimeFields;
        private final java.util.concurrent.atomic.AtomicBoolean expandQuerySources;

        public String name() {
            return source.getName();
        }

        public List<nes.calcite.proto.PhysicalSource> physicalSources() {
            return source.getPhysicalSourcesList();
        }

        SourceTable(Source source, Set<String> eventTimeFields, java.util.concurrent.atomic.AtomicBoolean expandQuerySources) {
            this.source = source;
            this.eventTimeFields = eventTimeFields;
            this.expandQuerySources = expandQuerySources;
        }

        @Override
        public RelNode toRel(org.apache.calcite.plan.RelOptTable.ToRelContext context,
                             org.apache.calcite.plan.RelOptTable table) {
            org.apache.calcite.rel.logical.LogicalTableScan scan = org.apache.calcite.rel.logical.LogicalTableScan.create(
                context.getCluster(), table,
                context.getTableHints());
            if (source.getQuerySourcesCount() == 0 || !expandQuerySources.get()) {
                return scan;
            }
            RelDataType rowType = table.getRowType();
            /// Its physical sources, too, expanded here rather than by EXPAND_SOURCES: a scan of this logical source among
            /// its own query sources would read as if it read itself.
            List<RelNode> inputs = new ArrayList<>(
                nes.calcite.logical.NesLogical.physicalScans(scan));
            for (String query : source.getQuerySourcesList()) {
                RelNode rel = context.expandView(rowType, query, List.of(), List.of(name())).rel;
                if (rel.getRowType().getFieldCount() != rowType.getFieldCount()) {
                    throw new InvalidQuery("a query source of logical source " + name() + " returns "
                        + rel.getRowType().getFieldCount() + " fields, but the source has " + rowType.getFieldCount()
                        + ": " + query.strip());
                }
                inputs.add(RelOptUtil.createCastRel(rel, rowType, true));
            }
            return inputs.size() == 1 ? inputs.get(0)
                : org.apache.calcite.rel.logical.LogicalUnion.create(inputs, true);
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            RelDataTypeFactory.Builder builder = typeFactory.builder();
            for (Field field : source.getFieldsList()) {
                FieldType fieldType = eventTimeFields.contains(field.getName().toUpperCase(Locale.ROOT))
                    ? FieldType.TIMESTAMP_MS : field.getType();
                RelDataType type = relType(typeFactory, fieldType, source.getName() + "." + field.getName());
                builder.add(field.getName(), typeFactory.createTypeWithNullability(type, field.getNullable()));
            }
            return builder.build();
        }
    }
}
