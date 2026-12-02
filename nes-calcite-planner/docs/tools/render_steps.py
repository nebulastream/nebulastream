#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.10"
# dependencies = ["sqlparse", "pygments"]
# ///
"""Renders the JSON of DumpSteps.java as an HTML page: per query, every planner step as a graph, and for the rule-based
steps the plan after each rule. Graphs are Graphviz DOT, drawn in the browser by viz.js.

uv run render_steps.py <steps.json> <out.html>

The CLI writes the same JSON for the queries of a topology file: nes-cli -t <topology> dump --steps <steps.json>.

With --systest, for the requests of a systest run (DumpSteps.java --requests): one page per test file and an index.
uv run render_steps.py --systest <steps.json> <nes-systests directory> <out directory>

--viz <viz-standalone.js> first puts viz.js into the pages (otherwise they load it from a CDN). --titles <file> (after
--viz) gives each query a title and a group, one "group | title" line per query, for the overview at the top.

Each step that is no rule program explains how it works and what it does (STEP_HOW); each rule step shows its HEP
program, read from Planner.java next to this script (PROGRAMS).

The queries are formatted (sqlparse) and highlighted (Pygments): uv installs both (the script metadata above).
"""
import hashlib
import html
import json
import os
import re
import sys

import sqlparse
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import JavaLexer, SqlLexer

EXAMPLES_INTRO = """<h1>Calcite planner steps</h1>
<p>Each query is planned by <code>Planner.plan</code> with <code>detailed_steps</code>. Every step shows the plan after it,
as a graph (rows flow upwards) and as text. The rule-based steps also show the plan after each rule that changed it; the
operator that the rule produced has a red border. Topology: worker <b>localhost:8181 &rarr; localhost:8282</b> (workers
are named by their gRPC address), the sink on localhost:8282; <code>events</code> has one physical source (on
localhost:8181), <code>events2</code> two (one on each worker).</p>
"""

PAGE = """<!doctype html>
<html><head><meta charset="utf-8"><title>@@TITLE@@</title>
@@VIZ@@
<style>
body { font-family: -apple-system, Helvetica, Arial, sans-serif; margin: 2rem auto; max-width: 1800px; padding: 0 1rem; color: #1f2937; }
h1 { font-size: 1.6rem; } h2 { font-size: 1.2rem; margin-top: 2.5rem; border-top: 1px solid #e5e7eb; padding-top: 1.2rem; }
code.sql { display: block; background: #f3f4f6; padding: .7rem; border-radius: 6px; white-space: pre-wrap; }
@@SQL_STYLE@@
details.step { border: 1px solid #e5e7eb; border-radius: 8px; margin: .5rem 0; background: #fff; }
details.step > summary { cursor: pointer; padding: .5rem .8rem; font-weight: 600; }
details.step > summary .meta { font-weight: normal; color: #6b7280; margin-left: .5rem; }
details.step.same > summary { color: #9ca3af; }
.body { padding: .3rem .8rem .8rem; }
.graph { overflow-x: auto; text-align: center; }
.graph svg { max-width: 100%; height: auto; }
.pair { display: grid; grid-template-columns: 2fr 3fr; gap: 1rem; }
.pair > div { min-width: 0; border: 1px solid #f1f5f9; border-radius: 6px; padding: .3rem; }
.pair h5 { margin: .1rem 0 .4rem; font-size: .8rem; font-weight: 600; color: #6b7280; text-transform: uppercase; letter-spacing: .03em; }
.pair h5 .of { text-transform: none; font-weight: normal; letter-spacing: 0; }
.pair .none { color: #9ca3af; font-size: .85rem; }
pre { background: #f9fafb; padding: .6rem; border-radius: 6px; overflow-x: auto; font-size: .8rem; }
.rules { display: flex; gap: 1rem; }
.views { display: grid; grid-template-columns: repeat(auto-fit, minmax(24rem, 1fr)); gap: 1rem; }
.views code.sql { font-size: .8rem; margin-bottom: .5rem; }
.views-intro { max-width: 48rem; margin: .2rem 0 .5rem; font-size: .85rem; color: #475569; }
.rules ol { min-width: 14rem; max-width: 16rem; margin: 0; padding-left: 1.5rem; font-size: .85rem; }
.rules li { cursor: pointer; padding: .15rem .3rem; border-radius: 4px; }
.rules li.active { background: #fee2e2; font-weight: 600; }
.rules li[title]:not([title=""]), .rules b[title]:not([title=""]) { text-decoration: underline dotted #94a3b8; }
.rules .what { max-width: 48rem; margin: .2rem 0 .5rem; font-size: .85rem; color: #475569; }
.rules .what:empty { display: none; }
.rules .view { flex: 1; min-width: 0; }
.nav button { margin-right: .3rem; }
.legend span { display: inline-block; padding: .1rem .5rem; border-radius: 4px; margin-right: .4rem; border: 1px solid #9ca3af; font-size: .85rem; }
.error { color: #b91c1c; white-space: pre-wrap; }
.how { background: #eff6ff; border-left: 3px solid #60a5fa; padding: .2rem .8rem; margin: .4rem 0 .8rem; font-size: .9rem; } .how p { margin: .3rem 0; } .how ul { margin: .2rem 0 .2rem 1.2rem; padding-left: .8rem; }
details.program { margin: .4rem 0 .8rem; } details.program > summary { cursor: pointer; color: #374151; font-size: .9rem; }
.program-note { color: #6b7280; font-size: .85rem; margin: .3rem 0; } pre.java { background: #f8fafc; border: 1px solid #e5e7eb; font-size: .82rem; }
nav.overview { columns: 2; column-gap: 3rem; background: #f9fafb; border: 1px solid #e5e7eb; border-radius: 8px; padding: .4rem 1.2rem .8rem; }
nav.overview h2 { column-span: all; border: 0; margin: .6rem 0 0; padding: 0; } nav.overview h3 { font-size: .95rem; margin: .8rem 0 .2rem; break-after: avoid; }
nav.overview ol { margin: 0; padding-left: 1.6rem; } nav.overview li { margin: .1rem 0; }
.badge { display: inline-block; font-size: .7rem; font-weight: 600; padding: 0 .35rem; border-radius: 4px; margin-right: .35rem; vertical-align: middle; }
.badge.calcite { background: #e0e7ff; color: #3730a3; border: 1px solid #a5b4fc; }
.badge.ours { background: #dcfce7; color: #166534; border: 1px solid #86efac; }
.badge.mixed { background: #fef9c3; color: #854d0e; border: 1px solid #fde047; }
.origin { color: #4b5563; font-size: .85rem; margin: .2rem 0 .5rem; }
details.file { border-top: 1px solid #e5e7eb; margin-top: 1rem; }
details.file > summary { cursor: pointer; font-size: 1.2rem; font-weight: 600; padding: .6rem 0; }
.toc { columns: 3; font-size: .85rem; }
.note { color: #92400e; background: #fef3c7; padding: .4rem .7rem; border-radius: 6px; }
</style></head><body>
@@INTRO@@
<p class="legend"><span style="background:#dbeafe">logical operator</span><span style="background:#fde68a">physical operator</span>
<span style="background:#fed7aa">network</span>
<span style="border-color:#f97316;border-width:3px">input: about to be changed</span>
<span style="border-color:#dc2626;border-width:3px">output: changed by the step or rule</span>
<span style="border:1px dashed #888">a worker</span><span style="border-color:#2563eb">a pipeline</span></p>
<p>Each step shows its input (the plan after the step before) next to its output. A rule program also shows each rule's
input (the plan after the rule before) next to its output. The input marks what the step removes or replaces, or the
operators the rule matched; the output marks what the step or rule produced.</p>
<p>Who does what: <span class="badge calcite">Calcite</span> Calcite's own code or rule,
<span class="badge ours">ours</span> our code or rule (package <code>nes.calcite</code>),
<span class="badge mixed">rules</span> a rule program whose rules (Calcite's, ours, or both) we selected and ordered.</p>
@@SECTIONS@@
@@CONTENT@@
<script>
/// The graphs (DOT) and plans (text) of the page, each stored once (CONTENT, by id): a step's input is the output of the step
/// before. Elements refer to them with data-ref.
function content(el) { return CONTENT[el.dataset.ref]; }
/// viz.js draws the graphs; without it (blocked or offline), each graph says so instead of "drawing".
const vizReady = typeof Viz === "undefined" ? Promise.reject(new Error("viz.js did not load")) : Viz.instance();
vizReady.catch(() => {});
function draw(el) {
  if (el.dataset.drawn || !(el.dataset.ref in CONTENT)) return;
  el.dataset.drawn = "1";
  vizReady.then(viz => { el.innerHTML = ""; el.appendChild(viz.renderSVGElement(content(el))); })
    .catch(e => { el.textContent = "cannot draw: " + e; });
}
/// A plan's text is filled in when its "text" is opened.
document.addEventListener("toggle", e => {
  if (e.target.matches("details.text") && e.target.open) {
    e.target.querySelectorAll("pre[data-ref]:empty").forEach(pre => { pre.textContent = content(pre); });
  }
}, true);
/// A step's graphs are drawn when it is open and visible: not inside a closed test file (the page of all test files).
function visible(d) { const file = d.closest("details.file"); return !file || file.open; }
document.querySelectorAll("details.step").forEach(d => d.addEventListener("toggle", () => {
  /// div.graph: Graphviz's SVG has a <g class="graph"> of its own, which must not be drawn into.
  if (d.open && visible(d)) d.querySelectorAll(":scope > .body > .pair div.graph, :scope > .body > .views div.graph, :scope .rules div.graph.current").forEach(draw);
}));
document.querySelectorAll("details.file").forEach(f => f.addEventListener("toggle", () => {
  if (f.open) f.querySelectorAll("details.step[open]").forEach(d => d.dispatchEvent(new Event("toggle")));
}));
document.querySelectorAll(".rules").forEach(box => {
  const items = box.querySelectorAll("li"), views = box.querySelectorAll(".rule");
  function show(i) {
    items.forEach((li, j) => li.classList.toggle("active", i === j));
    views.forEach((v, j) => {
      v.hidden = i !== j;
      v.querySelectorAll("div.graph").forEach(g => {
        g.classList.toggle("current", i === j);
        if (i === j && box.closest("details.step").open && visible(box)) draw(g); /// drawn when the step is opened
      });
    });
    box.dataset.index = i;
  }
  items.forEach((li, i) => li.addEventListener("click", () => show(i)));
  box.querySelector(".prev").addEventListener("click", () => show(Math.max(0, +box.dataset.index - 1)));
  box.querySelector(".next").addEventListener("click", () => show(Math.min(items.length - 1, +box.dataset.index + 1)));
  show(0);
});
document.querySelectorAll("details.step[open]").forEach(d => d.dispatchEvent(new Event("toggle")));
</script>
</body></html>
"""


CONTENT = {}


def stored(text):
    """The id of a graph or plan in the page's CONTENT, stored once however often the page shows it."""
    key = hashlib.sha1(text.encode()).hexdigest()[:16]
    CONTENT[key] = text
    return key


def graph(dot):
    return '<div class="graph" data-ref="%s">drawing &hellip;</div>' % stored(dot)


def text(plan):
    return '<details class="text"><summary>text</summary><pre data-ref="%s"></pre></details>' % stored(plan)


def unmarked(dot):
    """The graph without the marker of the operators that a rule changed (PlanGraph: a red border): an input shows none."""
    return dot.replace(', color="#dc2626", penwidth=3', ', color="#9ca3af"')


def pair(before, before_label, after, after_label):
    """
    Two plans next to each other: before (a dict with dot and plan, or None: there is none), smaller, and after. The
    input's graph is the planner's (after's input_dot: what the step or rule is about to change marked), else before's
    graph without its own marks.
    """
    before_dot = after.get("input_dot") or (unmarked(before["dot"]) if before else "")
    left = ('<div><h5>%s</h5>%s%s</div>' % (before_label, graph(before_dot), text(before["plan"])) if before
            else '<div><h5>%s</h5><p class="none">none: the query (SQL above)</p></div>' % before_label)
    return '<div class="pair">%s<div><h5>%s</h5>%s%s</div></div>' % (left, after_label, graph(after["dot"]), text(after["plan"]))


def content_script(sections):
    """The CONTENT the sections refer to, as a script."""
    refs = set(re.findall(r'data-ref="([0-9a-f]{16})"', sections))
    return "<script>const CONTENT = %s;</script>" % json.dumps({key: CONTENT[key] for key in sorted(refs)}).replace("</", "<\\/")


def origin_badge(origin):
    kind = origin.split(":")[0]
    css = {"Calcite": "calcite", "ours": "ours"}.get(kind, "mixed")
    return '<span class="badge %s">%s</span>' % (css, html.escape(kind))


## What each rule does, shown when the pointer is on its name. Keyed by the rule's name without its arguments (the text
## before "(" or ":"). Calcite's rules: org.apache.calcite.rel.rules (CoreRules); ours: package nes.calcite.
RULE_DESCRIPTIONS = {
    # Subqueries and table functions
    "SubQueryRemoveRule": "Calcite. Replaces an IN, EXISTS or scalar subquery in a filter, projection or join condition"
        " with a join (with a correlation where the subquery reads the outer row). RelDecorrelator then removes the correlation.",
    "NesModelInferenceRule": "Ours. Replaces TABLE(MODEL_INFERENCE(...)) with our inference operator, which appends the outputs of the model to each row.",
    "NesAnonymousSourceRule": "Ours. Replaces a source table function (e.g. TABLE(FILE(...))) with an anonymous source, a table scan that reads the source with the given options.",
    # Set operations and DISTINCT
    "UnionToDistinctRule": "Calcite. Replaces UNION (without ALL) with UNION ALL and an aggregation that removes duplicate rows.",
    "IntersectToDistinctRule": "Calcite. Replaces INTERSECT with UNION ALL and an aggregation that counts each row per input and keeps the rows that every input has.",
    "MinusToDistinctRule": "Calcite. Replaces EXCEPT with UNION ALL and an aggregation that counts each row per input and keeps the rows that only the first input has.",
    "AggregateFilterToCaseRule": "Calcite. Replaces an aggregation with FILTER (WHERE c) with an aggregation of CASE WHEN c THEN x END. Our aggregations have no FILTER clause.",
    "AggregateExpandDistinctAggregatesRule": "Calcite. Replaces COUNT(DISTINCT x) and other DISTINCT aggregations with a grouping by x, then the aggregation."
        " It computes several of them separately and joins the results. Our aggregations have no DISTINCT.",
    # Joins
    "NesOrFactorsRule": "Ours (OrFactors). Above a join: a condition that every OR branch has becomes a condition of its own"
        " ((A AND B) OR (A AND C) becomes A AND (B OR C)), so that a join key in it makes a hash join possible."
        " If each branch has conditions on one input, their OR is added too, so that it can move below the join.",
    "FilterIntoJoinRule": "Calcite. Moves the conditions of a filter above a join into the join: a condition on one input goes below the join,"
        " a condition on both inputs becomes part of the join condition.",
    "JoinConditionPushRule": "Calcite. Moves the conditions of a join condition that read only one input below the join, as a filter on that input.",
    "JoinToMultiJoinRule": "Calcite. Combines a tree of inner joins into one MultiJoin with all inputs and conditions, for the join reordering. It applies once per join.",
    "LoptOptimizeJoinRule": "Calcite (MULTI_JOIN_OPTIMIZE). Replaces a MultiJoin with a tree of joins in a new order: a heuristic that joins inputs"
        " connected by a condition before cross products and prefers small intermediate results.",
    "NesSingleRowOuterJoinRule": "Ours (GlobalWindowRules, finite inputs). Replaces an outer join without a condition, whose other side always has exactly one row"
        " (e.g. an aggregation without GROUP BY), with an inner join. They have the same result, and our joins need no padding then.",
    # Filters and projections
    "FilterMergeRule": "Calcite. Combines a filter directly above another filter into one filter with both conditions.",
    "FilterProjectTransposeRule": "Calcite. Moves a filter below a projection: the condition then reads the input columns instead of the projected expressions."
        " Filters get nearer to the sources, which then send fewer rows.",
    "FilterSetOpTransposeRule": "Calcite. Moves a filter below a UNION ALL: each input gets the filter.",
    "ProjectMergeRule": "Calcite. Combines a projection directly above another projection into one projection.",
    "ProjectRemoveRule": "Calcite. Removes a projection that passes on all columns of its input unchanged.",
    "ProjectSetOpTransposeRule": "Calcite. Moves a projection below a UNION ALL: each input gets the projection, so that each sends only the columns that the query reads.",
    "AggregateProjectMergeRule": "Calcite. Removes a projection below an aggregation that only selects columns: the aggregation then reads the columns directly.",
    "NesProjectWindowTransposeRule": "Ours (ProjectWindowTransposeRule). Moves the computed expressions of a projection above TUMBLE/HOP below it, when they do not read the window columns.",
    "NesFilterWindowFunctionTransposeRule": "Ours (FilterWindowFunctionTransposeRule). Moves the conditions of a filter above TUMBLE/HOP below it, when they do not read the window columns. Then the window functions are directly below the joins.",
    "NesFilterWindowTransposeRule": "Ours (FilterWindowTransposeRule). Moves the conditions of a filter above a window aggregation that read only its group keys"
        " below the window table function (TUMBLE/HOP). Conditions on the window columns or the aggregates stay above.",
    # Windows
    "NesWindowAggregateRule": "Ours (WindowAggregateRule). Replaces an aggregation grouped by window_start or window_end of TUMBLE/HOP with our"
        " NesWindowAggregate: a projection below computes the keys and arguments as columns, a projection above restores the order of the columns.",
    "NesGlobalAggregateRule": "Ours (GlobalWindowRules, finite inputs). Replaces an aggregation without a window with a NesWindowAggregate with a GLOBAL window:"
        " one window over the whole input, which closes at the end of the input.",
    # Physical operators (VolcanoPlanner): the text after the colon explains each conversion.
    "NesExpandSourcesRule": "Ours (NesLogical.EXPAND_SOURCES). Replaces the scan of a logical source with a scan of each of its physical sources, a UNION ALL of several, so that the later steps see each physical source.",
    "NesLowerWindowRule": "Ours (NesLogical.LOWER_WINDOWS). Replaces a window aggregation (NesWindowAggregate, an Aggregate over TUMBLE/HOP) with the operator that the placement and the physical rules know (WindowAggregation): its rows, its window and the order of the probe's columns.",
    "NesValuesFromGeneratorRule": "Ours (ValuesFromGenerator). Replaces constant rows (VALUES), for which we have no operator, with an anonymous generator source of the row indexes and a projection that picks each row's constants; no rows: one generated row that a filter on FALSE drops.",
    "NesLeafRule": "Ours (PhysicalRules.LeafRule). Converts every leaf (NesLeaf): a physical or anonymous source, the receiving end of a network channel, an async stage's source. The leaf names its engine operator (SourceScan, NetworkSource, AsyncSource); a Scan reads its rows.",
    "NesWatermarkAssignerRule": "Ours (NesPhysical). Converts a watermark assigner, which sets the watermarks from an event-time field.",
    "NesSelectionRule": "Ours (NesPhysical). Converts a filter into a Selection.",
    "NesProjectionRule": "Ours (NesPhysical). Converts a projection: a Map computes the new fields, a Retain keeps the projected fields.",
    "NesUnionRule": "Ours (NesPhysical). Converts a UNION ALL: the operators above it are copied into the pipeline of each input.",
    "NesWindowRule": "Ours (NesPhysical). Converts a window aggregation: a WindowBuild ends the pipeline of its input, a WindowProbe starts a pipeline and emits the closed windows.",
    "NesHashJoinRule": "Ours (JoinRules). Converts a Join over TUMBLE/HOP (same window on both sides, left.window_start = right.window_start) into a hash join on the left field = right field keys of its condition."
        " The window functions fold into the builds, which assign the windows: a JoinBuild per side ends its pipeline, a JoinProbe starts a pipeline and joins the closed windows, a Retain lays its rows out as the Join's."
        " With finite inputs, also a Join without a window, over one GLOBAL window.",
    "NesNestedLoopJoinRule": "Ours (JoinRules). As the hash join rule, but a nested-loop join over the whole condition: for a condition without a left field = right field key, or for every join if the query asks for it (join_strategy NESTED_LOOP_JOIN).",
    "NesInferModelRule": "Ours (NesPhysical). Converts a model inference into an InferModel operator.",
    "NesPartsRule": "Ours (NesPhysical). Converts the parts of a placed plan, one per worker.",
}


def rule_title(rule):
    name = rule["rule"]
    base = name.split("(")[0].split(":")[0]
    return html.escape(RULE_DESCRIPTIONS.get(base, ""), quote=True)


def rule_badge(rule):
    return '<span class="badge %s">%s</span>' % (("ours", "ours") if rule.get("ours") else ("calcite", "Calcite"))


# How each step that is no rule program works and what it does (shown above its graphs), by step name.
PASS = "Our pass: walks every operator once (RelHomogeneousShuttle) and rewrites the expressions in it (RexShuttle). Not a rule: nothing matches a pattern, nothing fires twice."
CALLED = "Calcite class, called once by our code. Not a rule."
STEP_HOW = {
    "converted from SQL": ("Calcite: SqlToRelConverter, called once.",
        "Turns the validated SQL into a tree of logical operators (RelNodes). On the way, convertlets (StandardConvertletTable) rewrite some calls, e.g. SQRT(x) becomes POWER(x, 0.5)."),
    "decorrelated": (CALLED + " (RelDecorrelator)",
        "Turns correlated subqueries, whose inner query refers to the outer row, into joins and aggregations."),
    "unused fields trimmed": (CALLED + " (RelFieldTrimmer)",
        "Removes the fields that no operator above uses: projections right above the sources, unused aggregates dropped. An operator whose row got narrower is marked, even if its label looks the same."),
    "implicit casts made explicit": (PASS, [
        "Makes Calcite's implicit type conversions explicit, as casts, so that every call matches a Substrait function signature (u64 * u64) and the engine computes in the types Calcite derived:",
        "Each CASE result gets the type of the CASE.",
        "An untyped NULL (as in NULL < NULL) gets a type.",
        "POWER(x, 0.5), which Calcite made of SQRT(x), becomes SQRT(x) again.",
        "ABS of an unsigned value becomes the value itself.",
        "The difference of two timestamps (TIMESTAMPDIFF) becomes the difference of their milliseconds, UNIX_MILLIS(a) - UNIX_MILLIS(b).",
        "Integer division (/INT) becomes a division of the operands cast to its integer type.",
        "The operands of unsigned arithmetic and comparisons are cast to the type the operation computes in, e.g. val * 2 becomes val * CAST(2 AS BIGINT UNSIGNED)."]),
    "watermark assigners added after the sources": ("Our pass (Watermarks.assign).",
        "Puts a watermark assigner directly after each source that a window reads, so that every row of the source, also one a later filter drops, advances the watermark."),
    "operators placed on workers": ("Our algorithm (Placement): an integer linear program, solved with ojAlgo.", [
        "Picks a worker for every operator. Variables: x[o][w] = 1 if operator o runs on worker w. Constraints:",
        "Each operator runs on exactly one worker.",
        "A physical source runs on its own worker, the sink on the sink's worker.",
        "A worker runs at most max_operators operators; sources and the sink do not count.",
        "TUMBLE/HOP (and column projections above it) runs on its consumer's worker and does not count: the join above it assigns the windows.",
        "An operator sends its rows only to its own worker or to a worker downstream of it.",
        "Goal: minimize the cost of the cuts. A cut is an operator whose consumer runs on another worker; it costs (1024 + the bytes it sends) \u00d7 the hops between the two workers. The bytes are Calcite's estimate: row count \u00d7 average row size (cardinalities).",
        "Then each cut becomes a network sink and a network source, along the shortest path; the result is one plan per worker."]),
    "converted to physical operators": ("Calcite's VolcanoPlanner, with our operators and converter rules.",
        "Converts each logical operator (convention NONE) into NebulaStream's physical operators (convention NES), almost one to one. A window join becomes a JoinBuild per side and a JoinProbe."),
    "pipelines formed": ("Our pass (Pipelines.finish), the last one over the physical operators.",
        "The pipeline boundaries follow from the operator types: a Scan or a probe starts a pipeline, an Emit or a build ends one. This pass resolves the two helper operators that are no engine operators: UnionAll (the operators above it are copied into the pipeline of each input) and Retain (the Emit that ends the pipeline keeps only the retained fields). Afterwards every pipeline is final."),
    "memory layouts chosen": ("Our pass (Layouts.assign).",
        "Gives each edge between pipelines a memory layout (rows or columns), which its Emit writes and its Scan reads. A source or sink on the edge fixes the layout to its own format."),
}


# The HEP program of each rule step, read from the planner's source next to this script (programs()).
PLANNER_JAVA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "src", "main", "java", "nes", "calcite", "Planner.java")


def programs(planner_java):
    """Step name -> (program name, its comment, its definition), read from Planner.java; empty without it."""
    if not os.path.exists(planner_java):
        return {}
    source = open(planner_java).read()
    defined = {}
    for m in re.finditer(r"((?:[ \t]*///[^\n]*\n)*)[ \t]*private static final HepProgram (\w+) = (HepProgram\.builder\(\).*?\.build\(\));", source, re.S):
        comment = " ".join(line.strip().removeprefix("///").strip() for line in m.group(1).splitlines())
        defined[m.group(2)] = (comment if len(m.group(1).splitlines()) <= 4 else "", m.group(3))
    steps = {}
    for m in re.finditer(r'steps\.rules\(\s*"([^"]+)",\s*"[^"]*",\s*(HepProgram\.builder\(\).*?\.build\(\)|\w+)', source, re.S):
        name, program = m.group(1), m.group(2)
        if program in defined:
            steps[name] = (program,) + defined[program]
        else:
            steps[name] = ("inline", "", program)
    return steps


def code(definition):
    lines = definition.splitlines()
    indent = min((len(l) - len(l.lstrip()) for l in lines[1:] if l.strip()), default=0)
    text = "\n".join([lines[0]] + [l[indent - 4:] if len(l) >= indent - 4 else l for l in lines[1:]])
    text = text.replace("org.apache.calcite.plan.hep.", "").replace("nes.calcite.rules.", "")
    return highlight(text, JavaLexer(), HtmlFormatter(nowrap=True))


PROGRAMS = programs(PLANNER_JAVA)


def how_html(step):
    """The step's How/What box and its HEP program, if it has them."""
    parts = []
    if step["name"] in STEP_HOW:
        kind, what = STEP_HOW[step["name"]]
        if isinstance(what, list):
            items = [x for x in what[1:] if not x.startswith(("Goal:", "Then "))]
            after = [x for x in what[1:] if x.startswith(("Goal:", "Then "))]
            what = (html.escape(what[0]) + "<ul>" + "".join("<li>%s</li>" % html.escape(item) for item in items) + "</ul>"
                    + "".join("<p>%s</p>" % html.escape(x).replace("Goal:", "<b>Goal:</b>", 1) for x in after))
        else:
            what = html.escape(what)
        parts.append('<div class="how"><p><b>How:</b> %s</p><p><b>What:</b> %s</p></div>' % (html.escape(kind), what))
    if step["name"] in PROGRAMS:
        name, comment, definition = PROGRAMS[step["name"]]
        parts.append('<details class="program" open><summary>HEP program <code>%s</code></summary>%s<pre class="java">%s</pre></details>' % (
            html.escape(name), '<p class="program-note">%s</p>' % html.escape(comment) if comment else "", code(definition)))
    return "".join(parts)


def step_html(step, previous, last):
    """previous: the step before (its plan is this step's input), or None for the first step."""
    rules = step["rules"]
    same = previous is not None and step["plan"] == previous["plan"]
    meta = []
    if rules:
        meta.append("%d rule%s applied" % (len(rules), "" if len(rules) == 1 else "s"))
    if same:
        meta.append("no change")
    origin = step.get("origin", "")
    parts = ['<details class="step%s"%s><summary>%s%s<span class="meta">%s</span></summary><div class="body">' % (
        " same" if same else "", " open" if last else "", origin_badge(origin) if origin else "", html.escape(step["name"]),
        html.escape(", ".join(meta)))]
    parts.append(how_html(step))
    if origin:
        parts.append('<p class="origin">%s</p>' % html.escape(origin))
    before_label = 'input <span class="of">(after &ldquo;%s&rdquo;)</span>' % html.escape(previous["name"]) if previous else "input"
    if step.get("views"):
        parts.append('<h4>Query sources</h4><p class="views-intro">Each query source as Calcite converted it, before it took the place'
                     ' of its logical source&rsquo;s scan. The query sources that it reads are still scans here.</p>'
                     '<div class="views">')
        parts.extend('<div><h5>query source of %s</h5><code class="sql">%s</code>%s%s</div>' % (
            html.escape(view["source"]), sql_html(view["sql"]), graph(view["dot"]), text(view["plan"])) for view in step["views"])
        parts.append("</div><h4>The query with its query sources</h4>")
    parts.append(pair(previous, before_label, step, "output" + (" of all rules" if rules else "")))
    if rules:
        parts.append('<h4>Rule by rule</h4><div class="rules" data-index="0"><ol>')
        parts.extend('<li title="%s">%s%s</li>' % (rule_title(rule), rule_badge(rule), html.escape(rule["rule"])) for rule in rules)
        parts.append('</ol><div class="view"><div class="nav"><button class="prev">&larr; previous rule</button>'
                     '<button class="next">next rule &rarr;</button></div>')
        for i, rule in enumerate(rules):
            before = previous if i == 0 else rules[i - 1]
            label = (before_label if i == 0 else 'input <span class="of">(after rule %d)</span>' % i)
            parts.append('<div class="rule"%s><p><b title="%s">%d. %s%s</b></p><p class="what">%s</p>%s</div>' % (
                "" if i == 0 else " hidden", rule_title(rule), i + 1, rule_badge(rule), html.escape(rule["rule"]), rule_title(rule),
                pair(before, label, rule, "output of rule %d" % (i + 1))))
        parts.append("</div></div>")
    parts.append("</div></details>")
    return "".join(parts)


SQL_FORMATTER = HtmlFormatter(nowrap=True, cssclass="sql", style="default")


def sql_html(sql):
    """The query formatted (one clause per line, the case as written) and highlighted, as HTML."""
    formatted = sqlparse.format(sql, reindent=True, indent_width=2, wrap_after=100).strip()
    return highlight(formatted, SqlLexer(), SQL_FORMATTER).rstrip("\n")


def query_html(title, query):
    section = ['<h2 id="%s">%s</h2><code class="sql">%s</code>' % (html.escape(title.replace(" ", "-")), html.escape(title),
                                                                     sql_html(query["sql"]))]
    if query["error"]:
        first, _, rest = query["error"].partition("\n")
        section.append('<p class="error"><b>Planning stopped:</b> %s</p>' % html.escape(first))
        if rest:
            section.append('<details class="error-plan"><summary>plan at the error</summary><pre>%s</pre></details>' % html.escape(rest))
    previous = None
    for i, step in enumerate(query["steps"]):
        section.append(step_html(step, previous, i == len(query["steps"]) - 1))
        previous = step
    return "".join(section)


VIZ_CDN = '<script src="https://cdn.jsdelivr.net/npm/@viz-js/viz@3.11.0/lib/viz-standalone.js"></script>'
viz_script = VIZ_CDN


def page(title, intro, sections):
    body = "\n".join(sections)
    return (PAGE.replace("@@VIZ@@", viz_script).replace("@@SQL_STYLE@@", SQL_FORMATTER.get_style_defs("code.sql") + "\n" + HtmlFormatter().get_style_defs("pre.java"))
            .replace("@@TITLE@@", html.escape(title)).replace("@@INTRO@@", intro).replace("@@CONTENT@@", content_script(body))
            .replace("@@SECTIONS@@", body))


def examples(steps_json, out_html, titles_file=None):
    """titles_file: one "group | title" line per query, in order; without it, the overview shows each query's start."""
    queries = json.load(open(steps_json))
    if titles_file:
        titles = [[part.strip() for part in line.split("|", 1)] for line in open(titles_file) if line.strip()]
        if len(titles) != len(queries):
            sys.exit("%s has %d titles for %d queries" % (titles_file, len(titles), len(queries)))
    else:
        titles = [["Queries", " ".join(q["sql"].split())[:100] + ("\u2026" if len(q["sql"]) > 100 else "")] for q in queries]
    overview, group = ['<nav class="overview"><h2>Queries</h2>'], None
    for n, (g, t) in enumerate(titles, 1):
        if g != group:
            overview.append(("</ol>" if group is not None else "") + '<h3>%s</h3><ol start="%d">' % (html.escape(g), n))
            group = g
        overview.append('<li><a href="#Query-%d">%s</a></li>' % (n, html.escape(t)))
    overview.append("</ol></nav>")
    sections = []
    for n, (query, (g, t)) in enumerate(zip(queries, titles), 1):
        section = query_html("Query %d" % n, query)
        if titles_file:
            section = section.replace(">Query %d</h2>" % n, ">Query %d: %s</h2>" % (n, html.escape(t)), 1)
        sections.append(section)
    with open(out_html, "w") as out:
        out.write(page("Calcite planner steps", EXAMPLES_INTRO + "".join(overview), sections))


def file_key(relative):
    """systest's key of a test file (TestFileKeyFactory in NamePrefixer.cpp): upper case, a letter or digit as it is, `__` an
    underscore, `_D_` a directory separator, `_<hex>_` any other character, and a leading digit."""
    key = []
    for i, c in enumerate(relative.upper()):
        if c.isascii() and (c.isalpha() or (c.isdigit() and i > 0)):
            key.append(c)
        elif c == "_":
            key.append("__")
        elif c == "/":
            key.append("_D_")
        else:
            key.append("_%02X_" % ord(c))
    return "".join(key)


def test_files(tests_root):
    """systest's key of a test file (e.g. INFERENCE_D_INFERMODEL) -> its path relative to tests_root."""
    files = {}
    for directory, _, names in os.walk(tests_root):
        for name in names:
            if name.endswith(".test"):
                relative = os.path.relpath(os.path.join(directory, name), tests_root)[:-len(".test")]
                files[file_key(relative)] = relative
    return files


def test_file_of(key, files):
    """The test file of a key and the part of it (systest splits a file into parts, `<key>_C<part>`), if any."""
    if key in files:
        return files[key], None
    match = re.fullmatch(r"(.*)_C(\d+)", key)
    if match and match.group(1) in files:
        return files[match.group(1)], int(match.group(2))
    return key, None


def query_number(label):
    """1, 2, ... of `KEY:2` or `KEY:2-differential`, for sorting."""
    match = re.search(r":(\d+)", label)
    return (int(match.group(1)) if match else 0, label)


def systest(steps_json, tests_root, out_dir):
    queries = json.load(open(steps_json))
    files = test_files(tests_root)
    by_file = {}
    for query in queries:
        key, _, number = query["label"].partition(":")
        relative, part = test_file_of(key, files)
        query["number"] = number if part is None else "%s (part %d of the file)" % (number, part + 1)
        by_file.setdefault(relative, []).append(query)
    os.makedirs(out_dir, exist_ok=True)
    rows = []
    for relative in sorted(by_file):
        file_queries = sorted(by_file[relative], key=lambda q: query_number(q["label"]))
        page_name = relative.replace("/", "__") + ".html"
        test_path = os.path.abspath(os.path.join(tests_root, relative + ".test"))
        intro = ('<p><a href="index.html">&larr; all test files</a></p><h1>%s</h1><p>The planner\'s steps for every query of '
                 '<a href="file://%s">%s</a>, planned from the request that systest sent (its sources, workers and options).</p>'
                 % (html.escape(relative), html.escape(test_path), html.escape(test_path)))
        sections = [query_html("Query %s" % q["number"], q) for q in file_queries]
        with open(os.path.join(out_dir, page_name), "w") as out:
            out.write(page(relative, intro, sections))
        errors = sum(1 for q in file_queries if q["error"])
        rows.append('<tr><td><a href="%s">%s</a></td><td>%d</td><td>%s</td></tr>' % (
            html.escape(page_name), html.escape(relative), len(file_queries), errors or ""))
    index = ("<!doctype html><html><head><meta charset=\"utf-8\"><title>Planner steps of the systests</title><style>"
             "body { font-family: -apple-system, Helvetica, Arial, sans-serif; margin: 2rem auto; max-width: 900px; }"
             "td, th { padding: .2rem .8rem; text-align: left; } tr:nth-child(even) { background: #f3f4f6; }</style></head><body>"
             "<h1>Planner steps of the systests</h1><p>%d queries in %d test files. A page shows every planner step of each"
             " query of one file. Planner errors: the queries whose planning failed, mostly tests that expect an error.</p><table><tr><th>test file</th>"
             "<th>queries</th><th>planner errors</th></tr>%s</table></body></html>" % (len(queries), len(rows), "".join(rows)))
    with open(os.path.join(out_dir, "index.html"), "w") as out:
        out.write(index)

    # Everything in one page: a section per test file, closed until opened.
    toc, files_html = [], []
    for relative in sorted(by_file):
        file_queries = sorted(by_file[relative], key=lambda q: query_number(q["label"]))
        anchor = "file-" + relative.replace("/", "--")
        errors = sum(1 for q in file_queries if q["error"])
        toc.append('<li><a href="#%s" onclick="document.getElementById(\'%s\').open = true">%s</a> (%d)</li>' % (html.escape(anchor), html.escape(anchor), html.escape(relative), len(file_queries)))
        sections = [query_html("%s, query %s" % (relative, q["number"]), q) for q in file_queries]
        files_html.append('<details class="file" id="%s"><summary>%s <span class="meta">%d queries%s</span></summary>%s</details>' % (
            html.escape(anchor), html.escape(relative), len(file_queries), ", %d planner errors" % errors if errors else "",
            "".join(sections)))
    intro = ('<h1>Planner steps of the systests</h1><p>%d queries in %d test files, each planned from the request that systest'
             ' sent (its sources, workers and options). Open a test file, then a step; its graph is drawn when opened. Planner'
             ' errors are mostly tests that expect an error.</p><details><summary>Jump to a test file</summary><ul class="toc">%s</ul>'
             '</details>' % (len(queries), len(toc), "".join(toc)))
    with open(os.path.join(out_dir, "all.html"), "w") as out:
        out.write(page("Planner steps of the systests", intro, files_html))


def main():
    global viz_script
    if sys.argv[1] == "--viz":  # viz.js in the page, so that it draws without the CDN
        viz_script = "<script>%s</script>" % open(sys.argv[2]).read()
        del sys.argv[1:3]
    if sys.argv[1] == "--systest":
        systest(sys.argv[2], sys.argv[3], sys.argv[4])
    else:
        titles = None
        if sys.argv[1] == "--titles":  # a title (and group) per query, for the overview
            titles = sys.argv[2]
            del sys.argv[1:3]
        examples(sys.argv[1], sys.argv[2], titles)


if __name__ == "__main__":
    main()
